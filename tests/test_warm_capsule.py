"""Stage 2: task-scoped requirements, frozen initial capsules and invoice continuation."""
import asyncio
import json
import sqlite3
import sys
from dataclasses import fields

import pytest

from agent.context import ContextStore
from agent.dialogue_store import Dialogue
from agent.handoff import ContinuationState
from agent.loop import Agent
from agent.metrics import summarize
from agent.model import FakeModel, ModelReply, ToolCall
from agent.packet import ContextPacket
from agent.tools import Tool, ToolRegistry
from agent.trace import Trace
from agent.views import ContextSelection, FileSelection, VIEW_INSTRUCTIONS_V1
from agent_runtime.batch import BatchRunner


def call(name, arguments=None):
    return ModelReply(tool_calls=[ToolCall("call", name, arguments or {})])


def tools():
    registry = ToolRegistry()
    registry.register(Tool("check", "Check file", lambda _: [sys.executable, "-c",
        "from pathlib import Path; assert Path('value').read_text()=='ok'"], verifier=True))
    registry.register(Tool("write", "Add implementation", lambda _: [sys.executable, "-c",
        "from pathlib import Path; Path('new.py').write_text('answer = 42')"]))
    return registry


def step(store, head, reply, trace=None):
    return asyncio.run(Agent(FakeModel([reply]), tools(), BatchRunner(1), trace=trace, max_steps=30).step(store, head))


def setup(store, root, names=("A", "B")):
    heads = {}
    for name in names:
        head = store.compose(name, root / name, tools=("check", "write"), required_verifiers=("check",))
        (root / name / "value").write_text("ok")
        heads[name] = step(store, head, call("check")).context_id
    (root / "contact").mkdir()
    dialogue = Dialogue.create(store, "user", root / "contact", tasks=heads)
    return heads, dialogue


def apply(dialogue, actions, *, workspaces=None):
    dialogue.receive("Revision: " + str(actions))
    tasks = {task["name"]: task for task in dialogue.snapshot()["tasks"]}
    data = {"reply": "安排", "actions": [{"task": name, "expected_head": tasks[name]["head_context_id"],
        "action": action, "reason": "requested", "assignment": "Preserve ok output" if action == "recompose" else None,
        "context_ids": [], "tools": ["check", "write"] if action == "recompose" else []} for name, action in actions.items()]}
    plan = asyncio.run(dialogue.propose(FakeModel([call("submit_plan", data)]), BatchRunner(1)))
    return plan, dialogue.apply(plan["id"], workspaces=workspaces)


def latest(store, head):
    cursor = store.branch_at(head).branch_id
    return store.db.execute("SELECT id, tree_id, constraints FROM context_attestations WHERE branch=? ORDER BY rowid DESC",
                            (cursor,)).fetchone()


@pytest.mark.parametrize("other_action", ["continue", "wait", "recompose"])
def test_task_changes_do_not_invalidate_another_task_and_interleaved_revision_finds_older_intent(tmp_path, other_action):
    with ContextStore(tmp_path / "store.db") as store:
        heads, dialogue = setup(store, tmp_path)
        first, changed = apply(dialogue, {"A": "continue"})
        head = changed["changes"]["A"]["context_id"]
        head = step(store, head, call("check")).context_id
        receipt, tree, goals = latest(store, head)
        assert first["intent_context_id"] in json.loads(goals)
        b_receipt, b_tree, _ = latest(store, heads["B"])
        edges_before = store.db.execute("SELECT COUNT(*) FROM context_edges").fetchone()[0]
        other, _ = apply(dialogue, {"B": other_action},
                         workspaces={"B": tmp_path / "B-next"} if other_action == "recompose" else None)
        assert store.attestation_status(receipt, tree)["status"] == "VALID"
        if other_action == "wait":
            assert store.attestation_status(b_receipt, b_tree)["status"] == "VALID"
            assert store.db.execute("SELECT COUNT(*) FROM context_edges").fetchone()[0] == edges_before
        else:
            assert store.attestation_status(b_receipt, b_tree)["reason"] == "constraint_superseded"
        second, _ = apply(dialogue, {"A": "continue"})
        assert store.db.execute("SELECT 1 FROM context_edges WHERE source=? AND target=? AND kind='SUPERSEDES'",
            (second["intent_context_id"], first["intent_context_id"])).fetchone()
        assert store.attestation_status(receipt, tree) == {"status": "STALE", "reason": "constraint_superseded"}


def test_shared_user_opinion_and_reachable_other_task_history_do_not_cross_contaminate_constraints(tmp_path):
    with ContextStore(tmp_path / "store.db") as store:
        heads, dialogue = setup(store, tmp_path)
        shared, result = apply(dialogue, {"A": "continue", "B": "continue"})
        for name in heads:
            heads[name] = step(store, result["changes"][name]["context_id"], call("check")).context_id
        a_receipt, a_tree, _ = latest(store, heads["A"])
        b_receipt, b_tree, _ = latest(store, heads["B"])
        revision, result = apply(dialogue, {"B": "continue"})
        b_head = step(store, result["changes"]["B"]["context_id"], call("check")).context_id
        assert store.attestation_status(a_receipt, a_tree)["status"] == "VALID"
        assert store.attestation_status(b_receipt, b_tree)["reason"] == "constraint_superseded"
        # Attach B's whole graph as available evidence, not as A's own revised requirement.
        offered = store.offer_sources(heads["A"], {"B-result": b_head})
        attached = store.attach_context(offered, "B-result")
        a_head = step(store, attached, call("check")).context_id
        goals = json.loads(latest(store, a_head)[2])
        assert shared["intent_context_id"] in goals and revision["intent_context_id"] not in goals
        assert store.attestation_status(a_receipt, a_tree)["status"] == "VALID"


def packet(store, head):
    context = store.execution_context(store.view(head).execution_id)
    return ContextPacket.from_context(context, (), step=1)


def capsule(packet):
    index = next(index for index, part in enumerate(packet.manifest()["parts"])
                 if part["origin"]["kind"] == "stage_capsule")
    return json.loads(packet.compile()[index]["content"])


def test_handoff_capsule_freezes_files_and_latest_receipts_while_native_trajectory_appends(tmp_path):
    trace = Trace()
    with ContextStore(tmp_path / "store.db") as store:
        heads, _ = setup(store, tmp_path, ("A",))
        source = heads["A"]
        receipt, tree, _ = latest(store, source)
        state = ContinuationState(goals=(FileSelection(source, "value"),),
            negative=(ContextSelection(source, message_index=0), FileSelection(source, "value")))
        head = store.handoff(source, tmp_path / "next", state=state, tools=("check", "write"),
                             inputs=(FileSelection(source, "value"),))
        initial = packet(store, head)
        body = capsule(initial)
        assert initial.policy == "stable_prefix_v2"
        assert body["workspace_tree_id"] == tree
        assert body["workspace_files"] == [{"path": "value", "size": 2,
            "sha256": store.handoff_record(store.view(head).context_id)["artifacts"][0]["sha256"]}]
        assert body["handoff"]["predecessor_attestations"] == [{"tool": "check", "status": "VALID", "reason": None, "tree_id": tree}]
        assert len(body["handoff"]["state"]["negative"]) == 2
        first = step(store, head, call("write"), trace)
        # Even later changes to the ledger cannot rewrite the initial capsule.
        with store.db:
            store.db.execute("UPDATE context_attestations SET returncode=1 WHERE id=?", (receipt,))
        second = step(store, first.context_id, call("check"), trace)
        requests = [event.payload for event in trace.of_kind("model_request")]
        assert [part["sha256"] for part in requests[0]["packet"]["parts"][:3]] == [
            part["sha256"] for part in requests[1]["packet"]["parts"][:3]]
        assert summarize(trace.events)["prefix_diagnostics"][1]["previous_in_execution"]["reason"] == "append_only"
        assert capsule(packet(store, second.context_id)) == body
        root = store.view(second.context_id).context_id
    with ContextStore(tmp_path / "store.db") as store:
        assert capsule(packet(store, store.branch(store.view(root).execution_id).head_id)) == body


def test_capsule_lists_only_twenty_sorted_files_but_handoff_remains_pageable(tmp_path):
    with ContextStore(tmp_path / "store.db") as store:
        heads, _ = setup(store, tmp_path, ("A",))
        for index in range(23):
            (tmp_path / "A" / f"part{index:02}.txt").write_text(str(index))
        source = heads["A"]
        head = store.handoff(source, tmp_path / "next",
            state=ContinuationState(goals=(FileSelection(source, "value"),)), tools=("check",))
        body = capsule(packet(store, head))
        assert body["workspace_file_total"] == 24 and body["workspace_files_truncated"] is True
        assert [item["path"] for item in body["workspace_files"]] == [f"part{index:02}.txt" for index in range(20)]
        model = FakeModel([call("read_handoff", {"offset": 20, "limit": 20})])
        result = asyncio.run(Agent(model, tools(), BatchRunner(1)).step(store, head))
        response = json.loads(store.node(result.context_id)["messages"][0]["content"])
        assert response["value"]["total"] == 24 and len(response["value"]["artifacts"]) == 4


@pytest.mark.parametrize("field", [item.name for item in fields(ContinuationState)])
def test_each_continuation_field_accepts_snapshot_files_and_rejects_missing_or_unattached_files(tmp_path, field):
    with ContextStore(tmp_path / "store.db") as store:
        heads, _ = setup(store, tmp_path, ("A",))
        source = heads["A"]
        state = ContinuationState(**{"goals": (FileSelection(source, "value"),), field: (FileSelection(source, "value"),)})
        head = store.handoff(source, tmp_path / "next", state=state, tools=("check",))
        assert store.handoff_record(store.view(head).context_id)["state"][field][0]["path"] == "value"
        bad = ContinuationState(**{"goals": (FileSelection(source, "value"),), field: (FileSelection(source, "missing"),)})
        with pytest.raises(FileNotFoundError):
            store.handoff(head, tmp_path / "bad", state=bad, tools=("check",))
        (tmp_path / "other").mkdir()
        (tmp_path / "other/value").write_text("secret")
        other = store.create([], tmp_path / "other")
        outside = ContinuationState(**{"goals": (FileSelection(source, "value"),), field: (FileSelection(other, "value"),)})
        with pytest.raises(PermissionError):
            store.handoff(head, tmp_path / "bad", state=outside, tools=("check",))
        assert not (tmp_path / "bad").exists()


def test_stage_one_views_migrate_without_rewriting_prefix_and_legacy_capsule_has_no_invented_snapshot(tmp_path):
    path = tmp_path / "store.db"
    with ContextStore(path) as store:
        head = store.compose("old view", tmp_path / "work")
        with store.db:
            store.db.execute("ALTER TABLE context_views DROP COLUMN capsule")
            store.db.execute("DELETE FROM context_node_trees WHERE context=?", (head,))
    with ContextStore(path) as store:
        old = packet(store, head)
        assert old.policy == "stable_prefix_v1" and old.compile()[0]["content"] == VIEW_INSTRUCTIONS_V1
        from agent.capsule import freeze
        with store.db:
            freeze(store, head)
        body = capsule(packet(store, head))
        assert body["workspace_tree_id"] is None and body["workspace_files"] == []


def test_capsule_reports_latest_failure_only_and_recomposition_freezes_superseded_check(tmp_path):
    with ContextStore(tmp_path / "store.db") as store:
        heads, dialogue = setup(store, tmp_path, ("A",))
        (tmp_path / "A/value").write_text("bad")
        failed = step(store, heads["A"], call("check")).context_id
        state = ContinuationState(goals=(FileSelection(failed, "value"),))
        head = store.handoff(failed, tmp_path / "next", state=state, tools=("check", "write"))
        checks = capsule(packet(store, head))["handoff"]["predecessor_attestations"]
        assert len(checks) == 1 and checks[0]["status"] == "FAILED" and checks[0]["reason"] == "execution_failed"
    with ContextStore(tmp_path / "second.db") as store:
        root = tmp_path / "second"
        root.mkdir()
        heads, dialogue = setup(store, root, ("A",))
        _, changed = apply(dialogue, {"A": "recompose"}, workspaces={"A": root / "next"})
        body = capsule(packet(store, changed["changes"]["A"]["context_id"]))
        assert body["handoff"]["predecessor_attestations"][0]["reason"] == "constraint_superseded"
        assert "intent_update" in body


@pytest.mark.parametrize("transfer", [False, True])
def test_capsule_persistence_failure_rolls_back_view_files_and_cursor_changes(tmp_path, transfer):
    with ContextStore(tmp_path / "store.db") as store:
        if transfer:
            heads, _ = setup(store, tmp_path, ("A",))
            source = heads["A"]
        before = store.db.execute("SELECT COUNT(*) FROM context_nodes").fetchone()[0]
        store.db.execute("CREATE TRIGGER deny_capsule BEFORE UPDATE OF capsule ON context_views "
                         "BEGIN SELECT RAISE(ABORT, 'capsule denied'); END")
        with pytest.raises(sqlite3.IntegrityError, match="capsule denied"):
            if transfer:
                store.handoff(source, tmp_path / "next", tools=("check",),
                    state=ContinuationState(goals=(FileSelection(source, "value"),)))
            else:
                store.compose("no partial capsule", tmp_path / "next")
        assert not (tmp_path / "next").exists()
        assert store.db.execute("SELECT COUNT(*) FROM context_nodes").fetchone()[0] == before
        if transfer:
            assert store.branch_at(source).state == "RUNNING"
            assert store.execution(store.branch_at(source).branch_id)["phase"] == "READY"


def test_warm_invoice_example_writes_immediately_shares_contract_and_independently_accepts(tmp_path, monkeypatch):
    from examples import demo_warm_handoff_real as example
    from examples.handoff_problem import FILES
    modules = [
        "from decimal import Decimal\ndef parse(text):\n return [(s.strip(), int(q), Decimal(p)) "
        "for line in text.splitlines() if line.strip() for s,q,p in [line.split(',')]]\n",
        "from decimal import Decimal, ROUND_HALF_UP\ndef calculate(rows, discount):\n "
        "return [(s,(q*p*(1-discount)).quantize(Decimal('.01'), rounding=ROUND_HALF_UP)) for s,q,p in rows]\n",
        "from decimal import Decimal\ndef render(amounts):\n return '\\n'.join([f'{s}: {a:.2f} CNY' "
        "for s,a in amounts]+[f'TOTAL: {sum((a for s,a in amounts),Decimal(0)):.2f} CNY'])\n",
        "from parser import parse\nfrom pricing import calculate\nfrom render import render\n"
        "def invoice(text, discount): return render(calculate(parse(text), discount))\n",
    ]
    replies = iter(reply for name, content in zip(FILES, modules) for reply in
                   [call("write_module", {"path": name, "content": content}), call("check_stage")])
    monkeypatch.setattr(example, "model", lambda: FakeModel([next(replies)]))
    output = asyncio.run(example.demo(tmp_path))
    assert output == json.loads((tmp_path / "workflow.json").read_text())
    assert output["accepted"] and output["total_steps"] == 8 and output["write_calls"] == 4
    assert [stage["turns_to_first_write"] for stage in output["stages"]] == [1, 1, 1, 1]
    assert output["failed_reads"] == output["observations"]["source_reads"] == 0
    assert output["independent_final_acceptance"]["returncode"] == 0
    for stage in output["stages"]:
        assert stage["steps"] == stage["model_attempts"] == 2
        assert stage["prefix_diagnostics"][1]["previous_in_execution"]["reason"] == "append_only"
    # The first handoff adds read_handoff to the declarations. The three successor views share tools.
    assert output["stages"][1]["prefix_diagnostics"][0]["best_previous"] is None
    for stage in output["stages"][2:]:
        shared = stage["prefix_diagnostics"][0]["best_previous"]
        assert shared["shared_messages"] == 2 and shared["first_difference"]["index"] == 2
    with ContextStore(tmp_path / "contexts.db") as store:
        assert store.db.execute("SELECT COUNT(*) FROM context_attestations").fetchone()[0] == 4
        for index, row in enumerate(store.db.execute("SELECT root, required_verifiers FROM context_views ORDER BY rowid")):
            assert json.loads(row[1]) == ["check_stage"]
            body = capsule(packet(store, row[0]))
            assert [item["path"] for item in body["workspace_files"]] == sorted(FILES[:index])
