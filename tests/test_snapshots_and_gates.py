"""Stage 1: immutable artifacts, clean original selections and verified completion only."""
import asyncio
import hashlib
import json
import os
import signal
import sqlite3
import sys
from pathlib import Path

import pytest

from agent.context import ContextStore
from agent.context_tools import ContextReader
from agent.dialogue_store import Dialogue
from agent.handoff import ContinuationState
from agent.loop import Agent
from agent.model import FakeModel, ModelReply, ToolCall
from agent.packet import ContextPacket, digest, encode
from agent.snapshots import read_file
from agent.tools import Tool, ToolRegistry
from agent.trace import Trace
from agent.views import ContextSelection, FileSelection
from agent_runtime.batch import BatchRunner, CommandSpec
from agent_runtime.task_state import Cleanup


def call(name, arguments=None, key="call"):
    return ModelReply(tool_calls=[ToolCall(key, name, arguments or {})])


def registry():
    tools = ToolRegistry()
    tools.register(Tool("write", "Write current implementation", lambda a: [sys.executable, "-c",
        "from pathlib import Path; import sys; Path(sys.argv[1]).write_text(sys.argv[2])",
        a.get("path", "result.txt"), a.get("value", "ready")]))
    tools.register(Tool("check", "Check current implementation", lambda a: [sys.executable, "-c",
        "from pathlib import Path; assert Path('result.txt').read_text()=='ready'"], verifier=True))
    tools.register(Tool("second_check", "Check another invariant", lambda a: [sys.executable, "-c",
        "from pathlib import Path; assert Path('result.txt').exists()"], verifier=True))
    return tools


def view(store, tmp_path, *, required=("check",), max_steps=10, replies=()):
    head = store.compose("Produce ready output, then run the required checks.", tmp_path / "work",
        tools=("write", "check", "second_check"), required_verifiers=required)
    worker = Agent(FakeModel(list(replies)), registry(), BatchRunner(2), max_steps=max_steps)
    return head, worker


def step(worker, store, head):
    return asyncio.run(worker.step(store, head))


def attestations(store):
    return store.db.execute("SELECT id, tree_id, constraints, state, cleanup, returncode FROM context_attestations ORDER BY rowid").fetchall()


def test_historical_file_bytes_and_hash_survive_later_edit_deletion_and_workspace_removal(tmp_path):
    workspace = tmp_path / "source"
    workspace.mkdir()
    file = workspace / "x.txt"
    file.write_text("x=1")
    with ContextStore(tmp_path / "store.db") as store:
        first = store.create([{"role": "user", "content": "original"}], workspace)
        file.write_text("x=2")
        second = store.advance(first, [{"role": "user", "content": "next"}])
        file.unlink()
        workspace.rmdir()
        reader = ContextReader(store, second, [])
        old = reader.read("read_file", {"context_id": first, "path": "x.txt"})
        assert old["text"] == "x=1" and old["sha256"] == hashlib.sha256(b"x=1").hexdigest()
        assert reader.read("read_file", {"context_id": second, "path": "x.txt"})["text"] == "x=2"
    with ContextStore(tmp_path / "store.db") as store:
        assert read_file(store, first, "x.txt")[0] == b"x=1"


def test_current_branch_reads_live_files_while_context_selector_reads_its_snapshot(tmp_path):
    with ContextStore(tmp_path / "store.db") as store:
        head, _ = view(store, tmp_path)
        cursor = store.branch(store.view(head).execution_id)
        (cursor.workspace / "new.txt").write_text("current")
        reader = ContextReader(store, head, [cursor])
        assert reader.read("read_file", {"branch_id": "current", "path": "new.txt"})["text"] == "current"
        with pytest.raises(FileNotFoundError):
            reader.read("read_file", {"context_id": head, "path": "new.txt"})


def test_snapshots_deduplicate_bytes_keep_modes_and_exclude_runtime_caches(tmp_path):
    root = tmp_path / "source"
    root.mkdir()
    (root / "b.bin").write_bytes(b"\x00\xff")
    (root / "a.bin").write_bytes(b"\x00\xff")
    (root / "a.bin").chmod(0o644)
    for name in (".git", ".venv", "__pycache__", ".pytest_cache"):
        (root / name).mkdir()
        (root / name / "ignored").symlink_to(tmp_path / "outside")
    with ContextStore(tmp_path / "store.db") as store:
        first = store.create([], root)
        same = store.advance(first, [])
        tree = store.node_tree(first)
        assert store.node_tree(same) == tree
        entries = json.loads(store.db.execute("SELECT entries FROM artifact_trees WHERE tree_id=?", (tree,)).fetchone()[0])
        assert [entry["path"] for entry in entries] == ["a.bin", "b.bin"]
        assert tree == digest(encode(entries))
        assert store.db.execute("SELECT count(*) FROM artifact_blobs").fetchone()[0] == 1
        (root / "a.bin").chmod(0o755)
        changed = store.advance(same, [])
        assert store.node_tree(changed) != tree
        assert store.db.execute("SELECT count(*) FROM artifact_blobs").fetchone()[0] == 1
        assert read_file(store, first, "a.bin")[0] == b"\x00\xff"


@pytest.mark.parametrize("obstacle", ["symlink", "fifo"])
def test_snapshot_rejects_links_and_special_files_without_partial_nodes(tmp_path, obstacle):
    root = tmp_path / "source"
    root.mkdir()
    if obstacle == "symlink":
        (root / "unsafe").symlink_to(tmp_path / "outside")
    else:
        os.mkfifo(root / "unsafe")
    with ContextStore(tmp_path / "store.db") as store:
        with pytest.raises((PermissionError, ValueError)):
            store.create([], root)
        assert store.db.execute("SELECT count(*) FROM context_nodes").fetchone()[0] == 0
        assert store.db.execute("SELECT count(*) FROM artifact_blobs").fetchone()[0] == 0


def test_snapshot_failure_rolls_back_node_blob_and_tree_in_one_transaction(tmp_path):
    root = tmp_path / "source"
    root.mkdir()
    (root / "a").write_text("new data")
    with ContextStore(tmp_path / "store.db") as store:
        store.db.execute("CREATE TRIGGER fail_tree BEFORE INSERT ON artifact_trees BEGIN SELECT RAISE(ABORT, 'injected'); END")
        with pytest.raises(sqlite3.IntegrityError, match="injected"):
            store.create([], root)
        assert all(store.db.execute(f"SELECT count(*) FROM {name}").fetchone()[0] == 0
                   for name in ("artifact_trees", "artifact_blobs", "context_nodes", "context_node_trees"))


def test_old_database_keeps_live_fallback_and_new_nodes_gain_snapshots(tmp_path):
    root = tmp_path / "source"
    root.mkdir()
    (root / "x").write_text("old")
    path = tmp_path / "old.db"
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE context_nodes(id TEXT PRIMARY KEY, parent TEXT, messages TEXT, sources TEXT, workspace TEXT)")
        db.execute("INSERT INTO context_nodes VALUES ('old', NULL, '[]', '[]', ?)", (str(root),))
    with ContextStore(path) as store:
        assert store.node_tree("old") is None
        (root / "x").write_text("live")
        assert ContextReader(store, "old", []).read("read_file", {"context_id": "old", "path": "x"})["text"] == "live"
        new = store.advance("old", [])
        (root / "x").unlink()
        assert read_file(store, new, "x")[0] == b"live"


def test_store_database_itself_is_not_recursively_captured_as_an_artifact(tmp_path):
    with ContextStore(tmp_path / "store.db") as store:
        (tmp_path / "real.txt").write_text("artifact")
        context = store.create([], tmp_path)
        tree = store.node_tree(context)
        entries = json.loads(store.db.execute("SELECT entries FROM artifact_trees WHERE tree_id=?", (tree,)).fetchone()[0])
        assert [item["path"] for item in entries] == ["real.txt"]


def test_single_message_tool_selection_unpacks_json_without_mutating_original(tmp_path):
    root = tmp_path / "source"
    root.mkdir()
    payload = {"state": "FAILED", "value": {"answer": "中文"}}
    messages = [{"role": "user", "content": "unselected history"},
                {"role": "tool", "tool_call_id": "old", "content": json.dumps(payload, ensure_ascii=False)}]
    with ContextStore(tmp_path / "store.db") as store:
        source = store.create(messages, root)
        reader = ContextReader(store, source, [])
        legacy = reader.read("read_context", {"context_id": source})
        assert legacy["text"] == json.dumps(messages, ensure_ascii=False)
        clean = reader.read("read_context", {"context_id": source, "message_index": 1})
        assert json.loads(clean["text"]) == {"role": "tool", "tool_call_id": "old", "content": payload}
        assert "\\\"" not in clean["text"] and "unselected history" not in clean["text"]
        assert store.node(source)["messages"] == messages
        head = store.compose("inspect one message", tmp_path / "view", sources={"evidence": source}, entries=["evidence"],
                             inputs=[ContextSelection(source, message_index=1)])
        result = step(Agent(FakeModel([ModelReply(text="done")]), ToolRegistry(), BatchRunner(1)), store, head)
        assert result.done


@pytest.mark.parametrize("index", [-1, True, 2, "0"])
def test_single_message_invalid_or_out_of_range_index_rejected(tmp_path, index):
    (tmp_path / "source").mkdir()
    with ContextStore(tmp_path / "store.db") as store:
        source = store.create([{"role": "user", "content": "only"}], tmp_path / "source")
        with pytest.raises(ValueError):
            ContextReader(store, source, []).read("read_context", {"context_id": source, "message_index": index})


def test_file_and_message_selections_share_prefix_and_keep_file_version_provenance(tmp_path):
    source_path = tmp_path / "source"
    source_path.mkdir()
    (source_path / "api.py").write_text("def answer():\n    return 42\n")
    with ContextStore(tmp_path / "store.db") as store:
        source = store.create([{"role": "user", "content": "keep public API"}], source_path)
        (source_path / "api.py").unlink()
        inputs = [FileSelection(source, "api.py"), ContextSelection(source, message_index=0)]
        packets = []
        for index in range(4):
            head = store.compose(f"part {index}", tmp_path / f"work{index}", sources={"api": source}, entries=["api"], inputs=inputs)
            context = store.execution_context(store.view(head).execution_id)
            packets.append(ContextPacket.from_context(context, (), step=1))
        assert all(packet.compile()[:3] == packets[0].compile()[:3] for packet in packets)
        file = json.loads(packets[0].compile()[1]["content"])["selected_evidence"]
        assert file["text"] == "def answer():\n    return 42\n"
        assert file["kind"] == "selected_file" and file["path"] == "api.py"
        assert file["tree_id"] == store.node_tree(source) and file["offset"] == 0 and file["limit"] == 4000
        origin = packets[0].manifest()["parts"][1]["origin"]
        assert origin["kind"] == "selected_file" and origin["tree_id"] == store.node_tree(source)
        assert origin["blob_sha256"] == hashlib.sha256(file["text"].encode()).hexdigest()
        assert file["blob_sha256"] == origin["blob_sha256"]
        assert store.view(packets[0].manifest()["state"]["execution_id"]).inputs == tuple(inputs)


def test_file_selection_cannot_read_unattached_sources_missing_files_or_legacy_without_tree(tmp_path):
    (tmp_path / "source").mkdir()
    (tmp_path / "source/x").write_text("secret")
    with ContextStore(tmp_path / "store.db") as store:
        source = store.create([], tmp_path / "source")
        with pytest.raises(PermissionError):
            store.compose("no scope", tmp_path / "bad", sources={"x": source}, inputs=[FileSelection(source, "x")])
        with pytest.raises(FileNotFoundError):
            store.compose("missing", tmp_path / "bad", sources={"x": source}, entries=["x"], inputs=[FileSelection(source, "missing")])
        with store.db:
            store.db.execute("DELETE FROM context_node_trees WHERE context=?", (source,))
        with pytest.raises(ValueError, match="no immutable"):
            store.compose("legacy", tmp_path / "bad", sources={"x": source}, entries=["x"], inputs=[FileSelection(source, "x")])
        assert not (tmp_path / "bad").exists()


def test_modified_file_blocks_completion_and_rechecking_is_required_after_reopen(tmp_path):
    path = tmp_path / "store.db"
    with ContextStore(path) as store:
        head, worker = view(store, tmp_path, replies=[call("write"), call("check"),
            call("write", {"path": "notes.txt", "value": "new file"}), ModelReply(text="finished")])
        for _ in range(2):
            head = step(worker, store, head).context_id
        receipt, old_tree, goals, *_ = attestations(store)[0]
        assert json.loads(goals) and store.attestation_status(receipt, old_tree) == {"status": "VALID", "reason": None}
        changed = step(worker, store, head)
        assert store.attestation_status(receipt, store.node_tree(changed.context_id)) == {
            "status": "STALE", "reason": "workspace_modified"}
        denied = step(worker, store, changed.context_id)
        assert denied.state == "RUNNING" and not denied.done
        feedback = json.loads(store.node(denied.context_id)["messages"][-1]["content"])
        assert feedback["type"] == "verification_gate_rejected"
        assert feedback["missing_or_stale"] == [{"tool": "check", "status": "STALE", "reason": "workspace_modified"}]
        assert store.execution(store.view(denied.context_id).execution_id)["phase"] == "READY"
    with ContextStore(path) as store:
        worker = Agent(FakeModel([call("check"), ModelReply(text="now checked")]), registry(), BatchRunner(1), max_steps=99)
        checked = step(worker, store, denied.context_id)
        done = step(worker, store, checked.context_id)
        assert done.done and done.steps == 6
        assert len(attestations(store)) == 2
        sha = store.db.execute("SELECT command_sha256 FROM context_attestations ORDER BY rowid").fetchall()
        assert sha[0] == sha[1] and len(sha[0][0]) == 64


@pytest.mark.parametrize("max_steps", [1, 3])
def test_missing_verification_consumes_budget_and_never_reports_complete(tmp_path, max_steps):
    with ContextStore(tmp_path / "store.db") as store:
        head, worker = view(store, tmp_path, max_steps=max_steps,
                            replies=[ModelReply(text="I am done")] * max_steps)
        for _ in range(max_steps):
            result = step(worker, store, head)
            assert not result.done
            head = result.context_id
        assert result.state == "INCOMPLETE"
        feedback = json.loads(store.node(head)["messages"][-1]["content"])
        assert feedback["missing_or_stale"][0]["reason"] == "missing"
        assert len(worker.model.calls) == max_steps and not worker.runner.records


def test_each_required_verifier_must_have_its_own_valid_receipt(tmp_path):
    with ContextStore(tmp_path / "store.db") as store:
        head, worker = view(store, tmp_path, required=("check", "second_check"), replies=[
            call("write"), call("check"), ModelReply(text="stop early"), call("second_check"), ModelReply(text="done")])
        for _ in range(3):
            result = step(worker, store, head)
            head = result.context_id
        feedback = json.loads(store.node(head)["messages"][-1]["content"])
        assert feedback["missing_or_stale"] == [{"tool": "second_check", "status": "MISSING", "reason": "missing"}]
        head = step(worker, store, head).context_id
        assert step(worker, store, head).done


def test_ungated_views_keep_legacy_model_stopping_behavior(tmp_path):
    with ContextStore(tmp_path / "store.db") as store:
        head, worker = view(store, tmp_path, required=(), replies=[ModelReply(text="done")])
        assert step(worker, store, head).done
        assert not attestations(store)


def test_successful_exit_with_incomplete_cleanup_is_never_valid(tmp_path):
    class IncompleteCleanup(BatchRunner):
        async def run(self, specs):
            report = await super().run(specs)
            for item in report.records:
                item.cleanup = Cleanup.INCOMPLETE
            return report
    with ContextStore(tmp_path / "store.db") as store:
        head, worker = view(store, tmp_path, replies=[call("write"), call("check"), ModelReply(text="done")])
        head = step(worker, store, head).context_id
        worker.runner = IncompleteCleanup(1)
        checked = step(worker, store, head)
        receipt, tree, _, state, cleanup, returncode = attestations(store)[0]
        assert (state, cleanup, returncode) == ("SUCCEEDED", "INCOMPLETE", 0)
        assert store.attestation_status(receipt, tree) == {"status": "FAILED", "reason": "cleanup_incomplete"}
        denied = step(worker, store, checked.context_id)
        assert not denied.done and denied.state == "RUNNING"


def test_failed_check_is_recorded_and_does_not_open_gate(tmp_path):
    with ContextStore(tmp_path / "store.db") as store:
        head, worker = view(store, tmp_path, replies=[call("write", {"value": "wrong"}), call("check"), ModelReply(text="done")])
        head = step(worker, store, head).context_id
        checked = step(worker, store, head)
        receipt, tree, *_ = attestations(store)[0]
        assert store.attestation_status(receipt, tree) == {"status": "FAILED", "reason": "execution_failed"}
        denied = step(worker, store, checked.context_id)
        assert not denied.done


def test_parallel_modification_and_verification_is_rejected_then_model_can_check_separately(tmp_path):
    with ContextStore(tmp_path / "store.db") as store:
        mixed = ModelReply(tool_calls=[ToolCall("w", "write", {}), ToolCall("v", "check", {})])
        head, worker = view(store, tmp_path, replies=[mixed, call("check"), ModelReply(text="done")])
        first = step(worker, store, head)
        observations = [json.loads(message["content"]) for message in store.node(first.context_id)["messages"]]
        assert "must run alone" in observations[1]["error"]
        receipt, tree, *_ = attestations(store)[0]
        assert store.attestation_status(receipt, tree)["status"] == "FAILED"
        checked = step(worker, store, first.context_id)
        assert step(worker, store, checked.context_id).done


def test_required_tools_must_be_selected_and_registered_as_verifiers_before_any_execution(tmp_path):
    with ContextStore(tmp_path / "store.db") as store:
        with pytest.raises(ValueError, match="selected tools"):
            store.compose("bad", tmp_path / "bad", tools=("write",), required_verifiers=("check",))
        head = store.compose("bad flag", tmp_path / "work", tools=("write",), required_verifiers=("write",))
        worker = Agent(FakeModel([ModelReply(text="done")]), registry(), BatchRunner(1))
        with pytest.raises(ValueError, match="verifier=True"):
            step(worker, store, head)
        assert not worker.model.calls and not worker.runner.records
        assert store.branch_at(head).state == "PENDING"


def propose(dialogue, action, tools=()):
    task = dialogue.snapshot()["tasks"][0]
    data = {"reply": "安排已提出", "actions": [{"task": task["name"], "expected_head": task["head_context_id"],
        "action": action, "reason": "apply the user's revision", "assignment": "Produce ready output with the revised requirements"
        if action == "recompose" else None, "context_ids": [], "tools": list(tools)}]}
    return asyncio.run(dialogue.propose(FakeModel([call("submit_plan", data)]), BatchRunner(1)))


def test_applied_dialogue_revision_supersedes_previous_requirements_and_invalidates_receipts(tmp_path):
    with ContextStore(tmp_path / "store.db") as store:
        head, worker = view(store, tmp_path, replies=[call("write"), call("check"), call("check"), call("check"), ModelReply(text="done")])
        head = step(worker, store, step(worker, store, head).context_id).context_id
        (tmp_path / "contact").mkdir()
        dialogue = Dialogue.create(store, "user", tmp_path / "contact", tasks={"work": head})
        first_intent = dialogue.receive("Keep the existing output and check it against my first revision.")
        first = dialogue.apply(propose(dialogue, "continue")["id"])
        head = step(worker, store, first["changes"]["work"]["context_id"]).context_id
        receipt, tree, goals, *_ = attestations(store)[-1]
        assert first_intent in json.loads(goals)
        assert store.attestation_status(receipt, tree)["status"] == "VALID"
        second_intent = dialogue.receive("New revision: retain the implementation but verify again.")
        assert store.attestation_status(receipt, tree)["status"] == "VALID"
        second = dialogue.apply(propose(dialogue, "continue")["id"])
        assert store.db.execute("SELECT 1 FROM context_edges WHERE source=? AND target=? AND kind='SUPERSEDES'",
                                (second_intent, first_intent)).fetchone()
        assert store.attestation_status(receipt, tree) == {"status": "STALE", "reason": "constraint_superseded"}
        head = step(worker, store, second["changes"]["work"]["context_id"]).context_id
        done = step(worker, store, head)
        assert done.done
        last = attestations(store)[-1]
        assert first_intent not in json.loads(last[2]) and second_intent in json.loads(last[2])
        assert store.attestation_status(last[0], last[1])["status"] == "VALID"


@pytest.mark.parametrize("transfer", ["handoff", "recompose"])
def test_transfer_keeps_gate_and_captures_copied_artifacts_in_root_and_head(tmp_path, transfer):
    with ContextStore(tmp_path / "store.db") as store:
        head, worker = view(store, tmp_path, replies=[call("write"), call("check")])
        head = step(worker, store, step(worker, store, head).context_id).context_id
        if transfer == "handoff":
            # The original view root has no message; the task node is the original goal evidence.
            task_node = next(node["id"] for node in store.walk([head]) if store.node(node["id"])["messages"]
                             and store.node(node["id"])["messages"][0]["role"] == "user")
            state = ContinuationState(goals=(ContextSelection(task_node),))
            target = store.handoff(head, tmp_path / "next", state=state, tools=("check",))
        else:
            (tmp_path / "contact").mkdir()
            dialogue = Dialogue.create(store, "user", tmp_path / "contact", tasks={"work": head})
            dialogue.receive("Use a new context and preserve the checked output.")
            result = dialogue.apply(propose(dialogue, "recompose", ("check",))["id"], workspaces={"work": tmp_path / "next"})
            target = result["changes"]["work"]["context_id"]
        assert store.view(target).required_verifiers == ("check",)
        root = store.view(target).context_id
        assert read_file(store, root, "result.txt")[0] == read_file(store, target, "result.txt")[0] == b"ready"
        next_worker = Agent(FakeModel([ModelReply(text="try old checks"), call("check"), ModelReply(text="done")]), registry(), BatchRunner(1))
        denied = step(next_worker, store, target)
        assert not denied.done
        checked = step(next_worker, store, denied.context_id)
        assert step(next_worker, store, checked.context_id).done


def test_handoff_accepts_mixed_file_and_single_message_inputs_from_original_sources(tmp_path):
    (tmp_path / "source").mkdir()
    (tmp_path / "source/api.py").write_text("value = 1\n")
    with ContextStore(tmp_path / "store.db") as store:
        source = store.create([{"role": "user", "content": "preserve value"}], tmp_path / "source")
        inputs = (FileSelection(source, "api.py"), ContextSelection(source, message_index=0))
        head = store.compose("implement", tmp_path / "work", sources={"api": source}, entries=["api"], inputs=inputs, tools=("write",))
        worker = Agent(FakeModel([call("write")]), registry(), BatchRunner(1))
        first = step(worker, store, head)
        target = store.handoff(first.context_id, tmp_path / "next",
            state=ContinuationState(goals=(ContextSelection(source, message_index=0),)),
            sources={"api": source}, entries=["api"], inputs=inputs)
        assert store.view(target).inputs == inputs
        context = store.execution_context(store.view(target).execution_id)
        packet = ContextPacket.from_context(context, (), step=2)
        assert json.loads(packet.compile()[1]["content"])["selected_evidence"]["text"] == "value = 1\n"
        assert packet.manifest()["parts"][1]["origin"]["kind"] == "selected_file"


def test_receipt_insert_failure_keeps_step_unknown_and_cannot_publish_partial_verification(tmp_path):
    with ContextStore(tmp_path / "store.db") as store:
        head, worker = view(store, tmp_path, replies=[call("write"), call("check")])
        first = step(worker, store, head)
        store.db.execute("CREATE TRIGGER deny_receipt BEFORE INSERT ON context_attestations BEGIN SELECT RAISE(ABORT, 'denied'); END")
        with pytest.raises(sqlite3.IntegrityError, match="denied"):
            step(worker, store, first.context_id)
        assert not attestations(store)
        cursor = store.view(head).execution_id
        assert store.branch(cursor).state == "UNKNOWN"
        assert store.execution(cursor)["phase"] == "UNKNOWN"


def test_concurrent_workspace_change_during_snapshot_is_rejected_and_rolled_back(tmp_path, monkeypatch):
    from agent import snapshots
    (tmp_path / "source").mkdir()
    target = tmp_path / "source/x"
    target.write_text("first")
    original, calls = snapshots._scan, []
    def changing(root, excluded):
        calls.append(None)
        if len(calls) == 2:
            target.write_text("changed")
        return original(root, excluded)
    monkeypatch.setattr(snapshots, "_scan", changing)
    with ContextStore(tmp_path / "store.db") as store:
        with pytest.raises(ValueError, match="changed during"):
            store.create([], tmp_path / "source")
        assert not store.db.execute("SELECT * FROM artifact_blobs").fetchall()
        assert not store.db.execute("SELECT * FROM context_nodes").fetchall()


def test_sigkill_during_receipt_commit_cannot_publish_tree_receipt_or_ready_cursor(tmp_path):
    code = """import asyncio, os, signal, sys
from pathlib import Path
from agent.context import ContextStore
from agent.loop import Agent
from agent.model import FakeModel, ModelReply, ToolCall
from agent.tools import Tool, ToolRegistry
from agent_runtime.batch import BatchRunner
root = Path(sys.argv[1])
store = ContextStore(root / 'store.db')
head = store.compose('check', root / 'work', tools=('check',), required_verifiers=('check',))
tools = ToolRegistry()
tools.register(Tool('check', 'check', lambda _: [sys.executable, '-c',
    "from pathlib import Path; Path('verified.txt').write_text('verified-before-crash')"], verifier=True))
def kill_now():
    os.kill(os.getpid(), signal.SIGKILL)
store.db.create_function('kill_now', 0, kill_now)
store.db.execute('CREATE TRIGGER crash AFTER INSERT ON context_attestations BEGIN SELECT kill_now(); END')
worker = Agent(FakeModel([ModelReply(tool_calls=[ToolCall('c', 'check', {})])]), tools, BatchRunner(1))
asyncio.run(worker.step(store, head))
"""
    report = asyncio.run(BatchRunner(1).run([CommandSpec("crash", [sys.executable, "-c", code, str(tmp_path)], 5)]))
    assert report.records[0].result.returncode == -signal.SIGKILL
    assert report.records[0].cleanup == Cleanup.DONE
    assert (tmp_path / "work/verified.txt").read_text() == "verified-before-crash"
    with ContextStore(tmp_path / "store.db") as store:
        from agent.context import ContextNotReady
        cursor = store.db.execute("SELECT id FROM context_branches").fetchone()[0]
        assert store.branch(cursor).state == "RUNNING"
        assert store.execution(cursor)["phase"] == "ACTIVE"
        assert not attestations(store)
        assert store.db.execute("SELECT COUNT(*) FROM artifact_trees").fetchone()[0] == 1
        assert not store.db.execute("SELECT * FROM artifact_blobs").fetchall()
        worker = Agent(FakeModel([ModelReply(text="done")]), registry(), BatchRunner(1))
        with pytest.raises(ContextNotReady, match="active or interrupted"):
            step(worker, store, store.branch(cursor).head_id)
        assert not worker.model.calls


def test_dialogue_recomposition_cannot_silently_drop_gate_and_can_repair_the_proposal(tmp_path):
    with ContextStore(tmp_path / "store.db") as store:
        head, worker = view(store, tmp_path, replies=[call("write")])
        head = step(worker, store, head).context_id
        (tmp_path / "contact").mkdir()
        dialogue = Dialogue.create(store, "user", tmp_path / "contact", tasks={"work": head})
        dialogue.receive("Switch context and preserve the verification requirement.")
        data = {"reply": "切换上下文", "actions": [{"task": "work", "expected_head": head,
            "action": "recompose", "reason": "new context", "assignment": "Keep ready output",
            "context_ids": [], "tools": ["write"]}]}
        fixed = json.loads(json.dumps(data))
        fixed["actions"][0]["tools"] = ["check"]
        model = FakeModel([call("submit_plan", data), call("submit_plan", fixed)])
        plan = asyncio.run(dialogue.propose(model, BatchRunner(1)))
        assert "verification gate" in model.calls[1][-1]["content"]
        assert store.branch_at(head).state == "RUNNING"
        result = dialogue.apply(plan["id"], workspaces={"work": tmp_path / "next"})
        assert store.view(result["changes"]["work"]["context_id"]).required_verifiers == ("check",)


def test_conversation_without_task_changes_does_not_invalidate_completed_checks(tmp_path):
    with ContextStore(tmp_path / "store.db") as store:
        head, worker = view(store, tmp_path, replies=[call("write"), call("check")])
        head = step(worker, store, step(worker, store, head).context_id).context_id
        receipt, tree, *_ = attestations(store)[-1]
        (tmp_path / "contact").mkdir()
        dialogue = Dialogue.create(store, "user", tmp_path / "contact", tasks={"work": head})
        dialogue.receive("Just tell me the current progress.")
        model = FakeModel([call("submit_plan", {"reply": "检查已通过", "actions": []})])
        plan = asyncio.run(dialogue.propose(model, BatchRunner(1)))
        assert not dialogue.apply(plan["id"])["changes"]
        assert not store.db.execute("SELECT * FROM context_edges").fetchall()
        assert store.attestation_status(receipt, tree)["status"] == "VALID"
