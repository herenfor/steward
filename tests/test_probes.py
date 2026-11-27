"""Stage 3 call-stack continuity, execution authority, recovery and measured cache regimes."""
import asyncio
import json
import sqlite3
import sys

import pytest

from agent.cache import compare, regime_cache
from agent.context import ContextNotReady, ContextStore
from agent.handoff import ContinuationState
from agent.loop import Agent
from agent.metrics import summarize
from agent.model import FakeModel, ModelReply, ModelTransportError, ToolCall
from agent.packet import ContextPacket
from agent.probes import probe
from agent.tools import Tool, ToolRegistry
from agent.trace import Trace
from agent.views import ContextSelection
from agent_runtime.batch import BatchRunner


def call(name, arguments=None, key="call"):
    return ModelReply(tool_calls=[ToolCall(key, name, arguments or {})])


def tools():
    registry = ToolRegistry()
    registry.register(Tool("write", "Write forbidden marker", lambda _: [sys.executable, "-c",
        "from pathlib import Path; Path('bad').write_text('bad')"]))
    registry.register(Tool("check", "Fixed verifier", lambda _: [sys.executable, "-c", "print('ok')"], verifier=True))
    return registry


def setup(store, root, *, budget=20):
    workspace = root / "source"
    workspace.mkdir()
    (workspace / "terms.txt").write_text("original terms")
    source = store.create([{"role": "user", "content": "EXPLORATION_NOISE_" * 180}], workspace)
    head = store.compose("Investigate then implement", root / "work", sources={"terms": source},
        entries=("terms",), tools=("write", "check"), probe_enabled=True)
    return head, source, Trace()


def step(store, head, reply, trace=None, *, budget=20, runner=None):
    return asyncio.run(Agent(FakeModel([reply]), tools(), runner or BatchRunner(1), trace=trace,
                             max_steps=budget).step(store, head))


def push(store, root, trace, *, maximum=6, budget=20, selected=None):
    result = step(store, root, call("spawn_probe", {"goal": "Find original rule", "max_steps": maximum,
        "tools": [] if selected is None else selected}), trace, budget=budget)
    cursor = store.branch_at(result.context_id).branch_id
    child = store.branch_at(store.active_head(cursor)).branch_id
    return cursor, child


def test_push_pop_keep_exact_prefix_tools_and_remove_noise_but_preserve_graph_on_reopen(tmp_path):
    path = tmp_path / "contexts.db"
    with ContextStore(path) as store:
        root, source, trace = setup(store, tmp_path)
        parent, child = push(store, root, trace)
        anchor = store.branch(parent).head_id
        anchor_messages = [message for message, _ in store.execution_context(parent).request_parts()]
        with pytest.raises(ContextNotReady):
            step(store, anchor, ModelReply(text="must not run"))
        step(store, store.active_head(root), call("read_context", {"context_id": source}), trace)
    with ContextStore(path) as store:
        returned = step(store, store.active_head(root), call("return_probe", {"conclusion": "Use original terms.",
            "evidence": [{"context_id": source, "message_index": 0}, {"context_id": source, "path": "terms.txt"}]}), trace)
        assert returned.done and returned.steps == 2
        result_node = store.node(store.active_head(root))
        assert len(result_node["messages"]) == 1 and result_node["parent"] == anchor
        value = json.loads(result_node["messages"][0]["content"])
        assert value["steps"] == 2 and value["probe_head_id"] == returned.context_id
        assert value["evidence"][1]["blob_sha256"]
        assert result_node["sources"] == [returned.context_id]
        assert "EXPLORATION_NOISE_" in json.dumps(store.history(returned.context_id))
        model = FakeModel([ModelReply(text="done")])
        result = asyncio.run(Agent(model, tools(), BatchRunner(1), trace=trace).step(store, store.active_head(root)))
        assert result.steps == 4 and result.done
        assert "EXPLORATION_NOISE_" not in json.dumps(model.calls[0])
        assert model.calls[0][:-1] == anchor_messages
        requests = [event.payload for event in trace.of_kind("model_request")]
        assert len({request["cache_tools_sha256"] for request in requests}) == 1
        assert compare(requests[1], requests[0])["reason"] == "append_only"
        assert compare(requests[-1], requests[0])["reason"] == "append_only"
        assert compare(requests[-1], requests[1])["shared_messages"] == len(requests[0]["packet"]["parts"]) + 1
        assert [request["packet"]["state"]["regime"] for request in requests] == ["cold_init", "probe_enter", "steady_step", "probe_return"]
        assert store.execution(parent)["next_step"] == 5


@pytest.mark.parametrize("bad", [
    call("write"), call("check"), call("spawn_probe", {"goal": "nested"}),
    call("return_probe", {"conclusion": "unsupported", "evidence": []}),
    call("return_probe", {"conclusion": "unsupported", "evidence": [{"context_id": "missing", "message_index": 0}]}),
    call("return_probe", {"conclusion": "x" * 1001, "evidence": []}),
])
def test_probe_rejects_unauthorized_or_invalid_calls_then_allows_correction(tmp_path, bad):
    with ContextStore(tmp_path / "contexts.db") as store:
        root, source, trace = setup(store, tmp_path)
        parent, child = push(store, root, trace)
        result = step(store, store.active_head(root), bad, trace)
        assert result.state == "RUNNING" and result.report.records[0].state.value == "FAILED"
        assert not (tmp_path / "work" / "bad").exists()
        assert store.execution(parent)["phase"] == "PROBING"
        step(store, result.context_id, call("return_probe", {"conclusion": "verified source", "evidence": [
            {"context_id": source, "message_index": 0}]}), trace)
        assert store.execution(parent)["phase"] == "READY"
        assert store.execution(parent)["next_step"] == 4


@pytest.mark.parametrize("evidence_kind", ["missing_file", "bad_index", "unattached", "bad_path", "bad_format"])
def test_return_requires_attached_existing_immutable_evidence(tmp_path, evidence_kind):
    with ContextStore(tmp_path / "contexts.db") as store:
        root, source, trace = setup(store, tmp_path)
        (tmp_path / "unattached").mkdir()
        other = store.create([{"role": "user", "content": "not attached"}], tmp_path / "unattached")
        push(store, root, trace)
        evidence = {"missing_file": {"context_id": source, "path": "missing"},
            "bad_index": {"context_id": source, "message_index": 2},
            "unattached": {"context_id": other, "message_index": 0},
            "bad_path": {"context_id": source, "path": "../terms.txt"},
            "bad_format": {"context_id": source, "path": "terms.txt", "message_index": 0}}[evidence_kind]
        result = step(store, store.active_head(root), call("return_probe", {"conclusion": "claim", "evidence": [evidence]}), trace)
        assert result.report.records[0].state.value == "FAILED"
        assert probe(store, store.branch_at(result.context_id).branch_id)["result_context"] is None


@pytest.mark.parametrize("budget,maximum,expected", [(8, 2, "RUNNING"), (3, 2, "INCOMPLETE")])
def test_probe_budget_exhaustion_pops_atomically_and_counts_against_parent(tmp_path, budget, maximum, expected):
    with ContextStore(tmp_path / "contexts.db") as store:
        root, source, trace = setup(store, tmp_path)
        parent, child = push(store, root, trace, maximum=maximum, budget=budget)
        for _ in range(maximum):
            result = step(store, store.active_head(root), ModelReply(text="analysis without return"), trace)
        assert result.state == "INCOMPLETE"
        assert store.branch(parent).state == expected
        assert store.execution(parent)["next_step"] == 4
        value = json.loads(store.node(store.branch(parent).head_id)["messages"][0]["content"])
        assert value["state"] == "INCOMPLETE" and value["steps"] == 2
        assert value["error"] == "probe step budget exhausted without return_probe"
        if expected == "RUNNING":
            assert step(store, store.active_head(root), ModelReply(text="finish"), trace).steps == 4


@pytest.mark.parametrize("arguments,budget", [({"goal": "", "max_steps": 1}, 10),
    ({"goal": "x", "tools": ["write"]}, 10), ({"goal": "x", "tools": ["unknown"]}, 10),
    ({"goal": "x", "max_steps": 0}, 10), ({"goal": "x", "max_steps": True}, 10),
    ({"goal": "x", "max_steps": 10}, 10), ({"goal": "x", "max_steps": 1}, 2)])
def test_bad_spawn_is_repairable_without_creating_a_frame(tmp_path, arguments, budget):
    with ContextStore(tmp_path / "contexts.db") as store:
        root, _, trace = setup(store, tmp_path)
        result = step(store, root, call("spawn_probe", arguments), trace, budget=budget)
        assert result.report.records[0].state.value == "FAILED"
        assert store.db.execute("SELECT COUNT(*) FROM context_probes").fetchone()[0] == 0
        assert store.execution(store.branch_at(result.context_id).branch_id)["phase"] == "READY"


def test_controls_reject_entire_mixed_batches_and_parent_cannot_return(tmp_path):
    with ContextStore(tmp_path / "contexts.db") as store:
        root, source, trace = setup(store, tmp_path)
        mixed = ModelReply(tool_calls=[ToolCall("spawn", "spawn_probe", {"goal": "x"}), ToolCall("write", "write", {})])
        result = step(store, root, mixed, trace)
        assert all(record.state.value == "FAILED" for record in result.report.records)
        assert not (tmp_path / "work" / "bad").exists()
        result = step(store, result.context_id, call("return_probe", {"conclusion": "x", "evidence": [
            {"context_id": source, "message_index": 0}]}), trace)
        assert result.report.records[0].state.value == "FAILED"
        parent, child = push(store, result.context_id, trace, selected=["check"])
        result = step(store, store.active_head(root), call("check"), trace)
        assert result.report.records[0].state.value == "SUCCEEDED"
        assert store.db.execute("SELECT branch FROM context_attestations").fetchone()[0] == child


def test_transport_release_and_active_interruption_keep_original_no_replay_semantics(tmp_path):
    class Interrupted(BatchRunner):
        async def run(self, specs):
            raise RuntimeError("interrupted during execution")

    async def unavailable(messages):
        raise ModelTransportError("offline transport failure")

    path = tmp_path / "contexts.db"
    with ContextStore(path) as store:
        root, _, trace = setup(store, tmp_path)
        parent, child = push(store, root, trace)
        model = FakeModel([])
        model.complete = unavailable
        agent = Agent(model, tools(), BatchRunner(1))
        with pytest.raises(ModelTransportError):
            asyncio.run(agent.step(store, store.active_head(root)))
        assert store.execution(child)["phase"] == "READY"
        with pytest.raises(RuntimeError, match="interrupted"):
            step(store, store.active_head(root), call("list_sources"), trace, runner=Interrupted(1))
        assert store.branch(child).state == "UNKNOWN"
        assert store.execution(parent)["phase"] == "PROBING"
    with ContextStore(path) as store:
        model = FakeModel([ModelReply(text="must not replay")])
        with pytest.raises(ContextNotReady):
            asyncio.run(Agent(model, tools(), BatchRunner(1)).step(store, store.active_head(root)))
        assert not model.calls


def test_legacy_workspace_constraint_migration_and_opt_in_handoff(tmp_path):
    path = tmp_path / "contexts.db"
    with ContextStore(path) as store:
        root, source, trace = setup(store, tmp_path)
        ready = step(store, root, call("list_sources"), trace).context_id
    db = sqlite3.connect(path)
    db.execute("CREATE UNIQUE INDEX legacy_workspace ON context_branches(workspace)")
    db.commit()
    db.close()
    with ContextStore(path) as store:
        assert not list(store.db.execute("PRAGMA foreign_key_check"))
        head = store.handoff(ready, tmp_path / "target", state=ContinuationState(goals=(ContextSelection(source),)),
            tools=("write", "check"), probe_enabled=True)
        assert store.view(head).probe_enabled
        parent, child = push(store, head, trace)
        assert store.branch(parent).workspace == store.branch(child).workspace
        requests = trace.of_kind("model_request")
        assert requests[-1].payload["packet"]["state"]["regime"] == "recompose_boot"


def test_regime_cache_pairs_only_valid_usage_and_keeps_legacy_unknown():
    requests, responses = [], []
    regimes = ["cold_init", "probe_enter", "steady_step", "probe_return", "recompose_boot", None, "steady_step"]
    for index, regime in enumerate(regimes):
        state = {"execution_id": "x", **({"regime": regime} if regime else {})}
        packet = ContextPacket.from_messages([{"role": "user", "content": str(i)} for i in range(index + 1)], state=state)
        requests.append({"request_id": str(index), "packet": packet.manifest(), "cache_configuration_sha256": "same"})
        responses.append({"request_id": str(index), "usage": {"input_tokens": 100, "cached_input_tokens": 90}})
    responses[2]["usage"] = {"input_tokens": 50}  # absent cache isn't a zero
    responses[-1]["usage"] = {"input_tokens": 10, "cached_input_tokens": 20}
    metrics = regime_cache(requests, responses)
    assert metrics["probe_enter"]["append_only_fraction"] == 1
    assert metrics["probe_return"]["provider_cache"]["hit_fraction"] == .9
    assert metrics["steady_step"]["requests"] == 2
    assert metrics["steady_step"]["provider_cache"]["hit_fraction"] is None
    assert metrics["steady_step"]["provider_cache"]["invalid_pairs"] == 1
    assert metrics["steady_step"]["provider_cache"]["unavailable_requests"] == 1
    assert metrics["legacy_unknown"]["requests"] == 1


SETTLEMENT = """def settle(order):
    if order['status'] != 'settled': return 0
    rate={'gold':90,'silver':95}.get(order['tier'],100)
    net=order['amount_cents']*rate//100
    credit=min(50,net) if order['promo']=='WELCOME' else 0
    return net-credit+{'CN':10,'US':20,'EU':30}[order['region']]
"""
SUMMARY = """from settlement import settle
def summarize(orders):
    return dict(count=sum(row['status']=='settled' for row in orders),
                total_cents=sum(map(settle,orders)),currency='CNY')
"""


def test_fixed_two_arm_demo_passes_offline_and_probe_second_stage_omits_source_noise(tmp_path):
    from examples.demo_probe_real import demo

    models, outputs = {}, {}
    for arm in ("flat", "probe"):
        def factory(catalog, arm=arm):
            reads = [call("read_context", {"context_id": context_id}) for context_id in catalog.values()]
            returns = [call("return_probe", {"conclusion": "Settle statuses first; tier net rounds down, capped credit, then region fee. "
                "Summary counts settled and totals settle, CNY.", "evidence": [
                {"context_id": context_id, "message_index": 0, "start_line": 1, "end_line": 1} for context_id in catalog.values()]})]
            replies = ([call("spawn_probe", {"goal": "Read all six current rules", "max_steps": 8})] if arm == "probe" else [])
            replies += reads + (returns if arm == "probe" else []) + [
                call("write_module", {"path": "settlement.py", "code": SETTLEMENT}), call("check_stage"),
                call("write_module", {"path": "summary.py", "code": SUMMARY}), call("check_stage")]
            models[arm] = FakeModel(replies)
            return models[arm]
        outputs[arm] = asyncio.run(demo(tmp_path / arm, use_probe=arm == "probe", model_factory=factory))
        assert outputs[arm]["independent_final_acceptance"] == {"state": "SUCCEEDED", "cleanup": "DONE", "returncode": 0}
        assert outputs[arm]["provider_cache"]["hit_fraction"] is None
        assert outputs[arm]["summary"]["source_reads"] == 6
        assert 15000 <= outputs[arm]["source_bytes"] <= 20000
        assert len(outputs[arm]["second_stage_parent"]) == 2
        if arm == "flat":
            assert "ARCHIVE / INACTIVE" in json.dumps(models[arm].calls[1])
    assert outputs["probe"]["parent_steps"] == outputs["flat"]["parent_steps"] + 2
    assert max(row["messages_bytes"] for row in outputs["probe"]["second_stage_parent"]) < min(
        row["messages_bytes"] for row in outputs["flat"]["second_stage_parent"])
    assert "ARCHIVE / INACTIVE" not in json.dumps(models["probe"].calls[-2:])
    assert outputs["probe"]["regime_cache"]["probe_enter"]["append_only_fraction"] == 1
    assert outputs["probe"]["regime_cache"]["probe_return"]["append_only_fraction"] == 1


@pytest.mark.parametrize("boundary", ["push", "pop"])
def test_frame_commit_failure_rolls_back_parent_child_and_result_together(tmp_path, boundary):
    with ContextStore(tmp_path / "contexts.db") as store:
        root, source, trace = setup(store, tmp_path)
        if boundary == "push":
            store.db.execute("CREATE TRIGGER reject_probe BEFORE INSERT ON context_probes BEGIN SELECT RAISE(ABORT, 'injected push'); END")
            with pytest.raises(sqlite3.IntegrityError, match="injected push"):
                push(store, root, trace)
            assert store.db.execute("SELECT COUNT(*) FROM context_branches").fetchone()[0] == 1
            assert store.db.execute("SELECT COUNT(*) FROM context_probes").fetchone()[0] == 0
        else:
            parent, child = push(store, root, trace)
            anchor = store.branch(parent).head_id
            store.db.execute("CREATE TRIGGER reject_pop BEFORE UPDATE OF result_context ON context_probes BEGIN SELECT RAISE(ABORT, 'injected pop'); END")
            with pytest.raises(sqlite3.IntegrityError, match="injected pop"):
                step(store, store.active_head(root), call("return_probe", {"conclusion": "x", "evidence": [
                    {"context_id": source, "message_index": 0}]}), trace)
            assert store.branch(parent).head_id == anchor
            assert store.execution(parent)["phase"] == "PROBING"
            assert probe(store, child)["result_context"] is None
            assert store.branch(child).state == "UNKNOWN"


def test_probe_can_attach_approved_candidate_without_rewriting_parent_prefix(tmp_path):
    with ContextStore(tmp_path / "contexts.db") as store:
        root, source, trace = setup(store, tmp_path)
        (tmp_path / "late").mkdir()
        late = store.create([{"role": "user", "content": "approved candidate rule"}], tmp_path / "late")
        root = store.offer_sources(root, {"late": late})
        parent, child = push(store, root, trace)
        with pytest.raises(ContextNotReady):
            store.append(parent, [{"role": "user", "content": "cannot alter anchor"}])
        step(store, store.active_head(parent), call("attach_context", {"source": "late"}), trace)
        result = step(store, store.active_head(parent), call("return_probe", {"conclusion": "Candidate inspected", "evidence": [
            {"context_id": late, "message_index": 0}]}), trace)
        assert result.done
        assert late in {node["id"] for node in store.walk([store.branch(parent).head_id])}
        model = FakeModel([ModelReply(text="done")])
        asyncio.run(Agent(model, tools(), BatchRunner(1)).step(store, store.active_head(parent)))
        assert '"name": "attach_context"' not in json.dumps(model.calls[0])


def test_sigkill_in_active_probe_does_not_replay_or_wake_parent(tmp_path):
    import signal
    from agent_runtime.batch import CommandSpec

    code = """import asyncio,os,signal,sys
from pathlib import Path
from agent.context import ContextStore
from agent.loop import Agent
from agent.model import FakeModel,ModelReply,ToolCall
from agent.tools import ToolRegistry
from agent_runtime.batch import BatchRunner
root=Path(sys.argv[1])
store=ContextStore(root/'contexts.db')
head=store.compose('Investigate',root/'work',probe_enabled=True)
asyncio.run(Agent(FakeModel([ModelReply(tool_calls=[ToolCall('spawn','spawn_probe',
    {'goal':'Inspect','max_steps':2})])]),ToolRegistry(),BatchRunner(1),max_steps=8).step(store,head))
class KillRunner(BatchRunner):
    async def run(self,specs):
        os.kill(os.getpid(),signal.SIGKILL)
asyncio.run(Agent(FakeModel([ModelReply(tool_calls=[ToolCall('read','list_sources',{})])]),
    ToolRegistry(),KillRunner(1)).step(store,store.active_head(head)))
"""
    report = asyncio.run(BatchRunner(1).run([CommandSpec("kill-probe", [sys.executable, "-c", code, str(tmp_path)], 5)]))
    assert report.records[0].result.returncode == -signal.SIGKILL
    with ContextStore(tmp_path / "contexts.db") as store:
        child, parent = store.db.execute("SELECT probe_cursor,parent_cursor FROM context_probes").fetchone()
        assert store.execution(child)["phase"] == "ACTIVE"
        assert store.execution(parent)["phase"] == "PROBING"
        model = FakeModel([ModelReply(text="must not run")])
        with pytest.raises(ContextNotReady):
            asyncio.run(Agent(model, ToolRegistry(), BatchRunner(1)).step(store, store.active_head(parent)))
        assert not model.calls
        store.finish(child, "UNKNOWN")
        assert store.branch(child).state == "UNKNOWN"


def test_return_probe_attaches_kernel_verified_excerpt_and_rejects_bad_slice_bounds(tmp_path):
    with ContextStore(tmp_path / "contexts.db") as store:
        workspace = tmp_path / "source"
        workspace.mkdir()
        (workspace / "rule.txt").write_text("ACTIVE_FILE_RULE: fee=10\nINACTIVE_FILE_NOISE_" * 10)
        source = store.create([{"role": "user", "content": "ACTIVE_MSG_RULE: cap=50\nINACTIVE_MSG_NOISE_" * 10}], workspace)
        head = store.compose("Investigate", tmp_path / "work", sources={"s": source}, entries=("s",), probe_enabled=True)
        push(store, head, Trace(), maximum=12)
        for bad in ({"context_id": source, "message_index": 0, "limit": 0},
                    {"context_id": source, "message_index": 0, "limit": 601},
                    {"context_id": source, "message_index": 0, "offset": -1, "limit": 10},
                    {"context_id": source, "message_index": 0, "offset": True, "limit": 10},
                    {"context_id": source, "message_index": 0, "start_line": 0, "end_line": 1},
                    {"context_id": source, "message_index": 0, "start_line": 2, "end_line": 1},
                    {"context_id": source, "message_index": 0, "start_line": 1, "limit": 10},
                    {"context_id": source, "path": "rule.txt", "offset": 9999, "limit": 10}):
            denied = step(store, store.active_head(head), call("return_probe", {"conclusion": "rule", "evidence": [bad]}))
            assert denied.report.records[0].state.value == "FAILED"
        returned = step(store, store.active_head(head), call("return_probe", {"conclusion": "fee=10, cap=50", "evidence": [
            {"context_id": source, "message_index": 0, "start_line": 1, "end_line": 1},
            {"context_id": source, "path": "rule.txt", "offset": 0, "limit": 24}]}))
        assert returned.done
        payload = json.loads(store.node(store.active_head(head))["messages"][0]["content"])
        msg_ev, file_ev = payload["evidence"]
        assert msg_ev["kernel_verified"] is True and msg_ev["kernel_excerpt"] == "ACTIVE_MSG_RULE: cap=50"
        assert "INACTIVE_MSG_NOISE_" not in msg_ev["kernel_excerpt"]
        assert file_ev["kernel_verified"] is True and file_ev["kernel_excerpt"] == "ACTIVE_FILE_RULE: fee=10"
        assert "INACTIVE_FILE_NOISE_" not in file_ev["kernel_excerpt"]


def test_same_frame_duplicate_reads_return_reference_until_file_changes_or_new_offset_requested(tmp_path):
    with ContextStore(tmp_path / "contexts.db") as store:
        root, source, trace = setup(store, tmp_path)
        (tmp_path / "work" / "local.py").write_text("v = 1\n")
        first = step(store, root, call("read_context", {"context_id": source}), trace)
        assert "EXPLORATION_NOISE_" in store.node(first.context_id)["messages"][0]["content"]
        second = step(store, first.context_id, call("read_context", {"context_id": source}), trace)
        dedup = json.loads(store.node(second.context_id)["messages"][0]["content"])["value"]
        assert dedup["already_in_current_frame"] is True and "text" not in dedup
        r1 = step(store, second.context_id, call("read_file", {"branch_id": "current", "path": "local.py"}), trace)
        assert json.loads(store.node(r1.context_id)["messages"][0]["content"])["value"]["text"] == "v = 1\n"
        r2 = step(store, r1.context_id, call("read_file", {"branch_id": "current", "path": "local.py"}), trace)
        assert json.loads(store.node(r2.context_id)["messages"][0]["content"])["value"]["already_in_current_frame"] is True
        (tmp_path / "work" / "local.py").write_text("v = 2\n")
        r3 = step(store, r2.context_id, call("read_file", {"branch_id": "current", "path": "local.py"}), trace)
        assert json.loads(store.node(r3.context_id)["messages"][0]["content"])["value"]["text"] == "v = 2\n"

