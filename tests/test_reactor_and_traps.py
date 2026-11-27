"""Stage 4 contract tests. FakeModel/stub only; no network is permitted."""
import asyncio
import json
import sqlite3
import sys
import urllib.request

import pytest

from agent.collaboration import ContextWorkbench
from agent.context import ContextNotReady, ContextStore
from agent.decision import DecisionRepairLimitExceeded
from agent.dialogue_store import Dialogue
from agent.handoff import ContinuationState
from agent.loop import Agent
from agent.model import FakeModel, ModelReply, ModelResponseError, ModelTransportError, ToolCall
from agent.reactor import BoundaryReactor, WorkspacePool
from agent.tools import Tool, ToolRegistry
from agent.trace import Trace
from agent.traps import blocked
from agent.view_tools import ViewTools
from agent.views import ContextSelection
from agent.workspace import WorkspaceTools
from agent_runtime.batch import BatchRunner, TaskSpec


@pytest.fixture(autouse=True)
def forbid_network(monkeypatch):
    def forbidden(*args, **kwargs):
        raise AssertionError("offline Stage 4 tests must never access the network")
    monkeypatch.setattr("socket.socket.connect", forbidden)
    monkeypatch.setattr(urllib.request, "urlopen", forbidden)
    monkeypatch.setattr("agent.model.urlopen", forbidden)


def call(name, arguments=None):
    return ModelReply(tool_calls=[ToolCall("call", name, arguments or {})])


def registry():
    result = ToolRegistry()
    result.register(Tool("write", "write artifact", lambda _: [sys.executable, "-B", "-c",
        "from pathlib import Path; Path('done.txt').write_text('ok')"]))
    result.register(Tool("check", "verify artifact", lambda _: [sys.executable, "-B", "-c",
        "from pathlib import Path; assert Path('done.txt').read_text()=='ok'"], verifier=True))
    return result


def setup(tmp_path, *, enabled=True, probe=True, gate=False):
    store = ContextStore(tmp_path / "contexts.db")
    evidence = tmp_path / "evidence"
    evidence.mkdir()
    (evidence / "rule.txt").write_text("Original rule\nChoose scope explicitly\n")
    source = store.create([{"role": "user", "content": "Original rule\nChoose scope explicitly\n"}], evidence)
    root = store.compose("Complete the artifact", tmp_path / "work", sources={"rule": source}, entries=("rule",),
        tools=("write", "check"), required_verifiers=("check",) if gate else (),
        trap_enabled=enabled, probe_enabled=probe)
    conversation = tmp_path / "conversation"
    conversation.mkdir()
    dialogue = Dialogue.create(store, "dialogue", conversation, tasks={"A": root})
    dialogue.receive("Start", message_id="start")
    return store, root, source, dialogue


def step(store, root, reply, *, budget=20, runner=None):
    return asyncio.run(Agent(FakeModel([reply]), registry(), runner or BatchRunner(2),
        max_steps=budget).step(store, store.active_head(root)))


def plan(dialogue, action, *, task="A"):
    item = next(task_ for task_ in dialogue.snapshot()["tasks"] if task_["name"] == task)
    return {"reply": "Proceed with the chosen scope.", "actions": [{"task": task,
        "expected_head": item["head_context_id"], "action": action, "reason": "User answered the blocker",
        "assignment": "Complete the artifact with the updated scope" if action == "recompose" else None,
        "context_ids": [], "tools": item["allowed_tools"] if action == "recompose" else []}]}


@pytest.mark.parametrize("kind", ["decision", "dialogue"])
@pytest.mark.parametrize("native", [False, True])
def test_shared_protocol_retains_reads_repairs_submission_and_trace(tmp_path, kind, native):
    store, root, source, dialogue = setup(tmp_path)
    trace, runner = Trace(), BatchRunner(2)
    if kind == "decision":
        branch = store.fork(source, "implementation", tmp_path / "branch")
        store.start(branch)
        store.finish(branch, "COMPLETE")
        data = {"action": "continue", "reason": "read evidence", "question": None, "tasks": []}
        submit_name, event = "submit_decision", "context_decision_error"
    else:
        data = {"reply": "Understood.", "actions": []}
        submit_name, event = "submit_plan", "dialogue_protocol_error"
    good = call(submit_name, data) if native else ModelReply(text=json.dumps(data))
    model = FakeModel([call("read_context", {"context_id": source}), ModelReply(text="invalid submission"), good])
    if kind == "decision":
        executor = Agent(model, registry(), runner, trace=trace)
        result = asyncio.run(ContextWorkbench(store, executor).decide(source, [branch]))
        assert result.action == "continue"
        assert trace.of_kind("context_decision_model") and trace.of_kind("context_decision")
    else:
        result = asyncio.run(dialogue.propose(model, runner, trace=trace))
        assert result["reply"] == "Understood."
        assert trace.of_kind("dialogue_model") and trace.of_kind("dialogue_proposed")
    assert len(trace.of_kind(event)) == 1
    assert any("Original rule" in str(message) for message in model.calls[-1])
    assert len(trace.of_kind("context_read")) == 1
    store.db.close()


@pytest.mark.parametrize("kind", ["decision", "dialogue"])
def test_shared_protocol_preserves_exact_repair_exhaustion_type(tmp_path, kind):
    store, root, source, dialogue = setup(tmp_path)
    model = FakeModel([ModelReply(text="bad"), ModelReply(text="bad")])
    if kind == "decision":
        branch = store.fork(source, "work", tmp_path / "branch")
        store.start(branch)
        store.finish(branch, "COMPLETE")
        operation = ContextWorkbench(store, Agent(model, registry(), BatchRunner(1))).decide(
            source, [branch], max_repairs=1)
        expected = DecisionRepairLimitExceeded
    else:
        operation = dialogue.propose(model, BatchRunner(1), max_repairs=1)
        expected = ModelResponseError
    with pytest.raises(expected) as caught:
        asyncio.run(operation)
    assert type(caught.value) is expected and len(model.calls) == 2
    store.db.close()


@pytest.mark.parametrize("arguments", [
    {}, {"question": ""}, {"question": "   "}, {"question": "x" * 1001}, {"question": 3},
    {"question": "q", "options": "yes"}, {"question": "q", "options": ["x"] * 2},
    {"question": "q", "options": [str(i) for i in range(6)]}, {"question": "q", "options": [""]},
    {"question": "q", "options": [1]}, {"question": "q", "evidence": {}},
    {"question": "q", "evidence": [{"context_id": "missing", "message_index": 0}]},
    {"question": "q", "unexpected": True},
])
def test_invalid_trap_is_feedback_and_can_be_repaired(tmp_path, arguments):
    store, root, source, dialogue = setup(tmp_path)
    result = step(store, root, call("trap_blocked", arguments))
    cursor = store.view(root).execution_id
    assert result.report.records[0].state.value == "FAILED"
    assert blocked(store, cursor) is None and store.execution(cursor)["phase"] == "READY"
    result = step(store, root, call("trap_blocked", {"question": "Which scope?"}))
    assert result.state == "RUNNING" and store.execution(cursor)["next_step"] == 3
    assert store.execution(cursor)["phase"] == "WAITING"
    store.db.close()


@pytest.mark.parametrize("action", ["continue", "recompose"])
def test_trap_snapshot_verified_clippings_reopen_resume_and_gate(tmp_path, action):
    store, root, source, dialogue = setup(tmp_path, gate=True)
    result = step(store, root, call("trap_blocked", {"question": "Choose scope?", "options": ["one", "two"],
        "evidence": [{"context_id": source, "message_index": 0, "start_line": 2, "end_line": 2},
                     {"context_id": source, "path": "rule.txt"}]}))
    cursor = store.view(root).execution_id
    problem = dialogue.snapshot()["tasks"][0]["blocked"]
    assert problem["context_id"] == result.context_id and problem["options"] == ["one", "two"]
    assert problem["evidence"][0]["kernel_excerpt"] == "Choose scope explicitly"
    assert all(item["kernel_verified"] and item["excerpt_sha256"] for item in problem["evidence"])
    message = store.node(result.context_id)["messages"][0]
    assert message["role"] == "tool" and message["tool_call_id"] == "call"
    assert json.loads(message["content"])["state"] == "WAITING"
    with pytest.raises(ContextNotReady):
        step(store, root, ModelReply(text="must not run while waiting"))
    store.db.close()
    with ContextStore(tmp_path / "contexts.db") as store:
        dialogue = Dialogue(store, "dialogue")
        assert dialogue.snapshot()["tasks"][0]["blocked"] == problem
        dialogue.receive("Use scope one")
        proposal = asyncio.run(dialogue.propose(FakeModel([call("submit_plan", plan(dialogue, action))]), BatchRunner(1)))
        applied = dialogue.apply(proposal["id"], workspaces={"A": tmp_path / "recomposed"} if action == "recompose" else {})
        head = applied["changes"]["A"]["context_id"]
        current = store.branch_at(head)
        assert blocked(store, cursor) is None
        assert store.view(head).trap_enabled is True and store.view(head).probe_enabled is True
        assert store.execution(current.branch_id)["next_step"] == 2
        rejected = step(store, head, ModelReply(text="done"))
        assert rejected.state == "RUNNING" and "verification_gate_rejected" in str(store.node(rejected.context_id))
        step(store, current.branch_id, call("write"))
        step(store, current.branch_id, call("check"))
        assert step(store, current.branch_id, ModelReply(text="verified")).done


def test_trap_permissions_default_schema_and_mixed_side_effects(tmp_path):
    store, root, source, dialogue = setup(tmp_path, enabled=False)
    view = store.view(root)
    definitions = ViewTools(WorkspaceTools(registry(), tmp_path / "work"), store, view).definitions()
    assert not any(item["function"]["name"] == "trap_blocked" for item in definitions)
    result = step(store, root, call("trap_blocked", {"question": "not authorized"}))
    assert result.report.records[0].state.value == "FAILED"
    enabled = store.compose("Enabled", tmp_path / "enabled", tools=("write", "check"), probe_enabled=True, trap_enabled=True)
    opt = ViewTools(WorkspaceTools(registry(), tmp_path / "enabled"), store, store.view(enabled)).definitions()
    assert opt[:-1] == definitions  # Existing tools remain an exact prefix.
    mixed = ModelReply(tool_calls=[ToolCall("trap", "trap_blocked", {"question": "q"}), ToolCall("write", "write", {})])
    result = step(store, enabled, mixed)
    assert all(record.state.value == "FAILED" and isinstance(record.error, PermissionError) for record in result.report.records)
    assert not (tmp_path / "enabled" / "done.txt").exists()
    step(store, enabled, call("spawn_probe", {"goal": "investigate", "max_steps": 2}))
    result = step(store, enabled, call("trap_blocked", {"question": "must return first"}))
    assert result.report.records[0].state.value == "FAILED" and isinstance(result.report.records[0].error, PermissionError)
    assert store.execution(store.view(enabled).execution_id)["phase"] == "PROBING"
    store.db.close()


@pytest.mark.parametrize("action", ["continue", "recompose"])
def test_last_step_trap_cannot_replenish_budget(tmp_path, action):
    store, root, source, dialogue = setup(tmp_path)
    step(store, root, call("trap_blocked", {"question": "q"}), budget=1)
    dialogue.receive("Answer")
    proposal = asyncio.run(dialogue.propose(FakeModel([call("submit_plan", plan(dialogue, action))]), BatchRunner(1)))
    result = dialogue.apply(proposal["id"], workspaces={"A": tmp_path / "new"} if action == "recompose" else {})
    assert result["changes"]["A"]["phase"] == "DONE"
    assert store.branch(result["changes"]["A"]["execution_id"]).state == "INCOMPLETE"
    store.db.close()


def test_trap_commit_failure_rolls_back_blocker_and_requires_recovery(tmp_path):
    store, root, source, dialogue = setup(tmp_path)
    store.db.execute("CREATE TRIGGER reject_blocker BEFORE INSERT ON context_blockers BEGIN SELECT RAISE(ABORT, 'injected'); END")
    with pytest.raises(sqlite3.IntegrityError, match="injected"):
        step(store, root, call("trap_blocked", {"question": "q"}))
    cursor = store.view(root).execution_id
    assert blocked(store, cursor) is None and store.branch(cursor).state == "UNKNOWN"
    assert store.execution(cursor)["next_step"] == 1
    with pytest.raises(ContextNotReady):
        step(store, root, ModelReply(text="no replay"))
    store.db.close()


def test_handoff_inherits_or_explicitly_disables_trap_and_is_idempotent(tmp_path):
    store, root, source, dialogue = setup(tmp_path)
    ready = step(store, root, call("list_sources")).context_id
    kwargs = {"state": ContinuationState(goals=(ContextSelection(source),)), "tools": ("write", "check")}
    moved = store.handoff(ready, tmp_path / "transfer", **kwargs)
    assert store.view(moved).trap_enabled
    assert store.handoff(ready, tmp_path / "transfer", **kwargs) == moved
    moved2 = store.handoff(moved, tmp_path / "transfer2", trap_enabled=False, **kwargs)
    assert not store.view(moved2).trap_enabled
    store.db.close()


def test_legacy_trap_column_migrates_to_disabled(tmp_path):
    store, root, source, dialogue = setup(tmp_path, enabled=False)
    store.db.execute("ALTER TABLE context_views DROP COLUMN trap_enabled")
    store.db.commit()
    store.db.close()
    with ContextStore(tmp_path / "contexts.db") as store:
        assert store.view(root).trap_enabled is False


def test_pool_monotonic_reopen_safe_names_and_existing_paths(tmp_path):
    pool = WorkspacePool(tmp_path / "pool")
    first = pool.allocate("A")
    assert first.name == "A-r001" and not first.exists()
    first.mkdir()
    second = pool.allocate("B")
    second.mkdir()
    assert second.name == "B-r002"
    assert WorkspacePool(pool.root).allocate("A").name == "A-r003"
    assert pool.allocate("../../escape").parent == pool.root


class RecomposeFront(FakeModel):
    def __init__(self):
        super().__init__([])

    async def complete(self, messages):
        snapshot = json.loads(messages[-1]["content"])["execution_snapshot"]
        task = snapshot["tasks"][0]
        assert task["execution"]["phase"] in {"READY", "WAITING"}
        self._replies = [call("submit_plan", {"reply": "Update A only.", "actions": [{"task": task["name"],
            "expected_head": task["head_context_id"], "action": "recompose", "reason": "new input",
            "assignment": "Complete updated A", "context_ids": [], "tools": task["allowed_tools"]}]})]
        return await super().complete(messages)


def test_receive_during_actual_process_waits_for_complete_boundary_and_keeps_other_receipt_valid(tmp_path):
    async def exercise():
        store, root, source, dialogue = setup(tmp_path)
        # Mark initial start as handled without changing the implementation cursor.
        initial = await dialogue.propose(FakeModel([call("submit_plan", {"reply": "Start", "actions": []})]), BatchRunner(1))
        dialogue.apply(initial["id"])
        other = store.compose("B independent", tmp_path / "b", tools=("write", "check"))
        first = await Agent(FakeModel([call("write")]), registry(), BatchRunner(1)).step(store, other)
        with store.db:
            store.db.execute("INSERT INTO dialogue_tasks VALUES (?, 'B', ?, ?)",
                (dialogue.thread_id, store.branch_at(first.context_id).branch_id, json.dumps(["write", "check"])))
        started, release = tmp_path / "started", tmp_path / "release"
        slow = registry()
        slow.register(Tool("slow", "complete before coordinating", lambda _: [sys.executable, "-B", "-c",
            "import sys,time; from pathlib import Path; Path(sys.argv[1]).write_text('started'); "
            "\nwhile not Path(sys.argv[2]).exists(): time.sleep(.002)\nPath('done.txt').write_text('ok')",
            str(started), str(release)]))
        with store.db:
            store.db.execute("UPDATE context_views SET tools=? WHERE root=?", (json.dumps(["slow", "write", "check"]), root))
        model = FakeModel([call("slow"), call("check")])
        reactor = BoundaryReactor(store, dialogue, Agent(model, slow, BatchRunner(2)),
            front_model=RecomposeFront(), workspace_pool=WorkspacePool(tmp_path / "pool"))
        active = asyncio.create_task(reactor.step_all())
        while not started.exists():
            await asyncio.sleep(.002)
        original = reactor.receive("Change A only", message_id="mid-process")
        assert reactor.receive("Change A only", message_id="mid-process") == original
        assert store.execution(store.view(root).execution_id)["phase"] == "ACTIVE"
        coordinating = asyncio.create_task(reactor.sync_dialogue())
        await asyncio.sleep(.01)
        assert not coordinating.done() and not active.done()
        release.write_text("go")
        result = await active
        assert result["steps"]["A"].report.records[0].state.value == "SUCCEEDED"
        beta = next(branch for name, branch in reactor._tasks() if name == "B")
        beta_head = beta.head_id
        receipt = store.db.execute("SELECT id FROM context_attestations WHERE branch=?", (beta.branch_id,)).fetchone()[0]
        applied = await coordinating
        assert set(applied["changes"]) == {"A"}
        assert store.branch(beta.branch_id).head_id == beta_head
        assert store.attestation_status(receipt, store.capture_tree(beta.workspace))["status"] == "VALID"
        new = store.branch(applied["changes"]["A"]["execution_id"])
        assert (new.workspace / "done.txt").read_text() == "ok"
        assert new.workspace.parent == reactor.workspace_pool.root
        store.db.close()
    asyncio.run(exercise())


@pytest.mark.parametrize("return_normally", [False, True])
def test_reactor_drains_probe_before_planning_or_budget_exhaustion(tmp_path, return_normally):
    async def exercise():
        store, root, source, dialogue = setup(tmp_path)
        await Agent(FakeModel([call("spawn_probe", {"goal": "inspect", "max_steps": 1})]),
                    registry(), BatchRunner(1), max_steps=20).step(store, root)
        reply = call("return_probe", {"conclusion": "Evidence", "evidence": [{"context_id": source, "message_index": 0}]}) if return_normally else ModelReply(text="thinking")
        reactor = BoundaryReactor(store, dialogue, Agent(FakeModel([reply]), registry(), BatchRunner(1)),
            front_model=RecomposeFront(), workspace_pool=WorkspacePool(tmp_path / "pool"))
        applied = await reactor.sync_dialogue()
        assert applied["changes"]["A"]["action"] == "recompose"
        assert store.db.execute("SELECT COUNT(*) FROM context_probes WHERE result_context IS NULL").fetchone()[0] == 0
        assert store.execution(applied["changes"]["A"]["execution_id"])["next_step"] == 3
        store.db.close()
    asyncio.run(exercise())


def test_reactor_waiting_terminal_and_no_spin(tmp_path):
    async def exercise():
        store, root, source, dialogue = setup(tmp_path)
        front = FakeModel([call("submit_plan", {"reply": "Start", "actions": []})])
        reactor = BoundaryReactor(store, dialogue,
            Agent(FakeModel([call("trap_blocked", {"question": "q"})]), registry(), BatchRunner(1)),
            front_model=front, workspace_pool=WorkspacePool(tmp_path / "pool"))
        result = await reactor.run()
        assert result["state"] == "WAITING" and result["rounds"] == 1
        assert (await reactor.run())["rounds"] == 1
        assert len(front.calls) == 1
        store.db.close()
    asyncio.run(exercise())


def test_probe_unknown_does_not_spin_or_replay(tmp_path):
    store, root, source, dialogue = setup(tmp_path)
    step(store, root, call("spawn_probe", {"goal": "inspect", "max_steps": 2}))
    child = store.branch_at(store.active_head(root))
    store.finish(child.branch_id, "UNKNOWN")
    executor = Agent(FakeModel([]), registry(), BatchRunner(1))
    reactor = BoundaryReactor(store, dialogue, executor, workspace_pool=WorkspacePool(tmp_path / "pool"))
    with pytest.raises(ContextNotReady, match="recovery"):
        asyncio.run(reactor.run())
    assert not executor.model.calls
    store.db.close()


def test_full_long_horizon_fake_path_and_missing_usage(tmp_path):
    from examples.demo_long_horizon_real import demo
    result = asyncio.run(demo(tmp_path / "demo", fake=True))
    assert result["all_model_attempts"] >= 40 and result["trap_seen"]
    assert result["supersedes_edges"] > 0 and len(result["kernel_verified_evidence"]) >= 6
    assert result["task_isolation"] == {"same_cursor": True, "same_head": True, "same_tree": True, "attestation": "VALID"}
    assert all(item["branch_state"] == "COMPLETE" and item["returncode"] == 0
               for item in result["independent_final_acceptance"].values())
    steady = result["regime_cache"]["steady_step"]
    assert steady["requests"] >= 25 and steady["append_only_fraction"] == 1
    assert steady["provider_cache"]["hit_fraction"] is None
    assert steady["provider_cache"]["unavailable_requests"] == steady["requests"]


def test_pool_apply_failure_rolls_back_all_directories_cursors_and_blockers(tmp_path):
    async def exercise():
        store, root, source, dialogue = setup(tmp_path)
        await Agent(FakeModel([call("trap_blocked", {"question": "q"})]), registry(), BatchRunner(1)).step(store, root)
        other = store.compose("B", tmp_path / "b", tools=("write", "check"), trap_enabled=True)
        result = await Agent(FakeModel([call("trap_blocked", {"question": "b?"})]), registry(), BatchRunner(1)).step(store, other)
        second_cursor = store.branch_at(result.context_id).branch_id
        with store.db:
            store.db.execute("INSERT INTO dialogue_tasks VALUES (?, 'B', ?, ?)",
                (dialogue.thread_id, second_cursor, json.dumps(["write", "check"])))
        before = dialogue.snapshot()
        data = {"reply": "Update both", "actions": plan(dialogue, "recompose")["actions"] +
                plan(dialogue, "recompose", task="B")["actions"]}
        proposal = await dialogue.propose(FakeModel([call("submit_plan", data)]), BatchRunner(1))
        store.db.execute("CREATE TRIGGER reject_second BEFORE INSERT ON context_handoffs "
            f"WHEN NEW.source_cursor='{second_cursor}' BEGIN SELECT RAISE(ABORT, 'second transfer'); END")
        pool = WorkspacePool(tmp_path / "pool")
        reactor = BoundaryReactor(store, dialogue, Agent(FakeModel([]), registry(), BatchRunner(1)),
            front_model=FakeModel([]), workspace_pool=pool)
        with pytest.raises(sqlite3.IntegrityError, match="second transfer"):
            await reactor.sync_dialogue()  # Uses the cached proposal, no extra model request.
        assert not list(pool.root.iterdir())
        assert dialogue.snapshot() == before
        assert not store.db.execute("SELECT 1 FROM dialogue_applications WHERE plan=?", (proposal["id"],)).fetchone()
        assert all(task["blocked"] for task in dialogue.snapshot()["tasks"])
        store.db.close()
    asyncio.run(exercise())


def test_bounded_parallel_run_and_one_step_per_task(tmp_path):
    async def exercise():
        live, peak = 0, 0

        class SlowTools(ToolRegistry):
            def names(self):
                return ["tick"]

            def definitions(self):
                return []

            def build(self, name, arguments, task_id):
                async def tick():
                    nonlocal live, peak
                    live += 1
                    peak = max(live, peak)
                    await asyncio.sleep(.01)
                    live -= 1
                    return {"completed": True}
                return TaskSpec(task_id, tick, 1)

        with ContextStore(tmp_path / "context.db") as store:
            heads = {str(i): store.compose(str(i), tmp_path / f"work{i}", tools=("tick",)) for i in range(4)}
            conversation = tmp_path / "conversation"
            conversation.mkdir()
            dialogue = Dialogue.create(store, "parallel", conversation, tasks=heads)
            model = FakeModel([call("tick") for _ in range(4)] + [ModelReply(text="done") for _ in range(4)])
            reactor = BoundaryReactor(store, dialogue, Agent(model, SlowTools(), BatchRunner(4)),
                max_parallel=2, workspace_pool=WorkspacePool(tmp_path / "pool"))
            result = await reactor.run(max_rounds=1)
            assert result["state"] == "LIMIT" and peak == 2
            assert all(store.execution(branch.branch_id)["next_step"] == 2 for _, branch in reactor._tasks())
            result = await reactor.run()
            assert result["state"] == "COMPLETE" and result["rounds"] == 1
            assert (await reactor.run())["state"] == "COMPLETE" and len(model.calls) == 8
    asyncio.run(exercise())


def test_failed_model_step_waits_for_sibling_and_retry_does_not_replay_it(tmp_path):
    async def exercise():
        store, root, source, dialogue = setup(tmp_path)
        initial = await dialogue.propose(FakeModel([call("submit_plan", {"reply": "Start", "actions": []})]), BatchRunner(1))
        dialogue.apply(initial["id"])
        other = store.compose("B", tmp_path / "b", tools=("write", "check"))
        with store.db:
            store.db.execute("INSERT INTO dialogue_tasks VALUES (?, 'B', ?, ?)",
                (dialogue.thread_id, store.view(other).execution_id, json.dumps(["write", "check"])))

        class FailedFirst(FakeModel):
            async def complete(self, messages):
                if not self.calls:
                    self.calls.append(messages)
                    raise ModelTransportError("offline simulated transport failure")
                return await super().complete(messages)

        worker = FailedFirst([call("write"), ModelReply(text="A done"), call("check")])
        reactor = BoundaryReactor(store, dialogue, Agent(worker, registry(), BatchRunner(2)),
            workspace_pool=WorkspacePool(tmp_path / "pool"))
        with pytest.raises(ModelTransportError):
            await reactor.step_all()
        beta = store.branch(store.view(other).execution_id)
        assert (beta.workspace / "done.txt").read_text() == "ok"
        assert store.execution(beta.branch_id)["next_step"] == 2
        assert store.execution(store.view(root).execution_id)["next_step"] == 1
        await reactor.step_all()
        assert store.execution(beta.branch_id)["next_step"] == 3
        assert len(reactor.executor.trace.of_kind("tool_request")) == 2
        store.db.close()
    asyncio.run(exercise())


def test_new_input_during_planning_replans_before_implementation(tmp_path):
    async def exercise():
        store, root, source, dialogue = setup(tmp_path)

        class NewInput(FakeModel):
            async def complete(self, messages):
                if not self.calls:
                    dialogue.receive("Updated while you were planning")
                return await super().complete(messages)

        front = NewInput([call("submit_plan", {"reply": "Old reply", "actions": []}),
                          call("submit_plan", {"reply": "Latest reply", "actions": []})])
        worker = FakeModel([ModelReply(text="done")])
        reactor = BoundaryReactor(store, dialogue, Agent(worker, registry(), BatchRunner(1)),
            front_model=front, workspace_pool=WorkspacePool(tmp_path / "pool"))
        result = await reactor.run()
        assert result["state"] == "COMPLETE" and result["rounds"] == 2
        assert len(front.calls) == 2 and len(worker.calls) == 1
        assert dialogue.info()["handled"] == 2
        assert "Old reply" not in str(dialogue.messages())
        store.db.close()
    asyncio.run(exercise())
