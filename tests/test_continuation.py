"""N-way implementation rejoins into a runnable context with source access and real joint verification."""
import asyncio
import json
import sys

import pytest

from agent.collaboration import ContextWorkbench
from agent.context import ContextNotReady, ContextStore
from agent.loop import Agent
from agent.model import FakeModel, ModelReply, ToolCall
from agent.tools import Tool, ToolRegistry
from agent_runtime.batch import BatchRunner


def decision(action="continue"):
    return ModelReply(text=json.dumps({"action": action, "reason": "integrate original artifacts",
        "question": "Which effect occurred?" if action == "ask_user" else None,
        "tasks": ["investigate further"] if action == "fork" else []}))


def setup(tmp_path, count=4):
    store = ContextStore(tmp_path / "context.db")
    (tmp_path / "base").mkdir()
    base = store.create([{"role": "user", "content": "shared acceptance criteria"}], tmp_path / "base")
    branches = [store.fork(base, f"implement part {i}", tmp_path / f"b{i}") for i in range(count)]
    return store, base, branches


@pytest.mark.parametrize("count", [3, 4, 7])
def test_n_way_parallel_work_then_continue_decision_reopen_and_joint_check(tmp_path, count):
    store, base, branches = setup(tmp_path, count)
    (tmp_path / "barrier").mkdir()
    code = """from pathlib import Path
import sys, time
i, count, barrier = int(sys.argv[1]), int(sys.argv[2]), Path(sys.argv[3])
Path(f'part{i}.txt').write_text(str(i))
(barrier / str(i)).touch()
while len(list(barrier.iterdir())) != count: time.sleep(.002)
print('local check passed')
"""
    registry = ToolRegistry()
    registry.register(Tool("implement", "write and verify concurrently", lambda a: [sys.executable, "-c", code,
                          str(a["index"]), str(count), str(tmp_path / "barrier")], timeout=3))
    model = FakeModel([*(ModelReply(tool_calls=[ToolCall("same", "implement", {"index": i})]) for i in range(count)),
                       *(ModelReply(text="local part ready") for _ in range(count))])
    workbench = ContextWorkbench(store, Agent(model, registry, BatchRunner(count)), max_parallel=count)
    asyncio.run(workbench.implement(branches))
    assert all(store.branch(b).state == "COMPLETE" for b in branches)
    assert all(r.result.returncode == 0 for r in workbench.executor.runner.records.values())
    heads = [store.branch(b).head_id for b in branches]
    result = asyncio.run(workbench.decide(base, branches, model=FakeModel([decision()])))
    original = store.node(result.context_id)
    head = workbench.continue_from(result.context_id, "integrate all parts and verify", tmp_path / "joined")
    assert head == result.context_id
    continuation = store.branch_at(head).branch_id
    probe = FakeModel([ModelReply(tool_calls=[
        ToolCall("decision", "read_context", {"context_id": result.context_id}),
        ToolCall("file", "read_file", {"context_id": heads[0], "path": "part0.txt"})])])
    workbench.executor = Agent(probe, ToolRegistry(), BatchRunner(count), max_steps=8)
    first = asyncio.run(workbench.step(head))
    assert first.state == "RUNNING"
    assert json.loads(probe.calls[0][0]["content"])["source_context_ids"] == heads
    assert "shared acceptance criteria" not in json.dumps(probe.calls[0])
    assert store.continue_from(result.context_id, "integrate all parts and verify", tmp_path / "joined") == first.context_id
    store.close()
    with ContextStore(tmp_path / "context.db") as store:
        registry = ToolRegistry()
        registry.register(Tool("joint_check", "verify all adopted files", lambda _: [sys.executable, "-c",
            f"from pathlib import Path; assert sum(int(Path(f'part{{i}}.txt').read_text()) for i in range({count})) == {sum(range(count))}; print('joint passed')"]))
        model = FakeModel([ModelReply(tool_calls=[ToolCall(f"adopt-{i}", "adopt_file", {
            "context_id": context_id, "path": f"part{i}.txt"}) for i, context_id in enumerate(heads)]),
            ModelReply(tool_calls=[ToolCall("check", "joint_check", {})]), ModelReply(text="joint check passed")])
        workbench = ContextWorkbench(store, Agent(model, registry, BatchRunner(count)))
        current = first
        while current.state == "RUNNING":
            current = asyncio.run(workbench.step(current.context_id))
        assert current.done and current.steps == 4
        assert "joint passed" in json.dumps(model.calls[-1])
        assert store.execution(continuation)["max_steps"] == 8
        assert store.node(result.context_id) == original
        assert [store.branch(b).head_id for b in branches] == heads
        assert not list((tmp_path / "base").iterdir())
        assert all((tmp_path / "joined" / f"part{i}.txt").read_text() == str(i) for i in range(count))
        assert store.continue_from(result.context_id, "integrate all parts and verify", tmp_path / "joined") == current.context_id
        with pytest.raises(ContextNotReady):
            asyncio.run(workbench.step(result.context_id))
