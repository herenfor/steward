"""同一执行器真实并行修改、验证两个目录，再由一次收敛读取全部证据。"""
import asyncio
import json
import sys

import pytest

from agent.collaboration import ContextWorkbench, parse_decision
from agent.context import ContextStore
from agent.loop import Agent
from agent.model import FakeModel, ModelReply, ModelResponseError, ToolCall
from agent.tools import Tool, ToolRegistry
from agent_runtime.batch import BatchRunner


def prepare(tmp_path):
    store = ContextStore(tmp_path / "context.db")
    base_path = tmp_path / "base"
    base_path.mkdir()
    (base_path / "part.py").write_text("value = 0\n")
    base = store.create([{"role": "user", "content": "shared facts and acceptance criteria"}], base_path)
    branches = [store.fork(base, task, tmp_path / name) for task, name in [("implement A", "a"), ("implement B", "b")]]
    return store, base, branches


def decision(action="continue", **kwargs):
    data = {"action": action, "reason": "compared evidence",
            "question": "Which behavior do you prefer?" if action == "ask_user" else None,
            "tasks": ["implement the missing edge case"] if action == "fork" else []}
    return ModelReply(text=json.dumps({**data, **kwargs}))


def test_parallel_implementation_then_single_arbiter_reads_history_files_and_diff(tmp_path):
    store, base, branches = prepare(tmp_path)
    barrier = tmp_path / "barrier"
    barrier.mkdir()
    code = """from pathlib import Path
import sys, time
value, barrier = sys.argv[1], Path(sys.argv[2])
Path('part.py').write_text('value = ' + value + '\\n')
(barrier / value).touch()
while len(list(barrier.iterdir())) < 2:
    time.sleep(0.005)
assert Path('part.py').read_text() == 'value = ' + value + '\\n'
print('verified ' + value)
"""
    tools = ToolRegistry()
    tools.register(Tool("implement", "write and verify", lambda a: [sys.executable, "-c", code,
                                                                     str(a["value"]), str(barrier)], timeout=3))
    model = FakeModel([
        ModelReply(tool_calls=[ToolCall("same-id", "implement", {"value": 1})]),
        ModelReply(tool_calls=[ToolCall("same-id", "implement", {"value": 2})]),
        ModelReply(text="implemented"), ModelReply(text="implemented"),
    ])
    runner = BatchRunner(2)
    executor = Agent(model, tools, runner)
    workbench = ContextWorkbench(store, executor)
    asyncio.run(workbench.implement(branches))
    # 文件握手要求两个命令同时运行；串行实现会超时，不能伪装成通过。
    assert [store.branch(b).state for b in branches] == ["COMPLETE", "COMPLETE"]
    assert all(rec.result.returncode == 0 for rec in runner.records.values())
    assert len(runner.records) == 2  # 相同调用 ID 通过分支命名空间隔离。
    assert (tmp_path / "a" / "part.py").read_text() == "value = 1\n"
    assert (tmp_path / "b" / "part.py").read_text() == "value = 2\n"
    assert (tmp_path / "base" / "part.py").read_text() == "value = 0\n"
    assert all("shared facts and acceptance criteria" not in json.dumps(call) for call in model.calls)
    assert all(json.loads(call[0]["content"])["base_context_id"] == base for call in model.calls)
    heads = [store.branch(b).head_id for b in branches]
    parent_heads = [store.node(head)["parent"] for head in heads]
    arbiter = FakeModel([ModelReply(tool_calls=[
        ToolCall("head-a", "read_context", {"context_id": heads[0]}),
        ToolCall("head-b", "read_context", {"context_id": heads[1]}),
    ]), ModelReply(tool_calls=[
        ToolCall("read-a", "read_context", {"context_id": parent_heads[0]}),
        ToolCall("read-b", "read_context", {"context_id": parent_heads[1]}),
        ToolCall("file", "read_file", {"branch_id": branches[1], "path": "part.py"}),
        ToolCall("diff", "workspace_diff", {"branch_id": branches[1]}),
    ]), decision(reason="Choose A for now; B's alternative remains available.")])
    result = asyncio.run(workbench.decide(base, branches, model=arbiter))
    observations = {m["tool_call_id"]: json.loads(m["content"]) for m in arbiter.calls[-1] if m["role"] == "tool"}
    assert "verified 1" in observations["read-a"]["value"]["text"]
    assert "verified 2" in observations["read-b"]["value"]["text"]
    assert observations["file"]["value"]["text"] == "value = 2\n"
    assert "+value = 2" in observations["diff"]["value"]["text"]
    assert store.node(result.context_id)["sources"] == heads
    assert "review" not in store.node(result.context_id)
    assert "shared facts and acceptance criteria" not in json.dumps(arbiter.calls[0])
    assert observations["head-a"]["value"]["parent"] == parent_heads[0]
    assert len(store.history(result.context_id)) == 2
    assert workbench.executor is executor and executor.model is model
    # 同一收敛点只有一个提交结果，重启或重复请求也不重新争论。
    assert asyncio.run(workbench.decide(base, branches, model=FakeModel([]))) == result
    store.close()


@pytest.mark.parametrize("action", ["continue", "fork", "ask_user"])
def test_single_decision_is_durable_and_next_context_accepts_human_input(tmp_path, action):
    store, base, branches = prepare(tmp_path)
    for branch in branches:
        store.start(branch)
        store.append(branch, [{"role": "assistant", "content": "one opinion"}])
        store.finish(branch, "COMPLETE")
    model = FakeModel([decision(action)])
    workbench = ContextWorkbench(store, Agent(model, ToolRegistry(), BatchRunner(1)))
    result = asyncio.run(workbench.decide(base, branches))
    assert result.action == action
    assert len(model.calls) == 1
    store.close()
    with ContextStore(tmp_path / "context.db") as store:
        cached = ContextWorkbench(store, Agent(FakeModel([]), ToolRegistry(), BatchRunner(1)))
        assert asyncio.run(cached.decide(base, branches)) == result
        continued = store.advance(result.context_id, [{"role": "user", "content": "new direction"}])
        assert store.history(continued)[-1]["content"] == "new direction"


@pytest.mark.parametrize("patch", [
    {"action": "done"}, {"reason": ""}, {"context": None}, {"tasks": [""]},
    {"tasks": ["unrequested task"]}, {"question": "unrequested question"}, {"extra": 1},
])
def test_invalid_decision_cannot_silently_finish_or_merge(patch):
    with pytest.raises(ModelResponseError):
        parse_decision(decision(**patch).text)


@pytest.mark.parametrize("reply", ["", "not JSON", "[]", "null", "{}"])
def test_unparseable_decision_is_an_error(reply):
    with pytest.raises(ModelResponseError):
        parse_decision(reply)


def test_invalid_model_decision_is_recorded_without_committing_a_decision(tmp_path):
    store, base, branches = prepare(tmp_path)
    for branch in branches:
        store.start(branch)
        store.finish(branch, "COMPLETE")
    executor = Agent(FakeModel([ModelReply(text="not a valid decision")]), ToolRegistry(), BatchRunner(1))
    with pytest.raises(ModelResponseError, match="Invalid convergence"):
        asyncio.run(ContextWorkbench(store, executor).decide(base, branches, max_repairs=0))
    event = executor.trace.of_kind("context_decision_model")[-1]
    assert event.kind == "context_decision_model"
    assert event.payload["text"] == "not a valid decision"
    assert event.payload["tool_calls"] == []
    assert store.decision(base, tuple(store.branch(b).head_id for b in branches)) is None
    store.close()


def test_decision_waits_for_branches_and_never_auto_continues_unknown_work(tmp_path):
    store, base, branches = prepare(tmp_path)
    executor = Agent(FakeModel([]), ToolRegistry(), BatchRunner(1))
    workbench = ContextWorkbench(store, executor)
    with pytest.raises(ValueError, match="must stop"):
        asyncio.run(workbench.decide(base, branches))
    assert executor.model.calls == []
    for branch in branches:
        store.start(branch)
        store.finish(branch, "UNKNOWN")
    with pytest.raises(ModelResponseError, match="human review"):
        asyncio.run(workbench.decide(base, branches, model=FakeModel([decision()]), max_repairs=0))
    assert store.decision(base, tuple(store.branch(b).head_id for b in branches)) is None
    result = asyncio.run(workbench.decide(base, branches, model=FakeModel([decision("ask_user")])))
    assert result.question
    store.close()


def test_branch_uses_graph_records_without_session_or_summary(tmp_path, monkeypatch):
    store, base, branches = prepare(tmp_path)
    tools = ToolRegistry()
    tools.register(Tool("echo", "echo", lambda a: [sys.executable, "-c", "print('raw early evidence')"]))
    model = FakeModel([ModelReply(tool_calls=[ToolCall(f"c{i}", "echo", {})]) for i in range(3)])
    executor = Agent(model, tools, BatchRunner(1), max_steps=3)
    def forbidden(*args, **kwargs):
        raise AssertionError("context branches must not create private Session histories")
    monkeypatch.setattr("agent.loop.Session", forbidden)
    workbench = ContextWorkbench(store, executor)
    asyncio.run(workbench.implement([branches[0]]))
    branch = store.branch(branches[0])
    assert branch.state == "INCOMPLETE"
    history = store.history(branch.head_id)
    assert sum(m["role"] == "tool" for m in history) == 3
    assert "raw early evidence" in json.dumps(history)
    assert "lossy summary" not in json.dumps(model.calls[-1])
    assert "shared facts and acceptance criteria" not in json.dumps(model.calls[-1])
    with pytest.raises(ValueError, match="not replaying"):
        asyncio.run(workbench.implement([branches[0]]))
    store.close()


@pytest.mark.parametrize("cancelled", [False, True])
def test_runtime_bug_or_cancellation_leaves_unknown_branch_and_propagates(tmp_path, cancelled):
    from agent_runtime.batch import RuntimeBug
    store, base, branches = prepare(tmp_path)
    class BrokenRunner:
        async def run(self, specs):
            if cancelled:
                raise asyncio.CancelledError()
            raise RuntimeBug("bad execution state")
    tools = ToolRegistry()
    tools.register(Tool("command", "command", lambda _: ["unused"]))
    model = FakeModel([ModelReply(tool_calls=[ToolCall("c1", "command", {})])])
    workbench = ContextWorkbench(store, Agent(model, tools, BrokenRunner()))
    with pytest.raises(asyncio.CancelledError if cancelled else ExceptionGroup):
        asyncio.run(workbench.implement([branches[0]]))
    branch = store.branch(branches[0])
    assert branch.state == "UNKNOWN"
    assert store.history(branch.head_id)[-1]["tool_calls"][0]["id"] == "c1"
    assert len(model.calls) == 1
    store.close()


def test_concurrent_requests_for_same_convergence_make_only_one_model_call(tmp_path):
    store, base, branches = prepare(tmp_path)
    for branch in branches:
        store.start(branch)
        store.finish(branch, "COMPLETE")
    model = FakeModel([decision()])
    workbench = ContextWorkbench(store, Agent(model, ToolRegistry(), BatchRunner(1)))
    async def both():
        return await asyncio.gather(workbench.decide(base, branches), workbench.decide(base, branches))
    first, second = asyncio.run(both())
    assert first == second and len(model.calls) == 1
    store.close()


def test_mixed_baselines_and_duplicate_branch_dispatch_are_rejected(tmp_path):
    store, base, branches = prepare(tmp_path)
    executor = Agent(FakeModel([]), ToolRegistry(), BatchRunner(1))
    workbench = ContextWorkbench(store, executor)
    with pytest.raises(ValueError, match="duplicate"):
        asyncio.run(workbench.implement([branches[0], branches[0]]))
    other = store.advance(base, [{"role": "user", "content": "new baseline"}])
    with pytest.raises(ValueError, match="share"):
        asyncio.run(workbench.decide(other, branches))
    assert not executor.model.calls
    store.close()


def test_branch_reads_baseline_explicitly_without_inherited_session_copy(tmp_path):
    store, base, branches = prepare(tmp_path)
    model = FakeModel([
        ModelReply(tool_calls=[ToolCall("read-base", "read_context", {"context_id": base})]),
        ModelReply(text="read the original evidence"),
    ])
    executor = Agent(model, ToolRegistry(), BatchRunner(1))
    asyncio.run(ContextWorkbench(store, executor).implement([branches[0]]))
    assert len(model.calls[0]) == 2  # 仅引用及当前任务。
    assert "shared facts and acceptance criteria" not in json.dumps(model.calls[0])
    observation = json.loads(model.calls[1][-1]["content"])
    assert observation["state"] == "SUCCEEDED"
    assert json.loads(observation["value"]["text"]) == store.node(base)["messages"]
    assert store.branch(branches[0]).state == "COMPLETE"
    store.close()


def test_convergence_never_flattens_history_or_requires_rewritten_context(tmp_path, monkeypatch):
    store, base, branches = prepare(tmp_path)
    for branch in branches:
        store.start(branch)
        store.finish(branch, "COMPLETE")
    def forbidden(*args, **kwargs):
        raise AssertionError("convergence must reference nodes, not flatten ancestor history")
    monkeypatch.setattr(store, "history", forbidden)
    model = FakeModel([decision()])
    result = asyncio.run(ContextWorkbench(store, Agent(model, ToolRegistry(), BatchRunner(1))).decide(base, branches))
    assert "shared facts and acceptance criteria" not in json.dumps(model.calls[0])
    committed = json.loads(store.node(result.context_id)["messages"][0]["content"])
    assert set(committed) == {"action", "reason", "question", "tasks"}
    assert not hasattr(result, "context")
    store.close()
