"""Context turns survive executor replacement without copying sessions or replaying tools."""
import asyncio
import json
import signal
import sys

import pytest

from agent.collaboration import ContextWorkbench
from agent.context import ContextNotReady, ContextStore
from agent.loop import Agent, RetryLimitExceeded
from agent.model import FakeModel, ModelReply, ModelTransportError, ToolCall
from agent.tools import Tool, ToolRegistry
from agent_runtime.batch import BatchRunner, CommandSpec


def setup_context(tmp_path, *, max_steps=10, max_retries=2, model=None):
    store = ContextStore(tmp_path / "context.db")
    workspace = tmp_path / "base"
    workspace.mkdir()
    base = store.create([{"role": "user", "content": "original shared evidence"}], workspace)
    branches = [store.fork(base, f"implement {name}", tmp_path / name) for name in ("a", "b")]
    tools = ToolRegistry()
    code = "from pathlib import Path; p=Path('count'); p.write_text(str(int(p.read_text())+1) if p.exists() else '1')"
    tools.register(Tool("increment", "increment once", lambda _: [sys.executable, "-c", code]))
    tools.register(Tool("fail", "fail", lambda _: [sys.executable, "-c", "raise SystemExit(3)"]))
    executor = Agent(model or FakeModel([]), tools, BatchRunner(2),
                     max_steps=max_steps, max_retries=max_retries)
    return store, base, branches, executor


def call(tool="increment"):
    return ModelReply(tool_calls=[ToolCall("same-call-id", tool, {})])


def test_one_turn_alternates_branches_then_new_executor_continues_and_converges(tmp_path, monkeypatch):
    first_model = FakeModel([call(), call()])
    store, base, branches, executor = setup_context(tmp_path, model=first_model)
    def forbidden(*args, **kwargs):
        raise AssertionError("context turns cannot depend on Agent.run or a private Session")
    monkeypatch.setattr(Agent, "run", forbidden)
    monkeypatch.setattr("agent.loop.Session", forbidden)
    workbench = ContextWorkbench(store, executor)
    old_heads = [store.branch(b).head_id for b in branches]
    results = [asyncio.run(workbench.step(head)) for head in old_heads]
    assert len(first_model.calls) == 2
    assert all(r.state == "RUNNING" and r.steps == 1 and not r.done for r in results)
    assert all(store.execution(b)["phase"] == "READY" for b in branches)
    assert [(tmp_path / name / "count").read_text() for name in ("a", "b")] == ["1", "1"]
    assert not (tmp_path / "base" / "count").exists()
    for head in old_heads:
        with pytest.raises(ContextNotReady, match="stale"):
            asyncio.run(workbench.step(head))
    store.close()

    with ContextStore(tmp_path / "context.db") as reopened:
        heads = [r.context_id for r in results]
        second_model = FakeModel([ModelReply(text="A stopped"), ModelReply(text="B stopped")])
        replacement = Agent(second_model, executor.tools, BatchRunner(2))
        workbench = ContextWorkbench(reopened, replacement)
        finished = [asyncio.run(workbench.step(head)) for head in heads]
        assert all(r.done and r.steps == 2 for r in finished)
        for branch, prompt in zip(branches, second_model.calls):
            local = reopened.history(reopened.branch(branch).head_id, stop_at=base)
            assert sum(m["role"] == "user" for m in local) == 1
            assert prompt[1]["content"] == reopened.branch(branch).task
            assert prompt[-1]["role"] == "tool"
            assert json.loads(prompt[-1]["content"])["returncode"] == 0
            assert "original shared evidence" not in json.dumps(prompt)
        assert replacement.runner.records == {}  # No repeated side effects after reopening.
        arbiter = FakeModel([ModelReply(text=json.dumps({"action": "continue", "reason": "inspect next",
                                                       "question": None, "tasks": []}))])
        decision = asyncio.run(workbench.decide(base, branches, model=arbiter))
        assert reopened.node(decision.context_id)["sources"] == [r.context_id for r in finished]
        with pytest.raises(ContextNotReady):
            asyncio.run(workbench.step(finished[0].context_id))
        assert len(second_model.calls) == 2


def test_model_transport_failure_preserves_safe_turn_without_automatic_retry(tmp_path):
    class Unavailable(FakeModel):
        async def complete(self, messages):
            await super().complete(messages)
            raise ModelTransportError("timeout before any tool reply")
    model = Unavailable([ModelReply()])
    store, _, branches, executor = setup_context(tmp_path, model=model)
    with pytest.raises(ModelTransportError):
        asyncio.run(executor.step(store, store.branch(branches[0]).head_id))
    cursor = store.branch(branches[0])
    assert cursor.state == "RUNNING"
    assert store.execution(cursor.branch_id)["phase"] == "READY"
    assert store.execution(cursor.branch_id)["next_step"] == 1
    assert len(model.calls) == 1 and not executor.runner.records
    head = cursor.head_id
    store.close()
    with ContextStore(tmp_path / "context.db") as store:
        replacement = Agent(FakeModel([call(), ModelReply(text="done")]), executor.tools, BatchRunner(1))
        result = asyncio.run(replacement.step(store, head))
        assert result.steps == 1
        assert (tmp_path / "a" / "count").read_text() == "1"
        assert sum(m["role"] == "user" for m in store.history(result.context_id)) == 2  # Base + one assignment.
        result = asyncio.run(replacement.step(store, result.context_id))
        assert result.done and result.steps == 2


def test_transport_error_after_tool_intent_cannot_be_misclassified_as_safe_model_failure(tmp_path):
    class BrokenRunner:
        async def run(self, specs):
            raise ModelTransportError("failure inside a tool is not a failed model request")
    store, _, branches, executor = setup_context(tmp_path, model=FakeModel([call()]))
    executor.runner = BrokenRunner()
    with pytest.raises(ModelTransportError):
        asyncio.run(executor.step(store, store.branch(branches[0]).head_id))
    assert store.branch(branches[0]).state == "UNKNOWN"
    assert store.execution(branches[0])["phase"] == "UNKNOWN"
    store.close()


def test_safe_model_release_rejects_a_changed_context_head(tmp_path):
    store, _, branches, _ = setup_context(tmp_path)
    claim = store.claim_step(store.branch(branches[0]).head_id, 4, 2)
    store.append(branches[0], [{"role": "assistant", "content": "tool intent"}])
    with pytest.raises(ContextNotReady, match="cannot release"):
        store.release_model_step(claim)
    assert store.execution(branches[0])["phase"] == "ACTIVE"
    store.close()


def test_step_limit_belongs_to_context_not_replacement_executor(tmp_path):
    store, _, branches, first = setup_context(tmp_path, max_steps=2, model=FakeModel([call()]))
    result = asyncio.run(first.step(store, store.branch(branches[0]).head_id))
    replacement = Agent(FakeModel([call()]), first.tools, BatchRunner(1), max_steps=99)
    result = asyncio.run(replacement.step(store, result.context_id))
    assert result.state == "INCOMPLETE" and result.steps == 2 and not result.done
    assert (tmp_path / "a" / "count").read_text() == "2"
    assert store.execution(branches[0])["max_steps"] == 2
    with pytest.raises(ContextNotReady):
        asyncio.run(replacement.step(store, result.context_id))
    assert len(replacement.model.calls) == 1
    store.close()


def test_retry_budget_survives_reopening_and_does_not_leak_between_branches(tmp_path):
    store, _, branches, first = setup_context(tmp_path, max_retries=0, model=FakeModel([call("fail")]))
    result = asyncio.run(first.step(store, store.branch(branches[0]).head_id))
    assert len(store.execution(branches[0])["failures"]) == 1
    store.close()
    with ContextStore(tmp_path / "context.db") as store:
        replacement = Agent(FakeModel([call("fail"), call("fail")]), first.tools,
                            BatchRunner(2), max_retries=99)
        with pytest.raises(RetryLimitExceeded):
            asyncio.run(replacement.step(store, result.context_id))
        assert replacement.runner.records == {}
        assert store.branch(branches[0]).state == "UNKNOWN"
        other = asyncio.run(replacement.step(store, store.branch(branches[1]).head_id))
        assert other.state == "RUNNING" and other.steps == 1
        assert len(replacement.runner.records) == 1  # B still has its independent first attempt.


def test_two_callers_cannot_claim_the_same_turn_even_through_different_stores(tmp_path):
    async def run():
        entered, release = asyncio.Event(), asyncio.Event()
        class WaitingModel(FakeModel):
            async def complete(self, messages):
                entered.set()
                await release.wait()
                return await super().complete(messages)
        model = WaitingModel([call()])
        store, _, branches, executor = setup_context(tmp_path, model=model)
        old_head = store.branch(branches[0]).head_id
        task = asyncio.create_task(executor.step(store, old_head))
        await entered.wait()
        with ContextStore(tmp_path / "context.db") as second:
            current = second.branch(branches[0]).head_id
            other = Agent(FakeModel([]), executor.tools, BatchRunner(1))
            with pytest.raises(ContextNotReady, match="active or interrupted"):
                await other.step(second, current)
            assert not other.model.calls
            assert second.branch(branches[0]).state == "RUNNING"
        release.set()
        result = await task
        assert result.state == "RUNNING"
        assert (tmp_path / "a" / "count").read_text() == "1"
        assert len(model.calls) == 1
        store.close()
    asyncio.run(run())


@pytest.mark.parametrize("boundary", ["ready", "after_effect"])
def test_sigkill_resumes_only_a_committed_ready_boundary(tmp_path, boundary):
    code = """import asyncio, os, signal, sys
from pathlib import Path
from agent.context import ContextStore
from agent.loop import Agent
from agent.model import FakeModel, ModelReply, ToolCall
from agent.tools import Tool, ToolRegistry
from agent_runtime.batch import BatchRunner
root = Path(sys.argv[1]); (root / 'base').mkdir()
store = ContextStore(root / 'context.db')
base = store.create([], root / 'base')
branch = store.fork(base, 'write once', root / 'a')
tools = ToolRegistry()
tools.register(Tool('write', 'write once', lambda _: [sys.executable, '-c',
    "from pathlib import Path; p=Path('count'); p.write_text(str(int(p.read_text())+1) if p.exists() else '1')"]))
class CrashRunner(BatchRunner):
    async def run(self, specs):
        report = await super().run(specs)
        if sys.argv[2] == 'after_effect':
            os.kill(os.getpid(), signal.SIGKILL)
        return report
executor = Agent(FakeModel([ModelReply(tool_calls=[ToolCall('c', 'write', {})])]), tools, CrashRunner(1))
asyncio.run(executor.step(store, store.branch(branch).head_id))
os.kill(os.getpid(), signal.SIGKILL)
"""
    report = asyncio.run(BatchRunner(1).run([
        CommandSpec("child", [sys.executable, "-c", code, str(tmp_path), boundary], 5)]))
    assert report.records[0].result.returncode == -signal.SIGKILL
    with ContextStore(tmp_path / "context.db") as store:
        branch_id = store.db.execute("SELECT id FROM context_branches").fetchone()[0]
        branch = store.branch(branch_id)
        executor = Agent(FakeModel([ModelReply(text="finished after observing original result")]),
                         ToolRegistry(), BatchRunner(1))
        progress = store.execution(branch_id)
        if boundary == "ready":
            assert progress["phase"] == "READY" and progress["next_step"] == 2
            result = asyncio.run(executor.step(store, branch.head_id))
            assert result.done and result.steps == 2
            assert executor.model.calls[0][-1]["role"] == "tool"
        else:
            assert progress["phase"] == "ACTIVE" and progress["next_step"] == 1
            with pytest.raises(ContextNotReady, match="active or interrupted"):
                asyncio.run(executor.step(store, branch.head_id))
            assert not executor.model.calls
            # Operator may mark the interrupted branch UNKNOWN for human convergence.
            store.finish(branch_id, "UNKNOWN")
            assert store.execution(branch_id)["phase"] == "UNKNOWN"
        assert executor.runner.records == {}
        assert (tmp_path / "a" / "count").read_text() == "1"
