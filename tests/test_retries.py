import asyncio
import sys

import pytest

from agent.job import Job
from agent.loop import Agent, RetryLimitExceeded
from agent.model import FakeModel, ModelReply, ToolCall
from agent.tools import Tool, ToolRegistry
from agent_runtime.batch import BatchRunner, RuntimeBug


def fail_tools():
    tools = ToolRegistry()
    tools.register(Tool("fail", "fail", lambda _: [sys.executable, "-c", "raise SystemExit(3)"]))
    return tools


def retry_reply(index):
    return ModelReply(tool_calls=[ToolCall(f"c{index}", "fail", {})])


@pytest.mark.parametrize("limit", [0, 2])
def test_failed_tool_has_bounded_model_requested_retries(limit):
    runner = BatchRunner(1)
    model = FakeModel([retry_reply(i) for i in range(limit + 2)])
    with pytest.raises(RetryLimitExceeded):
        asyncio.run(Agent(model, fail_tools(), runner, max_retries=limit).run("fail"))
    assert len(runner.records) == limit + 1
    assert len(model.calls) == limit + 2
    assert '"state": "FAILED"' in model.calls[-1][-1]["content"]


@pytest.mark.parametrize("grouped", [False, True])
def test_runtime_bug_propagates_unchanged_without_model_retry(grouped):
    error = RuntimeBug("untrustworthy runtime records")
    if grouped:
        error = ExceptionGroup("runtime", [error])
    class BrokenRunner:
        calls = 0
        async def run(self, specs):
            self.calls += 1
            raise error
    runner = BrokenRunner()
    model = FakeModel([retry_reply(1), ModelReply(text="must not reach")])
    with pytest.raises(type(error)) as caught:
        asyncio.run(Agent(model, fail_tools(), runner).run("fail"))
    assert caught.value is error
    assert runner.calls == len(model.calls) == 1


def test_retry_budget_survives_checkpoint_restore(tmp_path):
    with Job(tmp_path / "job.db", "run") as job:
        first = Agent(FakeModel([retry_reply(1)]), fail_tools(), BatchRunner(1),
                      job=job, max_steps=1, max_retries=0)
        assert not asyncio.run(first.run("fail")).done
    with Job(tmp_path / "job.db", "run") as job:
        runner = BatchRunner(1)
        with pytest.raises(RetryLimitExceeded):
            asyncio.run(Agent(FakeModel([retry_reply(2)]), fail_tools(), runner,
                              job=job, max_retries=0).run("fail"))
        assert runner.records == {}


def test_parallel_retry_requests_cannot_exceed_remaining_budget():
    runner = BatchRunner(2)
    model = FakeModel([retry_reply(1), ModelReply(tool_calls=[
        ToolCall("retry-a", "fail", {}), ToolCall("retry-b", "fail", {}),
    ])])
    with pytest.raises(RetryLimitExceeded):
        asyncio.run(Agent(model, fail_tools(), runner, max_retries=1).run("fail"))
    assert len(runner.records) == 1  # 预算不够时，整个新批次在执行前拒绝。


def test_argument_key_order_does_not_reset_retry_budget():
    runner = BatchRunner(1)
    model = FakeModel([
        ModelReply(tool_calls=[ToolCall("first", "fail", {"a": 1, "b": 2})]),
        ModelReply(tool_calls=[ToolCall("second", "fail", {"b": 2, "a": 1})]),
    ])
    with pytest.raises(RetryLimitExceeded):
        asyncio.run(Agent(model, fail_tools(), runner, max_retries=0).run("fail"))
    assert len(runner.records) == 1


def test_timeout_also_counts_as_a_failed_attempt():
    tools = ToolRegistry()
    tools.register(Tool("slow", "slow", lambda _: [sys.executable, "-c", "import time; time.sleep(10)"],
                        timeout=0.02))
    runner = BatchRunner(1)
    model = FakeModel([ModelReply(tool_calls=[ToolCall(f"c{i}", "slow", {})]) for i in range(2)])
    with pytest.raises(RetryLimitExceeded):
        asyncio.run(Agent(model, tools, runner, max_retries=0).run("timeout"))
    assert len(runner.records) == 1
    assert '"state": "TIMEOUT"' in model.calls[-1][-1]["content"]
