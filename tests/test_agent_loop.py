"""Agent 循环的端到端测试：FakeModel 说「跑这条命令」，真的经过 BatchRunner 执行，
结果再回填给模型。检查的是循环有没有把执行层的原话如实带回去。
"""
import asyncio

from agent.loop import Agent
from agent.model import FakeModel, ModelReply, ToolCall
from agent.tools import Tool, ToolRegistry
from agent.trace import Trace
from agent_runtime.batch import BatchRunner


def make_tools():
    tools = ToolRegistry()
    tools.register(Tool("echo", "打印一段文字", lambda a: ["echo", a["text"]], timeout=5))
    tools.register(Tool("fail", "以指定退出码结束", lambda a: ["sh", "-c", f"exit {a['code']}"], timeout=5))
    return tools


def run_agent(replies, task="测试任务", max_steps=10):
    model = FakeModel(replies)
    trace = Trace()
    runner = BatchRunner(max_concurrency=2)
    agent = Agent(model, make_tools(), runner, trace=trace, max_steps=max_steps)
    result = asyncio.run(asyncio.wait_for(agent.run(task), 20))
    return result, model, trace, runner


def test_model_can_run_a_command_then_finish():
    result, model, trace, runner = run_agent([
        ModelReply(tool_calls=[ToolCall("c1", "echo", {"text": "hello"})]),
        ModelReply(text="做完了"),
    ])
    assert result.done is True
    assert result.text == "做完了"
    assert result.steps == 2
    assert len(model.calls) == 2
    # 第二次调用模型时，上下文里必须带着执行结果
    assert "SUCCEEDED" in model.calls[1][-1]["content"]
    assert "returncode=0" in model.calls[1][-1]["content"]
    assert [e.kind for e in trace.events] == ["model", "tool", "model"]
    assert runner.records["s1-c1"].state.name == "SUCCEEDED"


def test_failed_command_is_reported_not_hidden():
    result, model, _, _ = run_agent([
        ModelReply(tool_calls=[ToolCall("c1", "fail", {"code": 3})]),
        ModelReply(text="命令失败了"),
    ])
    assert result.done is True
    # 失败要如实出现在模型看到的上下文里，而不是被当成成功
    assert "FAILED" in model.calls[1][-1]["content"]
    assert "returncode=3" in model.calls[1][-1]["content"]


def test_no_tool_call_means_done_in_one_step():
    result, model, trace, _ = run_agent([ModelReply(text="不用工具")])
    assert result.done is True
    assert result.steps == 1
    assert len(model.calls) == 1
    assert [e.kind for e in trace.events] == ["model"]


def test_max_steps_stops_a_loop_that_never_finishes():
    replies = [ModelReply(tool_calls=[ToolCall(f"c{i}", "echo", {"text": str(i)})]) for i in range(5)]
    result, model, _, _ = run_agent(replies, max_steps=3)
    assert result.done is False
    assert result.steps == 3
    assert len(model.calls) == 3


def test_unknown_tool_is_an_error():
    try:
        run_agent([ModelReply(tool_calls=[ToolCall("c1", "rm_rf", {})])])
    except KeyError as exc:
        assert "rm_rf" in str(exc)
    else:
        raise AssertionError("没注册的工具应该报错")
