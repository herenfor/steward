"""Agent 循环的端到端测试：FakeModel 说「跑这条命令」，真的经过 BatchRunner 执行，
结果再回填给模型。检查的是循环有没有把执行层的原话如实带回去。
"""
import asyncio
import json
import pytest

from agent.loop import Agent
from agent.model import FakeModel, ModelReply, ToolCall
from agent.tools import Tool, ToolRegistry
from agent.trace import Trace
from agent.trace import SQLiteTrace
from agent.job import Job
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
    observation = json.loads(model.calls[1][-1]["content"])
    assert observation["state"] == "SUCCEEDED"
    assert observation["returncode"] == 0
    assert observation["stdout_tail"] == "hello\n"
    assert [e.kind for e in trace.events] == ["model_request", "model_response", "model", "tool_request",
                                            "tool_started", "tool", "model_request", "model_response", "model", "result"]
    assert runner.records["s1-c1"].state.name == "SUCCEEDED"


def test_failed_command_is_reported_not_hidden():
    result, model, _, _ = run_agent([
        ModelReply(tool_calls=[ToolCall("c1", "fail", {"code": 3})]),
        ModelReply(text="命令失败了"),
    ])
    assert result.done is True
    # 失败要如实出现在模型看到的上下文里，而不是被当成成功
    observation = json.loads(model.calls[1][-1]["content"])
    assert observation["state"] == "FAILED"
    assert observation["returncode"] == 3


def test_no_tool_call_means_done_in_one_step():
    result, model, trace, _ = run_agent([ModelReply(text="不用工具")])
    assert result.done is True
    assert result.steps == 1
    assert len(model.calls) == 1
    assert [e.kind for e in trace.events] == ["model_request", "model_response", "model", "result"]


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


def test_native_tool_history_preserves_ids_arguments_and_individual_results():
    _, model, _, _ = run_agent([
        ModelReply(text="执行两个工具", tool_calls=[
            ToolCall("ok", "echo", {"text": "hello"}), ToolCall("bad", "fail", {"code": 3}),
        ]),
        ModelReply(text="done"),
    ])
    # 防止调用 ID 丢失，或把一批结果串给错误的工具调用。
    history = model.calls[1]
    assert len(history) == 4
    assistant = history[1]
    assert assistant["role"] == "assistant"
    assert assistant["content"] == "执行两个工具"
    assert [(c["id"], c["type"], c["function"]["name"], json.loads(c["function"]["arguments"]))
            for c in assistant["tool_calls"]] == [
        ("ok", "function", "echo", {"text": "hello"}),
        ("bad", "function", "fail", {"code": 3}),
    ]
    assert [m["role"] for m in history[2:]] == ["tool", "tool"]
    assert [m["tool_call_id"] for m in history[2:]] == ["ok", "bad"]
    first, second = [json.loads(m["content"]) for m in history[2:]]
    assert (first["task_id"], first["state"]) == ("s1-ok", "SUCCEEDED")
    assert (second["task_id"], second["state"], second["returncode"]) == ("s1-bad", "FAILED", 3)


def test_tool_definitions_expose_registered_parameter_schema():
    tools = make_tools()
    parameters = {"type": "object", "properties": {"text": {"type": "string"}}, "required": ["text"]}
    tools.register(Tool("say", "输出文字", lambda a: ["echo", a["text"]], parameters=parameters))
    definitions = tools.definitions()
    assert [d["function"]["name"] for d in definitions] == ["echo", "fail", "say"]
    assert definitions[-1] == {"type": "function", "function": {
        "name": "say", "description": "输出文字", "parameters": parameters,
    }}
    assert tools.build("say", {"text": "hello"}, "test").argv == ["echo", "hello"]


@pytest.mark.parametrize("limits", [{"max_steps": 0}, {"max_retries": -1}])
def test_invalid_loop_limits_are_rejected(limits):
    with pytest.raises(ValueError):
        Agent(FakeModel([]), make_tools(), BatchRunner(1), **limits)


def test_trace_and_job_cannot_belong_to_different_runs(tmp_path):
    with SQLiteTrace(tmp_path / "state.db", "trace-run") as trace, Job(tmp_path / "state.db", "job-run") as job:
        with pytest.raises(ValueError, match="same run_id"):
            Agent(FakeModel([]), make_tools(), BatchRunner(1), trace=trace, job=job)
