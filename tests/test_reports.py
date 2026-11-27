import asyncio
import json
from types import SimpleNamespace

from agent.loop import Agent, format_report
from agent.model import FakeModel, ModelReply, ToolCall
from agent.tools import Tool, ToolRegistry
from agent_runtime.batch import BatchReport
from agent_runtime.task_state import Cleanup, TaskRecord, TaskState


def record(state, cleanup, rc, stdout=b""):
    rec = TaskRecord("s1-c1", 1)
    rec.transition(TaskState.RUNNING)
    rec.transition(state, cleanup=cleanup,
                   result=SimpleNamespace(returncode=rc, stdout=stdout, stderr=b""))
    return rec


def test_command_failure_and_incomplete_cleanup_reach_model_as_distinct_facts():
    received = []
    for rec in [record(TaskState.FAILED, Cleanup.DONE, 3),
                record(TaskState.SUCCEEDED, Cleanup.INCOMPLETE, 0)]:
        class Runner:
            async def run(self, specs):
                return BatchReport({}, [rec])
        tools = ToolRegistry()
        tools.register(Tool("echo", "echo", lambda _: ["echo"]))
        model = FakeModel([ModelReply(tool_calls=[ToolCall("c1", "echo", {})]), ModelReply(text="done")])
        asyncio.run(Agent(model, tools, Runner()).run("test"))
        received.append(json.loads(model.calls[1][-1]["content"]))
    assert (received[0]["state"], received[0]["cleanup"], received[0]["returncode"]) == (
        "FAILED", "DONE", 3)
    assert (received[1]["state"], received[1]["cleanup"], received[1]["returncode"]) == (
        "SUCCEEDED", "INCOMPLETE", 0)


def test_output_is_a_bounded_tail_with_replacement_for_non_utf8():
    rec = record(TaskState.SUCCEEDED, Cleanup.DONE, 0, b"head" + b"x" * 5000 + b"\xffend")
    payload = json.loads(format_report(BatchReport({}, [rec])))[0]
    assert payload["stdout_tail"] == "x" * 4092 + "\ufffdend"
    assert "head" not in payload["stdout_tail"]
    assert payload["elapsed"] >= 0
