"""单会话保留原始消息；旧压缩策略已移除，不能静默丢弃旧检查点内容。"""
import asyncio
import json

import pytest

from agent.loop import Agent
from agent.model import FakeModel, ModelReply, ToolCall
from agent.session import Session
from agent.tools import Tool, ToolRegistry
from agent_runtime.batch import BatchRunner


def test_single_run_preserves_tool_rounds_without_automatic_summary():
    tools = ToolRegistry()
    tools.register(Tool("echo", "echo", lambda _: ["echo", "original evidence"]))
    model = FakeModel([ModelReply(tool_calls=[ToolCall(f"c{i}", "echo", {})]) for i in range(6)]
                      + [ModelReply(text="done")])
    result = asyncio.run(Agent(model, tools, BatchRunner(1), max_steps=7).run("original task"))
    assert result.done
    history = model.calls[-1]
    assert len(history) == 13
    assert history[0] == {"role": "user", "content": "original task"}
    for index, message in enumerate(history):
        if message["role"] == "tool":
            assert history[index - 1]["tool_calls"][0]["id"] == message["tool_call_id"]
            assert json.loads(message["content"])["stdout_tail"] == "original evidence\n"


def test_checkpoint_roundtrip_preserves_messages_and_retry_counters():
    session = Session("task")
    session.add_step([{"role": "assistant", "content": "original"}])
    session.failures = {"signature": 2}
    restored = Session.restore(json.loads(json.dumps(session.snapshot())))
    assert restored.messages == session.messages
    assert restored.failures == {"signature": 2}
    assert set(session.snapshot()) == {"task", "rounds", "failures"}


@pytest.mark.parametrize("legacy", [{"summary": "earlier facts"},
                                     {"prefix": [{"role": "user", "content": "inherited"}]}])
def test_legacy_compressed_or_inherited_checkpoint_requires_migration(legacy):
    snapshot = {"task": "task", "rounds": [], "failures": {}, **legacy}
    with pytest.raises(ValueError, match="explicit migration"):
        Session.restore(snapshot)


def test_uncompressed_legacy_checkpoint_keeps_original_messages():
    snapshot = {"task": "task", "rounds": [[{"role": "assistant", "content": "original"}]],
                "failures": {}, "prefix": [], "summary": "", "recent_steps": 4, "summary_chars": 2048}
    assert Session.restore(snapshot).messages[-1]["content"] == "original"
