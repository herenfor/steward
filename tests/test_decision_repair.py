"""Protocol errors are observations for the same model context, never tool replays or successes."""
import asyncio
import json
import sys

import pytest

from agent.collaboration import ContextWorkbench, parse_decision
from agent.context import ContextStore
from agent.decision import DecisionRepairLimitExceeded
from agent.loop import Agent
from agent.model import FakeModel, ModelReply, ModelResponseError, ToolCall, parse_openai_reply
from agent.tools import Tool, ToolRegistry
from agent_runtime.batch import BatchRunner, RuntimeBug
from agent_runtime.task_state import TaskState


def data(**overrides):
    return {"action": "continue", "reason": "compared original evidence", "question": None,
            "tasks": [], **overrides}


def submission(**overrides):
    return ModelReply(text="Decision ready", tool_calls=[ToolCall("submit", "submit_decision", data(**overrides))])


def prepare(tmp_path, model, *, state="COMPLETE", runner=None):
    store = ContextStore(tmp_path / "context.db")
    (tmp_path / "base").mkdir()
    base = store.create([{"role": "user", "content": "check original evidence"}], tmp_path / "base")
    branch = store.fork(base, "implement A", tmp_path / "a")
    if state != "PENDING":
        store.start(branch)
        store.append(branch, [{"role": "assistant", "content": "branch evidence"}])
        store.finish(branch, state)
    executor = Agent(model, ToolRegistry(), runner or BatchRunner(2))
    return store, base, branch, ContextWorkbench(store, executor)


def cached(store, base, branch):
    return store.decision(base, (store.branch(branch).head_id,))


def test_read_evidence_survives_text_rejection_then_native_submission(tmp_path):
    store, base, branch, workbench = prepare(tmp_path, FakeModel([]))
    rejected = "Compared results.\n```json\n" + json.dumps(data()) + "\n```"
    model = FakeModel([ModelReply(tool_calls=[ToolCall("read", "read_context", {"context_id": base})]),
                       ModelReply(text=rejected), submission()])
    workbench.executor.model = model
    result = asyncio.run(workbench.decide(base, [branch]))
    assert result.action == "continue" and cached(store, base, branch) == result.context_id
    assert len(model.calls) == 3
    second, third = model.calls[1:]
    assert third[:len(second)] == second  # Evidence stays intact, without starting a new context.
    assert third[-2] == {"role": "assistant", "content": rejected}
    error = json.loads(third[-1]["content"])
    assert error["type"] == "decision_protocol_error" and error["decision_submitted"] is False
    assert error["retryable"] is True and "Markdown" in error["error"]
    records = list(workbench.executor.runner.records.values())
    assert len(records) == 2  # One original read and one submission validation; no repeated reads.
    assert all(r.state == TaskState.SUCCEEDED for r in records)
    assert len(workbench.executor.trace.of_kind("context_decision_error")) == 1
    assert len(workbench.executor.trace.of_kind("context_decision")) == 1
    assert asyncio.run(workbench.decide(base, [branch], model=FakeModel([]))) == result
    store.close()


@pytest.mark.parametrize("max_repairs", [0, 2])
def test_repair_limit_stops_without_committing_or_replaying(tmp_path, max_repairs):
    model = FakeModel([ModelReply(text="invalid") for _ in range(max_repairs + 2)])
    store, base, branch, workbench = prepare(tmp_path, model)
    head = store.branch(branch).head_id
    with pytest.raises(DecisionRepairLimitExceeded, match="repair limit"):
        asyncio.run(workbench.decide(base, [branch], max_repairs=max_repairs))
    assert len(model.calls) == max_repairs + 1
    assert len(workbench.executor.trace.of_kind("context_decision_error")) == max_repairs + 1
    assert workbench.executor.trace.events[-1].payload["feedback"]["retryable"] is False
    assert store.branch(branch).head_id == head and store.branch(branch).state == "COMPLETE"
    assert cached(store, base, branch) is None and workbench.executor.runner.records == {}
    # An explicit later request can submit; the exhausted attempt never committed a fake decision.
    result = asyncio.run(workbench.decide(base, [branch], model=FakeModel([submission()])))
    assert cached(store, base, branch) == result.context_id
    store.close()


def test_total_model_budget_also_bounds_repairs(tmp_path):
    model = FakeModel([ModelReply(text="invalid") for _ in range(3)])
    store, base, branch, workbench = prepare(tmp_path, model)
    with pytest.raises(RuntimeError, match="decision budget"):
        asyncio.run(workbench.decide(base, [branch], max_steps=2, max_repairs=99))
    assert len(model.calls) == 2 and cached(store, base, branch) is None
    assert workbench.executor.trace.events[-1].payload["feedback"]["retryable"] is False
    store.close()


def test_unknown_outcome_is_a_correctable_policy_error_not_permission_to_continue(tmp_path):
    model = FakeModel([submission(), submission(action="ask_user", question="Please verify the unknown effect")])
    store, base, branch, workbench = prepare(tmp_path, model, state="UNKNOWN")
    result = asyncio.run(workbench.decide(base, [branch]))
    assert result.action == "ask_user"
    assert "human review" in json.loads(model.calls[1][-1]["content"])["error"]
    assert store.branch(branch).state == "UNKNOWN"
    store.close()


@pytest.mark.parametrize("kind", ["unsupported", "mixed", "duplicate_ids"])
def test_invalid_call_batch_is_rejected_without_running_any_of_it(tmp_path, kind):
    store, base, branch, workbench = prepare(tmp_path, FakeModel([]))
    if kind == "unsupported":
        calls = [ToolCall("bad", "run_shell", {})]
    elif kind == "mixed":
        calls = [ToolCall("submit", "submit_decision", data()),
                 ToolCall("read", "read_context", {"context_id": base})]
    else:
        calls = [ToolCall("dup", "read_context", {"context_id": base}),
                 ToolCall("dup", "read_context", {"context_id": base})]
    model = FakeModel([ModelReply(tool_calls=calls), submission()])
    workbench.executor.model = model
    asyncio.run(workbench.decide(base, [branch]))
    assert len(workbench.executor.runner.records) == 1  # Only the corrected submission ran.
    prompt = model.calls[1]
    assert json.loads(prompt[-1]["content"])["decision_submitted"] is False
    if kind == "duplicate_ids":
        assert prompt[-1]["role"] == "user"
        assert not any(m.get("tool_calls") for m in prompt)  # Invalid envelopes cannot poison the next request.
    else:
        observations = [m for m in prompt if m["role"] == "tool"]
        assert [m["tool_call_id"] for m in observations] == [c.call_id for c in calls]
    store.close()


def test_malformed_adapter_response_reaches_model_as_feedback(tmp_path):
    class MalformedOnce(FakeModel):
        async def complete(self, messages):
            reply = await super().complete(messages)
            if len(self.calls) == 1:
                return parse_openai_reply({"choices": [{"finish_reason": "tool_calls", "message": {
                    "role": "assistant", "content": None, "tool_calls": [{"id": "bad", "type": "function",
                    "function": {"name": "submit_decision", "arguments": "{broken"}}]}}]})
            return reply
    model = MalformedOnce([ModelReply(), submission()])
    store, base, branch, workbench = prepare(tmp_path, model)
    asyncio.run(workbench.decide(base, [branch]))
    assert len(model.calls) == 2 and model.calls[1][-1]["role"] == "user"
    error = json.loads(model.calls[1][-1]["content"])
    assert "Invalid chat completion response" in error["error"]
    assert "property name" in error["error"]
    store.close()


@pytest.mark.parametrize("error", [RuntimeBug("runtime bug"),
    ExceptionGroup("runtime", [RuntimeBug("untrusted records")]), asyncio.CancelledError()])
def test_runtime_failures_and_cancellation_propagate_without_model_correction(tmp_path, error):
    class BrokenRunner:
        async def run(self, specs):
            raise error
    model = FakeModel([submission()])
    store, base, branch, workbench = prepare(tmp_path, model, runner=BrokenRunner())
    with pytest.raises(type(error)) as caught:
        asyncio.run(workbench.decide(base, [branch]))
    assert caught.value is error and len(model.calls) == 1
    assert not workbench.executor.trace.of_kind("context_decision_error")
    assert cached(store, base, branch) is None
    store.close()


def test_transport_failure_is_not_misreported_as_invalid_model_output(tmp_path):
    error = RuntimeError("Model HTTP request failed or timed out")
    class Unavailable(FakeModel):
        async def complete(self, messages):
            await super().complete(messages)
            raise error
    model = Unavailable([ModelReply()])
    store, base, branch, workbench = prepare(tmp_path, model)
    with pytest.raises(RuntimeError) as caught:
        asyncio.run(workbench.decide(base, [branch]))
    assert caught.value is error and len(model.calls) == 1
    assert not workbench.executor.trace.of_kind("context_decision_error")
    store.close()


def test_storage_failure_is_not_sent_to_model_for_repair(tmp_path, monkeypatch):
    model = FakeModel([submission()])
    store, base, branch, workbench = prepare(tmp_path, model)
    def broken(*args):
        raise OSError("disk failure")
    monkeypatch.setattr(store, "converge", broken)
    with pytest.raises(OSError, match="disk failure"):
        asyncio.run(workbench.decide(base, [branch]))
    assert len(model.calls) == 1 and not workbench.executor.trace.of_kind("context_decision_error")
    store.close()


def test_correcting_decision_does_not_replay_implementation_side_effect(tmp_path):
    store, base, branch, workbench = prepare(tmp_path, FakeModel([]), state="PENDING")
    tools = ToolRegistry()
    tools.register(Tool("increment", "increment once", lambda _: [sys.executable, "-c",
        "from pathlib import Path; p=Path('count'); p.write_text(str(int(p.read_text())+1) if p.exists() else '1')"]))
    workbench.executor.tools = tools
    workbench.executor.model = FakeModel([ModelReply(tool_calls=[ToolCall("write", "increment", {})]),
                                         ModelReply(text="implemented once")])
    asyncio.run(workbench.implement([branch]))
    head = store.branch(branch).head_id
    arbiter = FakeModel([ModelReply(text="analysis without submission"), submission()])
    asyncio.run(workbench.decide(base, [branch], model=arbiter))
    assert (tmp_path / "a" / "count").read_text() == "1"
    assert store.branch(branch).head_id == head
    assert len(workbench.executor.runner.records) == 2  # One write, one validation.
    store.close()


def test_ambiguous_duplicate_json_field_is_rejected_and_can_be_corrected(tmp_path):
    invalid = '{"action":"ask_user", "action":"continue", "reason":"x", "question":null, "tasks":[]}'
    with pytest.raises(ModelResponseError, match="duplicate JSON field"):
        parse_decision(invalid)
    model = FakeModel([ModelReply(text=invalid), ModelReply(text=json.dumps(data()))])
    store, base, branch, workbench = prepare(tmp_path, model)
    result = asyncio.run(workbench.decide(base, [branch]))
    assert result.action == "continue" and "duplicate JSON field" in model.calls[1][-1]["content"]
    store.close()


@pytest.mark.parametrize("invalid, expected", [
    ({"action": "done"}, "action"), ({"reason": " "}, "reason"),
    ({"action": "ask_user"}, "question"), ({"question": "unused"}, "null"),
    ({"action": "fork"}, "tasks"), ({"tasks": [1]}, "strings"),
    ({"context": "legacy summary"}, "unexpected"),
])
def test_native_invalid_submission_gets_matching_tool_feedback_then_commits_once(tmp_path, invalid, expected):
    model = FakeModel([submission(**invalid), submission()])
    store, base, branch, workbench = prepare(tmp_path, model)
    result = asyncio.run(workbench.decide(base, [branch]))
    prompt = model.calls[1]
    assert prompt[-2]["tool_calls"][0]["id"] == prompt[-1]["tool_call_id"] == "submit"
    error = json.loads(prompt[-1]["content"])
    assert prompt[-1]["role"] == "tool" and expected in error["error"]
    assert cached(store, base, branch) == result.context_id
    assert [r.state for r in workbench.executor.runner.records.values()] == [TaskState.FAILED, TaskState.SUCCEEDED]
    original = workbench.executor.trace.of_kind("context_decision_model")[0]
    assert json.loads(original.payload["tool_call_details"][0]["arguments"]) == data(**invalid)
    store.close()
