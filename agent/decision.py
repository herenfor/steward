"""Convergence protocol: strict validation, explicit submission and model-visible repair."""
from __future__ import annotations

import json

from agent_runtime.batch import TaskSpec
from agent_runtime.task_state import TaskState

from .context_tools import DECISION_TOOLS, _definition
from .loop import assistant_message
from .model import ModelResponseError
from .packet import digest, encode


class DecisionRepairLimitExceeded(ModelResponseError):
    """No decision was committed after the allowed protocol corrections."""


SUBMIT_DECISION = _definition("submit_decision", {
    "action": {"type": "string", "enum": ["continue", "fork", "ask_user"]},
    "reason": {"type": "string", "minLength": 1},
    "question": {"type": ["string", "null"]},
    "tasks": {"type": "array", "items": {"type": "string", "minLength": 1}},
}, ["action", "reason", "question", "tasks"])
SUBMIT_DECISION["function"]["description"] = (
    "Submit the final convergence decision. Call alone, after inspecting evidence. "
    "UNKNOWN branches require ask_user. No files are merged by this submission.")
CONVERGENCE_TOOLS = [*DECISION_TOOLS, SUBMIT_DECISION]


def validate_decision(data, *, unknown: bool = False) -> dict:
    if not isinstance(data, dict):
        raise ModelResponseError("decision must be a JSON object")
    expected = {"action", "reason", "question", "tasks"}
    if set(data) != expected:
        raise ModelResponseError(f"decision fields: missing={sorted(expected - data.keys())}, "
                                 f"unexpected={sorted(data.keys() - expected)}")
    if not isinstance(data["action"], str) or data["action"] not in {"continue", "fork", "ask_user"}:
        raise ModelResponseError("action must be continue, fork, or ask_user")
    if not isinstance(data["reason"], str) or not data["reason"].strip():
        raise ModelResponseError("reason must be a nonempty string")
    question, tasks = data["question"], data["tasks"]
    if data["action"] == "ask_user":
        if not isinstance(question, str) or not question.strip():
            raise ModelResponseError("ask_user requires a nonempty question")
    elif question is not None:
        raise ModelResponseError("question must be null unless action is ask_user")
    if not isinstance(tasks, list) or any(not isinstance(t, str) or not t.strip() for t in tasks):
        raise ModelResponseError("tasks must be an array of nonempty strings")
    if bool(tasks) != (data["action"] == "fork"):
        raise ModelResponseError("fork requires nonempty tasks; other actions require tasks=[]")
    if unknown and data["action"] != "ask_user":
        raise ModelResponseError("unknown branch outcomes require human review: submit ask_user with a question")
    return {**data, "tasks": tuple(tasks)}


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate JSON field: {key}")
        result[key] = value
    return result


def parse_decision(text: str, *, unknown: bool = False) -> dict:
    try:
        data = json.loads(text, object_pairs_hook=_unique_object)
    except (ValueError, TypeError) as exc:
        raise ModelResponseError(f"Invalid convergence decision JSON: {exc}. "
                                 "Do not include prose or Markdown fences; use submit_decision.") from exc
    return validate_decision(data, unknown=unknown)


def validate_calls(reply) -> None:
    ids = set()
    for call in reply.tool_calls:
        if not isinstance(call.call_id, str) or not call.call_id.strip() or call.call_id in ids:
            raise ModelResponseError("tool calls require distinct nonempty string IDs")
        if not isinstance(call.name, str) or not call.name.strip() or not isinstance(call.arguments, dict):
            raise ModelResponseError("tool calls require a name and a JSON object of arguments")
        try:
            json.dumps(call.arguments, allow_nan=False)
        except (TypeError, ValueError) as exc:
            raise ModelResponseError(f"tool arguments must be finite JSON: {exc}") from exc
        ids.add(call.call_id)


async def submit(reply, runner, namespace: str, *, unknown: bool, trace=None, scope=None) -> dict:
    call = reply.tool_calls[0]
    async def validate():
        return validate_decision(call.arguments, unknown=unknown)
    task_id = f"{namespace}-{call.call_id}"
    if trace is not None:
        trace.record("tool_request", **(scope or {}), task_id=task_id, call_id=call.call_id,
                     name=call.name, arguments_sha256=digest(encode(call.arguments)), prior_failures=None)
    report = await runner.run([TaskSpec(task_id, validate, 5)])
    record = report.records[0]
    if trace is not None:
        trace.record("tool_outcome", **(scope or {}), task_id=task_id, state=record.state.value,
                     cleanup=record.cleanup.value if record.cleanup else None)
    if record.state == TaskState.SUCCEEDED:
        return record.result
    if isinstance(record.error, ModelResponseError):
        raise record.error
    raise RuntimeError(f"decision validation task ended unexpectedly: {record.state.value}") from record.error


def feedback(messages: list[dict], reply, error: ModelResponseError, *, retryable: bool) -> dict:
    """Only well-formed native envelopes can be sent back to a provider."""
    observation = {"type": "decision_protocol_error", "error": str(error),
                   "decision_submitted": False, "retryable": retryable,
                   "instruction": "Reuse the evidence already read. Correct the rejected response and "
                       "call submit_decision alone with action, reason, question and tasks. "
                       "Alternatively return exactly one valid decision JSON object, without prose or fences. "
                       "No branch implementation or previous tool execution will be replayed."}
    native = False
    if reply is not None:
        try:
            validate_calls(reply)
            native = bool(reply.tool_calls)
        except ModelResponseError:
            pass
        if native:
            messages.append(assistant_message(reply))
        else:
            rejected = reply.text
            if reply.tool_calls:
                rejected += "\nRejected tool envelope: " + repr(reply.tool_calls)
            messages.append({"role": "assistant", "content": rejected})
    content = json.dumps(observation, ensure_ascii=False)
    if native:
        for call in reply.tool_calls:
            messages.append({"role": "tool", "tool_call_id": call.call_id, "content": content})
    else:
        messages.append({"role": "user", "content": content})
    return observation
