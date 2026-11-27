"""Coordination proposals carry natural replies and explicit, bounded execution changes."""
import json

from .context_tools import _definition
from .decision import _unique_object, validate_calls
from .loop import assistant_message
from .model import ModelResponseError


ACTION_FIELDS = {"task", "expected_head", "action", "reason", "assignment", "context_ids", "tools"}
SUBMIT_PLAN = _definition("submit_plan", {
    "reply": {"type": "string", "minLength": 1},
    "actions": {"type": "array", "items": {"type": "object", "additionalProperties": False,
        "properties": {"task": {"type": "string"}, "expected_head": {"type": "string"},
            "action": {"type": "string", "enum": ["continue", "wait", "recompose"]},
            "reason": {"type": "string"}, "assignment": {"type": ["string", "null"]},
            "context_ids": {"type": "array", "items": {"type": "string"}},
            "tools": {"type": "array", "items": {"type": "string"}}}, "required": sorted(ACTION_FIELDS)}},
}, ["reply", "actions"])
SUBMIT_PLAN["function"]["description"] = (
    "Submit your natural reply and coordination proposal ALONE. This does not execute work. "
    "Use actions=[] for conversation without execution changes. Cite source IDs for relevant evidence.")


def validate(data, snapshot, allowed):
    if not isinstance(data, dict) or data.keys() != {"reply", "actions"}:
        raise ModelResponseError("proposal requires exactly reply and actions")
    if not isinstance(data["reply"], str) or not data["reply"].strip() or not isinstance(data["actions"], list):
        raise ModelResponseError("reply must be nonempty text and actions must be an array")
    tasks = {task["name"]: task for task in snapshot["tasks"]}
    seen = set()
    for action in data["actions"]:
        if not isinstance(action, dict) or action.keys() != ACTION_FIELDS:
            raise ModelResponseError("each action requires " + ", ".join(sorted(ACTION_FIELDS)))
        if not isinstance(action["task"], str) or action["task"] not in tasks or action["task"] in seen:
            raise ModelResponseError("actions must name distinct approved tasks")
        seen.add(action["task"])
        task = tasks[action["task"]]
        if task["state"] != "RUNNING" or not task["execution"] or task["execution"]["phase"] not in {"READY", "WAITING"}:
            raise ModelResponseError("task is not at a safe coordination boundary; do not submit changes to it")
        if action["expected_head"] != task["head_context_id"]:
            raise ModelResponseError("expected_head must match the observed current task head")
        if action["action"] not in ("continue", "wait", "recompose"):
            raise ModelResponseError("unsupported coordination action")
        if not isinstance(action["reason"], str) or not action["reason"].strip():
            raise ModelResponseError("action requires a nonempty reason")
        for field in ("context_ids", "tools"):
            values = action[field]
            if not isinstance(values, list) or any(not isinstance(v, str) or not v for v in values) or len(set(values)) != len(values):
                raise ModelResponseError(f"{field} must contain distinct nonempty strings")
        if not set(action["context_ids"]) <= allowed:
            raise ModelResponseError("proposal references context outside the dialogue's approved scope")
        if not set(action["tools"]) <= set(task["allowed_tools"]):
            raise ModelResponseError("proposal requests tools outside this task's approved capabilities")
        if action["action"] == "recompose":
            if not set(task.get("required_verifiers", ())) <= set(action["tools"]):
                raise ModelResponseError("recompose must retain tools required by the verification gate")
            if not isinstance(action["assignment"], str) or not action["assignment"].strip():
                raise ModelResponseError("recompose requires the updated assignment")
        elif action["assignment"] is not None or action["tools"]:
            raise ModelResponseError("continue and wait require assignment=null and tools=[]")
    return data


def parse(reply, snapshot, allowed):
    validate_calls(reply)
    if reply.tool_calls:
        if len(reply.tool_calls) != 1 or reply.tool_calls[0].name != "submit_plan":
            raise ModelResponseError("submit_plan must be called alone")
        data = reply.tool_calls[0].arguments
    else:
        try:
            data = json.loads(reply.text, object_pairs_hook=_unique_object)
        except (ValueError, TypeError) as error:
            raise ModelResponseError("submit a plan with submit_plan, or return exactly one plan JSON object") from error
    return validate(data, snapshot, allowed)


def feedback(messages, reply, error):
    observation = {"type": "coordination_protocol_error", "error": str(error), "applied": False,
                   "instruction": "Reuse evidence and correct the proposal with submit_plan alone. No work has executed."}
    native = False
    if reply is not None:
        try:
            validate_calls(reply)
            native = bool(reply.tool_calls)
        except ModelResponseError:
            pass
        messages.append(assistant_message(reply) if native else {"role": "assistant", "content": reply.text})
    if native:
        messages.extend({"role": "tool", "tool_call_id": call.call_id, "content": json.dumps(observation)}
                        for call in reply.tool_calls)
    else:
        messages.append({"role": "user", "content": json.dumps(observation)})
    return observation
