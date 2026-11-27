"""The human-facing agent reads scoped evidence and proposes changes; it never implements tasks."""
from __future__ import annotations

import json
import uuid
from pathlib import Path

from agent_runtime.batch import TaskSpec

from .context_tools import ContextReader, DECISION_TOOLS, _definition
from .dialogue_protocol import SUBMIT_PLAN, feedback, parse
from .dialogue_store import Dialogue, StaleIntent
from .model import ModelResponseError
from .observation import complete
from .packet import ContextPacket, digest, encode
from .trace import Trace


INSTRUCTIONS = """You are the user's conversational contact for ongoing work. Understand their intent,
explain relevant progress, ask clarifying questions when needed, and propose task arrangements.
You NEVER implement, edit, run tests or execute commands. You have only read-only evidence tools
and submit_plan. No execution changes happen until the host validates and applies your proposal.
Read active task files with read_file(branch_id=the task name, path=...). Provide exactly one workspace selector.
Your reply should be normal conversation in the user's language; don't claim changes already applied.
Keep the reply concise and use the user's everyday task names. Unless explicitly requested,
keep context IDs, internal task keys, execution phases, step counters, tool names and raw diagnostics
out of the conversational reply. Put technical references in the structured proposal instead.
Use continue to keep a task and deliver the user's input, wait to pause only the affected task,
and recompose to create a fresh execution context with an UPDATED assignment and current artifacts.
Other tasks may continue independently. Select only affected tasks; don't broadcast every opinion.
For recompose, make assignment self-contained about current intent and retained constraints.
Cite relevant original context_ids; old goals/opinions and old passing checks may be superseded.
Don't assume related work failed or must be redone. Read evidence when needed.
Use only approved task names and tools. expected_head must match the observed boundary.
The current user input is always linked to execution changes; don't paraphrase it as the only source.
Call submit_plan ALONE with reply and actions. Each action needs task, expected_head, action,
reason, assignment, context_ids, tools. For continue/wait use assignment=null and tools=[].
For conversation only, use actions=[]. Plain text alone is not a submitted proposal.
If a protocol error is returned, correct it using evidence already read.
"""


class DialogueReader(ContextReader):
    def __init__(self, dialogue, snapshot, *, trace, scope):
        self.dialogue, self.snapshot = dialogue, snapshot
        branches = [dialogue.store.branch(task["execution_id"]) for task in snapshot["tasks"]]
        super().__init__(dialogue.store, snapshot["intent_context_id"], branches, trace=trace, scope=scope)
        for context_id in dialogue.allowed(snapshot):
            self.allowed.add(context_id)
            self.workspaces[context_id] = Path(dialogue.store.links(context_id)["workspace"])
        for task in snapshot["tasks"]:
            self.workspaces[task["name"]] = dialogue.store.branch(task["execution_id"]).workspace
            self.workspace_contexts[task["name"]] = task["head_context_id"]

    def spec(self, name, arguments, task_id):
        if name != "inspect_task":
            if name not in {"read_context", "read_file"}:
                raise ModelResponseError("tool is not available to the conversational contact")
            return super().spec(name, arguments, task_id)
        async def inspect():
            if arguments.keys() != {"task"}:
                raise ValueError("inspect_task requires exactly a task name")
            return next(task for task in self.snapshot["tasks"] if task["name"] == arguments["task"])
        return TaskSpec(task_id, inspect, 5)


TOOLS = [*DECISION_TOOLS[:2], _definition("inspect_task", {"task": {"type": "string"}}, ["task"]), SUBMIT_PLAN]


async def propose(dialogue: Dialogue, model, runner, *, trace=None, max_steps=8, max_repairs=2):
    if max_steps < 1 or max_repairs < 0:
        raise ValueError("invalid dialogue budget")
    trace = trace if trace is not None else Trace()
    snapshot = dialogue.snapshot()
    cached = dialogue.cached(snapshot)
    if cached:
        return cached
    scope = {"dialogue_id": dialogue.thread_id, "revision": snapshot["revision"],
             "decision_id": "dialogue-" + digest(encode(snapshot))}
    reader = DialogueReader(dialogue, snapshot, trace=trace, scope=scope)
    messages = [{"role": "system", "content": INSTRUCTIONS}]
    origins = [{"kind": "dialogue_instructions"}]
    for entry in dialogue.visible_entries():
        for index, message in enumerate(dialogue.store.node(entry["context_id"])["messages"]):
            messages.append(message)
            origins.append({"kind": "dialogue", "context_id": entry["context_id"], "message_index": index})
    messages.append({"role": "user", "content": json.dumps({"execution_snapshot": snapshot}, ensure_ascii=False)})
    origins.append({"kind": "execution_snapshot", "revision": snapshot["revision"]})
    if hasattr(model, "with_tools"):
        model = model.with_tools(TOOLS)
    rejected = 0
    invocation = uuid.uuid4().hex
    for step in range(1, max_steps + 1):
        reply = None
        try:
            extra = [{"kind": "dialogue_tool_exchange", "invocation": invocation, "index": index}
                     for index in range(len(origins), len(messages))]
            packet = ContextPacket.from_messages(messages, TOOLS,
                origins=[*origins, *extra], state={"mode": "dialogue", **scope, "step": step})
            reply = await complete(model, packet, trace, **scope, step=step)
            trace.record("dialogue_model", **scope, step=step, text=reply.text,
                         tool_calls=[{"name": call.name, "arguments": call.arguments} for call in reply.tool_calls])
            if reply.tool_calls and not any(call.name == "submit_plan" for call in reply.tool_calls):
                from .decision import validate_calls
                validate_calls(reply)
                await reader.fill(messages, reply, runner, f"dialogue-{invocation}-{step}")
                continue
            async def validate():
                return parse(reply, snapshot, reader.allowed)
            task_id = f"dialogue-{invocation}-{step}-submit"
            trace.record("tool_request", **scope, step=step, task_id=task_id, name="submit_plan",
                         call_id=reply.tool_calls[0].call_id if reply.tool_calls else None, prior_failures=None)
            report = await runner.run([TaskSpec(task_id, validate, 5)])
            record = report.records[0]
            trace.record("tool_outcome", **scope, step=step, task_id=task_id, state=record.state.value)
            if record.state.value != "SUCCEEDED":
                if isinstance(record.error, ModelResponseError):
                    raise record.error
                raise RuntimeError("coordination validation did not complete") from record.error
            data = record.result
        except ModelResponseError as error:
            rejected += 1
            observation = feedback(messages, reply, error)
            trace.record("dialogue_protocol_error", **scope, step=step, feedback=observation)
            if rejected > max_repairs:
                raise ModelResponseError("coordination repair budget exhausted") from error
            continue
        plan = dialogue.save(snapshot, data)
        trace.record("dialogue_proposed", **scope, plan_id=plan["id"], context_id=plan["context_id"])
        return plan
    raise ModelResponseError("coordination step budget exhausted without a submitted plan")
