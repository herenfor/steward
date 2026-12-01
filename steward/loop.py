"""The minimal stepper: one model turn, one tool batch, one snapshot.

At each step boundary the loop absorbs unconsumed inbox messages and newly
stale anchored claims as a plain user message.  Tool calls are segmented by
``exclusive``: consecutive read-only calls share one ``BatchRunner.run``
call, while each exclusive call is its own sequential barrier.  After the
batch the workspace is captured into a new Bonsai tree, successful bash
receipts are registered, and the assistant/tool messages are committed as
one immutable node.

Folding is deliberately conservative: it only runs when the projected
context is at least 280 KB and a new one-line receipt can reclaim at least
32 KB.  Receipts are pinned by rowid ASC; old receipts never change.
"""
from __future__ import annotations

import asyncio
import json
import re
import time
from collections import Counter
from dataclasses import dataclass, field
from typing import Callable

from agent_runtime.batch import BatchRunner, TaskSpec
from agent_runtime.task_state import TaskRecord

from . import snapshots
from .dag import Store
from .tools import DEFAULT_SYSTEM_PROMPT, Invocation, Tools

FOLD_HIGH_WATER_BYTES = 280_000
FOLD_MIN_RECLAIM_BYTES = 32_000
HALT_STATES = frozenset({"COMPLETE", "FAILED"})
_EXIT_CODE = re.compile(r"\[exit code: (-?\d+)\]\s*$")
_DIRTY_REMINDED: set[str] = set()
_FINALIZE_PROMPT = (
    "[steward: the step budget is exhausted after a verified workspace change. "
    "Do not call tools. Return a concise final summary of what changed and what "
    "was verified. If anything remains unfinished, state it explicitly.]"
)


def _emit(on_event: Callable[[dict], None] | None, event: dict) -> None:
    """Best-effort event hook; telemetry must never break the agent loop."""
    event.setdefault("ts_ms", int(time.time() * 1000))
    if on_event is None:
        return
    try:
        on_event(event)
    except Exception:  # noqa: BLE001 - observational hook is non-invasive
        pass


@dataclass
class StepResult:
    branch_id: str
    head_id: str
    tree_id: str | None
    state: str
    text: str
    tool_calls: list[str] = field(default_factory=list)
    folded: bool = False


@dataclass
class RunResult:
    branch_id: str
    state: str
    steps: int
    text: str
    tree_id: str | None
    error: str | None
    folded: int
    tool_counts: dict[str, int]


def _assistant_message(reply) -> dict:
    message: dict = {"role": "assistant", "content": reply.text or None}
    reasoning = getattr(reply, "reasoning", "")
    if isinstance(reasoning, str) and reasoning:
        message["reasoning_content"] = reasoning
    if reply.tool_calls:
        message["tool_calls"] = [{
            "id": call.call_id,
            "type": "function",
            "function": {"name": call.name,
                         "arguments": json.dumps(call.arguments, ensure_ascii=False)},
        } for call in reply.tool_calls]
    return message


def _error_invocation(task_id: str, message: str) -> Invocation:
    async def run() -> str:
        return message

    return Invocation(TaskSpec(task_id, run, 1.0), lambda _record: message)


def _exit_code(text: str) -> int | None:
    match = _EXIT_CODE.search(text)
    return int(match.group(1)) if match else None


def _absorb_boundary(store: Store, branch_id: str) -> None:
    """Consume inbox messages and new stale-claim reminders at a step boundary."""
    inbox = store.consume_inbox(branch_id)
    stale = store.stale_claims(branch_id)
    if not inbox and not stale:
        return
    parts = [item["content"] for item in inbox]
    for claim in stale:
        text = " ".join(str(claim["text"]).splitlines()).strip()
        paths = ", ".join(claim["paths"])
        parts.append(f"Stale claim: {text} (anchored files changed or deleted: {paths})")
    store.append_user(branch_id, "\n\n".join(parts))


def _serialized_bytes(message: dict) -> int:
    return len(json.dumps(message, ensure_ascii=False).encode("utf-8"))


def _fold_receipt(store: Store, branch_id: str, tree_id: str | None,
                  young: list[tuple[str, dict]], kept_task: dict | None) -> str:
    folds = store.folds(branch_id)
    base_tree = folds[-1]["tree_id"] if folds and folds[-1].get("tree_id") else store.root_tree(branch_id)
    changed = (snapshots.changed_files(store.db, base_tree, tree_id)
               if base_tree and tree_id else [])
    receipts = store.receipts(branch_id, limit=6)
    last_note = ""
    last_reasoning = ""
    instructions: list[str] = []
    for _node_id, message in young:
        if message.get("role") == "assistant":
            content = message.get("content")
            if isinstance(content, str) and content.strip():
                last_note = content.strip()
            reasoning = message.get("reasoning_content")
            if isinstance(reasoning, str) and reasoning.strip():
                last_reasoning = reasoning.strip()
        if (message.get("role") == "user" and isinstance(message.get("content"), str)
                and message != kept_task and message["content"].strip()):
            instructions.append(" ".join(message["content"].splitlines()).strip())
    if not last_note and last_reasoning:
        last_note = last_reasoning[-240:]
    folded_count = len(young) - (1 if kept_task is not None and kept_task in [m for _, m in young] else 0)
    parts = [f"[Earlier work folded: {folded_count} messages"]
    if changed:
        shown = ", ".join(changed[:8])
        parts.append(f"files changed: {shown}" + (" ..." if len(changed) > 8 else ""))
    else:
        parts.append("files changed: none")
    if receipts:
        commands = "; ".join(f"{row['command'][:120]} -> {row['exit_code']}"
                             for row in receipts[-6:])
        parts.append(f"commands: {commands}")
    if instructions:
        parts.append("instructions: " + " | ".join(item[:160] for item in instructions[-3:]))
    if last_note:
        parts.append(f"last note: {last_note[:240]}")
    receipt = " ".join(("; ".join(parts) + "]").splitlines())
    return receipt[:2000]


def _maybe_fold(store: Store, branch_id: str, head_id: str, tree_id: str | None,
                default_system_prompt: str | None) -> bool:
    projection = store.projection(branch_id, default_system_prompt=default_system_prompt)
    total_bytes = _serialized_bytes({"messages": projection})
    if total_bytes < FOLD_HIGH_WATER_BYTES:
        return False
    young = store.young_messages(branch_id)
    if not young:
        return False
    kept_task = next((message for message in projection
                      if message.get("role") == "user"
                      and not str(message.get("content", "")).startswith("[Earlier work folded:")),
                     None)
    young_messages = [message for _node_id, message in young]
    reclaimable = sum(_serialized_bytes(message) for message in young_messages)
    if kept_task is not None and kept_task in young_messages:
        reclaimable -= _serialized_bytes(kept_task)
    receipt = _fold_receipt(store, branch_id, tree_id, young, kept_task)
    reclaimable -= len(receipt.encode("utf-8"))
    if reclaimable < FOLD_MIN_RECLAIM_BYTES:
        return False
    store.record_fold(branch_id, head_id, tree_id, receipt)
    return True


async def step(store: Store, branch_id: str, model, tools: Tools, runner: BatchRunner, *,
               default_system_prompt: str | None = DEFAULT_SYSTEM_PROMPT,
               step_index: int | None = None,
               max_steps: int | None = None,
               on_event: Callable[[dict], None] | None = None) -> StepResult:
    """Advance exactly one model turn."""
    branch = store.branch(branch_id)
    if branch.state in HALT_STATES:
        return StepResult(branch_id, branch.head_id, branch.tree_id, branch.state, "")
    store.set_state(branch_id, "RUNNING")
    _emit(on_event, {"type": "step.started", "branch_id": branch_id,
                     "step": step_index})
    _absorb_boundary(store, branch_id)
    branch = store.branch(branch_id)
    messages = store.projection(branch_id, default_system_prompt=default_system_prompt)
    tools.tree_id = branch.tree_id

    reply = await model.complete(messages, tools=tools.definitions(), branch_id=branch_id)
    assistant = _assistant_message(reply)
    if not reply.tool_calls:
        node_id = store.append_node(branch_id, [assistant], tree_id=branch.tree_id)
        store.set_state(branch_id, "COMPLETE")
        _emit(on_event, {"type": "step.committed", "branch_id": branch_id,
                         "node_id": node_id, "tree_id": branch.tree_id, "folded": False})
        return StepResult(branch_id, node_id, branch.tree_id, "COMPLETE", reply.text)

    invocations: list[tuple[object, Invocation]] = []
    for call in reply.tool_calls:
        task_id = f"{branch_id}:{call.call_id}"
        try:
            invocation = tools.invocation(call.name, call.arguments, task_id)
        except Exception as exc:  # noqa: BLE001 - unknown/disallowed tools are plain text
            invocation = _error_invocation(task_id, f"Error: {exc}")
        invocations.append((call, invocation))

    segments: list[list[tuple[object, Invocation]]] = []
    parallel: list[tuple[object, Invocation]] = []
    for call, invocation in invocations:
        if tools.is_exclusive(call.name):
            if parallel:
                segments.append(parallel)
                parallel = []
            segments.append([(call, invocation)])
        else:
            parallel.append((call, invocation))
    if parallel:
        segments.append(parallel)

    tool_messages: list[dict] = []
    tool_names: list[str] = []
    bash_results: list[tuple[object, str, int]] = []
    last_write_index = -1
    last_success_bash_index = -1
    for segment in segments:
        for call, _invocation in segment:
            _emit(on_event, {"type": "tool.started", "branch_id": branch_id,
                             "call_id": call.call_id, "name": call.name,
                             "arguments": call.arguments})
        records: list[TaskRecord] | None
        batch_error: str | None = None
        try:
            report = await runner.run([invocation.spec for _call, invocation in segment])
            records = report.records
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - a broken batch must not kill the loop
            records = None
            batch_error = f"Error: tool batch failed: {exc}"
        for index, (call, invocation) in enumerate(segment):
            if records is not None and index < len(records):
                try:
                    text = invocation.finish(records[index])
                except Exception as exc:  # noqa: BLE001
                    text = f"Error: {exc}"
            else:
                text = batch_error or "Error: tool batch produced no record"
            tool_messages.append({"role": "tool", "tool_call_id": call.call_id, "content": text})
            tool_names.append(call.name)
            _emit(on_event, {"type": "tool.finished", "branch_id": branch_id,
                             "call_id": call.call_id, "name": call.name,
                             "preview": text[:500]})
            if call.name in {"edit", "write"}:
                last_write_index = len(tool_names) - 1
            if call.name == "bash":
                rc = _exit_code(text)
                if rc is not None:
                    bash_results.append((call, text, rc))
                    if rc == 0:
                        last_success_bash_index = len(tool_names) - 1

    base_tree = store.tree_id(branch_id)
    if tools.workspace is not None:
        try:
            new_tree = snapshots.capture(store.db, tools.workspace, base_tree_id=base_tree,
                                         protected=tools.protected)
        except ValueError:
            # A file changed under the scanner; one short retry is enough for a
            # normal editor/compiler race.  A second failure is a real error.
            await asyncio.sleep(0.05)
            new_tree = snapshots.capture(store.db, tools.workspace, base_tree_id=base_tree,
                                         protected=tools.protected)
    else:
        new_tree = base_tree

    dirty_hint = ""
    if (tools.workspace is not None and branch_id not in _DIRTY_REMINDED
            and last_write_index >= 0 and last_success_bash_index < last_write_index):
        receipts = store.receipts(branch_id, limit=1)
        last_tree = receipts[-1]["tree_id"] if receipts else None
        if new_tree != last_tree:
            dirty_hint = ("[steward: dirty-after-last-receipt — workspace changed after "
                          "the last successful bash receipt; run the relevant tests/checks "
                          "now, then summarize.]")
    if dirty_hint and tool_messages:
        _DIRTY_REMINDED.add(branch_id)
        tool_messages[-1]["content"] = (
            str(tool_messages[-1].get("content", "")) + "\n\n" + dirty_hint)

    if tool_messages and step_index is not None and max_steps is not None:
        hints: list[str] = []
        if (tools.workspace is not None and max_steps >= 10
                and step_index >= int(max_steps * 0.6)
                and new_tree == store.root_tree(branch_id)):
            hints.append(
                f"[steward: step {step_index}/{max_steps} with no workspace edits yet — "
                "stop reading external crates, apply your fix in the repository now, "
                "and run verification checks.]")
        if max_steps >= 3:
            remaining = max_steps - step_index
            warn_window = 2 if max_steps <= 12 else 5
            if 0 < remaining <= warn_window:
                if tools.workspace is None:
                    hints.append(
                        f"[steward: {remaining} step(s) remaining — finish inspection "
                        "and output your final verdict/answer without further tool calls "
                        "before the step limit.]")
                else:
                    hints.append(
                        f"[steward: {remaining} step(s) remaining — complete "
                        "verification and reply with a concise summary before the step limit.]")
        if hints:
            tool_messages[-1]["content"] = (
                str(tool_messages[-1].get("content", "")) + "\n\n" + "\n\n".join(hints))

    node_id = store.append_node(branch_id, [assistant, *tool_messages], tree_id=new_tree)
    for call, text, rc in bash_results:
        if rc == 0:
            command = str(call.arguments.get("command", ""))
            store.record_receipt(branch_id, node_id, command, rc, new_tree, text)
    try:
        folded = _maybe_fold(store, branch_id, node_id, new_tree, default_system_prompt)
    except Exception:  # noqa: BLE001 - folding is an optimization, never a step failure
        folded = False
    _emit(on_event, {"type": "step.committed", "branch_id": branch_id,
                     "node_id": node_id, "tree_id": new_tree, "folded": folded})
    return StepResult(branch_id, node_id, new_tree, "RUNNING", reply.text, tool_names, folded)


async def _finalize_after_budget(store: Store, branch_id: str, model, tools: Tools,
                                 default_system_prompt: str | None,
                                 on_event: Callable[[dict], None] | None) -> str | None:
    """Turn a verified-but-unsummarized branch into COMPLETE without tools.

    The caller is responsible for checking that the loop exhausted its budget.
    No user message is persisted; the finalization prompt exists only in the
    projection copy passed to this one completion.
    """
    branch = store.branch(branch_id)
    if branch.state != "RUNNING" or tools.workspace is None:
        return None
    tree_id = branch.tree_id
    if tree_id is None or tree_id == store.root_tree(branch_id):
        return None
    receipts = store.receipts(branch_id, limit=1)
    if not receipts or receipts[-1].get("exit_code") != 0:
        return None
    if receipts[-1].get("tree_id") != tree_id:
        return None

    messages = store.projection(branch_id, default_system_prompt=default_system_prompt)
    messages.append({"role": "user", "content": _FINALIZE_PROMPT})
    reply = await model.complete(messages, tools=None, branch_id=branch_id)
    text = reply.text.strip() if isinstance(reply.text, str) else ""
    if not text:
        return None
    node_id = store.append_node(branch_id, [{"role": "assistant", "content": text}],
                                tree_id=tree_id)
    store.set_state(branch_id, "COMPLETE")
    _emit(on_event, {"type": "step.committed", "branch_id": branch_id,
                     "node_id": node_id, "tree_id": tree_id, "folded": False,
                     "finalized": True})
    return text


async def run_branch(store: Store, branch_id: str, model, tools: Tools, runner: BatchRunner, *,
                     max_steps: int = 50,
                     default_system_prompt: str | None = DEFAULT_SYSTEM_PROMPT,
                     on_event: Callable[[dict], None] | None = None) -> RunResult:
    """Run a branch until the model stops, a failure occurs, or the budget ends."""
    if type(max_steps) is not int or max_steps < 1:
        raise ValueError("max_steps must be a positive integer")
    steps = 0
    text = ""
    error: str | None = None
    folded = 0
    counts: Counter[str] = Counter()
    while steps < max_steps:
        branch = store.branch(branch_id)
        if branch.state in HALT_STATES:
            break
        try:
            result = await step(store, branch_id, model, tools, runner,
                                default_system_prompt=default_system_prompt,
                                step_index=steps + 1, max_steps=max_steps,
                                on_event=on_event)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - a failed branch is data, not a crash
            error = f"{type(exc).__name__}: {exc}"
            try:
                store.set_state(branch_id, "FAILED")
            except Exception:  # noqa: BLE001
                pass
            break
        steps += 1
        if result.text:
            text = result.text
        folded += int(result.folded)
        counts.update(result.tool_calls)
        if result.state != "RUNNING":
            break
    branch = store.branch(branch_id)
    if branch.state == "RUNNING" and steps == max_steps:
        try:
            final_text = await _finalize_after_budget(
                store, branch_id, model, tools, default_system_prompt, on_event)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - finalization is best-effort
            error = f"{type(exc).__name__}: {exc}"
        else:
            if final_text is not None:
                text = final_text
        branch = store.branch(branch_id)
    if branch.state == "RUNNING":
        store.set_state(branch_id, "INCOMPLETE")
        branch = store.branch(branch_id)
    return RunResult(branch_id, branch.state, steps, text, branch.tree_id, error,
                     folded, dict(counts))
