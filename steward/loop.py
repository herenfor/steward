"""The minimal stepper: one model turn, one tool batch, one snapshot.

At each step boundary the loop absorbs unconsumed inbox messages and newly
stale anchored claims as a plain user message.  Tool calls are segmented by
``exclusive``: consecutive read-only calls share one ``BatchRunner.run``
call, while each exclusive call is its own sequential barrier.  After the
batch the assistant/tool messages are committed as one immutable node, with
bash receipts tied to their workspace snapshots. Request projection, guidance
and folding live in ``context``.
"""
from __future__ import annotations

import asyncio
import json
import re
import time
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable

from agent_runtime.batch import BatchRunner, TaskSpec
from agent_runtime.task_state import TaskRecord

from . import context, snapshots, worldline
from .race_apply import WorkspaceConflict
from .context import (
    ProgressTracker as _ProgressTracker,
    build_step_messages as _step_messages,
    fold_receipt as _fold_receipt,
)
from .dag import Store, VerificationContract
from .llm import ToolCall, _ACTIVE_ROLE, _serialized_bytes, complete_with_recovery, request_with_recovery
from .tools import DEFAULT_SYSTEM_PROMPT, Invocation, Tools

FOLD_HIGH_WATER_BYTES = context.DEFAULT_FOLD_LIMITS.high_water_bytes
FOLD_MIN_RECLAIM_BYTES = context.DEFAULT_FOLD_LIMITS.min_reclaim_bytes
FOLD_HOT_TAIL_NODES = context.DEFAULT_FOLD_LIMITS.hot_tail_nodes
FOLD_MAX_TAIL_BYTES = context.DEFAULT_FOLD_LIMITS.max_tail_bytes
READ_DEDUP_MIN_BYTES = 400
HEARTBEAT_INTERVAL_SECONDS = 5.0
EXPLORE_LEASE_STEPS = 25
EDIT_INITIAL_LEASE_STEPS = 50
LEASE_RENEWAL_STEPS = 35
UNVERIFIED_VERIFY_LEASE_STEPS = 10
HALT_STATES = frozenset({"COMPLETE", "FAILED"})
_STATUS_LINE = re.compile(
    r"^[ \t`*_]*STEWARD_STATUS:[ \t`*_]*(COMPLETE|INCOMPLETE)[ \t`*_.]*$")
_LEASE_STATUS_LINE = re.compile(
    r"^[ \t`*_]*STEWARD_STATUS:[ \t`*_]*(COMPLETE|RENEW|INCOMPLETE)[ \t`*_.]*$")


def _fold_limits() -> context.FoldLimits:
    return context.FoldLimits(FOLD_HIGH_WATER_BYTES, FOLD_MIN_RECLAIM_BYTES,
                              FOLD_HOT_TAIL_NODES, FOLD_MAX_TAIL_BYTES)


def _maybe_fold(store: Store, branch_id: str, head_id: str, tree_id: str | None,
                default_system_prompt: str | None,
                high_water_bytes: int | None = None, *, min_reclaim: int | None = None,
                reasoning_mode: str = "none", handoff: str = "", keep_tail: bool = True,
                preflight: bool = False) -> bool:
    return context.maybe_fold(store, branch_id, head_id, tree_id, default_system_prompt,
                              high_water_bytes, min_reclaim=min_reclaim, reasoning_mode=reasoning_mode,
                              handoff=handoff, keep_tail=keep_tail, preflight=preflight, limits=_fold_limits())


def fold_before_new_turn(store, branch, model, system_prompt) -> bool:
    return context.fold_before_new_turn(store, branch, model, system_prompt, limits=_fold_limits())


def _split_status_line(text: str, pattern: re.Pattern[str]) -> tuple[str, str | None]:
    """Strip a trailing status line matching ``pattern`` and return ``(body, status)``."""
    lines = text.rstrip().splitlines()
    if not lines:
        return "", None
    if (len(lines) >= 3 and lines[-1].strip() == "```"
            and lines[-3].strip().startswith("```")):
        fenced = pattern.fullmatch(lines[-2])
        if fenced is not None:
            return "\n".join(lines[:-3]).rstrip(), fenced.group(1)
    match = pattern.fullmatch(lines[-1])
    if match is None:
        return text.strip(), None
    return "\n".join(lines[:-1]).rstrip(), match.group(1)


def _split_closing_status(text: str) -> tuple[str, str | None]:
    """Strip a trailing status line and return ``(body, declared_status)``."""
    return _split_status_line(text, _STATUS_LINE)


def _split_lease_status(text: str) -> tuple[str, str | None]:
    """Strip a trailing lease status line (COMPLETE/RENEW/INCOMPLETE)."""
    return _split_status_line(text, _LEASE_STATUS_LINE)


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
    resume: bool = False
    child_steps: int = 0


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


@dataclass(frozen=True)
class ClosingOutcome:
    text: str
    state: str
    declared: str | None = None


@dataclass(frozen=True)
class ClosingSpec:
    prompt: Callable[[str, _ClosingLedger], str]
    evaluate: Callable[[str, _ClosingLedger | None], ClosingOutcome]
    allow_lease_checkpoints: bool = True


def _author_outcome(text, ledger):
    if ledger is None:  # A natural stop, subject to the ordinary --check gate.
        return ClosingOutcome(text, "COMPLETE")
    summary, declared = _split_closing_status(text)
    complete = summary and declared == "COMPLETE" and ledger.allows_complete
    return ClosingOutcome(summary, "COMPLETE" if complete else "INCOMPLETE", declared)


AUTHOR_CLOSING = ClosingSpec(
    lambda reason, ledger: context.closing_prompt(reason, ledger.has_changes, ledger.verified,
                                                 last_bash_exit=ledger.last_bash_exit,
                                                 blast_radius=ledger.blast_radius), _author_outcome)


@dataclass(frozen=True)
class _LeaseOutcome:
    action: str  # "stop" | "renew"
    text: str = ""
    state: str | None = None
    lease_limit: int | None = None
    hint: str | None = None
    child_steps: int = 0


def _assistant_message(reply, content: str | None = None) -> dict:
    text = reply.text if content is None else content
    message: dict = {"role": "assistant", "content": text or None}
    if reply.reasoning:
        message["reasoning_content"] = reply.reasoning
    if content is None and reply.tool_calls:
        message["tool_calls"] = [{
            "id": call.call_id,
            "type": "function",
            "function": {"name": call.name,
                         "arguments": json.dumps(call.arguments, ensure_ascii=False)},
        } for call in reply.tool_calls]
    if content is None and reply.response_items:
        message["response_items"] = reply.response_items
        message["response_model"] = reply.model
    return message


def _error_invocation(task_id: str, message: str) -> Invocation:
    async def run() -> str:
        return message

    return Invocation(TaskSpec(task_id, run, 1.0), lambda _record: message)


def _start_heartbeat(model, branch_id: str, step_index: int | None,
                     on_event: Callable[[dict], None] | None) -> Callable[[], None]:
    interval = HEARTBEAT_INTERVAL_SECONDS
    if on_event is None or interval is None or interval <= 0:
        return lambda: None
    ev_loop = asyncio.get_running_loop()
    started = time.monotonic()
    telemetry = getattr(model, "telemetry", None)
    handle: list[asyncio.TimerHandle | None] = [None]

    def _tick() -> None:
        info = (telemetry.in_flight_for(branch_id)
                if telemetry is not None and hasattr(telemetry, "in_flight_for")
                else None)
        event: dict = {
            "type": "step.heartbeat",
            "branch_id": branch_id,
            "step": step_index,
            "elapsed_ms": round((time.monotonic() - started) * 1000.0, 1),
        }
        if info:
            event.update(
                attempt=info["attempt"],
                phase=info["phase"],
                stream_chars=info["stream_chars"],
                since_ms=info["since_ms"],
            )
        else:
            event.update(attempt=1, phase="waiting", stream_chars=0)
        _emit(on_event, event)
        handle[0] = ev_loop.call_later(interval, _tick)

    handle[0] = ev_loop.call_later(interval, _tick)
    return lambda: handle[0].cancel() if handle[0] is not None else None


def _stale_reminders(store: Store, branch_id: str, edited_paths=()) -> list[str]:
    parts = []
    for claim in store.stale_claims(branch_id):
        text = " ".join(str(claim["text"]).splitlines()).strip()
        paths = ", ".join(p for p in claim["paths"] if p not in edited_paths)
        if paths:
            parts.append(f"Stale claim: {text} (anchored files changed or deleted: {paths})")
    return parts


def _absorb_boundary(store: Store, branch_id: str) -> None:
    inbox = [item["content"] for item in store.consume_inbox(branch_id)]
    steering = [text for text in inbox if not text.startswith("Stale claim: ")]
    reminders = [text for text in inbox if text.startswith("Stale claim: ")]
    reminders.extend(_stale_reminders(store, branch_id))
    if steering:
        store.append_user(branch_id, "\n\n".join([*steering, *reminders]))
    elif reminders:
        store.append_node(branch_id, [{"role": "context", "content": "\n\n".join(reminders)}])


async def _capture_workspace(store: Store, tools: Tools,
                             base_tree: str | None) -> str | None:
    if tools.workspace is None:
        return base_tree
    try:
        return snapshots.capture(store.db, tools.workspace, base_tree_id=base_tree,
                                 protected=tools.protected)
    except ValueError:
        # A file changed under the scanner; one short retry is enough for a
        # normal editor/compiler race.  A second failure is a real error.
        await asyncio.sleep(0.05)
        return snapshots.capture(store.db, tools.workspace, base_tree_id=base_tree,
                                 protected=tools.protected)


def _turn_contract(store: Store, branch_id: str, tools: Tools,
                    baseline: str | None) -> VerificationContract:
    if tools.permissions == "read-only" or tools.read_only_probe:
        return VerificationContract(baseline, ())
    contract = store.verification_contract(branch_id)
    if contract is None:
        contract = VerificationContract(baseline, ())
    else:
        contract.min_receipt_id = context.receipt_floor(store.raw_chain(branch_id), store.receipts(branch_id))
    if not contract.commands and tools.verification_commands:
        contract.commands = tools.verification_commands
        store.require_verification(branch_id, contract.baseline, contract.commands, warned=contract.warned)
    return contract


def _warn_verification(store: Store, branch_id: str, contract: VerificationContract) -> None:
    store.require_verification(branch_id, contract.baseline, contract.commands)
    contract.warned = True


_Segment = list[tuple[ToolCall, Invocation]]


def _segment_invocations(branch_id: str, tool_calls: list[ToolCall], tools: Tools) -> list[_Segment]:
    segments: list[_Segment] = []
    parallel: _Segment = []
    for call in tool_calls:
        task_id = f"{branch_id}:{call.call_id}"
        try:
            invocation = tools.invocation(call.name, call.arguments, task_id)
        except Exception as exc:  # noqa: BLE001 - unknown/disallowed tools are plain text
            invocation = _error_invocation(task_id, f"Error: {exc}")
        if tools.is_exclusive(call.name):
            if parallel:
                segments.append(parallel)
                parallel = []
            segments.append([(call, invocation)])
        else:
            parallel.append((call, invocation))
    if parallel:
        segments.append(parallel)
    return segments


@dataclass
class _ExecutedTools:
    tree_id: str | None
    messages: list[dict]
    receipts: list[tuple[ToolCall, str, str, int, str | None]]
    edited_paths: set[str]


async def _execute_segments(store: Store, branch_id: str, base_tree: str | None, tools: Tools,
                            runner: BatchRunner, segments: list[_Segment], on_event) -> _ExecutedTools:
    needs_reads = any(
        call.name == "read" and not (isinstance(call.arguments, dict) and call.arguments.get("outline"))
        for segment in segments for call, _ in segment)
    prior_reads = context.collect_context_reads(store, branch_id, tools) if needs_reads else {}
    tree = base_tree
    needs_capture = True
    tool_messages = []
    receipts = []
    edited_paths = set()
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
        segment_receipts = []
        for index, (call, invocation) in enumerate(segment):
            if records is not None and index < len(records):
                try:
                    text = invocation.finish(records[index])
                except Exception as exc:  # noqa: BLE001
                    text = f"Error: {exc}"
            else:
                text = batch_error or "Error: tool batch produced no record"
            text = context.dedup_read_output(call, text, tools, prior_reads, min_bytes=READ_DEDUP_MIN_BYTES)
            tool_messages.append({"role": "tool", "tool_call_id": call.call_id, "content": text})
            _emit(on_event, {"type": "tool.finished", "branch_id": branch_id,
                             "call_id": call.call_id, "name": call.name,
                             "preview": text[:500]})
            if tools.mutates_state(call.name):
                needs_capture = True
                if isinstance(call.arguments, dict):
                    failed = context.tool_result_failed(text)
                    is_patch = call.name == "edit" and isinstance(call.arguments.get("patch"), str)
                    for touched in context.touched_paths_in_call(call.name, call.arguments, tools):
                        prior_reads.pop(touched, None)
                        if not failed:
                            edited_paths.add(touched)
                        if (not failed or is_patch) and Path(touched).is_absolute():
                            # Receipts are published after this batch's immutable node.
                            tool_messages[-1]["external_write_after"] = len(receipts)
            receipt = tools.extract_receipt(call, text)
            if receipt is not None:
                key, rc = receipt
                segment_receipts.append((call, key, text, rc))
        if segment_receipts:
            tree = await _capture_workspace(store, tools, tree)
            needs_capture = False
            receipts.extend((*receipt, tree) for receipt in segment_receipts)

    if needs_capture:
        tree = await _capture_workspace(store, tools, tree)
    return _ExecutedTools(tree, tool_messages, receipts, edited_paths)


async def step(store: Store, branch_id: str, model, tools: Tools, runner: BatchRunner, *,
               default_system_prompt: str | None = DEFAULT_SYSTEM_PROMPT,
               step_index: int | None = None,
               max_steps: int | None = None,
               _progress: _ProgressTracker | None = None,
               _lease_hint: str | None = None,
               _contract: VerificationContract | None = None,
               closing_spec: ClosingSpec = AUTHOR_CLOSING,
               _wrote_workspace: bool = False,
               _turn=None, trunk_steps=0, channel=None,
               on_event: Callable[[dict], None] | None = None) -> StepResult:
    """Advance exactly one model turn."""
    branch = store.branch(branch_id)
    if branch.state in HALT_STATES:
        return StepResult(branch_id, branch.head_id, branch.tree_id, branch.state, "")
    contract = _contract or _turn_contract(store, branch_id, tools, store.root_tree(branch_id))
    store.start_running(branch_id)
    _emit(on_event, {"type": "step.started", "branch_id": branch_id, "step": step_index})
    _absorb_boundary(store, branch_id)
    branch = store.branch(branch_id)
    tools.tree_id = branch.tree_id

    definitions = tools.definitions()
    correction = []
    folded = False
    remaining = max_steps - step_index if max_steps is not None and step_index is not None else None
    if _turn and remaining is not None:
        _turn.awaken(trunk_steps, remaining)
    split_elig = _turn and remaining is not None and _turn.eligible(remaining)
    probe_elig = _turn and remaining is not None and _turn.probe_eligible(remaining)
    extra_notes = _turn.context_notes(split_elig) if _turn else None
    while True:
        messages, pending_note = context.prepare_step_messages(
            store, branch_id, default_system_prompt, tools, contract, _lease_hint, extra_notes)
        messages.extend(correction)
        if context.preflight_fold(store, branch, model, default_system_prompt, messages,
                                  tools=tools, contract=contract, limits=_fold_limits(),
                                  split_headroom=bool((split_elig and _turn.offered) or probe_elig)):
            folded = True
            continue  # Rebuild the request including transient hints and corrections.
        stop_hb = _start_heartbeat(model, branch_id, step_index, on_event)
        try:
            sent_messages, reply = await request_with_recovery(model, messages, definitions, branch_id=branch_id)
        finally:
            stop_hb()
        assistant = _assistant_message(reply)
        prefix = [pending_note] if pending_note else []
        if reply.tool_calls:
            break

        if _turn:
            result = await _turn.respond(store, model, tools, runner, reply, prefix, remaining,
                                         default_system_prompt, on_event, lease=False,
                                         sent=None if _lease_hint or correction else sent_messages)
            if result:
                result.folded = folded
                return result
        if channel:
            bus, i = channel
            notice, ack = bus.prepare(i, branch.tree_id, ())
            if notice:
                node = store.append_node(branch_id, [*prefix, assistant, {'role': 'context', 'content': notice}],
                                         tree_id=branch.tree_id)
                ack()
                return StepResult(branch_id, node, branch.tree_id, 'RUNNING', '', folded=folded, resume=True)

        tree = branch.tree_id
        terminal = closing_spec.evaluate(reply.text, None)
        # A missing role-specific conclusion gets one transient tool-free turn.
        state = "RUNNING" if terminal.state == "INCOMPLETE" else terminal.state
        if state != "RUNNING" and terminal.text != reply.text:
            assistant = _assistant_message(reply, terminal.text)
        if contract.commands or contract.warned:
            tree, ledger = await _live_ledger(
                store, branch_id, tools, _wrote_workspace or contract.warned, contract, tree)
            if not ledger.allows_complete:
                if not contract.warned:
                    _warn_verification(store, branch_id, contract)
                    correction = [assistant, {"role": "context", "content": ledger.check_hint()}]
                    continue
                state = "INCOMPLETE"
        node_id = store.append_node(branch_id, [*prefix, assistant], tree_id=tree)
        store.set_state(branch_id, state)
        event = {"type": "step.committed", "branch_id": branch_id,
                 "node_id": node_id, "tree_id": tree, "folded": folded}
        if state == "INCOMPLETE":
            event.update(finalized=True, stop_reason="unverified_complete_rejected", state=state)
        _emit(on_event, event)
        return StepResult(branch_id, node_id, tree, state, terminal.text, folded=folded)

    task_prefix = f'{branch_id}:{step_index}' if channel else branch_id
    segments = _segment_invocations(task_prefix, reply.tool_calls, tools)
    batch = await _execute_segments(store, branch_id, branch.tree_id, tools, runner, segments, on_event)
    context.annotate_step_observations(
        reply.tool_calls, batch.messages, batch.receipts, prev_tree=branch.tree_id,
        new_tree=batch.tree_id, step_index=step_index,
        max_steps=max_steps, progress=_progress, commands=contract.commands)

    if channel:
        bus, i = channel
        interest = {*worldline.read_paths(reply.tool_calls, tools), *worldline.batch_changes(store.db, branch.tree_id, batch)}
        notice, ack = bus.prepare(i, batch.tree_id, interest)
        if notice:
            context.append_tool_hint(batch.messages, notice)
    node_id = store.append_node(branch_id, [*prefix, assistant, *batch.messages], tree_id=batch.tree_id)
    if channel:
        ack()
    if _turn:
        _turn.observe(store.db, branch.tree_id, batch, reply.tool_calls, tools)
    if batch.edited_paths and batch.tree_id != branch.tree_id:
        for reminder in _stale_reminders(store, branch_id, batch.edited_paths):
            store.enqueue_inbox(branch_id, reminder)
    boundary = context.external_write_after(batch.messages)
    if boundary == 0:
        contract.min_receipt_id = max((r["id"] for r in store.receipts(branch_id, limit=1)), default=0)
    for index, (_, command, text, rc, receipt_tree) in enumerate(batch.receipts, 1):
        receipt_id = store.record_receipt(branch_id, node_id, command, rc, receipt_tree, text)
        if index == boundary:
            contract.min_receipt_id = receipt_id
    folded |= await context.post_step_fold(store, branch_id, node_id, batch.tree_id, model,
                                           default_system_prompt, contract=contract, remaining_steps=remaining,
                                           sent_messages=sent_messages, result_count=1 + len(batch.messages),
                                           tool_definitions=definitions, limits=_fold_limits())
    _emit(on_event, {"type": "step.committed", "branch_id": branch_id,
                     "node_id": node_id, "tree_id": batch.tree_id, "folded": folded})
    return StepResult(branch_id, node_id, batch.tree_id, "RUNNING", reply.text,
                      [call.name for call in reply.tool_calls], folded)


def _tree_checks(store: Store, branch_id: str, tree: str | None,
                 commands: tuple[str, ...], min_receipt_id: int = 0) -> dict[str, int | None]:
    return context.tree_checks(store.receipts(branch_id), tree, commands, min_receipt_id)


def _tree_verification_state(store: Store, branch_id: str, tree_id: str | None,
                             commands: tuple[str, ...] = ()) -> tuple[str, int | None]:
    if not commands:
        return "unknown", None
    return context.check_status(_tree_checks(store, branch_id, tree_id, commands))


@dataclass
class _ClosingLedger:
    has_changes: bool
    verified: bool
    allows_complete: bool
    last_bash_exit: int | None
    checks: dict[str, int | None]
    blast_radius: str

    def check_hint(self) -> str:
        return context.check_hint(self.checks)


def _closing_ledger(store: Store, branch_id: str, tools: Tools, wrote_workspace: bool,
                    contract: VerificationContract, tree: str | None) -> _ClosingLedger:
    changed = tree != contract.baseline or contract.min_receipt_id is not None
    checks = _tree_checks(store, branch_id, tree, contract.commands, contract.min_receipt_id or 0)
    status, code = context.check_status(checks)
    verified = changed and status == "passed"
    if changed:
        allows = verified if contract.commands else (verified or not tools.has_verifier())
    else:
        allows = not wrote_workspace or (bool(contract.commands) and status == "passed")
    return _ClosingLedger(changed, verified, allows, code if status == "failed" else None, checks,
                          context.tree_blast_radius(store, contract.baseline, tree))


async def _live_ledger(store: Store, branch_id: str, tools: Tools, wrote_workspace: bool,
                       contract: VerificationContract,
                       tree_id: str | None) -> tuple[str | None, _ClosingLedger]:
    tree_id = await _capture_workspace(store, tools, tree_id)
    return tree_id, _closing_ledger(store, branch_id, tools, wrote_workspace, contract, tree_id)


def _commit_closing(store, branch_id, reply, tree_id, outcome, stop_reason, on_event):
    node_id = (store.append_node(branch_id, [_assistant_message(reply, outcome.text)], tree_id=tree_id)
               if outcome.text else None)
    store.set_state(branch_id, outcome.state)
    if node_id:
        _emit(on_event, {"type": "step.committed", "branch_id": branch_id,
                         "node_id": node_id, "tree_id": tree_id, "folded": False,
                         "finalized": True, "stop_reason": stop_reason,
                         "state": outcome.state, "declared_status": outcome.declared})


async def _closing_turn(store: Store, branch_id: str, model, tools: Tools,
                        default_system_prompt: str | None,
                        on_event: Callable[[dict], None] | None, *,
                        stop_reason: str,
                        wrote_workspace: bool,
                        contract: VerificationContract, spec: ClosingSpec) -> ClosingOutcome:
    """Give any stopped tool loop one tool-free closing turn.

    No user message is persisted; the closing instruction exists only in the
    projection copy passed to this one completion.
    """
    branch = store.branch(branch_id)
    tree_id, ledger = await _live_ledger(
        store, branch_id, tools, wrote_workspace, contract, branch.tree_id)

    messages = _step_messages(store, branch_id, default_system_prompt, tools, contract, None)
    messages.append({"role": "context", "content": spec.prompt(stop_reason, ledger)})
    if hasattr(model, "pin_tools"):
        model.pin_tools(branch_id, tools.definitions())
    reply = await complete_with_recovery(model, messages, None, branch_id=branch_id)
    tree_id, ledger = await _live_ledger(
        store, branch_id, tools, wrote_workspace, contract, tree_id)
    outcome = spec.evaluate(reply.text, ledger)
    _commit_closing(store, branch_id, reply, tree_id, outcome, stop_reason, on_event)
    return outcome


async def _lease_checkpoint(store: Store, branch_id: str, model, tools: Tools,
                            default_system_prompt: str | None,
                            on_event: Callable[[dict], None] | None, *,
                            steps: int,
                            max_steps: int,
                            wrote_workspace: bool,
                            contract: VerificationContract, turn=None, runner=None) -> _LeaseOutcome:
    """Mid-run stage review at a segmented lease boundary.

    Never persists a synthetic user message into ``store``.  Returns either a
    terminal ``stop`` outcome (after persisting the finalized assistant summary)
    or a ``renew`` outcome carrying a transient hint for the next tool step.
    """
    branch = store.branch(branch_id)
    tree_id, ledger = await _live_ledger(
        store, branch_id, tools, wrote_workspace, contract, branch.tree_id)

    split_eligible = turn and turn.eligible(max_steps - steps)
    probe_eligible = turn and turn.probe_eligible(max_steps - steps)
    question = {"role": "context", "content": context.lease_checkpoint_prompt(
        steps, max_steps, wrote_workspace, ledger.has_changes, ledger.verified,
        last_bash_exit=ledger.last_bash_exit, blast_radius=ledger.blast_radius,
        allow_split=split_eligible, allow_probe=probe_eligible)}
    extra_notes = turn.context_notes(split_eligible) if turn else None
    while True:
        messages, note = context.prepare_step_messages(store, branch_id, default_system_prompt, tools, contract, None,
                                                       extra_notes)
        messages.append(question)
        if not (split_eligible or probe_eligible) or not context.preflight_fold(
                store, branch, model, default_system_prompt, messages, contract=contract, tools=tools,
                split_headroom=True, limits=_fold_limits()):
            break
    if hasattr(model, "pin_tools"):
        model.pin_tools(branch_id, tools.definitions())
    sent, reply = await request_with_recovery(model, messages, None, branch_id=branch_id)
    if turn and not reply.tool_calls:
        prefix = [note, question] if note else [question]
        result = await turn.respond(store, model, tools, runner, reply, prefix, max_steps - steps,
                                    default_system_prompt, on_event, lease=True, sent=sent)
        if result:
            if result.state != 'RUNNING':
                return _LeaseOutcome('stop', state=result.state)
            return _LeaseOutcome('renew', lease_limit=min(max_steps, steps + result.child_steps + LEASE_RENEWAL_STEPS),
                                 child_steps=result.child_steps)
    tree_id, ledger = await _live_ledger(
        store, branch_id, tools, wrote_workspace, contract, tree_id)
    summary, declared = _split_lease_status(reply.text)
    summary = summary.strip()

    def stop(state):
        _commit_closing(store, branch_id, reply, tree_id, ClosingOutcome(summary, state, declared),
                        "lease_checkpoint", on_event)
        return _LeaseOutcome(action="stop", text=summary, state=state)

    if declared == "COMPLETE" and ledger.allows_complete and summary:
        return stop("COMPLETE")

    if declared == "INCOMPLETE":
        return stop("INCOMPLETE")

    if declared == "COMPLETE" and not ledger.allows_complete:
        if contract.warned:
            return stop("INCOMPLETE")
        _warn_verification(store, branch_id, contract)
        new_limit = min(max_steps, steps + UNVERIFIED_VERIFY_LEASE_STEPS)
        hint = context.unverified_lease_hint(steps, max_steps, new_limit, ledger.check_hint())
        _emit(on_event, {
            "type": "lease.renewed",
            "branch_id": branch_id,
            "steps": steps,
            "lease_limit": new_limit,
            "reason": "unverified_complete_rejected",
        })
        return _LeaseOutcome(
            action="renew",
            lease_limit=new_limit,
            hint=hint,
        )

    new_limit = min(max_steps, steps + LEASE_RENEWAL_STEPS)
    note = " ".join(summary.split())[:800]
    hint = context.renewed_lease_hint(steps, max_steps, new_limit, note)
    _emit(on_event, {
        "type": "lease.renewed",
        "branch_id": branch_id,
        "steps": steps,
        "lease_limit": new_limit,
        "reason": "renewed",
        "note": note[:300],
    })
    return _LeaseOutcome(action="renew", lease_limit=new_limit, hint=hint)


async def run_branch(store: Store, branch_id: str, model, tools: Tools, runner: BatchRunner, *,
                     max_steps: int = 120,
                     baseline_tree: str | None = None,
                     closing_spec: ClosingSpec = AUTHOR_CLOSING,
                     turn: worldline.SplitTurn | None = None, channel=None,
                     soft_deadline: float | None = None,
                     default_system_prompt: str | None = DEFAULT_SYSTEM_PROMPT,
                     on_event: Callable[[dict], None] | None = None) -> RunResult:
    """Run a branch until the model stops, a failure occurs, or the budget ends."""
    if type(max_steps) is not int or max_steps < 1:
        raise ValueError("max_steps must be a positive integer")
    branch = store.branch(branch_id)
    if branch.state in HALT_STATES:
        return RunResult(branch_id, branch.state, 0, "", branch.tree_id, None, 0, {})
    steps = 0
    trunk_steps = 0
    text = ""
    error: str | None = None
    folded = 0
    counts: Counter[str] = Counter()
    progress = _ProgressTracker()
    contract = _turn_contract(store, branch_id, tools, baseline_tree or branch.tree_id)
    turn_base_tree = contract.baseline
    wrote_workspace = contract.warned or turn_base_tree != branch.tree_id
    stop_reason: str | None = None
    lease_limit = min(max_steps, EDIT_INITIAL_LEASE_STEPS if wrote_workspace else EXPLORE_LEASE_STEPS)
    lease_renewals = 0
    turn = turn or worldline.current_turn(branch_id)
    if turn:
        can_split = (turn.allow_split and tools.workspace is not None and tools.permissions != 'read-only'
                     and turn.max_worldlines >= 2)
        can_probe = turn.allow_probe and turn.max_worldlines >= 1
        if (tools.read_only_probe or not closing_spec.allow_lease_checkpoints or channel or turn.trunk != branch_id
                or not (can_split or can_probe)):
            turn = None
        else:
            turn.allow_split = can_split
    pending_lease_hint: str | None = None
    role = _ACTIVE_ROLE.set(_ACTIVE_ROLE.get() or "trunk")
    try:
        while steps < max_steps:
            result = await step(store, branch_id, model, tools, runner,
                                default_system_prompt=default_system_prompt,
                                step_index=steps + 1, max_steps=max_steps,
                                _progress=progress, _lease_hint=pending_lease_hint, closing_spec=closing_spec,
                                _contract=contract, _wrote_workspace=wrote_workspace,
                                on_event=on_event, _turn=turn, trunk_steps=trunk_steps, channel=channel)
            pending_lease_hint = None
            trunk_steps += 1
            steps += 1 + result.child_steps
            text = result.text or text
            folded += int(result.folded)
            counts.update(result.tool_calls)
            was_wrote = wrote_workspace
            wrote_workspace |= (result.tree_id != turn_base_tree or
                                any(tools.mutates_state(name) for name in result.tool_calls))
            if wrote_workspace and not was_wrote and not lease_renewals:
                lease_limit = min(max_steps, lease_limit + EDIT_INITIAL_LEASE_STEPS - EXPLORE_LEASE_STEPS)
            if result.child_steps:
                lease_limit = min(max_steps, lease_limit + result.child_steps)
            if result.state != "RUNNING":
                break
            if soft_deadline is not None and time.monotonic() >= soft_deadline:
                stop_reason = "time_limit_approaching"
                break
            if result.resume:
                continue
            if not result.tool_calls:
                stop_reason = "missing_conclusion"
                break
            if progress.stop_requested:
                stop_reason = "stall_detected"
                break
            if closing_spec.allow_lease_checkpoints and steps >= lease_limit and steps < max_steps:
                outcome = await _lease_checkpoint(
                    store, branch_id, model, tools, default_system_prompt, on_event,
                    steps=steps, max_steps=max_steps, wrote_workspace=wrote_workspace,
                    contract=contract, turn=turn, runner=runner)
                if outcome.action == "stop":
                    text = outcome.text or text
                    break
                lease_renewals += 1
                steps += outcome.child_steps
                lease_limit = outcome.lease_limit
                pending_lease_hint = outcome.hint
                if soft_deadline is not None and time.monotonic() >= soft_deadline:
                    stop_reason = "time_limit_approaching"
                    break
        else:
            stop_reason = "step_limit_reached"
        if stop_reason is not None:
            outcome = await _closing_turn(
                store, branch_id, model, tools, default_system_prompt, on_event,
                stop_reason=stop_reason, wrote_workspace=wrote_workspace, contract=contract, spec=closing_spec)
            text = outcome.text
    except WorkspaceConflict as exc:
        error = str(exc)
        store.set_state(branch_id, 'INCOMPLETE')
    except Exception as exc:  # Cancellation is not a failed branch.
        error = f"{type(exc).__name__}: {exc}"
        store.set_state(branch_id, "FAILED")
    finally:
        _ACTIVE_ROLE.reset(role)
    branch = store.branch(branch_id)
    return RunResult(branch_id, branch.state, steps, text, branch.tree_id, error,
                     folded, dict(counts))
