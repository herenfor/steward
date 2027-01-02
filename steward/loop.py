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
import inspect
import json
import re
import time
import uuid
from collections import Counter
from contextlib import suppress
from dataclasses import dataclass, field
from typing import Callable

from agent_runtime.batch import BatchRunner
from agent_runtime.task_state import TaskRecord

from . import budget, context, snapshots, telemetry as _telemetry, worldline
from .race_apply import WorkspaceConflict
from .context import (
    ProgressTracker as _ProgressTracker,
    build_step_messages as _step_messages,
    fold_receipt as _fold_receipt,
)
from .dag import EFFECT_INTENT, CausalState, Store, VerificationContract, effect_history
from .llm import (
    BudgetExhausted, ModelReply, ToolCall, _ACTIVE_ROLE, _serialized_bytes,
    complete_with_recovery, request_with_recovery,
)
from .paths import is_read_only_permission
from .tools import DEFAULT_SYSTEM_PROMPT, Effect, Invocation, Tools, Write, _PROBE_ERROR

FOLD_HIGH_WATER_BYTES = context.DEFAULT_FOLD_LIMITS.high_water_bytes
FOLD_MIN_RECLAIM_BYTES = context.DEFAULT_FOLD_LIMITS.min_reclaim_bytes
FOLD_HOT_TAIL_NODES = context.DEFAULT_FOLD_LIMITS.hot_tail_nodes
FOLD_MAX_TAIL_BYTES = context.DEFAULT_FOLD_LIMITS.max_tail_bytes
READ_DEDUP_MIN_BYTES = 400
HEARTBEAT_INTERVAL_SECONDS = 5.0
EXPLORE_LEASE_STEPS = 25
_SPILL_PATH_RE = re.compile(r"full output at ([^\]]+)\]")
_FAILURE_PREFIXES = ("Error:", "[command timed out", "[command cancelled", "[command failed")


def _tool_preview(text: str, limit: int = 500) -> str:
    if len(text) <= limit:
        return text
    tail = min(135, max(40, limit // 4))
    head = max(0, limit - tail - 5)
    return f"{text[:head]}\n...\n{text[-tail:]}"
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
    writes: Write = Write(0)
    stop_reason: str | None = None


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
    stop_reason: str | None = None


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
    folded: bool = False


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


async def _tool_heartbeat(on_event, branch_id, names, started, *, step_index=None):
    while True:
        await asyncio.sleep(HEARTBEAT_INTERVAL_SECONDS)
        payload = {'type': 'tool.heartbeat', 'branch_id': branch_id, 'tools': names,
                   'elapsed_ms': round((time.monotonic() - started) * 1000, 1)}
        if step_index is not None:
            payload['step'] = step_index
        _emit(on_event, payload)


def _stale_reminders(claims, edited_paths) -> list[str]:
    parts = []
    for claim in claims:
        text = " ".join(str(claim["text"]).splitlines()).strip()
        paths = ", ".join(p for p in claim["paths"] if p not in edited_paths)
        if paths:
            parts.append(f"Stale claim: {text} (anchored files changed or deleted: {paths})")
    return parts


def _absorb_boundary(store: Store, branch_id: str, on_event: Callable[[dict], None] | None = None) -> None:
    pending = store.pending_inbox(branch_id)
    claims = store.stale_claims(branch_id, mark_reported=False)
    if not pending and not claims:
        return
    inbox = [item['content'] for item in pending]
    steering = [text for text in inbox if not text.startswith("Stale claim: ")]
    reminders = [text for text in inbox if text.startswith("Stale claim: ")]
    if claims:
        head = store.node(store.branch(branch_id).head_id)
        edited = {p for msg in head['messages'] for p in msg.get('_steward_effect', {}).get('edited_paths', ())}
        reminders.extend(_stale_reminders(claims, edited))
    content = '\n\n'.join([*steering, *reminders]) or 'The previous edit invalidated earlier file claims.'
    node_id = store.append_node(branch_id, [{'role': 'user' if steering else 'context', 'content': content}],
                                consume_inbox_ids=[item['id'] for item in pending],
                                report_claim_ids=[claim['id'] for claim in claims])
    if pending:
        _emit(on_event, {"type": "inbox.absorbed", "branch_id": branch_id, "node_id": node_id,
                         "ids": [item["id"] for item in pending]})


async def _capture_workspace(store: Store, tools: Tools,
                             base_tree: str | None, *, for_receipt: bool = False) -> str | None:
    if tools.workspace is None or (not for_receipt and is_read_only_permission(tools.permissions)):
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
    if is_read_only_permission(tools.permissions) or tools.read_only_probe:
        return VerificationContract(baseline, ())
    contract = store.verification_contract(branch_id)
    if contract is None:
        contract = VerificationContract(baseline, ())
    chain = store.raw_chain(branch_id)
    history = effect_history(chain)
    contract.effect_id = history.effect_id
    contract.pending = bool(history.pending)
    if history.operations:
        contract.min_receipt_id = context.receipt_floor(chain, store.receipts(branch_id))
    if not contract.commands and tools.verification_commands:
        contract.commands = tools.verification_commands
        store.require_verification(branch_id, contract.baseline, contract.commands, warned=contract.warned)
    return contract


def _warn_verification(store: Store, branch_id: str, contract: VerificationContract) -> None:
    store.require_verification(branch_id, contract.baseline, contract.commands)
    contract.warned = True


@dataclass
class _Dispatch:
    call: ToolCall
    effect: Effect = Effect()
    error: str | None = None
    invocation: Invocation | None = None
    audit: dict = field(default_factory=dict)

    async def prepare(self, tools, task_id):
        if self.error:
            return
        request = self.effect.approval
        if request is not None and tools.permissions == 'read-only-exec' and not tools.authorizer:
            label = 'bash' if self.call.name == 'bash' else request.title
            self.error = f'Error: {label} requires per-command approval in read-only-exec mode'
            return
        if request and tools.authorizer and not await tools.authorizer(task_id, self.call, request):
            label = 'bash command' if self.call.name == 'bash' else request.title
            self.error = f'Error: permission denied by user for {label}'
            return
        try:
            self.invocation = tools.invocation(self.call.name, self.call.arguments, task_id)
        except Exception as exc:
            self.error = f'Error: {exc}'

    def finish(self, records, batch_error):
        if self.error:
            return self.error
        record = next(records, None)
        if record is None:
            return batch_error or 'Error: tool batch produced no record'
        try:
            return self.invocation.finish(record)
        except Exception as exc:
            return f'Error: {exc}'


async def _segments(tool_calls: list[ToolCall], tools: Tools):
    """Resolve lazily: an earlier exclusive segment can change path resolution."""
    parallel = []
    for call in tool_calls:
        try:
            if tools.read_only_probe and call.name not in ('read', 'glob', 'grep'):
                raise ValueError(_PROBE_ERROR)
            effect = await tools.resolve_effect(call.name, call.arguments)
            if effect.writes & ~tools.writable:
                raise ValueError(tools.write_denied(call.name))
            if not (effect.writes or effect.check is not None or effect.approval or effect.exclusive):
                parallel.append(_Dispatch(call, effect))
                continue
            single = _Dispatch(call, effect)
        except Exception as exc:  # Unknown/disallowed tools are plain text, never dispatched.
            single = _Dispatch(call, error=f'Error: {exc}')
        if parallel:
            yield parallel
            parallel = []
        yield [single]
    if parallel:
        yield parallel


@dataclass
class _ExecutedTools:
    tree_id: str | None
    messages: list[dict]
    receipts: list[tuple[ToolCall, str, str, int, str | None]]
    edited_paths: set[str]
    writes: Write = Write(0)
    effect_id: str | None = None

    @property
    def tool_results(self) -> list[dict]:
        return [m for m in self.messages if m['role'] == 'tool']


async def _execute_segments(store: Store, branch_id: str, base_tree: str | None, tools: Tools,
                            runner: BatchRunner, calls: list[ToolCall], task_prefix: str, on_event,
                            *, step_index: int | None = None) -> _ExecutedTools:
    sole = getattr(tools, 'requires_sole_call', None)
    if len(calls) > 1 and sole and (name := next((c.name for c in calls if sole(c.name)), None)):
        message = f'Error: {name} must be the sole tool call. No tools in this batch ran.'
        return _ExecutedTools(base_tree, [dict(role='tool', tool_call_id=c.call_id, content=message)
                                         for c in calls], [], set())
    needs_reads = any(
        call.name == "read" and not (isinstance(call.arguments, dict) and call.arguments.get("outline"))
        for call in calls)
    prior_reads = context.collect_context_reads(store, branch_id, tools) if needs_reads else {}
    tree = base_tree
    needs_capture = True
    tool_messages = []
    receipts = []
    edited_paths = set()
    writes = Write(0)
    effect_id = None
    active_budget = budget.current_budget()
    handled_count = 0
    wall_stopped = active_budget is not None and active_budget.wall_exhausted()
    if wall_stopped:
        needs_capture = False
    else:
        async for segment in _segments(calls, tools):
            if active_budget is not None and active_budget.wall_exhausted():
                wall_stopped = True
                break
            specs = []
            for item in segment:
                call, effect = item.call, item.effect
                target_tool, target_args = call.name, call.arguments
                with suppress(Exception):
                    target_tool, target_args = tools.resolve_call(call.name, call.arguments)
                started_event = {"type": "tool.started", "branch_id": branch_id,
                                 "call_id": call.call_id, "name": call.name,
                                 "arguments": call.arguments}
                if target_tool != call.name:
                    started_event.update(target_tool=target_tool, target_arguments=target_args)
                _emit(on_event, started_event)
                await item.prepare(tools, f'{task_prefix}:{call.call_id}')
                if item.invocation is None:
                    continue
                if active_budget is not None and active_budget.wall_exhausted():
                    item.invocation = None
                    wall_stopped = True
                    break
                specs.append(item.invocation.spec)
                if effect.writes & Write.EXTERNAL:
                    if needs_capture and writes & Write.TREE:
                        # Keep earlier edits undoable if preemption leaves just this intent.
                        tree = await _capture_workspace(store, tools, tree)
                    # The operation itself names the new causal state, even without any receipts.
                    effect_id = uuid.uuid4().hex
                    try:
                        target, _ = tools.resolve_call(call.name, call.arguments)
                    except ValueError:
                        target = call.name
                    title = effect.approval.title if effect.approval else target
                    item.audit.update(operation_id=effect_id, effect_id=effect_id, tool=target,
                                      title=title[:240], call_id=call.call_id, writes=int(effect.writes))
                    store.append_node(branch_id, [{'role': EFFECT_INTENT, **item.audit}], tree_id=tree)
                writes |= effect.writes
            if wall_stopped:
                break
            records: list[TaskRecord] | None
            batch_error: str | None = None
            heartbeat = None
            if specs and on_event is not None and (HEARTBEAT_INTERVAL_SECONDS or 0) > 0:
                names = [item.call.name for item in segment if item.invocation is not None]
                heartbeat = asyncio.create_task(_tool_heartbeat(on_event, branch_id, names, time.monotonic(),
                                                                step_index=step_index))
            has_bash = any(item.call.name == "bash" for item in segment if item.invocation is not None)
            seg_t0 = time.monotonic()
            try:
                records = (await runner.run(specs)).records if specs else []
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - a broken batch must not kill the loop
                records = None
                batch_error = f"Error: tool batch failed: {exc}"
            finally:
                if specs:
                    seg_ms = max(0.0, (time.monotonic() - seg_t0) * 1000.0)
                    _telemetry.record_phase("tool_exec_ms", seg_ms)
                    if has_bash:
                        _telemetry.record_phase("bash_exec_ms", seg_ms)
                if heartbeat is not None:
                    heartbeat.cancel()
                    await asyncio.gather(heartbeat, return_exceptions=True)
            segment_receipts = []
            media_calls, images = [], []
            results = iter(records or ())
            for item in segment:
                call, effect = item.call, item.effect
                target_tool = call.name
                with suppress(Exception):
                    target_tool, _ = tools.resolve_call(call.name, call.arguments)
                text = item.finish(results, batch_error)
                text = context.dedup_read_output(call, text, tools, prior_reads, min_bytes=READ_DEDUP_MIN_BYTES)
                tool_messages.append({"role": "tool", "tool_call_id": call.call_id, "content": text})
                failed = context.tool_result_failed(text) or text.startswith(_FAILURE_PREFIXES)
                rc = context.exit_code(text)
                spill_match = _SPILL_PATH_RE.search(text)
                spill_path = spill_match.group(1) if spill_match else None
                item_edited: list[str] = []
                if item.invocation is not None:
                    if attached := tools.pop_media(item.invocation.spec.task_id):
                        media_calls.append(call.call_id)
                        images.extend(attached)
                    drain_artifacts = getattr(tools, 'consume_external_artifact_writes', None)
                    artifact_writes = drain_artifacts() if drain_artifacts is not None else []
                    item_writes = effect.writes | (Write.EXTERNAL if artifact_writes else Write(0))
                    if artifact_writes and not (effect.writes & Write.EXTERNAL):
                        writes |= item_writes
                        effect_id = uuid.uuid4().hex
                        title = effect.approval.title if effect.approval else target_tool
                        item.audit.update(operation_id=effect_id, effect_id=effect_id, tool=target_tool,
                                          title=title[:240], call_id=call.call_id, writes=int(item_writes))
                    if item_writes:
                        needs_capture = True
                        tool_messages[-1]['_steward_effect'] = dict(item.audit, writes=int(item_writes), failed=failed)
                        if item_writes & Write.EXTERNAL:
                            tool_messages[-1]['external_write_after'] = len(receipts)
                        touched = context.invalidate_reads(prior_reads, item_writes, call.name, call.arguments, tools)
                        if artifact_writes and (art_dir := getattr(tools, 'artifact_dir', None)) is not None:
                            touched.update(str(art_dir / rel) for rel in artifact_writes)
                        if not failed and touched:
                            item_edited = sorted(touched)
                            edited_paths.update(touched)
                            tool_messages[-1]['_steward_effect']['edited_paths'] = item_edited
                    receipt = tools.extract_receipt(call, text)
                    if receipt is None and effect.check is not None and rc is not None:
                        receipt = effect.check, rc
                    if receipt is not None:
                        key, r_rc = receipt
                        segment_receipts.append((call, key, text, r_rc))
                finished_event: dict = {
                    "type": "tool.finished", "branch_id": branch_id,
                    "call_id": call.call_id, "name": call.name,
                    "failed": failed, "preview": _tool_preview(text),
                }
                if rc is not None:
                    finished_event["exit_code"] = rc
                if spill_path is not None:
                    finished_event["spill_path"] = spill_path
                if item_edited:
                    finished_event["edited_paths"] = item_edited
                if target_tool != call.name:
                    finished_event["target_tool"] = target_tool
                _emit(on_event, finished_event)
            handled_count += len(segment)
            if images:
                tool_messages.append({'role': 'context', 'tool_media': True, 'images': images,
                                      'content': f"[Visual media attached for tool call(s) {', '.join(media_calls)}]"})
            if segment_receipts:
                # Diagnostics observe the live workspace without advancing the read-only turn's tree.
                receipt_tree = await _capture_workspace(store, tools, tree, for_receipt=True)
                if not is_read_only_permission(tools.permissions):
                    tree = receipt_tree
                needs_capture = False
                receipts.extend((*receipt, receipt_tree) for receipt in segment_receipts)
            if active_budget is not None and active_budget.wall_exhausted():
                wall_stopped = True
                break

    if wall_stopped:
        msg = "Error: budget_reached; tool was not dispatched."
        for call in calls[handled_count:]:
            tool_messages.append({"role": "tool", "tool_call_id": call.call_id, "content": msg})
            _emit(on_event, {
                "type": "tool.finished", "branch_id": branch_id,
                "call_id": call.call_id, "name": call.name,
                "failed": True, "preview": msg,
            })

    if needs_capture:
        tree = await _capture_workspace(store, tools, tree)
    return _ExecutedTools(tree, tool_messages, receipts, edited_paths, writes, effect_id)


def _append_bash_hints(batch: _ExecutedTools, tools: Tools) -> None:
    if tools.read_only_probe:
        return
    count = 0
    for call, command, text, rc, _ in batch.receipts:
        if call.name != 'bash':
            continue
        try:
            hint = tools.bash_hint(command, text, rc)
            line = ' '.join((hint or '').split())[:240]
        except Exception:  # Domain advice must never prevent an observation from committing.
            continue
        if line:
            batch.messages.append({'role': 'context', 'content': f'[Domain hint for bash: {line}]'})
            count += 1
            if count == 3:
                break


def _worldline_offers(turn, trunk_steps, remaining):
    if not turn or remaining is None:
        return False, False
    if (active := budget.current_budget()) is not None and active.exhausted:
        return False, False
    return turn.offer_ready(trunk_steps, remaining), turn.probe_eligible(remaining)


def _has_worldline_directive(turn, text: str, *, lease: bool = False) -> bool:
    if not turn or not text:
        return False
    parsers = []
    if turn.allow_probe or turn.probe_offered:
        parsers.append(worldline.parse_probe)
    if turn.allow_split or turn.offered or turn.declined or turn.splits_used:
        parsers.append(worldline.parse_split)
    for parse in parsers:
        try:
            if parse(text, turn.max_worldlines, lease=lease) is not None:
                return True
        except worldline.Declined:
            return True
    return False


async def step(store: Store, branch_id: str, model, tools: Tools, runner: BatchRunner, *,
               default_system_prompt: str | None = DEFAULT_SYSTEM_PROMPT,
               step_index: int | None = None,
               max_steps: int | None = None,
               wrap_up_deadline: float | None = None,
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
    _absorb_boundary(store, branch_id, on_event)
    branch = store.branch(branch_id)
    tools.tree_id = branch.tree_id

    definitions = tools.definitions()
    correction = []
    folded = False
    remaining = max_steps - step_index if max_steps is not None and step_index is not None else None
    split_elig, probe_elig = _worldline_offers(_turn, trunk_steps, remaining)
    while True:
        extra_notes = _turn.context_notes(split_elig, remaining=remaining) if _turn else None
        messages, pending_note = context.prepare_step_messages(
            store, branch_id, default_system_prompt, tools, contract, _lease_hint, extra_notes)
        messages.extend(correction)
        if context.preflight_fold(store, branch, model, default_system_prompt, messages,
                                  tools=tools, contract=contract, limits=_fold_limits(),
                                  split_headroom=split_elig or probe_elig, on_event=on_event):
            folded = True
            continue  # Rebuild the request including transient hints and corrections.
        if split_elig and not _turn.confirm_split_offer(model, messages):
            split_elig = False
            continue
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
            active = budget.current_budget()
            if active is not None and active.exhausted:
                if _has_worldline_directive(_turn, reply.text, lease=False):
                    raise BudgetExhausted(active.reached or "budget_reached")
            else:
                result = await _turn.respond(store, model, tools, runner, reply, prefix, remaining,
                                             default_system_prompt, on_event, lease=False, trunk_steps=trunk_steps,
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
        step_stop_reason = None
        if state == "INCOMPLETE":
            step_stop_reason = "unverified_complete_rejected"
            event.update(finalized=True, stop_reason=step_stop_reason, state=state)
        _emit(on_event, event)
        return StepResult(branch_id, node_id, tree, state, terminal.text, folded=folded,
                          stop_reason=step_stop_reason)

    task_prefix = f'{branch_id}:{step_index}' if channel else branch_id
    paused = getattr(tools, 'host_wait_seconds', 0)
    batch = await _execute_segments(store, branch_id, branch.tree_id, tools, runner, reply.tool_calls,
                                    task_prefix, on_event, step_index=step_index)
    before = CausalState(branch.tree_id, contract.effect_id)
    contract.effect_id = batch.effect_id or contract.effect_id
    # An external intent advances the audit ID even if the operation failed.
    results = batch.tool_results
    state_advanced = batch.tree_id != branch.tree_id or any(
        'external_write_after' in m and not m['_steward_effect']['failed'] for m in results)
    # Check raw results before annotations move trailing bash exit codes.
    any_failed = any(context.tool_result_failed(str(m.get('content', ''))) for m in results)
    progress = _progress or _ProgressTracker()
    targets = []
    for call in reply.tool_calls:
        target = call.name
        with suppress(Exception):
            target = tools.resolve_call(call.name, call.arguments)[0]
        targets.append(target)
    observation = context.annotate_step_observations(
        reply.tool_calls, results, batch.receipts, prev_state=before, state_advanced=state_advanced, targets=targets,
        new_state=CausalState(batch.tree_id, contract.effect_id), step_index=step_index,
        max_steps=max_steps, progress=progress, commands=contract.commands)
    if observation is not None:
        batch.messages.append(observation)

    if wrap_up_deadline is not None:
        wrap_up_deadline += getattr(tools, 'host_wait_seconds', 0) - paused
    if not progress.wrap_up_warned and (
            (max_steps is not None and max_steps >= 10 and remaining == max(2, round(max_steps * 0.12)))
            or (wrap_up_deadline is not None and time.monotonic() >= wrap_up_deadline)):
        batch.messages.append({'role': 'context', 'content': context.BUDGET_WRAP_UP_HINT})
        progress.wrap_up_warned = True

    if channel:
        bus, i = channel
        interest = {*worldline.read_paths(reply.tool_calls, tools), *worldline.batch_changes(store.db, branch.tree_id, batch)}
        notice, ack = bus.prepare(i, batch.tree_id, interest)
        if notice:
            context.append_tool_hint(results, notice)
    _append_bash_hints(batch, tools)
    boundary = context.external_write_after(batch.messages)
    if boundary == 0:
        contract.min_receipt_id = max((r['id'] for r in store.receipts(branch_id, limit=1)), default=0)
    receipts = [dict(command=command, output=text, exit_code=rc, workspace=tree)
                for _, command, text, rc, tree in batch.receipts]
    node_id, receipt_ids = store.append_step(branch_id, [*prefix, assistant, *batch.messages],
                                             tree_id=batch.tree_id, receipts=receipts)
    if boundary:
        contract.min_receipt_id = receipt_ids[boundary - 1]
    if channel:
        ack()
    if _turn:
        _turn.observe(store.db, branch.tree_id, batch, reply.tool_calls, tools)
    drop_tail = progress.stall_warned or any_failed
    if not ((active := budget.current_budget()) is not None and active.exhausted):
        folded |= await context.post_step_fold(store, branch_id, node_id, batch.tree_id, model,
                                               default_system_prompt, contract=contract, remaining_steps=remaining,
                                               keep_tail=not drop_tail, writable=bool(tools.writable),
                                               wrap_up_warned=progress.wrap_up_warned,
                                               sent_messages=sent_messages, result_count=1 + len(batch.messages),
                                               tool_definitions=definitions, limits=_fold_limits(), on_event=on_event)
    _emit(on_event, {"type": "step.committed", "branch_id": branch_id,
                     "node_id": node_id, "tree_id": batch.tree_id, "folded": folded})
    return StepResult(branch_id, node_id, batch.tree_id, "RUNNING", reply.text,
                      [call.name for call in reply.tool_calls], folded, writes=batch.writes)


_tree_checks = context.branch_checks


def _tree_verification_state(store: Store, branch_id: str, tree_id: str | None,
                             commands: tuple[str, ...] = (), *, local=False) -> tuple[str, int | None]:
    if not commands:
        return "unknown", None
    return context.check_status(_tree_checks(store, branch_id, tree_id, commands, local=local))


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
    checks = _tree_checks(store, branch_id, tree, contract.commands, contract.min_receipt_id or 0,
                          local=tools.writable == Write.TREE)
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


def _deterministic_budget_closing(active_budget: budget.TurnBudget | None,
                                  ledger: _ClosingLedger) -> ClosingOutcome:
    limit = active_budget.reached if active_budget is not None and active_budget.reached else "budget"
    note = context._ledger_note(ledger.has_changes, ledger.verified, ledger.last_bash_exit, ledger.blast_radius)
    state = "COMPLETE" if ledger.allows_complete else "INCOMPLETE"
    return ClosingOutcome(f"Budget limit ({limit}) reached. Kernel ledger: {note}", state, state)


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
    active_budget = budget.current_budget()
    is_trunk = _ACTIVE_ROLE.get() in (None, "trunk")
    use_budget_closing = stop_reason == "budget_reached" and is_trunk

    async def fallback() -> ClosingOutcome:
        nonlocal tree_id, ledger
        tree_id, ledger = await _live_ledger(
            store, branch_id, tools, wrote_workspace, contract, tree_id)
        outcome = _deterministic_budget_closing(active_budget, ledger)
        _commit_closing(store, branch_id, ModelReply(text=outcome.text), tree_id, outcome, stop_reason, on_event)
        return outcome

    try:
        reply = await complete_with_recovery(
            model, messages, None, branch_id=branch_id, closing=use_budget_closing)
    except BudgetExhausted:
        if not is_trunk:
            raise
        return await fallback()
    except Exception:
        if is_trunk and active_budget is not None and (stop_reason == "budget_reached" or active_budget.exhausted):
            return await fallback()
        raise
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
                            contract: VerificationContract, turn=None, runner=None, trunk_steps=0,
                            wrap_up_warned=False) -> _LeaseOutcome:
    """Mid-run stage review at a segmented lease boundary.

    Never persists a synthetic user message into ``store``.  Returns either a
    terminal ``stop`` outcome (after persisting the finalized assistant summary)
    or a ``renew`` outcome carrying a transient hint for the next tool step.
    """
    branch = store.branch(branch_id)
    tree_id, ledger = await _live_ledger(
        store, branch_id, tools, wrote_workspace, contract, branch.tree_id)

    remaining = max_steps - steps
    split_eligible, probe_eligible = _worldline_offers(turn, trunk_steps, remaining)
    while True:
        question = {"role": "context", "content": context.lease_checkpoint_prompt(
            steps, max_steps, wrote_workspace, ledger.has_changes, ledger.verified,
            last_bash_exit=ledger.last_bash_exit, blast_radius=ledger.blast_radius,
            allow_split=split_eligible, allow_probe=probe_eligible,
            max_worldlines=turn.max_worldlines if turn else 4)}
        extra_notes = turn.context_notes(split_eligible, remaining=remaining) if turn else None
        messages, note = context.prepare_step_messages(store, branch_id, default_system_prompt, tools, contract, None,
                                                       extra_notes)
        messages.append(question)
        if (split_eligible or probe_eligible) and context.preflight_fold(
                store, branch, model, default_system_prompt, messages, contract=contract, tools=tools,
                split_headroom=True, limits=_fold_limits(), on_event=on_event):
            continue
        if split_eligible and not turn.confirm_split_offer(model, messages):
            split_eligible = False
            continue
        break
    if hasattr(model, "pin_tools"):
        model.pin_tools(branch_id, tools.definitions())
    sent, reply = await request_with_recovery(model, messages, None, branch_id=branch_id)
    active_budget = budget.current_budget()
    if turn and not reply.tool_calls:
        if active_budget is not None and active_budget.exhausted:
            if _has_worldline_directive(turn, reply.text, lease=True):
                raise BudgetExhausted(active_budget.reached or "budget_reached")
        else:
            prefix = [note, question] if note else [question]
            result = await turn.respond(store, model, tools, runner, reply, prefix, remaining,
                                        default_system_prompt, on_event, lease=True, sent=sent, trunk_steps=trunk_steps)
            if result:
                if result.state != 'RUNNING':
                    return _LeaseOutcome('stop', state=result.state)
                new_limit = min(max_steps, steps + result.child_steps + LEASE_RENEWAL_STEPS)
                _emit(on_event, dict(type='lease.renewed', branch_id=branch_id, steps=steps + result.child_steps,
                                     lease_limit=new_limit, reason='worldline'))
                return _LeaseOutcome('renew', lease_limit=new_limit, child_steps=result.child_steps)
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
    folded = False
    low = getattr(model, 'soft_fold_low_tokens', None)
    if declared == 'RENEW' and low is not None and not (active_budget is not None and active_budget.exhausted):
        projection = store.projection(branch_id, default_system_prompt=default_system_prompt)
        if context.estimated_tokens(model, branch_id, projection) >= low:
            folded = await context.post_step_fold(
                store, branch_id, branch.head_id, tree_id, model, default_system_prompt,
                contract=contract, remaining_steps=max_steps - steps, keep_tail=False, wrap_up_warned=wrap_up_warned,
                sent_messages=[*sent, _assistant_message(reply)], result_count=0,
                tool_definitions=tools.definitions(), limits=_fold_limits(), on_event=on_event)
    _emit(on_event, {
        "type": "lease.renewed",
        "branch_id": branch_id,
        "steps": steps,
        "lease_limit": new_limit,
        "reason": "renewed",
        "folded": folded,
        "note": note[:300],
    })
    return _LeaseOutcome(action="renew", lease_limit=new_limit, hint=hint, folded=folded)


async def run_branch(store: Store, branch_id: str, model, tools: Tools, runner: BatchRunner, *,
                     max_steps: int = 120,
                     baseline_tree: str | None = None,
                     closing_spec: ClosingSpec = AUTHOR_CLOSING,
                     turn: worldline.SplitTurn | None = None, channel=None,
                     soft_deadline: float | None = None,
                     run_timeout: float | None = None,
                     on_safe_point: Callable | None = None,
                     default_system_prompt: str | None = DEFAULT_SYSTEM_PROMPT,
                     on_event: Callable[[dict], None] | None = None) -> RunResult:
    """Run a branch until the model stops, a failure occurs, or the budget ends."""
    if type(max_steps) is not int or max_steps < 1:
        raise ValueError("max_steps must be a positive integer")
    wrap_up_deadline = None
    if run_timeout is not None and soft_deadline is None:
        start = time.monotonic()
        soft_deadline = start + run_timeout - min(60.0, run_timeout * 0.08)
        wrap_up_deadline = start + run_timeout * 0.85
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
    wrote_workspace = contract.warned or turn_base_tree != branch.tree_id or contract.effect_id is not None
    stop_reason: str | None = None
    lease_limit = min(max_steps, EDIT_INITIAL_LEASE_STEPS if wrote_workspace else EXPLORE_LEASE_STEPS)
    lease_renewals = 0
    turn = turn or worldline.current_turn(branch_id)
    if turn:
        can_split = (turn.allow_split and tools.workspace is not None and turn.max_worldlines >= 2
                     and not is_read_only_permission(tools.permissions))
        can_probe = turn.allow_probe and turn.max_worldlines >= 1
        if (tools.read_only_probe or not closing_spec.allow_lease_checkpoints or channel or turn.trunk != branch_id
                or not (can_split or can_probe or on_safe_point)):
            turn = None
        else:
            turn.allow_split = can_split
    pending_lease_hint: str | None = None
    role = _ACTIVE_ROLE.set(_ACTIVE_ROLE.get() or "trunk")
    is_child = _ACTIVE_ROLE.get() != "trunk"
    active_budget = budget.current_budget()

    async def safe_point():
        # No children, pending batches or unaccounted step results at this boundary.
        nonlocal tools, progress, contract
        if on_safe_point is None or _ACTIVE_ROLE.get() != 'trunk' or channel or tools.read_only_probe:
            return
        replacement = on_safe_point()
        if inspect.isawaitable(replacement):
            replacement = await replacement
        if replacement is not None:
            tools = replacement
            progress = _ProgressTracker(wrap_up_warned=progress.wrap_up_warned)
            if not contract.commands and tools.verification_commands:
                contract = _turn_contract(store, branch_id, tools, turn_base_tree)

    try:
        while steps < max_steps:
            if active_budget is not None and active_budget.exhausted:
                stop_reason = "budget_reached"
                break
            warned = progress.stall_warned
            paused = getattr(tools, 'host_wait_seconds', 0)
            try:
                result = await step(store, branch_id, model, tools, runner,
                                    default_system_prompt=default_system_prompt,
                                    step_index=steps + 1, max_steps=max_steps, wrap_up_deadline=wrap_up_deadline,
                                    _progress=progress, _lease_hint=pending_lease_hint, closing_spec=closing_spec,
                                    _contract=contract, _wrote_workspace=wrote_workspace,
                                    on_event=on_event, _turn=turn, trunk_steps=trunk_steps, channel=channel)
            except BudgetExhausted:
                stop_reason = "budget_reached"
                break
            pending_lease_hint = None
            trunk_steps += 1
            steps += 1 + result.child_steps
            text = result.text or text
            folded += int(result.folded)
            counts.update(result.tool_calls)
            was_wrote = wrote_workspace
            wrote_workspace |= result.tree_id != turn_base_tree or bool(result.writes)
            if wrote_workspace and not was_wrote and not lease_renewals:
                lease_limit = min(max_steps, lease_limit + EDIT_INITIAL_LEASE_STEPS - EXPLORE_LEASE_STEPS)
            if result.child_steps:
                lease_limit = min(max_steps, lease_limit + result.child_steps)
            # step pins tools.tree_id to the pre-batch tree, even on a dirty trunk.
            if (turn and turn.explicit_split and not turn.splits_used and not turn.declined
                    and not turn.mutation_checkpoint_scheduled and result.writes & Write.TREE
                    and result.tree_id != tools.tree_id):
                turn.mutation_checkpoint_scheduled = True
                lease_limit = min(lease_limit, steps + 5)
            if soft_deadline is not None:
                waited = getattr(tools, 'host_wait_seconds', 0) - paused
                soft_deadline += waited
                if wrap_up_deadline is not None:
                    wrap_up_deadline += waited
            if not warned and progress.stall_warned:
                _emit(on_event, dict(type='progress.stalled', branch_id=branch_id, severity='warning'))
            await safe_point()
            if result.state != "RUNNING":
                if result.stop_reason:
                    stop_reason = result.stop_reason
                break
            if active_budget is not None and active_budget.exhausted:
                stop_reason = "budget_reached"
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
                _emit(on_event, dict(type='progress.stalled', branch_id=branch_id, severity='stopped'))
                break
            if closing_spec.allow_lease_checkpoints and steps >= lease_limit and steps < max_steps:
                try:
                    outcome = await _lease_checkpoint(
                        store, branch_id, model, tools, default_system_prompt, on_event,
                        steps=steps, max_steps=max_steps, wrote_workspace=wrote_workspace,
                        contract=contract, turn=turn, runner=runner, trunk_steps=trunk_steps,
                        wrap_up_warned=progress.wrap_up_warned)
                except BudgetExhausted:
                    stop_reason = "budget_reached"
                    break
                steps += outcome.child_steps
                folded += outcome.folded
                await safe_point()
                if outcome.action == "stop":
                    text = outcome.text or text
                    stop_reason = "lease_checkpoint"
                    break
                lease_renewals += 1
                lease_limit = outcome.lease_limit
                pending_lease_hint = outcome.hint
                if active_budget is not None and active_budget.exhausted:
                    stop_reason = "budget_reached"
                    break
                if soft_deadline is not None and time.monotonic() >= soft_deadline:
                    stop_reason = "time_limit_approaching"
                    break
        else:
            stop_reason = "step_limit_reached"
        if stop_reason == "budget_reached" and is_child:
            if store.branch(branch_id).state not in HALT_STATES:
                store.set_state(branch_id, "INCOMPLETE")
        elif stop_reason is not None and (
                store.branch(branch_id).state == "RUNNING"
                or (stop_reason == "budget_reached" and store.branch(branch_id).state not in HALT_STATES)):
            try:
                outcome = await _closing_turn(
                    store, branch_id, model, tools, default_system_prompt, on_event,
                    stop_reason=stop_reason, wrote_workspace=wrote_workspace, contract=contract, spec=closing_spec)
                text = outcome.text
            except BudgetExhausted:
                stop_reason = "budget_reached"
                if store.branch(branch_id).state not in HALT_STATES:
                    store.set_state(branch_id, "INCOMPLETE")
    except WorkspaceConflict as exc:
        error = str(exc)
        stop_reason = "workspace_conflict"
        store.set_state(branch_id, 'INCOMPLETE')
    except Exception as exc:  # Cancellation is not a failed branch.
        error = f"{type(exc).__name__}: {exc}"
        stop_reason = "error"
        store.set_state(branch_id, "FAILED")
    finally:
        _ACTIVE_ROLE.reset(role)
    branch = store.branch(branch_id)
    return RunResult(branch_id, branch.state, steps, text, branch.tree_id, error,
                     folded, dict(counts), stop_reason=stop_reason)
