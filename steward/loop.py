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
from .llm import ModelResponseError
from .tools import DEFAULT_SYSTEM_PROMPT, Invocation, Tools

FOLD_HIGH_WATER_BYTES = 280_000
FOLD_MIN_RECLAIM_BYTES = 32_000
FOLD_HOT_TAIL_NODES = 4
FOLD_MAX_TAIL_BYTES = 120_000
EXPLORE_LEASE_STEPS = 25
EDIT_INITIAL_LEASE_STEPS = 50
LEASE_RENEWAL_STEPS = 35
UNVERIFIED_VERIFY_LEASE_STEPS = 10
HALT_STATES = frozenset({"COMPLETE", "FAILED"})
_EXIT_CODE = re.compile(r"\[exit code: (-?\d+)\]\s*$")
_STATUS_LINE = re.compile(
    r"^[ \t`*_]*STEWARD_STATUS:[ \t`*_]*(COMPLETE|INCOMPLETE)[ \t`*_.]*$")
_LEASE_STATUS_LINE = re.compile(
    r"^[ \t`*_]*STEWARD_STATUS:[ \t`*_]*(COMPLETE|RENEW|INCOMPLETE)[ \t`*_.]*$")
_DIRTY_REMINDED_CYCLE: dict[str, int] = {}
_ONE_STEP_HINT = (
    "[steward: 1 tool step remaining in current lease — run any final check if "
    "needed; a tool-free closing summary turn will follow automatically if the "
    "tool budget ends.]"
)
_STALL_HINT = (
    "[steward: stall-detected — recent tool calls repeated identical observations, "
    "oscillated between prior workspace snapshots, or failed repeatedly without "
    "new progress. If you already have enough evidence, answer now without tools; "
    "otherwise change strategy.]"
)
_CLEAN = {"edit", "write"}
_TRUNCATION_RETRIES = 2
_TRUNCATION_HINT = (
    "The previous reply was truncated. Split changes into smaller edits and send only "
    "the next small change in this reply."
)


def _closing_prompt(stop_reason: str, has_changes: bool,
                    verified_on_current_tree: bool, *,
                    last_bash_exit: int | None = None) -> str:
    verified_label = str(verified_on_current_tree) if has_changes else "n/a"
    exit_note = (
        f"; last_bash_exit={last_bash_exit}"
        if has_changes and not verified_on_current_tree
        and last_bash_exit is not None and last_bash_exit != 0
        else ""
    )
    return (
        "[steward: closing turn — the tool loop has stopped "
        f"({stop_reason}); tool use is disabled. Kernel ledger: "
        f"has_changes={has_changes}; "
        f"verified_on_current_tree={verified_label}{exit_note}. "
        "If the user's request is fully answered or completed (for example a "
        "read-only investigation has enough evidence, or code changes are "
        "verified), return the complete final report or delivery summary. If the "
        "task is unfinished, verification failed, or you are blocked, return a "
        "clear stage handoff: what is done, what just happened, the blocker, and "
        "what remains. End with one final line exactly "
        "STEWARD_STATUS: COMPLETE or STEWARD_STATUS: INCOMPLETE. Do not call tools.]"
    )


def _lease_checkpoint_prompt(steps: int, max_steps: int, wrote_workspace: bool,
                             has_changes: bool, verified_on_current_tree: bool, *,
                             last_bash_exit: int | None = None) -> str:
    mode = "workspace_modified" if wrote_workspace else "read_only"
    verified_label = str(verified_on_current_tree) if has_changes else "n/a"
    exit_note = (
        f"; last_bash_exit={last_bash_exit}"
        if has_changes and not verified_on_current_tree
        and last_bash_exit is not None and last_bash_exit != 0
        else ""
    )
    return (
        "[steward: lease checkpoint — tool use is temporarily paused for a "
        f"stage review. Kernel ledger: steps_used={steps}/{max_steps}; "
        f"mode={mode}; has_changes={has_changes}; "
        f"verified_on_current_tree={verified_label}{exit_note}. "
        "End with exactly one final line choosing one of:\n"
        "- STEWARD_STATUS: COMPLETE — task is fully answered (read-only) or "
        "fixed and verified on the current tree; output the complete final "
        "delivery summary above this line.\n"
        "- STEWARD_STATUS: RENEW — genuine multi-step work remains; output a "
        "concise stage checkpoint (what is confirmed/done + concrete plan for "
        "the next lease window) above this line.\n"
        "- STEWARD_STATUS: INCOMPLETE — blocked by an external requirement or "
        "user decision needed; output a clear handoff summary above this line.\n"
        "Do not call tools.]"
    )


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


def _append_tool_hint(tool_messages: list[dict], hint: str) -> None:
    if not tool_messages:
        return
    content = tool_messages[-1].get("content")
    text = content if isinstance(content, str) else str(content or "")
    tool_messages[-1]["content"] = text + "\n\n" + hint


def _canonical_arguments(arguments) -> str:
    try:
        return json.dumps(arguments, ensure_ascii=False, sort_keys=True,
                          separators=(",", ":"))
    except (TypeError, ValueError):
        return repr(arguments)


def _tool_result_failed(text: str) -> bool:
    if text.lstrip().startswith("Error:"):
        return True
    code = _exit_code(text)
    return code is not None and code != 0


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


@dataclass
class _ProgressTracker:
    """Zero-marginal-progress detector owned by one ``run_branch`` call."""

    seen_steps: set[tuple[str | None, tuple[tuple[str, str], ...]]] = field(
        default_factory=set)
    seen_trees: set[str] = field(default_factory=set)
    tree_revisits: int = 0
    error_streak: int = 0
    stall_warned: bool = False
    stalls_after_warning: int = 0
    stop_requested: bool = False

    def observe(self, *, prev_tree: str | None, new_tree: str | None,
                signatures: tuple[tuple[str, str], ...],
                tool_messages: list[dict]) -> None:
        if self.stop_requested:
            return

        duplicate = False
        if signatures:
            key = (prev_tree, signatures)
            duplicate = key in self.seen_steps
            self.seen_steps.add(key)

        if prev_tree is not None:
            self.seen_trees.add(prev_tree)
        cycle = False
        if new_tree is not None and new_tree != prev_tree:
            if new_tree in self.seen_trees:
                self.tree_revisits += 1
                cycle = self.tree_revisits >= 2
            else:
                self.tree_revisits = 0
                self.seen_trees.add(new_tree)

        results = [str(message.get("content", "")) for message in tool_messages]
        all_failed = bool(results) and all(_tool_result_failed(text)
                                           for text in results)
        unchanged = new_tree == prev_tree
        if unchanged and all_failed:
            self.error_streak += 1
        else:
            self.error_streak = 0
        error_stall = unchanged and all_failed and self.error_streak >= 3

        if not (duplicate or cycle or error_stall):
            self.stalls_after_warning = 0
            return
        if not self.stall_warned:
            self.stall_warned = True
            self.stalls_after_warning = 0
            _append_tool_hint(tool_messages, _STALL_HINT)
            return
        self.stalls_after_warning += 1
        if self.stalls_after_warning >= 2:
            self.stop_requested = True


@dataclass(frozen=True)
class _ClosingOutcome:
    text: str
    state: str


@dataclass(frozen=True)
class _LeaseOutcome:
    action: str  # "stop" | "renew"
    text: str = ""
    state: str | None = None
    lease_limit: int | None = None
    hint: str | None = None
    verification_required: bool = False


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


def _extract_read_paths(young: list[tuple[str, dict]]) -> list[str]:
    paths: list[str] = []
    seen: set[str] = set()
    for _node_id, message in young:
        if message.get("role") != "assistant":
            continue
        for call in message.get("tool_calls") or []:
            if not isinstance(call, dict):
                continue
            fn = call.get("function")
            if not isinstance(fn, dict) or fn.get("name") != "read":
                continue
            raw_args = fn.get("arguments")
            if isinstance(raw_args, dict):
                args = raw_args
            elif isinstance(raw_args, str):
                try:
                    args = json.loads(raw_args)
                except ValueError:
                    continue
            else:
                continue
            if not isinstance(args, dict):
                continue
            raw_path = args.get("file_path")
            if not isinstance(raw_path, str) or not raw_path.strip():
                continue
            stripped = raw_path.strip()
            if stripped.startswith("/") or stripped.startswith("\\"):
                continue
            try:
                norm = snapshots.normalise_path(stripped)
            except ValueError:
                continue
            if norm not in seen:
                seen.add(norm)
                paths.append(norm)
    return paths


def _join_fold_segments(segments: list[str]) -> str:
    return " ".join(("; ".join(segments) + "]").splitlines())


def _fold_receipt(store: Store, branch_id: str, tree_id: str | None,
                  young: list[tuple[str, dict]], kept_task: dict | None) -> str:
    folds = store.folds(branch_id)
    base_tree = folds[-1]["tree_id"] if folds and folds[-1].get("tree_id") else store.root_tree(branch_id)
    changed = (snapshots.changed_files(store.db, base_tree, tree_id)
               if base_tree and tree_id else [])
    read_paths = _extract_read_paths(young)
    read_unchanged: list[str] = []
    if read_paths and tree_id is not None:
        present = set(snapshots.list_files(store.db, tree_id))
        changed_set = set(changed)
        read_unchanged = [p for p in read_paths if p in present and p not in changed_set]

    fold_node_ids = {nid for nid, _ in young if nid}
    if fold_node_ids:
        all_receipts = store.receipts(branch_id, limit=None)
        receipts = [r for r in all_receipts if r.get("node_id") in fold_node_ids][-6:]
    else:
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
    header = f"[Earlier work folded: {folded_count} messages"

    def _build(*, max_files: int, max_reads: int, cmd_cap: int,
               instr_cap: int, max_instr: int) -> str:
        parts = [header]
        if changed:
            shown = ", ".join(changed[:max_files])
            parts.append(f"files changed: {shown}" + (" ..." if len(changed) > max_files else ""))
        else:
            parts.append("files changed: none")
        if read_unchanged and max_reads > 0:
            shown_reads = ", ".join(read_unchanged[:max_reads])
            parts.append(
                f"read unchanged: {shown_reads}"
                + (" ..." if len(read_unchanged) > max_reads else "")
            )
        if receipts:
            commands = "; ".join(f"{row['command'][:cmd_cap]} -> {row['exit_code']}"
                                 for row in receipts[-6:])
            parts.append(f"commands: {commands}")
        if instructions and max_instr > 0 and instr_cap > 0:
            parts.append(
                "instructions: "
                + " | ".join(item[:instr_cap] for item in instructions[-max_instr:])
            )
        if last_note:
            parts.append(f"last note: {last_note[:240]}")
        return _join_fold_segments(parts)

    budgets = (
        (8, 6, 120, 160, 3),
        (8, 6, 120, 80, 2),
        (8, 4, 120, 40, 1),
        (8, 3, 120, 0, 0),
        (8, 0, 120, 0, 0),
        (8, 0, 60, 0, 0),
        (4, 0, 32, 0, 0),
    )
    receipt = ""
    for max_files, max_reads, cmd_cap, instr_cap, max_instr in budgets:
        receipt = _build(
            max_files=max_files,
            max_reads=max_reads,
            cmd_cap=cmd_cap,
            instr_cap=instr_cap,
            max_instr=max_instr,
        )
        if len(receipt) <= 2000:
            return receipt
    return receipt[:1999] + "]"


def _maybe_fold(store: Store, branch_id: str, head_id: str, tree_id: str | None,
                default_system_prompt: str | None) -> bool:
    projection = store.projection(branch_id, default_system_prompt=default_system_prompt)
    total_bytes = _serialized_bytes({"messages": projection})
    if total_bytes < FOLD_HIGH_WATER_BYTES:
        return False
    young = store.young_messages(branch_id)
    if not young:
        return False
    has_prior_folds = bool(store.folds(branch_id))
    kept_task = (
        None if has_prior_folds else next((
            message for message in projection
            if message.get("role") == "user"
            and not str(message.get("content", "")).startswith("[Earlier work folded:")
        ), None)
    )

    node_groups: list[tuple[str, list[dict]]] = []
    for node_id, message in young:
        if node_groups and node_groups[-1][0] == node_id:
            node_groups[-1][1].append(message)
        else:
            node_groups.append((node_id, [message]))

    max_tail = min(FOLD_HOT_TAIL_NODES, len(node_groups) - 1)
    for tail_count in range(max_tail, -1, -1):
        split_at = len(node_groups) - tail_count
        fold_groups = node_groups[:split_at]
        tail_groups = node_groups[split_at:]
        tail_bytes = sum(_serialized_bytes(m) for _nid, msgs in tail_groups for m in msgs)
        if tail_bytes > FOLD_MAX_TAIL_BYTES:
            continue
        checkpoint_node_id = fold_groups[-1][0]
        checkpoint_tree_id = (
            tree_id if tail_count == 0 else store.node(checkpoint_node_id)["tree_id"]
        )
        fold_slice = [(nid, m) for nid, msgs in fold_groups for m in msgs]
        fold_slice_msgs = [m for _nid, m in fold_slice]
        receipt = _fold_receipt(store, branch_id, checkpoint_tree_id, fold_slice, kept_task)
        reclaimable = sum(_serialized_bytes(m) for m in fold_slice_msgs)
        if not has_prior_folds:
            first_user = next((m for m in fold_slice_msgs if m.get("role") == "user"), None)
            if first_user is not None:
                reclaimable -= _serialized_bytes(first_user)
        reclaimable -= _serialized_bytes({"role": "user", "content": receipt})
        if reclaimable >= FOLD_MIN_RECLAIM_BYTES:
            store.record_fold(branch_id, checkpoint_node_id, checkpoint_tree_id, receipt)
            return True
    return False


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


async def step(store: Store, branch_id: str, model, tools: Tools, runner: BatchRunner, *,
               default_system_prompt: str | None = DEFAULT_SYSTEM_PROMPT,
               step_index: int | None = None,
               max_steps: int | None = None,
               _progress: _ProgressTracker | None = None,
               _lease_hint: str | None = None,
               _verification_required: bool = False,
               _baseline_tree: str | None = None,
               on_event: Callable[[dict], None] | None = None) -> StepResult:
    """Advance exactly one model turn."""
    branch = store.branch(branch_id)
    if branch.state in HALT_STATES:
        return StepResult(branch_id, branch.head_id, branch.tree_id, branch.state, "")
    store.start_running(branch_id)
    _emit(on_event, {"type": "step.started", "branch_id": branch_id,
                     "step": step_index})
    _absorb_boundary(store, branch_id)
    branch = store.branch(branch_id)
    messages = store.projection(branch_id, default_system_prompt=default_system_prompt)
    if _lease_hint and messages and messages[-1].get("role") in {"tool", "user"}:
        last_msg = messages[-1]
        messages[-1] = {
            **last_msg,
            "content": str(last_msg.get("content") or "") + "\n\n" + _lease_hint,
        }
    if tools.verification_commands and "bash" in tools.allowed:
        checks = json.dumps(tools.verification_commands, ensure_ascii=False)
        check_note = ("To verify workspace changes, pass each configured command to "
                      "bash verbatim. The configured commands are " + checks)
        if messages and messages[0].get("role") == "system":
            messages[0] = {
                **messages[0],
                "content": str(messages[0].get("content") or "") + "\n\n" + check_note,
            }
        else:
            messages[0:0] = [{"role": "system", "content": check_note}]
    tools.tree_id = branch.tree_id

    definitions = tools.definitions()
    for attempt in range(_TRUNCATION_RETRIES + 1):
        try:
            reply = await model.complete(messages, tools=definitions, branch_id=branch_id)
            break
        except ModelResponseError as exc:
            if not exc.truncated or attempt == _TRUNCATION_RETRIES:
                raise
            if attempt == 0:
                if messages and messages[-1].get("role") in ("user", "tool"):
                    tail = messages[-1]
                    content = str(tail.get("content") or "")
                    messages = [*messages[:-1], {
                        **tail, "content": content + "\n\n" + _TRUNCATION_HINT,
                    }]
                else:
                    messages = [*messages, {"role": "user", "content": _TRUNCATION_HINT}]
    assistant = _assistant_message(reply)
    if not reply.tool_calls:
        tree = branch.tree_id
        if _verification_required:
            tree = await _capture_workspace(store, tools, tree)
            _has_changes, _verified, kernel_allows = _closing_ledger(
                store, branch_id, tools, True, baseline_tree=_baseline_tree, tree_id=tree)
            if not kernel_allows:
                node_id = store.append_node(branch_id, [assistant], tree_id=tree)
                store.set_state(branch_id, "INCOMPLETE")
                _emit(on_event, {
                    "type": "step.committed", "branch_id": branch_id,
                    "node_id": node_id, "tree_id": tree, "folded": False,
                    "finalized": True, "stop_reason": "unverified_complete_rejected",
                    "state": "INCOMPLETE",
                })
                return StepResult(branch_id, node_id, tree, "INCOMPLETE", reply.text)
        node_id = store.append_node(branch_id, [assistant], tree_id=tree)
        store.set_state(branch_id, "COMPLETE")
        _emit(on_event, {"type": "step.committed", "branch_id": branch_id,
                         "node_id": node_id, "tree_id": tree, "folded": False})
        return StepResult(branch_id, node_id, tree, "COMPLETE", reply.text)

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

    base_tree = branch.tree_id
    step_tree = base_tree
    dirty_since_capture = False
    captured_in_step = False
    tool_messages: list[dict] = []
    tool_names: list[str] = []
    bash_results: list[tuple[object, str, int, str | None]] = []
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
        segment_bash: list[tuple[object, str, int]] = []
        segment_wrote = False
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
                segment_wrote = True
            if call.name == "bash":
                rc = _exit_code(text)
                if rc is not None:
                    segment_bash.append((call, text, rc))
                    if rc == 0:
                        last_success_bash_index = len(tool_names) - 1
        if segment_wrote:
            dirty_since_capture = True
        if segment_bash:
            if tools.workspace is not None:
                step_tree = await _capture_workspace(store, tools, step_tree)
                dirty_since_capture = False
                captured_in_step = True
            for call, text, rc in segment_bash:
                bash_results.append((call, text, rc, step_tree))

    if tools.workspace is not None and (dirty_since_capture or not captured_in_step):
        new_tree = await _capture_workspace(store, tools, step_tree)
    else:
        new_tree = step_tree

    dirty_hint = ""
    if (tools.workspace is not None
            and last_write_index >= 0 and last_success_bash_index < last_write_index):
        recent = store.receipts(branch_id, limit=50)
        last_ok = next((r for r in reversed(recent) if r.get("exit_code") == 0), None)
        last_ok_id = int(last_ok["id"]) if last_ok is not None else 0
        last_ok_tree = last_ok["tree_id"] if last_ok is not None else None
        if new_tree != last_ok_tree and _DIRTY_REMINDED_CYCLE.get(branch_id) != last_ok_id:
            dirty_hint = ("[steward: dirty-after-last-receipt — workspace changed after "
                          "the last successful bash receipt; run the relevant tests/checks "
                          "now, then summarize.]")
            _DIRTY_REMINDED_CYCLE[branch_id] = last_ok_id

    if tool_messages:
        if dirty_hint:
            _append_tool_hint(tool_messages, dirty_hint)
        if (step_index is not None and max_steps is not None
                and max_steps >= 4 and max_steps - step_index == 1):
            _append_tool_hint(tool_messages, _ONE_STEP_HINT)
        if _progress is not None:
            _progress.observe(
                prev_tree=base_tree,
                new_tree=new_tree,
                signatures=tuple(
                    (call.name, _canonical_arguments(call.arguments))
                    for call in reply.tool_calls),
                tool_messages=tool_messages,
            )

    node_id = store.append_node(branch_id, [assistant, *tool_messages], tree_id=new_tree)
    for call, text, rc, receipt_tree in bash_results:
        command = str(call.arguments.get("command", ""))
        store.record_receipt(branch_id, node_id, command, rc, receipt_tree, text)
    try:
        folded = _maybe_fold(store, branch_id, node_id, new_tree, default_system_prompt)
    except Exception:  # noqa: BLE001 - folding is an optimization, never a step failure
        folded = False
    _emit(on_event, {"type": "step.committed", "branch_id": branch_id,
                     "node_id": node_id, "tree_id": new_tree, "folded": folded})
    return StepResult(branch_id, node_id, new_tree, "RUNNING", reply.text, tool_names, folded)


def _tree_verification_state(store: Store, branch_id: str, tree_id: str | None,
                             commands: tuple[str, ...] = ()) -> tuple[str, int | None]:
    """Evaluate the latest receipts for the configured shell texts on this tree."""
    if tree_id is None or not commands:
        return "unknown", None
    required = set(commands)
    latest: dict[str, int] = {}
    for receipt in store.receipts(branch_id, limit=None):
        command = receipt["command"]
        if receipt.get("tree_id") == tree_id and command in required:
            latest[command] = int(receipt["exit_code"])
    for command in commands:
        code = latest.get(command)
        if code is not None and code != 0:
            return "failed", code
    if len(latest) < len(required):
        return "unknown", None
    return "passed", 0


def _implicit_tree_verification_state(store: Store, branch_id: str,
                                      tree_id: str | None) -> tuple[str, int | None]:
    """Fallback command-keyed verification when no explicit --check is configured."""
    if tree_id is None:
        return "unknown", None
    by_cmd: dict[str, int] = {}
    for receipt in store.receipts(branch_id, limit=None):
        if receipt.get("tree_id") != tree_id:
            continue
        cmd = " ".join(str(receipt.get("command") or "").split())
        by_cmd[cmd] = int(receipt.get("exit_code", -1))
    if not by_cmd:
        return "unknown", None
    failed_codes = [code for code in by_cmd.values() if code != 0]
    if failed_codes:
        return "failed", failed_codes[-1]
    return "passed", 0


def _ledger_verification_state(store: Store, branch_id: str, tree_id: str | None,
                               commands: tuple[str, ...] = ()) -> tuple[str, int | None]:
    if commands:
        return _tree_verification_state(store, branch_id, tree_id, commands)
    return _implicit_tree_verification_state(store, branch_id, tree_id)


def _closing_ledger(store: Store, branch_id: str, tools: Tools,
                    wrote_workspace: bool, *,
                    baseline_tree: str | None = None,
                    tree_id: str | None = None) -> tuple[bool, bool, bool]:
    """Return ``(has_changes, verified_on_current_tree, kernel_allows_complete)``."""
    if tree_id is None:
        tree_id = store.tree_id(branch_id)
    ref_tree = store.root_tree(branch_id) if baseline_tree is None else baseline_tree
    has_changes = tree_id != ref_tree
    ver_status, _ = _ledger_verification_state(
        store, branch_id, tree_id, tools.verification_commands)
    verified = bool(has_changes and ver_status == "passed")

    if not has_changes:
        kernel_allows = not wrote_workspace
    elif "bash" in tools.allowed:
        kernel_allows = verified
    else:
        kernel_allows = True
    return has_changes, verified, kernel_allows


async def _closing_turn(store: Store, branch_id: str, model, tools: Tools,
                        default_system_prompt: str | None,
                        on_event: Callable[[dict], None] | None, *,
                        stop_reason: str,
                        wrote_workspace: bool,
                        baseline_tree: str | None = None) -> _ClosingOutcome | None:
    """Give any stopped tool loop one tool-free closing turn.

    No user message is persisted; the closing instruction exists only in the
    projection copy passed to this one completion.
    """
    branch = store.branch(branch_id)
    if branch.state != "RUNNING":
        return None
    tree_id = branch.tree_id
    has_changes, verified, kernel_allows = _closing_ledger(
        store, branch_id, tools, wrote_workspace, baseline_tree=baseline_tree)
    ver_status, last_code = _ledger_verification_state(
        store, branch_id, tree_id, tools.verification_commands)
    last_bash_exit = last_code if has_changes and ver_status == "failed" else None

    messages = store.projection(branch_id, default_system_prompt=default_system_prompt)
    messages.append({"role": "user", "content": _closing_prompt(
        stop_reason, has_changes, verified, last_bash_exit=last_bash_exit)})
    reply = await model.complete(messages, tools=None, branch_id=branch_id)
    raw = reply.text if isinstance(reply.text, str) else ""
    summary, declared = _split_closing_status(raw)
    summary = summary.strip()

    if not summary:
        final_state = "INCOMPLETE"
        store.set_state(branch_id, final_state)
        return _ClosingOutcome("", final_state)

    final_state = ("COMPLETE" if declared == "COMPLETE" and kernel_allows
                   else "INCOMPLETE")
    assistant: dict = {"role": "assistant", "content": summary}
    reasoning = getattr(reply, "reasoning", "")
    if isinstance(reasoning, str) and reasoning:
        assistant["reasoning_content"] = reasoning
    node_id = store.append_node(branch_id, [assistant], tree_id=tree_id)
    store.set_state(branch_id, final_state)
    _emit(on_event, {"type": "step.committed", "branch_id": branch_id,
                     "node_id": node_id, "tree_id": tree_id, "folded": False,
                     "finalized": True, "stop_reason": stop_reason,
                     "state": final_state, "declared_status": declared})
    return _ClosingOutcome(summary, final_state)


async def _lease_checkpoint(store: Store, branch_id: str, model, tools: Tools,
                            default_system_prompt: str | None,
                            on_event: Callable[[dict], None] | None, *,
                            steps: int,
                            max_steps: int,
                            wrote_workspace: bool,
                            baseline_tree: str | None = None) -> _LeaseOutcome:
    """Mid-run stage review at a segmented lease boundary.

    Never persists a synthetic user message into ``store``.  Returns either a
    terminal ``stop`` outcome (after persisting the finalized assistant summary)
    or a ``renew`` outcome carrying a transient hint for the next tool step.
    """
    branch = store.branch(branch_id)
    tree_id = branch.tree_id
    has_changes, verified, kernel_allows = _closing_ledger(
        store, branch_id, tools, wrote_workspace, baseline_tree=baseline_tree)
    ver_status, last_code = _ledger_verification_state(
        store, branch_id, tree_id, tools.verification_commands)
    last_bash_exit = last_code if has_changes and ver_status == "failed" else None

    messages = store.projection(branch_id, default_system_prompt=default_system_prompt)
    messages.append({"role": "user", "content": _lease_checkpoint_prompt(
        steps, max_steps, wrote_workspace, has_changes, verified,
        last_bash_exit=last_bash_exit)})
    reply = await model.complete(messages, tools=None, branch_id=branch_id)
    raw = reply.text if isinstance(reply.text, str) else ""
    summary, declared = _split_lease_status(raw)
    summary = summary.strip()

    def _persist_terminal(final_state: str, declared_status: str) -> None:
        assistant: dict = {"role": "assistant", "content": summary}
        reasoning = getattr(reply, "reasoning", "")
        if isinstance(reasoning, str) and reasoning:
            assistant["reasoning_content"] = reasoning
        node_id = store.append_node(branch_id, [assistant], tree_id=tree_id)
        store.set_state(branch_id, final_state)
        _emit(on_event, {
            "type": "step.committed",
            "branch_id": branch_id,
            "node_id": node_id,
            "tree_id": tree_id,
            "folded": False,
            "finalized": True,
            "stop_reason": "lease_checkpoint",
            "state": final_state,
            "declared_status": declared_status,
        })

    if declared == "COMPLETE" and kernel_allows and summary:
        _persist_terminal("COMPLETE", "COMPLETE")
        return _LeaseOutcome(action="stop", text=summary, state="COMPLETE")

    if declared == "INCOMPLETE":
        if summary:
            _persist_terminal("INCOMPLETE", "INCOMPLETE")
        else:
            store.set_state(branch_id, "INCOMPLETE")
        return _LeaseOutcome(action="stop", text=summary, state="INCOMPLETE")

    if declared == "COMPLETE" and not kernel_allows:
        store.require_verification(branch_id, baseline_tree, tools.verification_commands)
        new_limit = min(max_steps, steps + UNVERIFIED_VERIFY_LEASE_STEPS)
        hint = (
            f"[steward: lease checkpoint ({steps}/{max_steps} steps) — "
            "STEWARD_STATUS: COMPLETE was rejected by kernel because workspace "
            "has unverified changes (verified_on_current_tree=False). "
            f"Lease extended to step {new_limit}; run verification tests/checks now.]"
        )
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
            verification_required=True,
        )

    new_limit = min(max_steps, steps + LEASE_RENEWAL_STEPS)
    note = " ".join(summary.split())[:800]
    hint = (
        f"[steward: lease renewed ({steps}/{max_steps} steps used; "
        f"next checkpoint at step {new_limit})."
        + (f" Stage plan: {note}]" if note else " Proceed with next stage.]")
    )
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
    progress = _ProgressTracker()
    verification_required, locked_baseline, locked_commands = store.verification_lock(branch_id)
    turn_base_tree = locked_baseline if verification_required else store.tree_id(branch_id)
    if locked_commands:
        tools.verification_commands = locked_commands
    elif verification_required and tools.verification_commands:
        store.require_verification(branch_id, locked_baseline, tools.verification_commands)
    wrote_workspace = verification_required
    stop_reason: str | None = None
    lease_limit = min(max_steps, EXPLORE_LEASE_STEPS)
    lease_renewals = 0
    pending_lease_hint: str | None = None
    while steps < max_steps:
        branch = store.branch(branch_id)
        if branch.state in HALT_STATES:
            break
        lease_hint = pending_lease_hint
        pending_lease_hint = None
        try:
            result = await step(store, branch_id, model, tools, runner,
                                default_system_prompt=default_system_prompt,
                                step_index=steps + 1, max_steps=max_steps,
                                _progress=progress, _lease_hint=lease_hint,
                                _verification_required=verification_required,
                                _baseline_tree=turn_base_tree,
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
        wrote_workspace = (
            wrote_workspace
            or (result.tree_id != turn_base_tree)
            or any(name in _CLEAN and name in tools.allowed
                   for name in result.tool_calls)
        )
        if (wrote_workspace and lease_renewals == 0
                and lease_limit < min(max_steps, EDIT_INITIAL_LEASE_STEPS)):
            lease_limit = min(max_steps, EDIT_INITIAL_LEASE_STEPS)
        if result.state != "RUNNING":
            break
        if progress.stop_requested:
            stop_reason = "stall_detected"
            break
        if steps >= lease_limit and steps < max_steps:
            try:
                outcome = await _lease_checkpoint(
                    store, branch_id, model, tools, default_system_prompt, on_event,
                    steps=steps, max_steps=max_steps, wrote_workspace=wrote_workspace,
                    baseline_tree=turn_base_tree)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - checkpoint is best-effort
                error = f"{type(exc).__name__}: {exc}"
                break
            if outcome.action == "stop":
                if outcome.text:
                    text = outcome.text
                break
            lease_renewals += 1
            if outcome.verification_required:
                verification_required = True
            if outcome.lease_limit is not None:
                lease_limit = outcome.lease_limit
            pending_lease_hint = outcome.hint

    branch = store.branch(branch_id)
    if branch.state == "RUNNING":
        if stop_reason is None and steps == max_steps:
            stop_reason = "step_limit_reached"
        if stop_reason is not None:
            try:
                outcome = await _closing_turn(
                    store, branch_id, model, tools, default_system_prompt, on_event,
                    stop_reason=stop_reason, wrote_workspace=wrote_workspace,
                    baseline_tree=turn_base_tree)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - closing is best-effort
                error = f"{type(exc).__name__}: {exc}"
            else:
                if outcome is not None and outcome.text:
                    text = outcome.text
            branch = store.branch(branch_id)
    if branch.state == "RUNNING":
        store.set_state(branch_id, "INCOMPLETE")
        branch = store.branch(branch_id)
    return RunResult(branch_id, branch.state, steps, text, branch.tree_id, error,
                     folded, dict(counts))
