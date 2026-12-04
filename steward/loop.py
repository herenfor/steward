"""The minimal stepper: one model turn, one tool batch, one snapshot.

At each step boundary the loop absorbs unconsumed inbox messages and newly
stale anchored claims as a plain user message.  Tool calls are segmented by
``exclusive``: consecutive read-only calls share one ``BatchRunner.run``
call, while each exclusive call is its own sequential barrier.  After the
batch the workspace is captured into a new Bonsai tree, successful bash
receipts are registered, and the assistant/tool messages are committed as
one immutable node.

Folds pin immutable receipts. Token-aware clients fold for attention after a
step and for context safety before a request; other models use a byte gauge.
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

from . import snapshots
from .dag import Store, VerificationContract
from .llm import _serialized_bytes, complete_with_recovery
from .paths import workspace_relative
from .tools import DEFAULT_SYSTEM_PROMPT, Invocation, Tools

FOLD_HIGH_WATER_BYTES = 280_000
FOLD_MIN_RECLAIM_BYTES = 32_000
FOLD_HOT_TAIL_NODES = 4
FOLD_MAX_TAIL_BYTES = 180_000
READ_DEDUP_MIN_BYTES = 400
HEARTBEAT_INTERVAL_SECONDS = 5.0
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
_CLEAN = frozenset({"edit", "write"})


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
    reminded_receipt: int | None = None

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


def _exit_code(text: str) -> int | None:
    match = _EXIT_CODE.search(text)
    return int(match.group(1)) if match else None


_READ_TOTAL_RE = re.compile(r"(?:total (\d+) lines|Showing lines \d+-\d+ of (\d+)\.)")


def _parse_read_result(text: str) -> tuple[int, int, int, dict[int, str]] | None:
    if not text or text.startswith(("Error:", "[Unchanged in context:", "(")):
        return None
    body, sep, tail = text.rpartition("\n\n(")
    if not sep or tail.startswith("Outline"):
        return None
    match = _READ_TOTAL_RE.search(tail)
    if match is None:
        return None
    total = int(match.group(1) or match.group(2))
    lines_map: dict[int, str] = {}
    for raw_line in body.split("\n"):
        num_s, colon, content = raw_line.partition(": ")
        if not colon or not num_s.isdecimal():
            return None
        lines_map[int(num_s)] = content
    if not lines_map:
        return None
    first, last = min(lines_map), max(lines_map)
    if len(lines_map) != last - first + 1:
        return None
    return first, last, total, lines_map


def _touched_paths_in_call(name: str, args: dict, workspace: Path | None) -> list[str]:
    out: list[str] = []
    if name in {"write", "edit"} and isinstance(args.get("file_path"), str) and args["file_path"].strip():
        try:
            out.append(workspace_relative(args["file_path"], workspace))
        except ValueError:
            pass
    if name == "edit" and isinstance(args.get("patch"), str):
        for raw_ln in args["patch"].splitlines():
            ln = raw_ln.strip()
            for prefix in ("*** Update File: ", "*** Add File: ", "*** Delete File: ", "*** Move to: "):
                if ln.startswith(prefix):
                    try:
                        out.append(workspace_relative(ln[len(prefix):], workspace))
                    except ValueError:
                        pass
    return out


def _collect_context_reads(store: Store, branch_id: str,
                           tools: Tools) -> dict[str, list[tuple[int, int, int, dict[int, str]]]]:
    prior: dict[str, list[tuple[int, int, int, dict[int, str]]]] = {}
    pending_reads: dict[str, str] = {}
    for _nid, msg in store.young_messages(branch_id):
        role = msg.get("role")
        if role == "assistant":
            for tc in msg.get("tool_calls") or []:
                if not isinstance(tc, dict):
                    continue
                fn = tc.get("function") or {}
                tname = fn.get("name", "")
                raw_args = fn.get("arguments")
                if isinstance(raw_args, str):
                    try:
                        args = json.loads(raw_args)
                    except ValueError:
                        args = {}
                elif isinstance(raw_args, dict):
                    args = raw_args
                else:
                    args = {}
                if not isinstance(args, dict):
                    continue
                if tname == "read" and not args.get("outline"):
                    fp = args.get("file_path")
                    if isinstance(fp, str) and fp.strip() and tools._spill_path(fp) is None:
                        try:
                            pending_reads[str(tc.get("id") or "")] = workspace_relative(fp, tools.workspace)
                        except ValueError:
                            pass
                elif tname in {"edit", "write"}:
                    for touched in _touched_paths_in_call(tname, args, tools.workspace):
                        prior.pop(touched, None)
        elif role == "tool":
            cid = str(msg.get("tool_call_id") or "")
            norm_path = pending_reads.pop(cid, None)
            if norm_path is None:
                continue
            parsed = _parse_read_result(str(msg.get("content") or ""))
            if parsed is not None:
                prior.setdefault(norm_path, []).append(parsed)
    return prior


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
    parts = [item["content"] for item in store.consume_inbox(branch_id)]
    parts.extend(_stale_reminders(store, branch_id))
    if parts:
        store.append_user(branch_id, "\n\n".join(parts))


def _estimated_tokens(model, branch_id: str, messages: list[dict]) -> int:
    mode = getattr(model, "reasoning_mode", "none")
    size = sum(_serialized_bytes(m, mode) for m in messages)
    telemetry = getattr(model, "telemetry", None)
    gauge = telemetry.token_gauge(branch_id) if telemetry else None
    if gauge is None:
        return size // 4
    prompt_tokens, prompt_bytes = gauge
    return max(0, prompt_tokens + (size - prompt_bytes) // 4)


def _extract_read_paths(young: list[tuple[str, dict]], workspace: Path | None) -> list[str]:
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
            try:
                norm = workspace_relative(raw_path, workspace)
            except ValueError:
                continue
            if norm not in seen:
                seen.add(norm)
                paths.append(norm)
    return paths


def _file_delta(store, base_tree, tree_id, path):
    diff = snapshots.file_diff(store.db, base_tree, tree_id, path)
    _, hunk, lines = diff.partition("\n@@ -")
    if not hunk:  # Binary, mode-only or external file: no text diff.
        return path
    added, removed = lines.count("\n+"), lines.count("\n-")
    return f"{path} (+{added}/-{removed})"


def _fold_receipt(store: Store, branch_id: str, tree_id: str | None,
                  young: list[tuple[str, dict]], kept_task: dict | None, handoff: str = "") -> str:
    folds = store.folds(branch_id)
    base_tree = folds[-1]["tree_id"] if folds and folds[-1].get("tree_id") else store.root_tree(branch_id)
    changed = (snapshots.changed_files(store.db, base_tree, tree_id)
               if base_tree and tree_id else [])
    read_paths = _extract_read_paths(young, store.branch(branch_id).workspace)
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
    active_task = ""
    folded_count = len(young)
    for _node_id, message in young:
        if message.get("role") == "assistant":
            content = message.get("content")
            if isinstance(content, str) and content.strip():
                last_note = content.strip()
            reasoning = message.get("reasoning_content")
            if isinstance(reasoning, str) and reasoning.strip():
                last_reasoning = reasoning.strip()
        if message == kept_task:
            folded_count -= 1
            kept_task = None
        elif message.get("role") == "user" and message.get("content"):
            active_task = " ".join(message["content"].splitlines()).strip()
    if not last_note and last_reasoning:
        last_note = last_reasoning[-240:]
    parts = [f"[Earlier work folded: {folded_count} messages"]
    if active_task:
        parts.append(f"active task: {active_task[:900]}")
    if handoff:
        parts.append(f"handoff: {handoff[:1200]}")
    files = [_file_delta(store, base_tree, tree_id, p) for p in changed[:8]]
    if len(changed) > len(files):
        files.append("...")
    parts.append("files changed: " + (", ".join(files) or "none"))
    if receipts:
        parts.append("commands: " + "; ".join(f"{r['command'][:120]} -> {r['exit_code']}" for r in receipts))
    if last_note:
        parts.append(f"last note: {last_note[:240]}")
    if read_unchanged:
        parts.append("read unchanged: " + ", ".join(read_unchanged[:6]))
    return " ".join("; ".join(parts).splitlines())[:3199] + "]"


def _maybe_fold(store: Store, branch_id: str, head_id: str, tree_id: str | None,
                default_system_prompt: str | None,
                high_water_bytes: int | None = None, *, min_reclaim: int | None = None,
                reasoning_mode: str = "none", handoff: str = "", keep_tail: bool = True,
                preflight: bool = False) -> bool:
    if high_water_bytes is None:
        high_water_bytes = FOLD_HIGH_WATER_BYTES
    if min_reclaim is None:  # Legacy byte trigger; token callers have already checked their gauge.
        projection = store.projection(branch_id, default_system_prompt=default_system_prompt)
        total = sum(_serialized_bytes(m) for m in projection)
        if total < high_water_bytes:
            return False
        # Don't discard a hot node just to reclaim 32 KB if a smaller cut fits.
        min_reclaim = min(FOLD_MIN_RECLAIM_BYTES, total - high_water_bytes + 1)
    young = store.young_messages(branch_id)
    if not young:
        return False
    has_prior_folds = bool(store.folds(branch_id))
    kept_task = None if has_prior_folds else next((m for _, m in young if m["role"] == "user"), None)

    node_groups: list[tuple[str, list[dict]]] = []
    for node_id, message in young:
        if node_groups and node_groups[-1][0] == node_id:
            node_groups[-1][1].append(message)
        else:
            node_groups.append((node_id, [message]))

    max_tail_bytes = min(high_water_bytes, max(FOLD_MAX_TAIL_BYTES, high_water_bytes // 4))
    min_tail = 0
    if preflight:  # Unanswered user turns must reach the model verbatim or not at all.
        for _, msgs in reversed(node_groups):
            if msgs[-1]["role"] != "user":
                break
            min_tail += 1
    max_tail = min(max(FOLD_HOT_TAIL_NODES, min_tail), len(node_groups) - 1) if keep_tail else 0
    for tail_count in range(max_tail, min_tail - 1, -1):
        split_at = len(node_groups) - tail_count
        fold_groups = node_groups[:split_at]
        tail_groups = node_groups[split_at:]
        tail_bytes = sum(_serialized_bytes(m, reasoning_mode) for _nid, msgs in tail_groups for m in msgs)
        if tail_count > min_tail and tail_bytes > (high_water_bytes if tail_count == 1 else max_tail_bytes):
            continue
        checkpoint_node_id = fold_groups[-1][0]
        checkpoint_tree_id = (
            tree_id if tail_count == 0 else store.node(checkpoint_node_id)["tree_id"]
        )
        fold_slice = [(nid, m) for nid, msgs in fold_groups for m in msgs]
        receipt = _fold_receipt(store, branch_id, checkpoint_tree_id, fold_slice, kept_task, handoff)
        reclaimable = sum(_serialized_bytes(m, reasoning_mode) for _, m in fold_slice if m is not kept_task)
        reclaimable -= _serialized_bytes({"role": "user", "content": receipt})
        if reclaimable >= min_reclaim:
            store.record_fold(branch_id, checkpoint_node_id, checkpoint_tree_id, receipt)
            return True
    return False


_HANDOFF_PROMPT = """Hand off the work so it can resume after a context fold. Use this format:
SUMMARY: <concise confirmed root causes, key invariants, ruled-out dead ends, and immediate next step>
CLAIM: <workspace-relative file path> | <concise technical invariant>
Give one SUMMARY line and zero to five CLAIM lines, only for verified facts."""


async def _fold_handoff(store, branch_id, tree_id, model, messages) -> str:
    handoff_id = f"{branch_id}:handoff"
    if hasattr(model, "bind_cache_group"):
        model.bind_cache_group(handoff_id, branch_id)
    try:
        reply = await complete_with_recovery(model, messages, tools=None, branch_id=handoff_id)
    except Exception:  # The optional handoff must not prevent the deterministic fold.
        return ""
    files = set(snapshots.list_files(store.db, tree_id)) if tree_id else set()
    summary = ""
    claims = 0
    for line in reply.text.splitlines():
        label, _, value = line.partition(":")
        if label == "SUMMARY":
            summary = value.strip()
        elif label == "CLAIM" and claims < 5:
            path, _, text = value.partition("|")
            path, text = path.strip(), text.strip()
            if path in files and 0 < len(text) <= 1000:
                store.record_claim(branch_id, text, [path])
                claims += 1
    return summary


async def _post_step_fold(store, branch_id, node_id, tree_id, model, system_prompt,
                          dirty_hint="") -> bool:
    soft = getattr(model, "soft_fold_tokens", None)
    if soft is None:
        return _maybe_fold(store, branch_id, node_id, tree_id, system_prompt,
                           getattr(model, "fold_high_water_bytes", None))
    messages = store.projection(branch_id, default_system_prompt=system_prompt)
    tokens = _estimated_tokens(model, branch_id, messages)
    hard = model.hard_context_tokens
    if tokens < soft or (dirty_hint and (hard is None or tokens < min(hard, soft + 32_000))):
        return False

    prompt = {"role": "user", "content": _HANDOFF_PROMPT}
    handoff = ""
    if hard is None or tokens + (_serialized_bytes(prompt) + 3) // 4 < hard:
        handoff = await _fold_handoff(store, branch_id, tree_id, model, [*messages, prompt])
    did_fold = _maybe_fold(store, branch_id, node_id, tree_id, system_prompt, (hard or soft) * 4,
                           min_reclaim=max(1, (tokens - hard + 1) * 4) if hard else 1,
                           reasoning_mode=getattr(model, "reasoning_mode", "none"), handoff=handoff)
    if did_fold and getattr(model, "telemetry", None):
        model.telemetry.clear_gauge(branch_id)
    return did_fold


def fold_before_new_turn(store, branch, model, system_prompt) -> bool:
    soft = getattr(model, "soft_fold_tokens", FOLD_HIGH_WATER_BYTES // 4)
    if not store.young_messages(branch.branch_id):
        return False
    messages = store.projection(branch.branch_id, default_system_prompt=system_prompt)
    if _estimated_tokens(model, branch.branch_id, messages) <= soft // 2:
        return False
    did_fold = _maybe_fold(store, branch.branch_id, branch.head_id, branch.tree_id, system_prompt,
                           soft * 4, min_reclaim=1, reasoning_mode=getattr(model, "reasoning_mode", "none"),
                           keep_tail=False)
    if did_fold and getattr(model, "telemetry", None):
        model.telemetry.clear_gauge(branch.branch_id)
    return did_fold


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
    contract = store.verification_contract(branch_id) or VerificationContract(baseline, ())
    if not contract.commands and tools.verification_commands:
        contract.commands = tools.verification_commands
        store.require_verification(branch_id, contract.baseline, contract.commands, warned=contract.warned)
    return contract


def _warn_verification(store: Store, branch_id: str, contract: VerificationContract) -> None:
    store.require_verification(branch_id, contract.baseline, contract.commands)
    contract.warned = True


def _step_messages(store, branch_id, default_system_prompt, tools, contract, lease_hint):
    messages = store.projection(branch_id, default_system_prompt=default_system_prompt)
    if lease_hint and messages and messages[-1].get("role") in {"tool", "user"}:
        last_msg = messages[-1]
        messages[-1] = {
            **last_msg,
            "content": str(last_msg.get("content") or "") + "\n\n" + lease_hint,
        }
    has_nogit_ws = (
        getattr(tools, "snapshot_nogit", False)
        or (tools.workspace is not None and not (tools.workspace / ".git").exists())
    )
    if has_nogit_ws and "bash" in tools.allowed:
        nogit_note = ("Workspace note: this directory has no .git repository; "
                      "use read/glob/grep instead of git commands.")
        if messages and messages[0].get("role") == "system":
            messages[0] = {
                **messages[0],
                "content": str(messages[0].get("content") or "") + "\n\n" + nogit_note,
            }
    if contract.commands and "bash" in tools.allowed:
        checks = json.dumps(contract.commands, ensure_ascii=False)
        check_note = ("To verify workspace changes, pass each configured command to "
                      "bash verbatim. The configured commands are " + checks)
        if messages and messages[0].get("role") == "system":
            messages[0] = {
                **messages[0],
                "content": str(messages[0].get("content") or "") + "\n\n" + check_note,
            }
        else:
            messages[0:0] = [{"role": "system", "content": check_note}]
    return messages


async def step(store: Store, branch_id: str, model, tools: Tools, runner: BatchRunner, *,
               default_system_prompt: str | None = DEFAULT_SYSTEM_PROMPT,
               step_index: int | None = None,
               max_steps: int | None = None,
               _progress: _ProgressTracker | None = None,
               _lease_hint: str | None = None,
               _contract: VerificationContract | None = None,
               _wrote_workspace: bool = False,
               on_event: Callable[[dict], None] | None = None) -> StepResult:
    """Advance exactly one model turn."""
    branch = store.branch(branch_id)
    if branch.state in HALT_STATES:
        return StepResult(branch_id, branch.head_id, branch.tree_id, branch.state, "")
    contract = _contract or _turn_contract(store, branch_id, tools, store.root_tree(branch_id))
    store.start_running(branch_id)
    _emit(on_event, {"type": "step.started", "branch_id": branch_id,
                     "step": step_index})
    _absorb_boundary(store, branch_id)
    branch = store.branch(branch_id)
    tools.tree_id = branch.tree_id

    definitions = tools.definitions()
    correction = []
    folded = False
    hard = getattr(model, "hard_context_tokens", None)
    while True:
        messages = _step_messages(store, branch_id, default_system_prompt, tools, contract, _lease_hint)
        messages.extend(correction)
        if hard is not None and (tokens := _estimated_tokens(model, branch_id, messages)) >= hard:
            if not _maybe_fold(store, branch_id, branch.head_id, branch.tree_id, default_system_prompt,
                               hard * 4, min_reclaim=(tokens - hard + 1) * 4,
                               reasoning_mode=getattr(model, "reasoning_mode", "none"), preflight=True):
                raise ValueError("Pinned context exceeds the configured hard guard; start a fresh branch.")
            if getattr(model, "telemetry", None):
                model.telemetry.clear_gauge(branch_id)
            folded = True
            continue  # Rebuild the request from the new checkpoint, including its transient hints.
        stop_hb = _start_heartbeat(model, branch_id, step_index, on_event)
        try:
            reply = await complete_with_recovery(model, messages, definitions, branch_id=branch_id)
        finally:
            stop_hb()
        assistant = _assistant_message(reply)
        if reply.tool_calls:
            break
        tree = branch.tree_id
        state = "COMPLETE"
        if contract.commands or contract.warned:
            tree = await _capture_workspace(store, tools, tree)
            ledger = _closing_ledger(
                store, branch_id, tools, _wrote_workspace or contract.warned, contract, tree)
            if not ledger.allows_complete:
                if not contract.warned:
                    _warn_verification(store, branch_id, contract)
                    correction = [assistant, {"role": "user", "content": ledger.check_hint()}]
                    continue
                state = "INCOMPLETE"
        node_id = store.append_node(branch_id, [assistant], tree_id=tree)
        store.set_state(branch_id, state)
        event = {"type": "step.committed", "branch_id": branch_id,
                 "node_id": node_id, "tree_id": tree, "folded": folded}
        if state == "INCOMPLETE":
            event.update(finalized=True, stop_reason="unverified_complete_rejected", state=state)
        _emit(on_event, event)
        return StepResult(branch_id, node_id, tree, state, reply.text, folded=folded)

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

    prior_reads = (
        _collect_context_reads(store, branch_id, tools)
        if any(call.name == "read" and not (isinstance(call.arguments, dict) and call.arguments.get("outline"))
               for call in reply.tool_calls)
        else {}
    )
    base_tree = branch.tree_id
    step_tree = base_tree
    dirty_since_capture = False
    captured_in_step = False
    tool_messages: list[dict] = []
    tool_names: list[str] = []
    bash_results: list[tuple[object, str, int, str | None]] = []
    last_write_index = -1
    last_success_bash_index = -1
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
            if (call.name == "read" and isinstance(call.arguments, dict)
                    and not call.arguments.get("outline")):
                fp = call.arguments.get("file_path")
                if isinstance(fp, str) and fp.strip() and tools._spill_path(fp) is None:
                    try:
                        norm_fp = workspace_relative(fp, tools.workspace)
                    except ValueError:
                        norm_fp = None
                    parsed = _parse_read_result(text) if norm_fp is not None else None
                    if norm_fp is not None and parsed is not None:
                        first_ln, last_ln, total_ln, curr_map = parsed
                        matched_range: tuple[int, int] | None = None
                        if len(text.encode("utf-8")) >= READ_DEDUP_MIN_BYTES:
                            for p_first, p_last, p_total, p_map in prior_reads.get(norm_fp, ()):
                                if (p_total == total_ln and p_first <= first_ln and last_ln <= p_last
                                        and all(p_map.get(ln) == curr_map[ln]
                                                for ln in range(first_ln, last_ln + 1))):
                                    matched_range = (p_first, p_last)
                                    break
                        if matched_range is not None:
                            text = (
                                f"[Unchanged in context: {norm_fp} lines {first_ln}-{last_ln} "
                                f"(of {total_ln} lines) are identical to the earlier read of "
                                f"lines {matched_range[0]}-{matched_range[1]} above.]"
                            )
                        else:
                            prior_reads.setdefault(norm_fp, []).append(parsed)
            tool_messages.append({"role": "tool", "tool_call_id": call.call_id, "content": text})
            tool_names.append(call.name)
            _emit(on_event, {"type": "tool.finished", "branch_id": branch_id,
                             "call_id": call.call_id, "name": call.name,
                             "preview": text[:500]})
            if call.name in {"edit", "write"}:
                last_write_index = len(tool_names) - 1
                segment_wrote = True
                if isinstance(call.arguments, dict):
                    for touched in _touched_paths_in_call(call.name, call.arguments, tools.workspace):
                        prior_reads.pop(touched, None)
                        if not _tool_result_failed(text):
                            edited_paths.add(touched)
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
        if new_tree != last_ok_tree and (_progress is None or _progress.reminded_receipt != last_ok_id):
            dirty_hint = ("[steward: dirty-after-last-receipt — workspace changed after "
                          "the last successful bash receipt; run the relevant tests/checks "
                          "now, then summarize.]")
            if _progress is not None:
                _progress.reminded_receipt = last_ok_id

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

    if contract.commands and bash_results:
        outputs = {msg["tool_call_id"]: msg for msg in tool_messages}
        for call, *_ in bash_results:
            command = call.arguments["command"]
            if command not in contract.commands:
                for check in contract.commands:
                    if check in command:
                        outputs[call.call_id]["content"] += (
                            "\n[steward: wrapped command does not record a verification receipt; "
                            f"run '{check}' verbatim.]")
                        break

    node_id = store.append_node(branch_id, [assistant, *tool_messages], tree_id=new_tree)
    if edited_paths and new_tree != base_tree:
        for reminder in _stale_reminders(store, branch_id, edited_paths):
            store.enqueue_inbox(branch_id, reminder)
    for call, text, rc, receipt_tree in bash_results:
        command = str(call.arguments.get("command", ""))
        store.record_receipt(branch_id, node_id, command, rc, receipt_tree, text)
    folded |= await _post_step_fold(store, branch_id, node_id, new_tree, model, default_system_prompt,
                                    dirty_hint)
    _emit(on_event, {"type": "step.committed", "branch_id": branch_id,
                     "node_id": node_id, "tree_id": new_tree, "folded": folded})
    return StepResult(branch_id, node_id, new_tree, "RUNNING", reply.text, tool_names, folded)


def _tree_checks(store: Store, branch_id: str, tree: str | None,
                 commands: tuple[str, ...]) -> dict[str, int | None]:
    checks = dict.fromkeys(commands)
    if tree is not None:
        for receipt in store.receipts(branch_id, limit=None):
            if receipt["tree_id"] != tree:
                continue
            command = receipt["command"]
            if not commands:
                command = " ".join(command.split())
            elif command not in checks:
                continue
            checks[command] = receipt["exit_code"]
    return checks


def _check_status(checks: dict[str, int | None]) -> tuple[str, int | None]:
    for code in checks.values():
        if code:
            return "failed", code
    return ("passed", 0) if checks and None not in checks.values() else ("unknown", None)


def _tree_verification_state(store: Store, branch_id: str, tree_id: str | None,
                             commands: tuple[str, ...] = ()) -> tuple[str, int | None]:
    if not commands:
        return "unknown", None
    return _check_status(_tree_checks(store, branch_id, tree_id, commands))


@dataclass
class _ClosingLedger:
    has_changes: bool
    verified: bool
    allows_complete: bool
    last_bash_exit: int | None
    checks: dict[str, int | None]

    def check_hint(self) -> str:
        pending = [f"{cmd!r} (missing)" if rc is None else f"{cmd!r} (exit {rc})"
                   for cmd, rc in self.checks.items() if rc != 0]
        if not pending:
            return "Run the relevant checks on the current tree."
        return "Run these checks on the current tree: " + ", ".join(pending)


def _closing_ledger(store: Store, branch_id: str, tools: Tools, wrote_workspace: bool,
                    contract: VerificationContract, tree: str | None) -> _ClosingLedger:
    changed = tree != contract.baseline
    checks = _tree_checks(store, branch_id, tree, contract.commands)
    status, code = _check_status(checks)
    verified = changed and status == "passed"
    if changed:
        allows = verified if contract.commands else (verified or "bash" not in tools.allowed)
    else:
        allows = not wrote_workspace or (bool(contract.commands) and status == "passed")
    return _ClosingLedger(changed, verified, allows, code if status == "failed" else None, checks)


async def _live_ledger(store: Store, branch_id: str, tools: Tools, wrote_workspace: bool,
                       contract: VerificationContract,
                       tree_id: str | None) -> tuple[str | None, _ClosingLedger]:
    tree_id = await _capture_workspace(store, tools, tree_id)
    return tree_id, _closing_ledger(store, branch_id, tools, wrote_workspace, contract, tree_id)


async def _closing_turn(store: Store, branch_id: str, model, tools: Tools,
                        default_system_prompt: str | None,
                        on_event: Callable[[dict], None] | None, *,
                        stop_reason: str,
                        wrote_workspace: bool,
                        contract: VerificationContract) -> _ClosingOutcome | None:
    """Give any stopped tool loop one tool-free closing turn.

    No user message is persisted; the closing instruction exists only in the
    projection copy passed to this one completion.
    """
    branch = store.branch(branch_id)
    if branch.state != "RUNNING":
        return None
    tree_id, ledger = await _live_ledger(
        store, branch_id, tools, wrote_workspace, contract, branch.tree_id)

    messages = store.projection(branch_id, default_system_prompt=default_system_prompt)
    messages.append({"role": "user", "content": _closing_prompt(
        stop_reason, ledger.has_changes, ledger.verified, last_bash_exit=ledger.last_bash_exit)})
    reply = await complete_with_recovery(model, messages, None, branch_id=branch_id)
    tree_id, ledger = await _live_ledger(
        store, branch_id, tools, wrote_workspace, contract, tree_id)
    summary, declared = _split_closing_status(reply.text)
    summary = summary.strip()

    if not summary:
        final_state = "INCOMPLETE"
        store.set_state(branch_id, final_state)
        return _ClosingOutcome("", final_state)

    final_state = ("COMPLETE" if declared == "COMPLETE" and ledger.allows_complete
                   else "INCOMPLETE")
    node_id = store.append_node(branch_id, [_assistant_message(reply, summary)], tree_id=tree_id)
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
                            contract: VerificationContract) -> _LeaseOutcome:
    """Mid-run stage review at a segmented lease boundary.

    Never persists a synthetic user message into ``store``.  Returns either a
    terminal ``stop`` outcome (after persisting the finalized assistant summary)
    or a ``renew`` outcome carrying a transient hint for the next tool step.
    """
    branch = store.branch(branch_id)
    tree_id, ledger = await _live_ledger(
        store, branch_id, tools, wrote_workspace, contract, branch.tree_id)

    messages = store.projection(branch_id, default_system_prompt=default_system_prompt)
    messages.append({"role": "user", "content": _lease_checkpoint_prompt(
        steps, max_steps, wrote_workspace, ledger.has_changes, ledger.verified,
        last_bash_exit=ledger.last_bash_exit)})
    reply = await complete_with_recovery(model, messages, None, branch_id=branch_id)
    tree_id, ledger = await _live_ledger(
        store, branch_id, tools, wrote_workspace, contract, tree_id)
    summary, declared = _split_lease_status(reply.text)
    summary = summary.strip()

    def _persist_terminal(final_state: str, declared_status: str) -> None:
        node_id = store.append_node(branch_id, [_assistant_message(reply, summary)], tree_id=tree_id)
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

    if declared == "COMPLETE" and ledger.allows_complete and summary:
        _persist_terminal("COMPLETE", "COMPLETE")
        return _LeaseOutcome(action="stop", text=summary, state="COMPLETE")

    if declared == "INCOMPLETE":
        if summary:
            _persist_terminal("INCOMPLETE", "INCOMPLETE")
        else:
            store.set_state(branch_id, "INCOMPLETE")
        return _LeaseOutcome(action="stop", text=summary, state="INCOMPLETE")

    if declared == "COMPLETE" and not ledger.allows_complete:
        if contract.warned:
            _persist_terminal("INCOMPLETE", declared)
            return _LeaseOutcome(action="stop", text=summary, state="INCOMPLETE")
        _warn_verification(store, branch_id, contract)
        new_limit = min(max_steps, steps + UNVERIFIED_VERIFY_LEASE_STEPS)
        hint = (
            f"[steward: lease checkpoint ({steps}/{max_steps} steps) — "
            "STEWARD_STATUS: COMPLETE was rejected by kernel because workspace "
            "has unverified changes (verified_on_current_tree=False). "
            f"Lease extended to step {new_limit}. {ledger.check_hint()}]"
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
                     baseline_tree: str | None = None,
                     default_system_prompt: str | None = DEFAULT_SYSTEM_PROMPT,
                     on_event: Callable[[dict], None] | None = None) -> RunResult:
    """Run a branch until the model stops, a failure occurs, or the budget ends."""
    if type(max_steps) is not int or max_steps < 1:
        raise ValueError("max_steps must be a positive integer")
    branch = store.branch(branch_id)
    if branch.state in HALT_STATES:
        return RunResult(branch_id, branch.state, 0, "", branch.tree_id, None, 0, {})
    steps = 0
    text = ""
    error: str | None = None
    folded = 0
    counts: Counter[str] = Counter()
    progress = _ProgressTracker()
    contract = _turn_contract(store, branch_id, tools, baseline_tree or branch.tree_id)
    turn_base_tree = contract.baseline
    wrote_workspace = contract.warned or turn_base_tree != branch.tree_id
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
                                _contract=contract, _wrote_workspace=wrote_workspace,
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
                    contract=contract)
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
                    contract=contract)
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
