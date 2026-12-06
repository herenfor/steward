"""Steward's request projection, observation hints and context folding.

Policy state belongs to the calling run (progress), step (read ranges), or
branch (folds and claims); none is shared between runs here.
"""
from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from pathlib import Path

from . import snapshots
from .dag import Store
from .llm import ToolCall, _serialized_bytes, complete_with_recovery
from .paths import workspace_relative
from .tools import Tools


@dataclass(frozen=True)
class FoldLimits:
    high_water_bytes: int = 280_000
    min_reclaim_bytes: int = 32_000
    hot_tail_nodes: int = 4
    max_tail_bytes: int = 180_000


DEFAULT_FOLD_LIMITS = FoldLimits()
ONE_STEP_HINT = (
    "[steward: 1 tool step remaining in current lease — run any final check if "
    "needed; a tool-free closing summary turn will follow automatically if the "
    "tool budget ends.]"
)
STALL_HINT = (
    "[steward: stall-detected — recent tool calls repeated identical observations, "
    "oscillated between prior workspace snapshots, or failed repeatedly without "
    "new progress. If you already have enough evidence, answer now without tools; "
    "otherwise change strategy.]"
)
HANDOFF_PROMPT = """Hand off the work so it can resume after a context fold. Use this format:
SUMMARY: <concise confirmed root causes, key invariants, ruled-out dead ends, and immediate next step>
CLAIM: <workspace-relative file path> | <concise technical invariant>
Give one SUMMARY line and zero to five CLAIM lines, only for verified facts."""


def _ledger_note(has_changes: bool, verified_on_current_tree: bool, last_bash_exit: int | None) -> str:
    verified_label = str(verified_on_current_tree) if has_changes else "n/a"
    note = f"has_changes={has_changes}; verified_on_current_tree={verified_label}"
    if has_changes and not verified_on_current_tree and last_bash_exit not in (None, 0):
        note += f"; last_bash_exit={last_bash_exit}"
    return note


def closing_prompt(stop_reason: str, has_changes: bool,
                   verified_on_current_tree: bool, *, last_bash_exit: int | None = None) -> str:
    note = _ledger_note(has_changes, verified_on_current_tree, last_bash_exit)
    return (
        "[steward: closing turn — the tool loop has stopped "
        f"({stop_reason}); tool use is disabled. Kernel ledger: {note}. "
        "If the user's request is fully answered or completed (for example a "
        "read-only investigation has enough evidence, or code changes are "
        "verified), return the complete final report or delivery summary. If the "
        "task is unfinished, verification failed, or you are blocked, return a "
        "clear stage handoff: what is done, what just happened, the blocker, and "
        "what remains. End with one final line exactly "
        "STEWARD_STATUS: COMPLETE or STEWARD_STATUS: INCOMPLETE. Do not call tools.]"
    )


def lease_checkpoint_prompt(steps: int, max_steps: int, wrote_workspace: bool,
                            has_changes: bool, verified_on_current_tree: bool, *,
                            last_bash_exit: int | None = None) -> str:
    mode = "workspace_modified" if wrote_workspace else "read_only"
    note = _ledger_note(has_changes, verified_on_current_tree, last_bash_exit)
    return (
        "[steward: lease checkpoint — tool use is temporarily paused for a "
        f"stage review. Kernel ledger: steps_used={steps}/{max_steps}; "
        f"mode={mode}; {note}. "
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


def check_hint(checks: dict[str, int | None]) -> str:
    pending = [f"{cmd!r} (missing)" if rc is None else f"{cmd!r} (exit {rc})"
               for cmd, rc in checks.items() if rc != 0]
    if not pending:
        return "Run the relevant checks on the current tree."
    return "Run these checks on the current tree: " + ", ".join(pending)


def unverified_lease_hint(steps: int, max_steps: int, new_limit: int, check_hint: str) -> str:
    return (
        f"[steward: lease checkpoint ({steps}/{max_steps} steps) — "
        "STEWARD_STATUS: COMPLETE was rejected by kernel because workspace "
        "has unverified changes (verified_on_current_tree=False). "
        f"Lease extended to step {new_limit}. {check_hint}]"
    )


def renewed_lease_hint(steps: int, max_steps: int, new_limit: int, note: str) -> str:
    return (
        f"[steward: lease renewed ({steps}/{max_steps} steps used; "
        f"next checkpoint at step {new_limit})."
        + (f" Stage plan: {note}]" if note else " Proceed with next stage.]")
    )


def build_step_messages(store, branch_id, default_system_prompt, tools, contract, lease_hint) -> list[dict]:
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


def append_tool_hint(tool_messages: list[dict], hint: str) -> None:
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


_EXIT_CODE = re.compile(r"\[exit code: (-?\d+)\]\s*$")


def exit_code(text: str) -> int | None:
    match = _EXIT_CODE.search(text)
    return int(match.group(1)) if match else None


def tool_result_failed(text: str) -> bool:
    if text.lstrip().startswith("Error:"):
        return True
    code = exit_code(text)
    return code is not None and code != 0


@dataclass
class ProgressTracker:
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
        all_failed = bool(results) and all(tool_result_failed(text) for text in results)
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
            append_tool_hint(tool_messages, STALL_HINT)
            return
        self.stalls_after_warning += 1
        if self.stalls_after_warning >= 2:
            self.stop_requested = True


def annotate_step_observations(store, branch_id, tool_calls, tool_messages, bash_results, *,
                               prev_tree, new_tree, wrote_after_receipt, step_index, max_steps,
                               progress: ProgressTracker | None, commands) -> str:
    """Annotate the transcript, without changing the raw command receipts."""
    dirty_hint = ""
    if wrote_after_receipt:
        recent = store.receipts(branch_id, limit=50)
        last_ok = next((r for r in reversed(recent) if r.get("exit_code") == 0), None)
        last_ok_id = int(last_ok["id"]) if last_ok is not None else 0
        last_ok_tree = last_ok["tree_id"] if last_ok is not None else None
        if new_tree != last_ok_tree and (progress is None or progress.reminded_receipt != last_ok_id):
            dirty_hint = ("[steward: dirty-after-last-receipt — workspace changed after "
                          "the last successful bash receipt; run the relevant tests/checks "
                          "now, then summarize.]")
            append_tool_hint(tool_messages, dirty_hint)
            if progress is not None:
                progress.reminded_receipt = last_ok_id

    if (step_index is not None and max_steps is not None
            and max_steps >= 4 and max_steps - step_index == 1):
        append_tool_hint(tool_messages, ONE_STEP_HINT)
    if progress is not None:
        progress.observe(prev_tree=prev_tree, new_tree=new_tree, tool_messages=tool_messages,
                         signatures=tuple((call.name, _canonical_arguments(call.arguments))
                                          for call in tool_calls))

    # Keep this after observe(): bash failure detection matches a trailing exit code.
    if commands and bash_results:
        outputs = {msg["tool_call_id"]: msg for msg in tool_messages}
        for call, *_ in bash_results:
            command = call.arguments["command"]
            if command not in commands:
                for check in commands:
                    if check in command:
                        outputs[call.call_id]["content"] += (
                            "\n[steward: wrapped command does not record a verification receipt; "
                            f"run '{check}' verbatim.]")
                        break
    return dirty_hint


_READ_TOTAL_RE = re.compile(r"(?:total (\d+) lines|Showing lines \d+-\d+ of (\d+)\.)")
_ReadRange = tuple[int, int, int, dict[int, str]]


def _parse_read_result(text: str) -> _ReadRange | None:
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


def touched_paths_in_call(name: str, args: dict, workspace: Path | None) -> list[str]:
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


def _message_calls(message: dict):
    """Yield calls with object arguments from a stored assistant message."""
    for call in message.get("tool_calls") or ():
        if not isinstance(call, dict):
            continue
        fn = call.get("function")
        if not isinstance(fn, dict):
            continue
        args = fn.get("arguments")
        if isinstance(args, str):
            try:
                args = json.loads(args)
            except ValueError:
                continue
        if isinstance(args, dict):
            yield str(call.get("id") or ""), fn.get("name", ""), args


def _context_read_path(args, tools) -> str | None:
    path = args.get("file_path")
    if (args.get("outline") or not isinstance(path, str) or not path.strip()
            or tools._spill_path(path) is not None):
        return None
    try:
        return workspace_relative(path, tools.workspace)
    except ValueError:
        return None


def collect_context_reads(store: Store, branch_id: str, tools: Tools) -> dict[str, list[_ReadRange]]:
    prior: dict[str, list[_ReadRange]] = {}
    pending_reads: dict[str, str] = {}
    for _nid, msg in store.young_messages(branch_id):
        role = msg.get("role")
        if role == "assistant":
            for cid, name, args in _message_calls(msg):
                if name == "read":
                    path = _context_read_path(args, tools)
                    if path is not None:
                        pending_reads[cid] = path
                elif name in {"edit", "write"}:
                    for touched in touched_paths_in_call(name, args, tools.workspace):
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


def dedup_read_output(call: ToolCall, text: str, tools: Tools, prior_reads: dict[str, list[_ReadRange]], *,
                      min_bytes: int = 400) -> str:
    if call.name != "read" or not isinstance(call.arguments, dict):
        return text
    path = _context_read_path(call.arguments, tools)
    if path is None:
        return text
    parsed = _parse_read_result(text)
    if parsed is None:
        return text
    first, last, total, lines = parsed
    reads = prior_reads.setdefault(path, [])
    if len(text.encode("utf-8")) >= min_bytes:
        for p_first, p_last, p_total, p_lines in reads:
            if (p_total == total and p_first <= first and last <= p_last
                    and all(p_lines.get(n) == lines[n] for n in range(first, last + 1))):
                return (f"[Unchanged in context: {path} lines {first}-{last} "
                        f"(of {total} lines) are identical to the earlier read of "
                        f"lines {p_first}-{p_last} above.]")
    reads.append(parsed)
    return text


def estimated_tokens(model, branch_id: str, messages: list[dict]) -> int:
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
        for _cid, name, args in _message_calls(message):
            if name != "read":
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


def fold_receipt(store: Store, branch_id: str, tree_id: str | None,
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


def maybe_fold(store: Store, branch_id: str, head_id: str, tree_id: str | None,
               default_system_prompt: str | None,
               high_water_bytes: int | None = None, *, min_reclaim: int | None = None,
               reasoning_mode: str = "none", handoff: str = "", keep_tail: bool = True,
               preflight: bool = False, limits: FoldLimits = DEFAULT_FOLD_LIMITS) -> bool:
    if high_water_bytes is None:
        high_water_bytes = limits.high_water_bytes
    if min_reclaim is None:  # Legacy byte trigger; token callers have already checked their gauge.
        projection = store.projection(branch_id, default_system_prompt=default_system_prompt)
        total = sum(_serialized_bytes(m) for m in projection)
        if total < high_water_bytes:
            return False
        # Don't discard a hot node just to reclaim 32 KB if a smaller cut fits.
        min_reclaim = min(limits.min_reclaim_bytes, total - high_water_bytes + 1)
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

    max_tail_bytes = min(high_water_bytes, max(limits.max_tail_bytes, high_water_bytes // 4))
    min_tail = 0
    if preflight:  # Unanswered user turns must reach the model verbatim or not at all.
        for _, msgs in reversed(node_groups):
            if msgs[-1]["role"] != "user":
                break
            min_tail += 1
    max_tail = min(max(limits.hot_tail_nodes, min_tail), len(node_groups) - 1) if keep_tail else 0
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
        receipt = fold_receipt(store, branch_id, checkpoint_tree_id, fold_slice, kept_task, handoff)
        reclaimable = sum(_serialized_bytes(m, reasoning_mode) for _, m in fold_slice if m is not kept_task)
        reclaimable -= _serialized_bytes({"role": "user", "content": receipt})
        if reclaimable >= min_reclaim:
            store.record_fold(branch_id, checkpoint_node_id, checkpoint_tree_id, receipt)
            return True
    return False


def preflight_fold(store, branch, model, system_prompt, messages, *, limits=DEFAULT_FOLD_LIMITS) -> bool:
    """If the actual request hits the hard guard, fold it and require a rebuild."""
    hard = getattr(model, "hard_context_tokens", None)
    if hard is None or (tokens := estimated_tokens(model, branch.branch_id, messages)) < hard:
        return False
    if not maybe_fold(store, branch.branch_id, branch.head_id, branch.tree_id, system_prompt,
                      hard * 4, min_reclaim=(tokens - hard + 1) * 4,
                      reasoning_mode=getattr(model, "reasoning_mode", "none"), preflight=True, limits=limits):
        raise ValueError("Pinned context exceeds the configured hard guard; start a fresh branch.")
    if getattr(model, "telemetry", None):
        model.telemetry.clear_gauge(branch.branch_id)
    return True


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


async def post_step_fold(store, branch_id, node_id, tree_id, model, system_prompt,
                         dirty_hint="", *, limits=DEFAULT_FOLD_LIMITS) -> bool:
    soft = getattr(model, "soft_fold_tokens", None)
    if soft is None:
        return maybe_fold(store, branch_id, node_id, tree_id, system_prompt,
                          getattr(model, "fold_high_water_bytes", None), limits=limits)
    messages = store.projection(branch_id, default_system_prompt=system_prompt)
    tokens = estimated_tokens(model, branch_id, messages)
    hard = model.hard_context_tokens
    if tokens < soft or (dirty_hint and (hard is None or tokens < min(hard, soft + 32_000))):
        return False

    prompt = {"role": "user", "content": HANDOFF_PROMPT}
    handoff = ""
    if hard is None or tokens + (_serialized_bytes(prompt) + 3) // 4 < hard:
        handoff = await _fold_handoff(store, branch_id, tree_id, model, [*messages, prompt])
    did_fold = maybe_fold(store, branch_id, node_id, tree_id, system_prompt, (hard or soft) * 4,
                          min_reclaim=max(1, (tokens - hard + 1) * 4) if hard else 1,
                          reasoning_mode=getattr(model, "reasoning_mode", "none"), handoff=handoff, limits=limits)
    if did_fold and getattr(model, "telemetry", None):
        model.telemetry.clear_gauge(branch_id)
    return did_fold


def fold_before_new_turn(store, branch, model, system_prompt, *, limits=DEFAULT_FOLD_LIMITS) -> bool:
    soft = getattr(model, "soft_fold_tokens", limits.high_water_bytes // 4)
    if not store.young_messages(branch.branch_id):
        return False
    messages = store.projection(branch.branch_id, default_system_prompt=system_prompt)
    if estimated_tokens(model, branch.branch_id, messages) <= soft // 2:
        return False
    did_fold = maybe_fold(store, branch.branch_id, branch.head_id, branch.tree_id, system_prompt,
                          soft * 4, min_reclaim=1, reasoning_mode=getattr(model, "reasoning_mode", "none"),
                          keep_tail=False, limits=limits)
    if did_fold and getattr(model, "telemetry", None):
        model.telemetry.clear_gauge(branch.branch_id)
    return did_fold
