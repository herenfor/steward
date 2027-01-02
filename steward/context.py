"""Steward's request projection, observation hints and context folding.

Policy state belongs to the calling run (progress), step (read ranges), or
branch (folds and claims); none is shared between runs here.
"""
from __future__ import annotations

import hashlib
import json
import posixpath
import re
from bisect import bisect_right
from dataclasses import dataclass, field
from itertools import groupby
from pathlib import Path

from . import snapshots
from .bridge import KernelBridge
from .dag import EFFECT_INTENT, CausalState, Store, VerificationContract, effect_history
from .llm import HANDOFF_SUFFIX, ToolCall, _ACTIVE_ROLE, _serialized_bytes, _token_budget_bytes, complete_with_recovery
from .tools import Tools, Write, _EXIT_CODE, _format_outline, write_targets


@dataclass(frozen=True)
class FoldLimits:
    high_water_bytes: int = 280_000
    min_reclaim_bytes: int = 32_000
    hot_tail_nodes: int = 3
    max_tail_bytes: int = 180_000


DEFAULT_FOLD_LIMITS = FoldLimits()
MAX_ACTIVE_TOOL_MEDIA_IMAGES = 8
TOOL_MEDIA_LOW_WATER = 4
_EVICTION_SUFFIX_RE = re.compile(r' \[\d+ image\(s\) evicted from the active vision window\.\]$')
FOLD_TAIL_SPRINT_STEPS = 10
RECON_READ_PROMPT = "Read the key target files before concluding shared recon."
NOGIT_NOTE = ("Workspace note: this directory has no .git repository; "
              "use read/glob/grep instead of git commands.")
CHECK_NOTE_PREFIX = ("To verify workspace changes, pass each configured command to "
                     "bash verbatim. The configured commands are ")
PIPELINE_HINT = ("[steward: head/tail can discard logs and hide upstream failures. "
                 "Run verification commands unpiped.]")
BUDGET_WRAP_UP_HINT = (
    "[steward: nearing the run budget. Wrap up the current work, run any remaining "
    "checks, and report the result and any unresolved issues. Avoid new exploration.]"
)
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
HANDOFF_PROMPT = """The kernel preserves diffs, command receipts and logs. Hand off what they don't show:
SUMMARY: <confirmed explanation or key invariant>
RULED_OUT: <discarded hypotheses and why>
NEXT: <next unresolved question or action>
CLAIM: <workspace-relative path> | <verified invariant> (up to five)"""


def is_genuine_user_task(text) -> bool:
    return (isinstance(text, str) and bool(text.strip()) and text.strip() != RECON_READ_PROMPT
            and not text.lstrip().startswith(("[Earlier work folded:", "[Race candidate "))
            and not all(line.startswith("Stale claim:") for line in text.splitlines() if line.strip()))


def _ledger_note(has_changes, verified_on_current_tree, last_bash_exit, blast_radius) -> str:
    verified_label = str(verified_on_current_tree) if has_changes else "n/a"
    note = f"has_changes={has_changes}; verified_on_current_tree={verified_label}"
    if has_changes and not verified_on_current_tree and last_bash_exit not in (None, 0):
        note += f"; last_bash_exit={last_bash_exit}"
    return f"{note}; {blast_radius}"


def closing_prompt(stop_reason: str, has_changes: bool,
                   verified_on_current_tree: bool, *, blast_radius: str, last_bash_exit: int | None = None) -> str:
    note = _ledger_note(has_changes, verified_on_current_tree, last_bash_exit, blast_radius)
    return (
        f"[steward: closing turn ({stop_reason}); tools are disabled.]\n"
        f"Kernel ledger: {note}\n"
        "If the task is complete and any changes are verified, give the final report. "
        "Otherwise report what is done, what is blocked, and what remains.\n"
        "Required final line (choose exactly one):\n"
        "- STEWARD_STATUS: COMPLETE\n"
        "- STEWARD_STATUS: INCOMPLETE"
    )


def lease_checkpoint_prompt(steps: int, max_steps: int, wrote_workspace: bool,
                            has_changes: bool, verified_on_current_tree: bool, *,
                            blast_radius: str, last_bash_exit: int | None = None, allow_split=False,
                            allow_probe=False, max_worldlines: int = 4) -> str:
    mode = "workspace_modified" if wrote_workspace else "read_only"
    note = _ledger_note(has_changes, verified_on_current_tree, last_bash_exit, blast_radius)
    split_section = ""
    if allow_split:
        from .worldline import split_budget_note

        budget_line = split_budget_note(max_steps - steps, max_worldlines) if max_steps > steps else ""
        split_section = (
            '- STEWARD_STATUS: SPLIT — for >=2 independent slices with disjoint file ownership, reply with exactly two lines:\n'
            'STEWARD_SPLIT: ["scope A; own=a.py,tests/test_a.py; check=pytest -q tests/test_a.py", '
            '"scope B; own=+pkg/b.py; check=pytest -q tests/test_b.py"]\n'
            'STEWARD_STATUS: SPLIT\n'
            + (f'{budget_line}\n' if budget_line else '')
        )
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
        + split_section
        + ('- STEWARD_STATUS: PROBE — for diskless read-only research reply with exactly two lines:\n'
           'STEWARD_PROBE: ["focused research topic"]\nSTEWARD_STATUS: PROBE\n' if allow_probe else '')
        + "Do not call tools.]"
    )


def format_symbol_impact(db, base_tree, target_tree, max_bytes=1500, *, review_diff_sha256=None) -> str:
    """Optional lexical candidates from immutable snapshots only, never author history."""
    if not isinstance(db, KernelBridge) or not target_tree or base_tree == target_tree:
        return ''
    if not base_tree and not review_diff_sha256:
        return ''
    source = dict(base_tree_id=base_tree) if base_tree else dict(review_diff_sha256=review_diff_sha256)
    try:
        result = db.request('tree_symbol_impact', target_tree_id=target_tree, **source)
    except (KeyError, ValueError, RuntimeError, OSError):
        return ''  # An older bridge or unavailable optional evidence must not block review.
    if not isinstance(result, dict):
        return ''

    def field(text):
        raw = ' '.join(text.splitlines()).encode()
        return raw[:256].decode(errors='ignore') + '…' if len(raw) > 256 else raw.decode()

    limit = min(1500, max_bytes)
    block = '[Kernel Symbol Delta]'
    for change in result.get('changes', ()):
        if not change['references']:
            continue
        path, old = field(change['path']), field(change['before'])
        if change['change'] == 'modified':
            row = f"Modified signature: {path}:{field(change['after'])} (was {old})"
        elif change['change'] == 'removed':
            row = f'Removed symbol: {path}:{old}'
        else:
            continue
        row = '\n' + row + ' -> untouched references: '
        refs = []
        for ref in change['references']:
            location = f"{field(ref['path'])}:{ref['line']}"
            if len((block + row + ', '.join([*refs, location])).encode()) > limit:
                break
            refs.append(location)
        if refs:
            block += row + ', '.join(refs)
    return block if '\n' in block else ''


def _review_symbol_note(db, baseline, target, packet):
    if baseline and baseline != target:
        return format_symbol_impact(db, baseline, target)
    # blind_review starts its detached branch at the *target*. Match only
    # the exact patch supplied as evidence; never assume the author's root
    # was the baseline or look through their conversation to reconstruct it.
    _, marker, tail = packet.rpartition('\nCandidate unified diff:\n')
    patch, end, _ = tail.rpartition('\n\n')
    if not marker or not end or not patch:
        return ''
    return format_symbol_impact(db, None, target, review_diff_sha256=hashlib.sha256(patch.encode()).hexdigest())


def review_closing_prompt(stop_reason: str) -> str:
    return (f"Review closing turn ({stop_reason}); tools are disabled. Give your final "
            "VERDICT: APPROVED or VERDICT: NEEDS_FIX on its own line, followed by a short technical reason.")


def probe_closing_prompt(stop_reason: str) -> str:
    return f"Investigation closing turn ({stop_reason}); tools are disabled. Give your concise final conclusion."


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


def _has_folded_nogit(messages) -> bool:
    return any(
        msg.get("role") == "user"
        and isinstance(msg.get("content"), str)
        and msg["content"].lstrip().startswith("[Earlier work folded:")
        and NOGIT_NOTE in msg["content"]
        for msg in messages
    )


def _message_has_nogit_context(msg) -> bool:
    return (msg.get("role") == "context"
            and isinstance(msg.get("content"), str)
            and NOGIT_NOTE in msg["content"].split("\n\n"))


def pending_context_note(messages, tools, contract, extra_note=None) -> dict | None:
    from .mcp import MCP_CATALOG_PREFIX
    from .packs import MOUNT_NOTE_PREFIX, WRITE_MOUNT_NOTE_PREFIX
    from .skills import SKILL_NOTE_PREFIX
    from .worldline import PROBE_CONTEXT_NOTE, SPLIT_CONTEXT_NOTE

    verifier = tools.has_verifier()
    blocks = [block for msg in messages if msg.get("role") == "context"
              for block in msg["content"].split("\n\n")]
    notes = []
    nogit = getattr(tools, "snapshot_nogit", False) or (
        tools.workspace is not None and not (tools.workspace / ".git").exists())
    if verifier and nogit and NOGIT_NOTE not in blocks and not _has_folded_nogit(messages):
        notes.append(NOGIT_NOTE)
    if verifier and contract.commands:
        check = CHECK_NOTE_PREFIX + json.dumps(contract.commands, ensure_ascii=False)
        if check != next((b for b in reversed(blocks) if b.startswith(CHECK_NOTE_PREFIX)), None):
            notes.append(check)
    extras = (extra_note,) if isinstance(extra_note, str) else extra_note or ()
    raw_blocks = [b for text in (*tools.context_notes, *extras) if text for b in text.split("\n\n") if b]
    has_probe = PROBE_CONTEXT_NOTE in raw_blocks
    has_mount = any(b.startswith(MOUNT_NOTE_PREFIX) for b in raw_blocks)
    paragraphs = []
    for b in raw_blocks:
        if has_probe and b.startswith(MOUNT_NOTE_PREFIX):
            paragraphs.append(b if PROBE_CONTEXT_NOTE in b else f"{b} {PROBE_CONTEXT_NOTE}")
        elif has_probe and has_mount and b == PROBE_CONTEXT_NOTE:
            continue
        else:
            paragraphs.append(b)
    catalogs = (MOUNT_NOTE_PREFIX, WRITE_MOUNT_NOTE_PREFIX, SKILL_NOTE_PREFIX, MCP_CATALOG_PREFIX)
    for prefix in catalogs:
        last = next((b for b in reversed(blocks) if b.startswith(prefix)), None)
        desired = next((b for b in reversed(paragraphs) if b.startswith(prefix)), None)
        if desired is None and last is not None:
            desired = prefix + 'none'
        # Frozen child views inherit the Trunk's combined mount/probe paragraph.
        if prefix == MOUNT_NOTE_PREFIX and not has_probe and last == f'{desired} {PROBE_CONTEXT_NOTE}':
            continue
        if desired != last:
            notes.append(desired)
    for extra in paragraphs:
        if extra in notes or extra.startswith(catalogs):
            continue
        if extra == PROBE_CONTEXT_NOTE and any(PROBE_CONTEXT_NOTE in b for b in blocks + notes):
            continue
        if extra.startswith(SPLIT_CONTEXT_NOTE) and any(b.startswith(SPLIT_CONTEXT_NOTE) for b in blocks + notes):
            continue
        if extra in blocks:
            continue
        notes.append(extra)
    return {"role": "context", "content": "\n\n".join(notes)} if notes else None


def _append_eviction_note(item: dict, evicted_count: int) -> None:
    if evicted_count <= 0:
        return
    content = item.get('content')
    text = content if isinstance(content, str) else str(content or '')
    if not _EVICTION_SUFFIX_RE.search(text):
        item['content'] = f'{text} [{evicted_count} image(s) evicted from the active vision window.]'


def hydrate_images(store, messages: list[dict]) -> list[dict]:
    """Resolve active images using same-path supersession and hysteresis batch eviction."""
    active: list[tuple[int, int, dict]] = []
    for mi, message in enumerate(messages):
        if not message.get('tool_media'):
            continue
        images = message.get('images')
        if not images:
            continue
        for ii, img in enumerate(images):
            sk = img.get('source_key')
            sh = img.get('source_sha256')
            if sk and sh:
                active = [
                    entry for entry in active
                    if not (entry[2].get('source_key') == sk and entry[2].get('source_sha256') != sh)
                ]
            active.append((mi, ii, img))
            if len(active) > MAX_ACTIVE_TOOL_MEDIA_IMAGES:
                active = active[-TOOL_MEDIA_LOW_WATER:]

    active_keys = {(mi, ii) for mi, ii, _ in active}
    result = messages.copy()
    for mi, message in enumerate(messages):
        images = message.get('images')
        if not images:
            continue
        result[mi] = item = message.copy()
        if message.get('tool_media'):
            kept = [img for ii, img in enumerate(images) if (mi, ii) in active_keys]
            evicted_count = len(images) - len(kept)
            if evicted_count:
                _append_eviction_note(item, evicted_count)
            if not kept:
                del item['images']
                continue
            item['images'] = [img if 'data' in img else store.hydrate_image(img) for img in kept]
        else:
            item['images'] = [img if 'data' in img else store.hydrate_image(img) for img in images]
    return result


def _hydrate_handoff_history(store, prefix: list[dict], appended: list[dict] = ()) -> list[dict]:
    """Preserve the already-sent cached prefix and hydrate newly appended tail images within budget."""
    hydrated_prefix = []
    prefix_tool_images = 0
    for message in prefix:
        images = message.get('images')
        if not images:
            hydrated_prefix.append(message)
            continue
        if message.get('tool_media'):
            prefix_tool_images += len(images)
        if all('data' in img for img in images):
            hydrated_prefix.append(message)
        else:
            item = message.copy()
            item['images'] = [img if 'data' in img else store.hydrate_image(img) for img in images]
            hydrated_prefix.append(item)
    if not appended:
        return hydrated_prefix
    remaining = max(0, MAX_ACTIVE_TOOL_MEDIA_IMAGES - prefix_tool_images)
    tail_result = list(appended)
    for i in reversed(range(len(appended))):
        message = appended[i]
        images = message.get('images')
        if not images:
            continue
        item = message.copy()
        if message.get('tool_media'):
            keep = min(len(images), remaining)
            remaining -= keep
            evicted = len(images) - keep
            if evicted:
                _append_eviction_note(item, evicted)
                if not keep:
                    del item['images']
                    tail_result[i] = item
                    continue
                images = images[-keep:]
        item['images'] = [img if 'data' in img else store.hydrate_image(img) for img in images]
        tail_result[i] = item
    return [*hydrated_prefix, *tail_result]


def prepare_step_messages(store, branch_id, default_system_prompt, tools, contract, lease_hint,
                          extra_note=None) -> tuple[list[dict], dict | None]:
    messages = store.projection(branch_id, default_system_prompt=default_system_prompt)
    note = pending_context_note(messages, tools, contract, extra_note)
    if _ACTIVE_ROLE.get() == 'review' and messages and messages[-1].get('role') == 'user':
        footer = _review_symbol_note(getattr(store, 'db', None), contract.baseline, tools.tree_id,
                                     messages[-1]['content'])
        if footer:
            note = {'role': 'context', 'content': (note['content'] + '\n\n' if note else '') + footer}
    if note:
        messages.append(note)
    if lease_hint and messages and messages[-1].get("role") in {"tool", "user", "context"}:
        last = messages[-1]
        messages[-1] = {**last, "content": f"{last.get('content') or ''}\n\n{lease_hint}"}
    return hydrate_images(store, messages), note


def build_step_messages(store, branch_id, default_system_prompt, tools, contract, lease_hint) -> list[dict]:
    return prepare_step_messages(store, branch_id, default_system_prompt, tools, contract, lease_hint)[0]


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


def exit_code(text: str) -> int | None:
    match = _EXIT_CODE.search(text)
    return int(match.group(1)) if match else None


def tool_result_failed(text: str) -> bool:
    if text.lstrip().startswith("Error:"):
        return True
    code = exit_code(text)
    return code is not None and code != 0


# Only literal count/display options and explicit stdin; a filename can replace the pipe.
_STDIN_FILTER = re.compile(r"""
    (?:head|tail)
    (?:[ \t]+(?:
        -[0-9]+ | -[qv]+ | --(?:quiet|silent|verbose)
        | (?:-[nc][ \t]* | --(?:lines|bytes)(?:=|[ \t]+)) [+-]?[0-9]+
    ))*
    (?:[ \t]+--)? (?:[ \t]+-)?
""", re.VERBOSE)


def truncating_pipeline(command: str, rc: int) -> bool:
    """Recognize a successful single-line pipeline ending in a simple head/tail filter."""
    if rc != 0 or '|' not in command or '\n' in command or '\r' in command:
        return False

    # Find the last real pipe before a comment, without unquoting literal operators.
    quote = ''
    pipe = None
    i = 0
    while i < len(command):
        ch = command[i]
        if ch == '\\' and quote != "'":
            i += 1
        elif quote:
            if ch == quote:
                quote = ''
        elif ch in "'\"`":
            quote = ch
        elif ch == '#' and (i == 0 or command[i - 1] in ' \t;&|()<>'):
            command = command[:i]
            break
        elif command.startswith(('||', '>|'), i):
            i += 1
        elif ch == '|':
            pipe = i
        i += 1

    if pipe is None or not command[:pipe].strip():
        return False
    start = pipe + (2 if command.startswith('|&', pipe) else 1)
    return _STDIN_FILTER.fullmatch(command[start:].strip(' \t')) is not None


def pipeline_caveat(command: str, rc: int) -> str:
    return ' [head/tail may mask upstream failure]' if truncating_pipeline(command, rc) else ''


@dataclass
class ProgressTracker:
    """Zero-marginal-progress detector owned by one ``run_branch`` call."""

    seen_steps: set[tuple[CausalState, tuple[tuple[str, str], ...]]] = field(
        default_factory=set)
    seen_states: set[CausalState] = field(default_factory=set)
    state_revisits: int = 0
    error_streak: int = 0
    tool_fail_streak: dict[str, int] = field(default_factory=dict)
    progress_streak: int = 0
    stall_warned: bool = False
    stalls_after_warning: int = 0
    stop_requested: bool = False
    wrap_up_warned: bool = False

    def observe(self, *, prev_state: CausalState, new_state: CausalState,
                signatures: tuple[tuple[str, str], ...],
                tool_messages: list[dict], state_advanced: bool | None = None) -> str | None:
        if self.stop_requested:
            return None

        failed = [tool_result_failed(str(m.get('content', ''))) for m in tool_messages]
        all_failed = bool(failed) and all(failed)
        by_tool = {}
        for (target, _), failure in zip(signatures, failed):
            by_tool[target] = by_tool.get(target, True) and failure
        advisory = None
        for target, failures_only in by_tool.items():
            streak = self.tool_fail_streak.get(target, 0) + 1 if failures_only else 0
            self.tool_fail_streak[target] = streak
            if streak >= 3 and streak % 3 == 0 and advisory is None:
                advisory = (f'[steward: {target} failed in each of the last {streak} steps that used it. '
                            'Check the arguments or try another approach.]')

        unchanged = (new_state == prev_state) if state_advanced is None else (not state_advanced)
        duplicate = False
        # A mixed batch gets per-tool advice, not a duplicate-batch stop.
        if unchanged and signatures and (all_failed or not any(failed)):
            key = (prev_state, signatures)
            duplicate = key in self.seen_steps
            self.seen_steps.add(key)

        self.seen_states.add(prev_state)
        cycle = False
        if not unchanged:
            if new_state in self.seen_states:
                self.state_revisits += 1
                cycle = self.state_revisits >= 2
            else:
                self.state_revisits = 0
                self.seen_states.add(new_state)

        self.error_streak = self.error_streak + 1 if unchanged and all_failed else 0
        if not (duplicate or cycle or self.error_streak >= 3):
            self.stalls_after_warning = 0
            self.progress_streak = self.progress_streak + 1 if not all_failed and not unchanged else 0
            if self.progress_streak >= 2:
                self.stall_warned = False
            return advisory
        self.progress_streak = 0
        if not self.stall_warned:
            self.stall_warned = True
            self.stalls_after_warning = 0
            append_tool_hint(tool_messages, STALL_HINT)
            return None
        self.stalls_after_warning += 1
        if self.stalls_after_warning >= 2:
            self.stop_requested = True
        return advisory


def annotate_step_observations(tool_calls, tool_messages, receipts, *,
                               prev_state, new_state, step_index, max_steps,
                               progress: ProgressTracker | None, commands,
                               state_advanced: bool | None = None, targets=None) -> dict | None:
    """Annotate the transcript, without changing the raw command receipts."""
    advisory = None
    if progress is not None:
        signatures = tuple((targets[i] if targets else call.name, _canonical_arguments(call.arguments))
                           for i, call in enumerate(tool_calls))
        advisory = progress.observe(prev_state=prev_state, new_state=new_state, tool_messages=tool_messages,
                                    signatures=signatures, state_advanced=state_advanced)

    # Keep all hints after observe(): bash failure detection matches a trailing exit code.
    if (step_index is not None and max_steps is not None
            and max_steps >= 4 and max_steps - step_index == 1):
        append_tool_hint(tool_messages, ONE_STEP_HINT)
    if commands and receipts:
        outputs = {msg["tool_call_id"]: msg for msg in tool_messages}
        for call, command, *_ in receipts:
            if command not in commands:
                for check in commands:
                    if check in command:
                        outputs[call.call_id]["content"] += (
                            "\n[steward: wrapped command does not record a verification receipt; "
                            f"run '{check}' verbatim.]")
                        break
    for call, command, _, rc, _ in receipts:
        if (call.name == 'bash' and truncating_pipeline(command, rc)
                and not any(check in command for check in commands)):
            advisory = f'{advisory}\n\n{PIPELINE_HINT}' if advisory else PIPELINE_HINT
            break
    return {'role': 'context', 'content': advisory} if advisory else None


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


def touched_paths_in_call(name: str, args: dict, tools: Tools):
    try:
        name, args = tools.resolve_call(name, args)
        paths = list(write_targets(name, args))
    except ValueError:
        return
    for path in paths:
        try:
            yield tools.write_cache_key(path)
        except (ValueError, OSError, RuntimeError):
            continue  # Invalid tool paths do not identify a cache entry.


def invalidate_reads(prior, writes, name, args, tools):
    touched = set(touched_paths_in_call(name, args, tools))
    if writes & Write.EXTERNAL or not touched:
        prior.clear()
    else:
        for path in touched:
            prior.pop(path, None)
    return touched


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
    if args.get("outline") or not isinstance(path, str) or not path.strip():
        return None
    try:
        return tools.read_cache_key(path)
    except (ValueError, OSError, RuntimeError):
        return None


def collect_context_reads(store: Store, branch_id: str, tools: Tools) -> dict[str, list[_ReadRange]]:
    prior: dict[str, list[_ReadRange]] = {}
    calls = {}
    for _nid, msg in store._young(branch_id, audit=True):
        role = msg.get("role")
        if role == "assistant":
            calls = {cid: (name, args) for cid, name, args in _message_calls(msg)}
        elif role == EFFECT_INTENT or msg.get('_steward_effect', {}).get('residual'):
            prior.clear()
        elif role == "tool":
            cid = str(msg.get("tool_call_id") or "")
            name, args = calls.get(cid, ('', {}))
            audit = msg.get('_steward_effect')
            if audit:
                invalidate_reads(prior, audit['writes'], name, args, tools)
            elif name in ('edit', 'write'):
                invalidate_reads(prior, Write.TREE, name, args, tools)
            norm_path = _context_read_path(args, tools) if name == 'read' else None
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
    size = sum(_token_budget_bytes(m, mode) for m in messages)
    telemetry = getattr(model, "telemetry", None)
    gauge = telemetry.token_gauge(branch_id) if telemetry else None
    if gauge is None:
        return size // 4
    prompt_tokens, prompt_bytes = gauge
    return max(0, prompt_tokens + (size - prompt_bytes) // 4)


def tree_checks(receipts, tree, commands, min_receipt_id=0, *, pending=False):
    checks = dict.fromkeys(commands)
    if pending:
        return checks
    for r in receipts:
        if tree is not None and r['tree_id'] == tree and r['id'] > min_receipt_id:
            command = r['command']
            if not commands or command in checks:
                checks[command if commands else ' '.join(command.split())] = r['exit_code']
    return checks


def check_status(checks):
    for code in checks.values():
        if code:
            return 'failed', code
    return ('passed', 0) if checks and None not in checks.values() else ('unknown', None)


def external_write_after(messages):
    for message in reversed(messages):
        if 'external_write_after' in message or message['role'] == EFFECT_INTENT:
            return message.get('external_write_after', 0)
    return None


def receipt_floor(chain, receipts):
    later = set()
    for node in reversed(chain):
        later.add(node['id'])
        boundary = external_write_after(node['messages'])
        if boundary is not None:
            batch = [r for r in receipts if r['node_id'] == node['id']]
            stale = [r for r in receipts if r['node_id'] not in later]
            return max((r['id'] for r in stale + batch[:boundary]), default=0)
    return None


def branch_checks(store, branch_id, tree, commands, min_receipt_id=0, *, local=False):
    chain = store.raw_chain(branch_id)
    receipts = store.receipts(branch_id)
    floor = max(min_receipt_id, receipt_floor(chain, receipts) or 0)
    if local:
        receipts = [r for r in receipts if r['execution_branch_id'] == branch_id]
    return tree_checks(receipts, tree, commands, floor, pending=effect_history(chain).pending)


def _diffs(store, base_tree, tree_id, **limits):
    if tree_id == base_tree:
        return {}
    batch = snapshots.diff_batch(store.db, base_tree, tree_id, **limits)
    return {entry['path']: entry['diff'] for entry in batch['entries'] if not entry['truncated']}


def tree_blast_radius_summary(store, base_tree, tree_id, *, diffs=None, files=None, lightweight=False):
    if files is None:
        files = list(diffs) if diffs is not None else snapshots.changed_files(store.db, base_tree, tree_id)
    if not files:
        return 'changed_files=0 (+0/-0)', {
            'totalFiles': 0, 'added': 0, 'removed': 0, 'statsComplete': True, 'files': [],
        }
    if diffs is None and len(files) <= 32:
        limits = dict(max_files=32, max_file_bytes=65_536) if lightweight else {}
        diffs = _diffs(store, base_tree, tree_id, **limits)
    # Partial patches cannot give accurate line counts for the whole tree.
    if diffs is None or len(diffs) != len(files) or (lightweight and len(files) > 32):
        names = ', '.join(files[:24])
        more = f', ... (+{len(files) - 24} more)' if len(files) > 24 else ''
        summary = {
            'totalFiles': len(files),
            'added': 0,
            'removed': 0,
            'statsComplete': False,
            'files': [{'path': p, 'kind': 'unknown', 'added': 0, 'removed': 0} for p in files[:64]],
        }
        return f'changed_files={len(files)}: {names}{more}', summary
    details = []
    file_entries = []
    added = removed = 0
    for path in files:
        diff = diffs[path]
        if diff.startswith('Binary files '):
            delta = '[binary]'
            file_entries.append({'path': path, 'kind': 'binary', 'added': 0, 'removed': 0})
        elif diff.startswith('External file '):
            delta = '[external]'
            file_entries.append({'path': path, 'kind': 'external', 'added': 0, 'removed': 0})
        elif '\n@@ mode @@\n' in diff:
            delta = '[mode]'
            file_entries.append({'path': path, 'kind': 'mode', 'added': 0, 'removed': 0})
        else:
            body = diff.partition('\n@@ -')[2]
            a, r = body.count('\n+'), body.count('\n-')
            added += a
            removed += r
            delta = f'(+{a}/-{r})'
            file_entries.append({'path': path, 'kind': 'text', 'added': a, 'removed': r})
        if len(details) < 24:
            details.append(f'{path} {delta}')
    if len(files) > len(details):
        details.append(f'... (+{len(files) - len(details)} more)')
    summary = {
        'totalFiles': len(files),
        'added': added,
        'removed': removed,
        'statsComplete': True,
        'files': file_entries[:64],
    }
    return f'changed_files={len(files)} (+{added}/-{removed}): ' + ', '.join(details), summary


def tree_blast_radius(store, base_tree, tree_id, *, diffs=None, files=None, lightweight=False):
    return tree_blast_radius_summary(
        store, base_tree, tree_id, diffs=diffs, files=files, lightweight=lightweight)[0]


def tree_blast_radius_detail(store, base_tree, tree_id, *, diffs=None, files=None, lightweight=False):
    return tree_blast_radius_summary(
        store, base_tree, tree_id, diffs=diffs, files=files, lightweight=lightweight)[1]


def _text_bytes(text):
    """Incremental cost inside a serialized message's JSON string."""
    return len(json.dumps(text, ensure_ascii=False).encode()) - 2


def _waterfill_quotas(sizes, budget):
    quotas = [0] * len(sizes)
    for left, i in enumerate(sorted(range(len(sizes)), key=sizes.__getitem__)):
        quotas[i] = min(sizes[i], budget // (len(sizes) - left))
        budget -= quotas[i]
    return quotas


def _diff_excerpt(path, diff, quota):
    lines = diff.rstrip('\n').split('\n')
    hunks = sum(line.startswith('@@ ') for line in lines)
    used, cut, marker = 0, 0, ''
    complete_hunk = None
    for i, line in enumerate(lines):
        suffix = f'... [excerpt: omitted {len(lines) - i} lines / {hunks} hunks of {path}; use read on {path}]'
        if used + _text_bytes(suffix) > quota:
            break
        cut, marker = i, suffix
        if i > 2 and line.startswith('@@ '):
            complete_hunk = cut, marker
        used += _text_bytes(line + '\n')
        if line.startswith('@@ '):
            hunks -= 1
    if complete_hunk:
        cut, marker = complete_hunk
    return '\n'.join([*lines[:cut], marker]) if cut >= 4 else ''


def _live_diff(diffs, budget):
    # Each section entry owns its leading newline. Recycle line-boundary slack.
    sizes = [_text_bytes('\n' + diff.rstrip('\n')) for diff in diffs.values()]
    parts = []
    slack = 0
    for (path, diff), size, quota in zip(diffs.items(), sizes, _waterfill_quotas(sizes, budget)):
        available = quota + slack
        text = diff.rstrip('\n') if size <= available else _diff_excerpt(path, diff, available - 2)
        if text:
            parts.append('\n' + text)
        slack = available - (_text_bytes('\n' + text) if text else 0)
    return ''.join(parts)


def _merged_ranges(ranges):
    merged = []
    for start, end in sorted(ranges):
        if merged and start <= merged[-1][1] + 1:
            merged[-1] = merged[-1][0], max(merged[-1][1], end)
        else:
            merged.append((start, end))
    return merged


def _nearby_symbols(text, path, ranges):
    lines = text.splitlines()
    markdown = Path(path).suffix.lower() in {'.md', '.mdx', '.markdown'}
    symbols = {}
    for start, end in [*ranges, (1, len(lines))]:
        offset = max(1, start - 8)
        if offset > len(lines):
            continue
        outline = _format_outline(iter(lines[:end + 8]), offset=offset, limit=24, markdown=markdown)
        for line in outline.splitlines():
            number, _, _ = line.partition(': ')
            if number.isdecimal():
                n = int(number)
                distance = min((max(a - n, n - b, 0) for a, b in ranges), default=0)
                symbols[line] = (distance, n)
    return sorted(symbols, key=symbols.get)[:8]


def _norm_recon_path(raw: str, workspace: Path | None) -> str | None:
    text = raw.strip().replace('\\', '/')
    if not text:
        return None
    path = posixpath.normpath(text)
    if path.startswith('/') and workspace is not None:
        prefix = posixpath.normpath(workspace.as_posix()).rstrip('/') + '/'
        if not path.startswith(prefix):
            return None
        path = path[len(prefix):]
    return None if path in ('', '.', '..') or path.startswith(('/', '../')) else path


def _recon_index(store, branch_id, tree, young, claim_paths, budget):
    if not tree or not budget:
        return ''
    workspace = store.branch(branch_id).workspace
    pending, ranges = {}, {}
    last = dict.fromkeys(claim_paths, -1)
    for ordinal, (_, msg) in enumerate(young):
        if msg['role'] == 'assistant':
            for cid, name, args in _message_calls(msg):
                raw = args.get('file_path')
                if name == 'read' and isinstance(raw, str) and (path := _norm_recon_path(raw, workspace)):
                    pending[cid] = path
        elif msg['role'] == 'tool' and (path := pending.pop(msg.get('tool_call_id'), None)):
            text = msg.get('content', '')
            parsed = _parse_read_result(text)
            if parsed or '(Outline ' in text or text.startswith('(No structural symbols'):
                last[path] = ordinal
            if parsed:
                ranges.setdefault(path, []).append(parsed[:2])
    present = last.keys() & set(snapshots.list_files(store.db, tree))
    ranked = sorted(present, key=lambda p: (p not in ranges, p not in claim_paths, -last[p], p))
    parts = []
    for path in ranked[:12]:
        inspected = _merged_ranges(ranges.get(path, ()))
        label = ', '.join(f'{a}-{b}' for a, b in inspected)
        entry = '\n' + path + (' | inspected: ' + label if label else '') + (' | claim' if path in claim_paths else '')
        if _text_bytes(entry) > budget:
            continue
        try:
            text = snapshots.read_text(store.db, tree, path)
        except ValueError:  # An anchored blob can be external or binary.
            symbols = []
        else:
            symbols = _nearby_symbols(text, path, inspected)
        for symbol in symbols:
            if _text_bytes(entry + '\n' + symbol) > budget:
                break
            entry += '\n' + symbol
        parts.append(entry)
        budget -= _text_bytes(entry)
    return ''.join(parts)


def _cognitive_handoff(folds, young):
    if folds:
        match = re.search(r'\n## Cognitive Handoff\n(.*?)\n## Command Receipts', folds[-1]['receipt'], re.S)
        return match[1].rstrip('\n').encode()[:1500].decode(errors='ignore') if match else ''
    for _, m in reversed(young):
        if m['role'] == 'assistant' and (note := m.get('content') or m.get('reasoning_content')):
            return 'SUMMARY: ' + ' '.join(note.splitlines())[:240]
    return ''


_LIVE_DIFF_HEADER = '## Live Workspace Diff (baseline -> checkpoint)'
_RECON_INDEX_HEADER = '## Recon Evidence Index (checkpoint snapshot)'
_SLICE_LENS = re.compile(r'^\[(?:W|P)\d+/\d+\] ')


def _prepare_receipt(store, branch_id, checkpoint_node_id, young, kept_task, *, contract=None,
                     include_live_diff=True, available=None, tail_bytes=0, required_tail=False,
                     max_tail_bytes: int = DEFAULT_FOLD_LIMITS.max_tail_bytes):
    chain = store.raw_chain(branch_id)
    end = next(i for i, node in enumerate(chain, 1) if node['id'] == checkpoint_node_id)
    prefix = chain[:end]
    tree_id = prefix[-1]['tree_id']
    ids = {node['id'] for node in prefix}
    receipts = [r for r in store.receipts(branch_id) if r['node_id'] in ids]
    contract = contract or store.verification_contract(branch_id) or VerificationContract(store.root_tree(branch_id), ())
    # Intents have no visible message and may lie beyond the cut, even with an empty tail.
    # Never fold a stale PASS into the ledger while an external operation is outstanding.
    history = effect_history(chain)
    floor = receipt_floor(chain, receipts) or 0
    if contract.commands:
        status, code = check_status(tree_checks(receipts, tree_id, contract.commands, floor,
                                                pending=history.pending))
        verification = f'failed({code})' if status == 'failed' else 'missing' if status == 'unknown' else status
    else:
        verification = 'not_configured'
    tasks = [m['content'] for n in prefix for m in n['messages'] if m['role'] == 'user']
    active = next((t for t in reversed(tasks) if is_genuine_user_task(t)), '')
    slice_lens = next((m['content'] for n in reversed(prefix) for m in reversed(n['messages'])
                       if m['role'] == 'context' and isinstance(m.get('content'), str)
                       and _SLICE_LENS.match(m['content'])), '')
    folds = store.folds(branch_id)
    changed = snapshots.changed_files(store.db, contract.baseline, tree_id) if tree_id != contract.baseline else []
    diffs = _diffs(store, contract.baseline, tree_id, max_files=64, max_bytes=2 * 1024 * 1024)
    aggregate, _, files = tree_blast_radius(
        store, contract.baseline, tree_id, diffs=diffs, files=changed,
    ).partition(': ')
    count = len(young) - int(any(m is kept_task for _, m in young))
    mission = f'[Earlier work folded: {count} messages | epoch #{len(folds)+1}]\n## Mission & Ledger'
    if active and active != tasks[0]:
        mission += '\nActive task:\n' + active.encode()[:4000].decode(errors='ignore')
    if slice_lens:
        mission += '\nActive slice: ' + slice_lens.encode()[:4000].decode(errors='ignore')
    if (any(_message_has_nogit_context(m) for n in prefix for m in n['messages'])
            or any(_message_has_nogit_context(m) for _, m in young)
            or any(NOGIT_NOTE in f['receipt'] for f in folds)):
        mission += '\n' + NOGIT_NOTE
    mission += f'\nverification={verification}; '
    commands = '## Command Receipts'
    if history.operations:
        mission += f'external_effects={len(history.operations)}; '
        if history.pending:
            mission += f'pending={len(history.pending)}; '
        for op in history.pending:
            title = ' '.join((op.get('title') or op.get('tool', '')).split())[:120]
            commands += f"\n[pending] {title} ({op['operation_id']})"
    for r in receipts:
        if r['id'] <= floor or r['tree_id'] != tree_id:
            r['stale'] = True
    sections = [mission + aggregate, '## Cognitive Handoff', commands]
    if include_live_diff:
        sections.append(_LIVE_DIFF_HEADER if diffs else _RECON_INDEX_HEADER)
    skeleton = _serialized_bytes({'role': 'user', 'content': '\n'.join(sections)})
    budget = 56_000
    if available is not None:
        allowance = max(0, available - skeleton)
        if not required_tail and tail_bytes > min(max_tail_bytes, allowance // 3):
            return None
        budget = min(budget, max(0, allowance - tail_bytes))
    return sections, skeleton, budget, tree_id, receipts, diffs, files, folds


def _render_receipt(store, branch_id, young, prepared, handoff='', claim_paths=(), include_live_diff=True):
    sections, _, budget, tree_id, receipts, diffs, files, folds = prepared
    sections = list(sections)

    def append(index, text):
        nonlocal budget
        size = _text_bytes(text)
        if size <= budget:
            sections[index] += text
            budget -= size

    if files:
        append(0, ': ' + files)
    cognitive = handoff or _cognitive_handoff(folds, young)
    if cognitive:
        append(1, '\n' + cognitive)
    for r in receipts[-6:]:
        stale = ' [stale]' if r.get('stale') else ''
        caveat = pipeline_caveat(r['command'], r['exit_code'])
        append(2, f"\n{r['command'][:120]} -> {r['exit_code']}{stale}{caveat}")
    failure = next((r for r in reversed(receipts) if r['exit_code']), None)
    if failure and failure['output']:
        tail = failure['output'].encode()[-3000:].decode(errors='ignore')
        length = bisect_right(range(1, len(tail) + 1), budget, key=lambda n: _text_bytes('\n' + tail[-n:]))
        if length:
            append(2, '\n' + tail[-length:])
    if include_live_diff and budget:
        sections[3] += (_live_diff(diffs, budget) if diffs else
                        _recon_index(store, branch_id, tree_id, young, claim_paths, min(24_000, budget)))
    return '\n'.join(sections)


def fold_receipt(store, branch_id, checkpoint_node_id, young, kept_task, handoff='', *, contract=None,
                 claim_paths=(), include_live_diff=True, available=None, tail_bytes=0, required_tail=False,
                 max_tail_bytes: int = DEFAULT_FOLD_LIMITS.max_tail_bytes):
    prepared = _prepare_receipt(store, branch_id, checkpoint_node_id, young, kept_task, contract=contract,
                                include_live_diff=include_live_diff, available=available, tail_bytes=tail_bytes,
                                required_tail=required_tail, max_tail_bytes=max_tail_bytes)
    return None if prepared is None else _render_receipt(
        store, branch_id, young, prepared, handoff, claim_paths, include_live_diff)


def _iter_fold_cuts(store: Store, branch_id: str, default_system_prompt: str | None,
                    high_water_bytes: int | None, *, min_reclaim: int | None, reasoning_mode: str,
                    keep_tail: bool, preflight: bool, limits: FoldLimits, contract, low_water_bytes,
                    include_live_diff: bool, tools, sent_messages: list[dict] | None = None,
                    no_user_tail: bool = False):
    if high_water_bytes is None:
        high_water_bytes = limits.high_water_bytes
    projection = store.projection(branch_id, default_system_prompt=default_system_prompt)
    total = sum(_serialized_bytes(m, reasoning_mode) for m in projection)
    if min_reclaim is None:  # Legacy byte trigger; token callers have already checked their gauge.
        if total < high_water_bytes:
            return
        # Don't discard a hot node just to reclaim 32 KB if a smaller cut fits.
        min_reclaim = min(limits.min_reclaim_bytes, total - high_water_bytes + 1)
    young = store.young_messages(branch_id)
    folds = store.folds(branch_id)
    if not young and (include_live_diff or not folds):
        return
    prev_fold_bytes = _serialized_bytes({'role': 'user', 'content': folds[-1]['receipt']}) if folds else 0
    prefix = projection[:len(projection) - len(young) - bool(folds)]
    kept_task = None if any(m['role'] == 'user' for m in prefix) else next(
        (m for _, m in young if m['role'] == 'user'), None)
    node_groups = [list(group) for _, group in groupby(young, key=lambda pair: pair[0])]

    max_tail_bytes = min(high_water_bytes, limits.max_tail_bytes)
    min_tail = 0
    if preflight:  # Unanswered directives must reach the model verbatim or not at all.
        for group in reversed(node_groups):
            if group[-1][1]['role'] not in {'user', 'context'}:
                break
            min_tail += 1
            if any(m['role'] == 'assistant' for _, m in group):
                break
    max_tail = min(max(limits.hot_tail_nodes, min_tail), len(node_groups) - 1) if keep_tail else 0
    current_note = pending_context_note(projection, tools, contract) if tools else None
    for tail_count in range(max_tail, min_tail - 1, -1):
        split_at = len(node_groups) - tail_count
        tail = [m for group in node_groups[split_at:] for _, m in group]
        if no_user_tail and tail_count > 0:
            cut_idx = len(projection) - len(tail)
            if (any(m.get('role') in {'user', 'context'} for m in tail)
                    or (sent_messages is not None
                        and any(m.get('role') in {'user', 'context'} for m in sent_messages[cut_idx:]))):
                continue
        tail_bytes = sum(_serialized_bytes(m, reasoning_mode) for m in tail)
        cap = (min(max_tail_bytes, low_water_bytes // 6) if low_water_bytes is not None
               else high_water_bytes if tail_count == 1 else max_tail_bytes)
        if tail_count > min_tail and tail_bytes > cap:
            continue
        fold_slice = [item for group in node_groups[:split_at] for item in group]
        checkpoint_node_id = fold_slice[-1][0] if fold_slice else folds[-1]['checkpoint_node_id']
        needed = min_reclaim
        post_tail = tail
        if (any(_message_has_nogit_context(m) for _, m in fold_slice)
                or any(NOGIT_NOTE in f['receipt'] for f in folds)):
            post_tail = [{'role': 'user', 'content': f'[Earlier work folded:]\n{NOGIT_NOTE}'}, *tail]
        if tools and (note := pending_context_note(post_tail, tools, contract)):
            needed += _serialized_bytes(note) - (_serialized_bytes(current_note) if current_note else 0)
        dropped = prev_fold_bytes + sum(_serialized_bytes(m, reasoning_mode) for _, m in fold_slice if m is not kept_task)
        if dropped <= needed:
            continue
        pinned = total - dropped - tail_bytes
        available = min(low_water_bytes // 2, total - needed) - pinned if low_water_bytes is not None else None
        prepared = _prepare_receipt(store, branch_id, checkpoint_node_id, fold_slice, kept_task,
                                    contract=contract, include_live_diff=include_live_diff,
                                    available=available, tail_bytes=tail_bytes, required_tail=tail_count == min_tail,
                                    max_tail_bytes=max_tail_bytes)
        if prepared is None or dropped - prepared[1] < needed:
            continue
        yield checkpoint_node_id, fold_slice, tail, needed, dropped, prepared


def _next_fold_id(store: Store) -> int:
    highest = 0
    for br in store.branches():
        for fold in store.folds(br.branch_id):
            fid = fold.get("id")
            if isinstance(fid, int) and fid > highest:
                highest = fid
    return highest + 1


def _emit_fold_event(on_event, event: dict) -> None:
    if on_event is None:
        return
    try:
        on_event(event)
    except Exception:
        pass


def maybe_fold(store: Store, branch_id: str, head_id: str, tree_id: str | None,
               default_system_prompt: str | None,
               high_water_bytes: int | None = None, *, min_reclaim: int | None = None,
               reasoning_mode: str = "none", handoff: str = "", keep_tail: bool = True,
               preflight: bool = False, limits: FoldLimits = DEFAULT_FOLD_LIMITS,
               contract=None, low_water_bytes=None, claim_paths=(), include_live_diff=True,
               tools=None, on_event=None) -> bool:
    for checkpoint_node_id, fold_slice, _tail, needed, dropped, prepared in _iter_fold_cuts(
            store, branch_id, default_system_prompt, high_water_bytes, min_reclaim=min_reclaim,
            reasoning_mode=reasoning_mode, keep_tail=keep_tail, preflight=preflight, limits=limits,
            contract=contract, low_water_bytes=low_water_bytes, include_live_diff=include_live_diff, tools=tools):
        receipt = _render_receipt(store, branch_id, fold_slice, prepared, handoff, claim_paths, include_live_diff)
        if dropped - _serialized_bytes({"role": "user", "content": receipt}) >= needed:
            compaction_id = f"cmp-{_next_fold_id(store)}" if on_event is not None else None
            if compaction_id is not None:
                _emit_fold_event(on_event, {"type": "compaction.started", "branch_id": branch_id,
                                            "compaction_id": compaction_id})
            fold_id = store.record_fold(branch_id, checkpoint_node_id, prepared[3], receipt)
            if compaction_id is not None:
                _emit_fold_event(on_event, {"type": "compaction.completed", "branch_id": branch_id,
                                            "compaction_id": compaction_id, "fold_id": fold_id})
            return True
    return False


def preflight_fold(store, branch, model, system_prompt, messages, *, contract, tools, limits=DEFAULT_FOLD_LIMITS,
                   split_headroom=False, on_event=None) -> bool:
    """If the actual request hits the hard guard, fold it and require a rebuild."""
    hard = getattr(model, "hard_context_tokens", None)
    soft = getattr(model, 'soft_fold_tokens', hard or limits.high_water_bytes // 4)
    threshold = min(soft, hard or soft) * 9 // 10 if split_headroom else hard
    if threshold is None or (tokens := estimated_tokens(model, branch.branch_id, messages)) < threshold:
        return False
    if not maybe_fold(store, branch.branch_id, branch.head_id, branch.tree_id, system_prompt,
                      threshold * 4, min_reclaim=max(1, tokens - (hard or tokens) + 1) * 4,
                      low_water_bytes=_soft_low(model, soft) * 4,
                      reasoning_mode=getattr(model, "reasoning_mode", "none"), preflight=True,
                      tools=tools, contract=contract, limits=limits, on_event=on_event):
        if hard is not None and tokens >= hard:
            raise ValueError("Pinned context exceeds the configured hard guard; start a fresh branch.")
        return False
    if getattr(model, "telemetry", None):
        model.telemetry.clear_gauge(branch.branch_id)
    return True


async def _fold_handoff(store, branch_id, tree_id, model, messages, tool_definitions: list[dict] | None = None):
    handoff_id = branch_id + HANDOFF_SUFFIX
    if hasattr(model, "bind_cache_group"):
        model.bind_cache_group(handoff_id, branch_id)
    try:
        if tool_definitions is not None and hasattr(model, "pin_tools"):
            model.pin_tools(handoff_id, tool_definitions)
        reply = await complete_with_recovery(model, messages, tools=None, branch_id=handoff_id)
    except Exception:  # The optional handoff must not prevent the deterministic fold.
        return '', []
    files = set(snapshots.list_files(store.db, tree_id)) if tree_id else set()
    head_tree = store.tree_id(branch_id)
    changed = (set(snapshots.changed_files(store.db, tree_id, head_tree))
               if tree_id and head_tree and head_tree != tree_id else set())
    fields = dict.fromkeys(('SUMMARY', 'RULED_OUT', 'NEXT'), '')
    current = None
    claim_paths = []
    for line in reply.text.splitlines():
        line = line.strip()
        label, colon, value = line.partition(":")
        if colon and label in fields:
            current = label
            fields[label] = value.strip()[:1000]
        elif colon and label == 'CLAIM':
            current = None
            if len(claim_paths) >= 5:
                continue
            path, _, text = value.partition("|")
            path, text = path.strip(), text.strip()
            if path in files and 0 < len(text) <= 1000:
                if head_tree and path not in changed:
                    store.record_claim(branch_id, text, [path])
                claim_paths.append(path)
        elif current and line:
            fields[current] = (fields[current] + '\n' + line).strip()[:1000]
    return '\n'.join(f'{k}: {v}' for k, v in fields.items() if v), claim_paths


def _soft_low(model, high):
    return getattr(model, 'soft_fold_low_tokens', high * 18 // 25)


def _phase_cut(store, branch_id, tree_id, contract):
    if tree_id == contract.baseline and (
            contract.min_receipt_id is None or (not contract.commands and not contract.pending)):
        return True
    receipts = store.receipts(branch_id)
    floor = contract.min_receipt_id or 0
    if check_status(tree_checks(receipts, tree_id, contract.commands, floor, pending=contract.pending))[0] == 'passed':
        return False
    failures = {r['node_id'] for r in receipts if r['tree_id'] == tree_id and r['id'] > floor and r['exit_code']}
    if failures:
        for node in reversed(store.raw_chain(branch_id)):
            if node['tree_id'] != tree_id:
                break
            if node['id'] in failures:
                return True
    return False


async def post_step_fold(store, branch_id, node_id, tree_id, model, system_prompt,
                         *, contract, remaining_steps=None, sent_messages: list[dict], result_count: int,
                         tool_definitions: list[dict] | None = None,
                         keep_tail: bool = True, writable: bool = True, wrap_up_warned: bool = False,
                         limits=DEFAULT_FOLD_LIMITS, on_event=None) -> bool:
    soft = getattr(model, "soft_fold_tokens", None)
    if soft is None:
        return maybe_fold(store, branch_id, node_id, tree_id, system_prompt,
                          getattr(model, "fold_high_water_bytes", None), contract=contract, keep_tail=keep_tail,
                          limits=limits, on_event=on_event)
    messages = store.projection(branch_id, default_system_prompt=system_prompt)
    tokens = estimated_tokens(model, branch_id, messages)
    hard = model.hard_context_tokens
    low = _soft_low(model, soft)
    if tokens < low:
        return False
    if tokens < soft:
        if wrap_up_warned or (remaining_steps is not None and remaining_steps <= FOLD_TAIL_SPRINT_STEPS):
            return False
        # A lease renewal has no tool results and is itself a phase boundary.
        if result_count and (not writable or not _phase_cut(store, branch_id, tree_id, contract)):
            return False

    reasoning_mode = getattr(model, "reasoning_mode", "none")
    min_reclaim = max(1, (tokens - hard + 1) * 4) if hard else 1
    cut = next(_iter_fold_cuts(store, branch_id, system_prompt, (hard or soft) * 4,
                               min_reclaim=min_reclaim, reasoning_mode=reasoning_mode,
                               keep_tail=keep_tail, preflight=False, limits=limits, contract=contract,
                               low_water_bytes=low * 4, include_live_diff=True, tools=None,
                               sent_messages=sent_messages, no_user_tail=True), None)
    if cut is None:
        return False
    checkpoint_node_id, fold_slice, tail, needed, dropped, prepared = cut
    ck_tree = prepared[3]
    compaction_id = f"cmp-{_next_fold_id(store)}" if on_event is not None else None
    if compaction_id is not None:
        _emit_fold_event(on_event, {"type": "compaction.started", "branch_id": branch_id,
                                    "compaction_id": compaction_id})
    # Handoff sees the exact cached prefix up to c_k; when tail is empty, include committed step results.
    prefix = sent_messages[:len(messages) - len(tail)] if tail else sent_messages
    appended = messages[-result_count:] if (not tail and result_count) else ()
    history = _hydrate_handoff_history(store, prefix, appended)
    prompt = {"role": "context", "content": HANDOFF_PROMPT}
    handoff, claim_paths = '', []
    if hard is None or estimated_tokens(model, branch_id, history) + (_serialized_bytes(prompt) + 3) // 4 < hard:
        handoff, claim_paths = await _fold_handoff(store, branch_id, ck_tree, model, [*history, prompt], tool_definitions)
    receipt = _render_receipt(store, branch_id, fold_slice, prepared, handoff, claim_paths, True)
    if dropped - _serialized_bytes({"role": "user", "content": receipt}) < needed:
        if compaction_id is not None:
            _emit_fold_event(on_event, {"type": "compaction.failed", "branch_id": branch_id,
                                        "compaction_id": compaction_id})
        return False
    fold_id = store.record_fold(branch_id, checkpoint_node_id, ck_tree, receipt)
    if getattr(model, "telemetry", None):
        model.telemetry.clear_gauge(branch_id)
    if compaction_id is not None:
        _emit_fold_event(on_event, {"type": "compaction.completed", "branch_id": branch_id,
                                    "compaction_id": compaction_id, "fold_id": fold_id})
    return True


def fold_before_new_turn(store, branch, model, system_prompt, *, limits=DEFAULT_FOLD_LIMITS) -> bool:
    soft = getattr(model, "soft_fold_tokens", limits.high_water_bytes // 4)
    folds = store.folds(branch.branch_id)
    has_working_set = bool(folds) and any(
        f'\n{header}\n' in folds[-1]['receipt'] for header in (_LIVE_DIFF_HEADER, _RECON_INDEX_HEADER))
    if not has_working_set:
        if not store.young_messages(branch.branch_id):
            return False
        messages = store.projection(branch.branch_id, default_system_prompt=system_prompt)
        if estimated_tokens(model, branch.branch_id, messages) <= soft // 2:
            return False
    did_fold = maybe_fold(store, branch.branch_id, branch.head_id, branch.tree_id, system_prompt,
                          soft * 4, min_reclaim=1, reasoning_mode=getattr(model, "reasoning_mode", "none"),
                          low_water_bytes=_soft_low(model, soft) * 4, include_live_diff=False, keep_tail=False, limits=limits)
    if did_fold and getattr(model, "telemetry", None):
        model.telemetry.clear_gauge(branch.branch_id)
    return did_fold
