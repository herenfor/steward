"""Underwater composition primitives built on ``Store.fork``.

``run_probe`` shares the current conversation prefix but has no disk.
``blind_review`` forks the candidate head with ``carry_history=False`` and
``workspace=None``; it only gets ``read``/``glob``/``grep`` over the
candidate snapshot and sees the original task plus a unified diff.
``solve_with_review`` runs the author with the six plain tools, reviews a
non-empty diff, and repairs only on ``NEEDS_FIX``.  ``speculative_race``
runs isolated workspaces concurrently and stops at the first complete
candidate with a non-empty diff.
"""
from __future__ import annotations

import asyncio
import json
import re
import shutil
import tempfile
import time
from collections import Counter
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Callable, Literal

from agent_runtime.batch import BatchRunner

from . import budget, config, context, llm, loop, mcp, reap, snapshots
from .context import RECON_READ_PROMPT
from .dag import Store, effect_history
from .paths import DEFAULT_PERMISSIONS, ExecutionPolicy, is_read_only_permission, normalise_permissions
from .tools import DEFAULT_SYSTEM_PROMPT, Tools, Write

PROBE_SYSTEM_PROMPT = """You are a read-only investigator. Explore the repository snapshot and answer the investigation goal concisely. Do not modify files. Use `read`, `glob`, and `grep` only."""

REVIEW_SYSTEM_PROMPT = """You are an independent code reviewer. Start with the inline evidence against the original task; no tool call is required. If the diff, verification status and symbol delta suffice, give your verdict immediately on Turn 1. Batch read/glob/grep only for concrete questions that could change the verdict. External effects are outside the snapshot diff; use authorized mounts where relevant.
Default to APPROVED. Reserve NEEDS_FIX for confirmed bugs, regressions, broken contracts or missing critical tests. Establish relevance before blocking on an incidental, non-required command failure. Give `VERDICT: APPROVED` or `VERDICT: NEEDS_FIX` on its own line, followed by a short technical reason."""

DEFAULT_REVIEW_MAX_STEPS = 4
MAX_REVIEW_DIFF_BYTES = 120_000
MAX_REVIEW_FILE_DIFF_BYTES = 20_000
MAX_REVIEW_FILE_LIST_BYTES = 16 * 1024
MAX_REVIEW_MOUNT_BYTES = 8 * 1024
MAX_REVIEW_TASK_BYTES = 16 * 1024
MAX_REVIEW_RECEIPTS = 12
MAX_REVIEW_RECEIPT_BYTES = 4 * 1024
MAX_REVIEW_EFFECT_BYTES = 8 * 1024
ReviewVerdict = Literal["APPROVED", "NEEDS_FIX", "NO_DIFF", "INCOMPLETE_COVERAGE", "ERROR"]


@dataclass
class ProbeResult:
    branch_id: str
    state: str
    steps: int
    text: str
    error: str | None
    tool_counts: dict[str, int]


@dataclass
class ReviewResult:
    branch_id: str | None
    verdict: ReviewVerdict
    reason: str
    text: str
    steps: int
    state: str
    error: str | None
    skipped: bool = False
    tool_counts: dict[str, int] = field(default_factory=dict)
    coverage_complete: bool = True
    reviewed_tree_id: str | None = None
    final_tree_id: str | None = None
    repaired: bool = False


@dataclass
class SolveResult:
    base_node: str
    base_tree: str | None
    author_branch: str
    author_head: str
    author_tree: str | None
    author_state: str
    author_steps: int
    author_text: str
    author_error: str | None
    author_tools: dict[str, int]
    review: ReviewResult | None
    repair_branch: str | None
    repair_head: str | None
    repair_tree: str | None
    repair_state: str | None
    repair_steps: int
    repair_text: str
    repair_error: str | None
    repair_tools: dict[str, int]
    final_tree: str | None
    final_diff: str
    files_changed: list[str]
    author_workspace: str | None
    repair_workspace: str | None


@dataclass
class RaceResult:
    winner_branch: str | None
    winner_tree: str | None
    winner_diff: str
    results: dict[str, loop.RunResult]
    cleaned: list[str]
    verification: dict[str, str] = field(default_factory=dict)
    recon_branch: str | None = None
    recon_steps: int = 0


@dataclass
class InplaceResult:
    branch_id: str
    head_id: str
    tree_id: str | None
    state: str
    steps: int
    text: str
    error: str | None
    folded: int
    tool_counts: dict[str, int]
    files_changed: list[str]
    review: ReviewResult | None
    stop_reason: str = ""


def _without_artifact_dir(policy: ExecutionPolicy | None) -> ExecutionPolicy:
    base = policy or ExecutionPolicy()
    return replace(base, artifact_dir=None) if base.artifact_dir is not None else base


def _spill_dir(value: str | Path | None, store: Store) -> Path:
    if value is not None:
        return Path(value)
    if store.session_id:
        return config.session_spill_dir(store.session_id, store.store_root)
    return Path(tempfile.mkdtemp(prefix="steward-spill-"))


def _parse_verdict(text: str) -> tuple[str, str]:
    matches = list(re.finditer(r"^[ \t`*_]*VERDICT[`*_]*:[ \t`*_]*(APPROVED|NEEDS_FIX)[`*_]*(?!\w)", text, re.M))
    if not matches:
        return "NO_VERDICT", text[-2000:]
    match = matches[-1]
    verdict = match.group(1)
    reason = text[match.end():].strip() or text.strip()
    return verdict, reason[-2000:]


def _review_outcome(text, ledger):
    body, _ = loop._split_closing_status(text)
    verdict, _ = _parse_verdict(body)
    return loop.ClosingOutcome(body, "INCOMPLETE" if verdict == "NO_VERDICT" else "COMPLETE", verdict)


REVIEW_CLOSING = loop.ClosingSpec(lambda reason, _: context.review_closing_prompt(reason), _review_outcome, False)
PROBE_CLOSING = loop.ClosingSpec(
    lambda reason, _: context.probe_closing_prompt(reason),
    lambda text, _: loop.ClosingOutcome(text.strip(), "COMPLETE" if text.strip() else "INCOMPLETE"), False)


def _stage_model(model, effort: str | None):
    """Bind a stage-specific effort when the model supports lightweight views."""
    if effort is not None and hasattr(model, "with_effort"):
        return model.with_effort(config.normalise_effort(effort))
    return model


def _bounded_review_text(text: str, limit: int) -> str:
    encoded = text.encode('utf-8')
    marker = b'\n...[truncated]\n'
    if len(encoded) <= limit:
        return text
    return encoded[:max(0, limit - len(marker))].decode('utf-8', errors='ignore') + marker.decode()


def _review_receipt_summary(store, branch_id, chain, tree_id, verification_commands=()) -> str:
    node_ids = {node['id'] for node in chain}
    receipts = sorted((receipt for receipt in store.receipts(branch_id)
                       if receipt['node_id'] in node_ids), key=lambda receipt: receipt['id'])
    contract = store.verification_contract(branch_id)
    locked = bool(contract and contract.commands)
    commands = contract.commands if locked else verification_commands
    if commands:
        checks = context.tree_checks(receipts, tree_id, commands, context.receipt_floor(chain, receipts) or 0,
                                     pending=effect_history(chain).pending)
        status = {cmd: 'MISSING' if rc is None else 'FAILED' if rc else 'PASSED' for cmd, rc in checks.items()}
        overall = 'FAILED' if 'FAILED' in status.values() else 'MISSING' if 'MISSING' in status.values() else 'PASSED'
        baseline = contract.baseline if contract else store.root_tree(branch_id)
        contract_text = (f'Verification contract: locked={str(locked).lower()}; baseline={baseline}\n'
                         f'Required checks on current tree: {overall}\n'
                         + _bounded_review_text(json.dumps(status, ensure_ascii=False), MAX_REVIEW_RECEIPT_BYTES))
    else:
        contract_text = 'Verification contract: not configured'

    recent = receipts[-MAX_REVIEW_RECEIPTS:][::-1]
    lines = [f'Current-tree command receipts (latest {len(recent)} of {len(receipts)}; '
             'command | exit_code | tree_match):']
    if recent:
        lines.extend(
            f"- {' '.join(receipt['command'].split())[:500]} | {receipt['exit_code']} | "
            f"{'yes' if receipt['tree_id'] == tree_id else 'no'}"
            f"{context.pipeline_caveat(receipt['command'], receipt['exit_code'])}"
            for receipt in recent
        )
    else:
        lines.append('- none')
    return contract_text + '\n' + _bounded_review_text('\n'.join(lines), MAX_REVIEW_RECEIPT_BYTES)


def _review_effect_summary(history) -> str:
    operations = history.operations
    pending_ids = {op['operation_id'] for op in history.pending}
    settled = len(operations) - len(history.pending)
    lines = [f'External operations: settled={settled}, pending={len(history.pending)}',
             f'external_files_changed ({len(history.external_files_changed)}):']
    paths = history.external_files_changed
    lines.extend(f'- {path[:500]}' for path in paths[:20])
    if len(paths) > 20:
        lines.append(f'- ... {len(paths) - 20} more paths')
    lines.append('External operation labels:')
    labels = []
    for operation in operations[:12]:
        title = ' '.join((operation.get('title') or operation.get('tool') or 'external operation').split())[:160]
        state = ('pending' if operation['operation_id'] in pending_ids else
                 'failed' if operation.get('failed') else 'settled')
        labels.append(f'- {title} ({state})')
    lines.extend(labels or ['- none'])
    if len(operations) > 12:
        lines.append(f'- ... {len(operations) - 12} more operations')
    return _bounded_review_text('\n'.join(lines), MAX_REVIEW_EFFECT_BYTES)


async def run_probe(store: Store, node_id: str, goal: str, model, runner: BatchRunner, *,
                    policy: ExecutionPolicy | None = None, tools_factory=None,
                    source_branch: str | None = None,
                    max_steps: int = 6, spill_dir: str | Path | None = None,
                    env: dict[str, str] | None = None,
                    reasoning_effort: str | None = None) -> ProbeResult:
    """A shared-prefix, zero-disk read-only investigation subframe."""
    if not isinstance(goal, str) or not goal.strip():
        raise ValueError("probe goal must be non-empty text")
    model = _stage_model(model, reasoning_effort)
    source = store.branch(source_branch) if source_branch else store.branch_at(node_id)
    branch_id = store.fork(node_id, workspace=None, system_prompt=PROBE_SYSTEM_PROMPT,
                           carry_history=True, source_branch=source.branch_id)
    store.append_user(branch_id, f"Investigation goal: {goal.strip()}\n\n"
                                 "Return a concise conclusion, then stop.")
    origin = source.workspace or store.branch_at(node_id).workspace
    tools = (tools_factory or Tools)(db=store.db, tree_id=store.tree_id(branch_id), snapshot_root=origin,
                                     permissions="read-only", read_only_probe=True, spill_dir=_spill_dir(spill_dir, store),
                                     policy=_without_artifact_dir(policy).with_env(env))
    with llm.causal_scope(role="probe", branch=branch_id, parent_branch=source.branch_id):
        result = await loop.run_branch(store, branch_id, model, tools, runner,
                                       max_steps=max_steps, closing_spec=PROBE_CLOSING,
                                       default_system_prompt=PROBE_SYSTEM_PROMPT)
    return ProbeResult(branch_id, result.state, result.steps, result.text,
                       result.error, result.tool_counts)


async def blind_review(store: Store, candidate_head: str, task: str, model,
                       runner: BatchRunner, *, baseline_tree: str | None = None,
                       policy: ExecutionPolicy | None = None, tools_factory=None,
                       snapshot_root: str | Path | None = None,
                       verification_commands: tuple[str, ...] = (),
                       max_steps: int = DEFAULT_REVIEW_MAX_STEPS, spill_dir: str | Path | None = None,
                       env: dict[str, str] | None = None,
                       reasoning_effort: str | None = None,
                       on_event: Callable[[dict], None] | None = None,
                       on_delta: Callable[[str, str], None] | None = None) -> ReviewResult:
    """Review a candidate from a zero-disk, zero-author-history fork."""
    model = _stage_model(model, reasoning_effort)
    candidate = store.node(candidate_head)
    candidate_tree = candidate["tree_id"]
    trees = dict(reviewed_tree_id=candidate_tree, final_tree_id=candidate_tree)
    candidate_branch = store.branch_at(candidate_head)
    if baseline_tree is None:
        baseline_tree = store.root_tree(candidate_branch.branch_id)
    chain = store.raw_chain(candidate_branch.branch_id)
    end = next(i for i, node in enumerate(chain, 1) if node['id'] == candidate_head)
    chain = chain[:end]
    history = effect_history(chain)
    workspace_root = snapshot_root if snapshot_root is not None else candidate_branch.workspace
    workspace_root_text = str(workspace_root) if workspace_root is not None else '(unknown)'
    batch = snapshots.diff_batch(
        store.db, baseline_tree, candidate_tree, max_file_bytes=MAX_REVIEW_FILE_DIFF_BYTES,
        max_bytes=MAX_REVIEW_DIFF_BYTES) if baseline_tree and candidate_tree else None
    if not batch or not batch['changed_files']:
        if history.operations:
            reason = (f'no Bonsai file changes in primary snapshot workspace root {workspace_root_text}, '
                      f'but {len(history.operations)} external effects occurred outside that root '
                      f'(settled={len(history.operations) - len(history.pending)}, pending={len(history.pending)}); '
                      'these off-Bonsai changes are not represented by the snapshot diff and require human/host verification')
            return ReviewResult(None, "INCOMPLETE_COVERAGE", reason, "", 0,
                                "SKIPPED", None, True, coverage_complete=False, **trees)
        reason = 'no file changes' if candidate_tree else 'candidate has no file snapshot'
        return ReviewResult(None, "NO_DIFF", reason, "", 0, "SKIPPED", None, True, **trees)

    changed = batch['changed_files']
    encoded = bytearray()
    complete_ends = {}
    for entry in batch['entries']:
        path, chunk = entry['path'], entry['diff']
        if entry['truncated']:
            chunk = chunk.rstrip() + f"\n... [file diff truncated; use read on {path} if needed]\n"
        encoded.extend(chunk.encode())
        if not entry['truncated']:
            complete_ends[path] = len(encoded)
    # The batch budget covers patches only. Count the review notices too.
    notice = ''
    if batch['truncated'] or len(encoded) > MAX_REVIEW_DIFF_BYTES:
        notice = "\n... [diff truncated at 120 KB]\n"
        del encoded[MAX_REVIEW_DIFF_BYTES - len(notice):]
    diff = encoded.decode('utf-8', errors='ignore') + notice
    truncated = [p for p in changed if p not in complete_ends or complete_ends[p] > len(encoded)]
    completeness = 'yes'
    if truncated:
        completeness = 'no; truncated: ' + ', '.join(truncated[:10])
        if len(truncated) > 10:
            completeness += f', ... {len(truncated) - 10} more'

    shown_files = changed[:200]
    omitted = f', ... {len(changed) - len(shown_files)} more files' if len(changed) > len(shown_files) else ''
    changed_text = (_bounded_review_text(', '.join(shown_files),
                                         MAX_REVIEW_FILE_LIST_BYTES - len(omitted.encode('utf-8')))
                    + omitted)
    policy = policy or ExecutionPolicy()
    mounted_roots = []
    for label, roots in (('read-only', policy.read_roots), ('writable', policy.write_roots)):
        for mount in roots:
            location = str(mount.canon)
            if mount.alias != mount.canon:
                location += f' (alias {mount.alias})'
            mounted_roots.append(f'- {label}: {location}')
    mount_summary = _bounded_review_text('\n'.join(mounted_roots) if mounted_roots else '- none',
                                         MAX_REVIEW_MOUNT_BYTES)
    receipt_summary = _review_receipt_summary(
        store, candidate_branch.branch_id, chain, candidate_tree, verification_commands)
    effect_summary = _review_effect_summary(history)
    coverage_complete = not history.operations

    branch_id = store.fork(candidate_head, workspace=None,
                           system_prompt=REVIEW_SYSTEM_PROMPT, carry_history=False)
    changed_list = f'Changed files ({len(changed)}): {changed_text}'
    store.append_user(branch_id,
                      f"Snapshot workspace root: {workspace_root_text}\n"
                      f"Mounted roots available for read-only review:\n{mount_summary}\n\n"
                      f"{receipt_summary}\n\nExternal effects and off-Bonsai files:\n{effect_summary}\n\n"
                      f"Bonsai changed files for primary snapshot root: {changed_list}\n"
                      f"Diff complete: {completeness}\n\n"
                      f"Original task:\n{_bounded_review_text(task, MAX_REVIEW_TASK_BYTES)}\n\n"
                      f"Bonsai unified diff for primary snapshot root: {workspace_root_text}\n"
                      f"Candidate unified diff:\n{diff}\n\n"
                      "If the inline evidence suffices, return VERDICT: APPROVED or VERDICT: NEEDS_FIX "
                      "with a short reason on Turn 1. No tool call is required. Only batch read/glob/grep "
                      "to resolve a concrete question that could change the verdict.")
    tools = (tools_factory or Tools)(db=store.db, tree_id=candidate_tree,
                                     snapshot_root=workspace_root,
                                     permissions="read-only", read_only_probe=True, spill_dir=_spill_dir(spill_dir, store),
                                     policy=_without_artifact_dir(policy).with_env(env))
    review_on_event = None
    if on_event is not None:
        def _wrap_review_event(event: dict) -> None:
            wrapped = dict(event)
            wrapped["role"] = "review"
            wrapped.setdefault("branch_id", branch_id)
            on_event(wrapped)
        review_on_event = _wrap_review_event
    target_client = getattr(model, "_client", model)
    had_on_delta = hasattr(target_client, "on_delta")
    prev_on_delta = getattr(target_client, "on_delta", None)
    if on_delta is not None:
        target_client.on_delta = on_delta
    try:
        with llm.causal_scope(role="review", branch=branch_id, parent_branch=candidate_branch.branch_id):
            result = await loop.run_branch(store, branch_id, model, tools, runner,
                                           baseline_tree=baseline_tree,
                                           max_steps=max_steps, closing_spec=REVIEW_CLOSING,
                                           default_system_prompt=REVIEW_SYSTEM_PROMPT,
                                           on_event=review_on_event)
    finally:
        if on_delta is not None:
            if had_on_delta:
                target_client.on_delta = prev_on_delta
            else:
                delattr(target_client, "on_delta")
    if result.error is not None or result.state == "FAILED":
        return ReviewResult(branch_id, "ERROR", result.error or "review failed", result.text,
                            result.steps, "FAILED", result.error, False, result.tool_counts,
                            coverage_complete, **trees)
    verdict, reason = _parse_verdict(result.text)
    review_error = result.error
    if verdict not in {"APPROVED", "NEEDS_FIX"}:
        verdict = "ERROR"
        reason = "budget_reached" if result.stop_reason == "budget_reached" else "reviewer did not return a valid verdict"
        review_error = reason
    return ReviewResult(branch_id, verdict, reason, result.text, result.steps, result.state,
                        review_error, False, result.tool_counts, coverage_complete, **trees)


async def _reviewed_turn(store, branch_id, task, model, runner, *, baseline, spill, env,
                         policy: ExecutionPolicy | None = None, tools_factory=None,
                         permissions, verification_commands, default_system_prompt, max_steps, review,
                         review_max_steps, repair_max_steps, review_effort, repair_effort,
                         author_effort=None, repair_workspace=None, destroy_author_workspace=False,
                         on_event=None, mcp_bus=None, run_timeout=None):
    author_tools_factory = mcp.bind_tools(tools_factory, mcp_bus)
    policy = (policy or ExecutionPolicy()).with_env(env)
    turn_started = time.monotonic()

    async def run_stage(branch, effort, steps, stage_policy):
        bound = store.branch(branch)
        tools = (author_tools_factory or Tools)(
            db=store.db, workspace=bound.workspace, tree_id=bound.tree_id, spill_dir=spill, policy=stage_policy,
            permissions=permissions, verification_commands=verification_commands)
        stage_timeout = None if run_timeout is None else max(1.0, run_timeout - (time.monotonic() - turn_started))
        return await loop.run_branch(store, branch, _stage_model(model, effort), tools, runner,
                                     baseline_tree=baseline, max_steps=steps, run_timeout=stage_timeout,
                                     default_system_prompt=default_system_prompt, on_event=on_event)

    author = await run_stage(branch_id, author_effort, max_steps, policy)
    head = store.branch(branch_id)
    if destroy_author_workspace:
        shutil.rmtree(head.workspace, ignore_errors=True)
    if (not review or author.state != "COMPLETE" or author.error is not None
            or author.stop_reason == "budget_reached"
            or ((active_budget := budget.current_budget()) is not None and active_budget.exhausted)):
        return author, None, None
    verdict = await blind_review(store, head.head_id, task, model, runner, baseline_tree=baseline,
                                 max_steps=review_max_steps, spill_dir=spill,
                                 policy=policy, tools_factory=tools_factory,
                                 verification_commands=verification_commands,
                                 reasoning_effort=review_effort)
    if verdict.verdict != "NEEDS_FIX":
        return author, verdict, None
    if repair_workspace is not None:
        branch_id = store.fork(head.head_id, workspace=repair_workspace,
                               system_prompt=default_system_prompt, source_branch=branch_id)
    reason = (verdict.reason or verdict.text)[-4000:]
    repair_note = (f"An independent review found problems with the current candidate:\n{reason}\n"
                   "Fix only these problems, preserve existing behavior, update tests and run relevant checks.")
    store.set_state(branch_id, "READY")
    store.append_node(branch_id, [{"role": "context", "content": repair_note}])
    repair_policy = replace(policy, context_notes=(*policy.context_notes, repair_note))
    repair = await run_stage(branch_id, repair_effort, repair_max_steps, repair_policy)

    # In-place edits are delivered even on failure; an isolated repair must be selected first.
    if repair_workspace is None or (repair.state == "COMPLETE" and repair.tree_id not in (None, baseline)):
        verdict.final_tree_id = repair.tree_id
    if repair.state == "COMPLETE" and verdict.final_tree_id not in (None, verdict.reviewed_tree_id):
        contract = store.verification_contract(branch_id)
        commands = contract.commands if contract and contract.commands else verification_commands
        verdict.repaired = not commands or context.check_status(
            context.branch_checks(store, branch_id, repair.tree_id, commands))[0] == 'passed'
    return author, verdict, repair


async def solve_with_review(store: Store, base_node: str, task: str, model,
                            runner: BatchRunner, *, workspace: str | Path,
                            policy: ExecutionPolicy | None = None, tools_factory=None,
                            author_max_steps: int = 120, review_max_steps: int = DEFAULT_REVIEW_MAX_STEPS,
                            permissions: str = DEFAULT_PERMISSIONS,
                            repair_max_steps: int = 25, probe_goal: str | None = None,
                            author_effort: str | None = None,
                            review_effort: str | None = None,
                            repair_effort: str | None = None,
                            probe_effort: str | None = None,
                            repair_workspace: str | Path | None = None,
                            env: dict[str, str] | None = None,
                            spill_dir: str | Path | None = None,
                            destroy_author_workspace: bool = False,
                            verification_commands: tuple[str, ...] = (),
                            default_system_prompt: str = DEFAULT_SYSTEM_PROMPT) -> SolveResult:
    """Author with the six tools, blind-review a non-empty diff, repair on NEEDS_FIX."""
    if not isinstance(task, str) or not task.strip():
        raise ValueError("task must be non-empty text")
    for name, value in (("author_max_steps", author_max_steps),
                        ("review_max_steps", review_max_steps),
                        ("repair_max_steps", repair_max_steps)):
        if type(value) is not int or value < 1:
            raise ValueError(f"{name} must be a positive integer")
    base_tree = store.node(base_node)["tree_id"]
    spill = _spill_dir(spill_dir, store)
    author_branch = store.fork(base_node, workspace=workspace,
                               system_prompt=default_system_prompt, carry_history=True)
    store.append_user(author_branch, task)
    if probe_goal:
        probe = await run_probe(store, store.branch(author_branch).head_id, probe_goal,
                                model, runner, spill_dir=spill, env=env,
                                policy=policy, tools_factory=tools_factory,
                                reasoning_effort=probe_effort, source_branch=author_branch)
        if probe.state == "COMPLETE" and probe.error is None and probe.text.strip():
            store.append_user(author_branch,
                              "Read-only investigation conclusion:\n" + probe.text.strip())
    author_workspace = store.branch(author_branch).workspace
    repair_path = (Path(repair_workspace) if repair_workspace is not None
                   else author_workspace.with_name(author_workspace.name + "-repair"))
    author, review, repair = await _reviewed_turn(
        store, author_branch, task, model, runner, baseline=base_tree, spill=spill, env=env,
        policy=policy, tools_factory=tools_factory,
        permissions=permissions, verification_commands=verification_commands, default_system_prompt=default_system_prompt,
        max_steps=author_max_steps, review=True, review_max_steps=review_max_steps,
        repair_max_steps=repair_max_steps, author_effort=author_effort, review_effort=review_effort,
        repair_effort=repair_effort, repair_workspace=repair_path,
        destroy_author_workspace=destroy_author_workspace)
    author_head = store.branch(author_branch).head_id
    author_tree = author.tree_id
    final_tree = review.final_tree_id if review else author_tree

    final_diff = (snapshots.tree_diff(store.db, base_tree, final_tree)
                  if base_tree and final_tree else "")
    files_changed = (snapshots.changed_files(store.db, base_tree, final_tree)
                     if base_tree and final_tree else [])
    return SolveResult(
        base_node=base_node,
        base_tree=base_tree,
        author_branch=author_branch,
        author_head=author_head,
        author_tree=author_tree,
        author_state=author.state,
        author_steps=author.steps,
        author_text=author.text,
        author_error=author.error,
        author_tools=author.tool_counts,
        review=review,
        repair_branch=repair.branch_id if repair else None,
        repair_head=store.branch(repair.branch_id).head_id if repair else None,
        repair_tree=repair.tree_id if repair else None,
        repair_state=repair.state if repair else None,
        repair_steps=repair.steps if repair else 0,
        repair_text=repair.text if repair else "",
        repair_error=repair.error if repair else None,
        repair_tools=repair.tool_counts if repair else {},
        final_tree=final_tree,
        final_diff=final_diff,
        files_changed=files_changed,
        author_workspace=(str(author_workspace)
                          if author_workspace is not None and Path(author_workspace).exists()
                          else None),
        repair_workspace=(str(repair_path)
                          if repair_path is not None and Path(repair_path).exists()
                          else None),
    )


async def run_turn_inplace(
    store: Store,
    branch_id: str,
    prompt: str | None,
    model,
    runner: BatchRunner,
    *,
    policy: ExecutionPolicy | None = None,
    tools_factory=None,
    baseline_tree: str | None = None,
    review: bool = False,
    max_steps: int = 120,
    run_timeout: float | None = None,
    review_max_steps: int = DEFAULT_REVIEW_MAX_STEPS,
    permissions: str = DEFAULT_PERMISSIONS,
    repair_max_steps: int = 25,
    env: dict[str, str] | None = None,
    spill_dir: str | Path | None = None,
    review_effort: str | None = None,
    repair_effort: str | None = None,
    default_system_prompt: str = DEFAULT_SYSTEM_PROMPT,
    on_event=None,
    verification_commands: tuple[str, ...] = (),
    new_turn: bool = False,
    prefix_context_notes: tuple[str, ...] = (),
    mcp_bus: mcp.McpBus | None = None,
) -> InplaceResult:
    """Run a turn on an already-bound physical workspace; optionally review/repair."""
    branch = store.branch(branch_id)
    if branch.workspace is None:
        raise ValueError("run_turn_inplace requires a physical workspace branch")
    workspace = branch.workspace
    policy = policy or ExecutionPolicy()
    task = prompt or "Review the current workspace changes."
    spill = _spill_dir(spill_dir, store)
    policy.validate_workspace(workspace, spill_dir=spill, store_root=store.store_root)

    boundary_fold = False
    if prompt is not None:
        if not isinstance(prompt, str) or not prompt.strip():
            raise ValueError("prompt must be non-empty text")
        live_tree = snapshots.capture(
            store.db, workspace, base_tree_id=branch.tree_id,
            protected=policy.protected_for(workspace) | {spill.absolute()},
        )
        if new_turn:
            boundary_fold = loop.fold_before_new_turn(store, branch, model, default_system_prompt)
        notes = mcp.missing_context_notes(store, branch_id, branch.system_prompt or default_system_prompt,
                                          prefix_context_notes)
        if notes:
            store.append_node(branch_id, [*notes, {"role": "user", "content": prompt}], tree_id=live_tree)
            store.set_state(branch_id, "READY")
        else:
            store.append_user(branch_id, prompt, tree_id=live_tree)
        if new_turn:
            store.clear_verification(branch_id)

    locked = store.verification_contract(branch_id)
    baseline = baseline_tree
    if locked:
        baseline = locked.baseline
        verification_commands = locked.commands or verification_commands
    elif new_turn or baseline is None:
        baseline = store.tree_id(branch_id) if prompt is not None else store.root_tree(branch_id)
    author, review_result, repair = await _reviewed_turn(
        store, branch_id, task, model, runner, baseline=baseline, spill=spill, env=env,
        policy=policy, tools_factory=tools_factory,
        permissions=permissions, verification_commands=verification_commands,
        default_system_prompt=default_system_prompt, max_steps=max_steps, review=review, run_timeout=run_timeout,
        review_max_steps=review_max_steps, repair_max_steps=repair_max_steps,
        review_effort=review_effort, repair_effort=repair_effort, on_event=on_event, mcp_bus=mcp_bus)
    final = repair or author
    counts = Counter(author.tool_counts)
    if repair:
        counts.update(repair.tool_counts)
    files_changed = snapshots.changed_files(store.db, baseline, final.tree_id)
    final_branch = store.branch(branch_id)
    stop_reason = final.stop_reason or author.stop_reason or ""
    if not stop_reason and review_result is not None and review_result.reason == "budget_reached":
        stop_reason = "budget_reached"
    return InplaceResult(
        branch_id=branch_id,
        head_id=final_branch.head_id,
        tree_id=final_branch.tree_id,
        state=final_branch.state,
        steps=author.steps + (repair.steps if repair else 0),
        text=final.text or author.text,
        error=final.error or author.error,
        folded=boundary_fold + author.folded + (repair.folded if repair else 0),
        tool_counts=dict(counts),
        files_changed=files_changed,
        review=review_result,
        stop_reason=stop_reason,
    )


async def _run_shared_recon(store: Store, base_node: str, task: str, model,
                            runner: BatchRunner, *, base_tree: str | None,
                            policy: ExecutionPolicy | None = None, tools_factory=None,
                            source_branch: str | None = None,
                            max_steps: int, spill: Path,
                            permissions: str = DEFAULT_PERMISSIONS,
                            env: dict[str, str] | None = None,
                            verification_commands: tuple[str, ...],
                            default_system_prompt: str,
                             on_event: Callable[[dict], None] | None,
                             prefix_context_notes: tuple[str, ...] = ()) -> tuple[str, str, int]:
    recon_branch = store.fork(base_node, workspace=None,
                              system_prompt=default_system_prompt, source_branch=source_branch)
    if hasattr(model, "inherit_rejections"):
        model.inherit_rejections(source_branch, recon_branch)
    notes = mcp.missing_context_notes(store, recon_branch, default_system_prompt, prefix_context_notes)
    if notes:
        store.append_node(recon_branch, [*notes, {"role": "user", "content": task}], tree_id=base_tree)
    else:
        store.append_user(recon_branch, task, tree_id=base_tree)
    origin = (store.branch(source_branch).workspace if source_branch else None) or store.branch_at(base_node).workspace
    tools = (tools_factory or Tools)(
        db=store.db,
        workspace=None,
        tree_id=base_tree,
        snapshot_root=origin,
        spill_dir=spill,
        read_only_probe=True,
        permissions=permissions,
        verification_commands=verification_commands,
        policy=_without_artifact_dir(policy).with_env(env),
    )
    loop._emit(on_event, {"type": "recon.started", "branch_id": recon_branch, "max_steps": max_steps})

    has_read = prompted = False

    def _recon_event(event: dict) -> None:
        nonlocal has_read
        if (event["type"] == "tool.finished" and event["name"] == "read"
                and not event["preview"].startswith("Error:")):
            has_read = True
        if on_event is not None:
            wrapped = dict(event)
            wrapped["stage"] = "recon"
            wrapped.setdefault("branch_id", recon_branch)
            on_event(wrapped)

    steps_used = 0
    fork_node = store.branch(recon_branch).head_id
    progress = loop._ProgressTracker()
    contract = loop._turn_contract(store, recon_branch, tools, base_tree)
    for idx in range(1, max_steps + 1):
        if (active_budget := budget.current_budget()) is not None and active_budget.exhausted:
            break
        prev_head = store.branch(recon_branch).head_id
        hint = (
            f"[steward: shared read-only recon ({idx}/{max_steps}) — batch parallel "
            "`read`/`glob`/`grep` calls (use `read(..., outline=true)` on large files) to load "
            "relevant code and tests into this shared prefix. Do not call `edit`, `write`, or "
            "`bash` yet; once key locations and root causes are clear, reply with a concise "
            "technical map without tool calls so implementation candidates can fork.]"
        )
        try:
            with llm.causal_scope(role="recon", branch=recon_branch, parent_branch=source_branch):
                res = await loop.step(
                    store, recon_branch, model, tools, runner,
                    default_system_prompt=default_system_prompt,
                    step_index=idx, max_steps=max_steps,
                    _progress=progress, _lease_hint=hint,
                    _contract=contract, _wrote_workspace=False,
                    on_event=_recon_event,
                )
        except llm.BudgetExhausted:
            break
        steps_used += 1
        calls = set(res.tool_calls)
        fork_node = prev_head if calls and not calls.intersection(("read", "glob", "grep")) else res.head_id
        if not calls and not has_read and not prompted and idx < max_steps:
            store.set_state(recon_branch, "READY")
            store.append_node(recon_branch, [{"role": "context", "content": RECON_READ_PROMPT}], tree_id=base_tree)
            prompted = True
            continue
        if res.state != "RUNNING" or progress.stop_requested or (has_read and calls & {"edit", "write"}):
            break
    if store.branch(recon_branch).state == "RUNNING":
        store.set_state(recon_branch, "COMPLETE")
    loop._emit(on_event, {
        "type": "recon.completed",
        "branch_id": recon_branch,
        "fork_node": fork_node,
        "steps": steps_used,
    })
    return recon_branch, fork_node, steps_used


async def speculative_race(store: Store, base_node: str, task: str, model,
                           runner: BatchRunner | reap.ScratchRunner, *, workspaces: list[str | Path],
                           logical_workspace: Path | None = None,
                           policy: ExecutionPolicy | None = None, tools_factory=None,
                           source_branch: str | None = None,
                           strategies: list[str] | None = None, max_steps: int = 120,
                           permissions: str = DEFAULT_PERMISSIONS,
                           recon_steps: int = 0,
                           env: dict[str, str] | None = None,
                           spill_dir: str | Path | None = None,
                           cleanup_losers: bool = False,
                           setup_workspace: Callable[[Path], None] | None = None,
                           on_event: Callable[[dict], None] | None = None,
                           base_tree: str | None = None,
                           lower_tree_id: str | None = None,
                           share_deps: bool = True,
                           protected: tuple[Path, ...] | set[Path] = (),
                           verification_commands: tuple[str, ...] = (),
                           default_system_prompt: str = DEFAULT_SYSTEM_PROMPT,
                           prefix_context_notes: tuple[str, ...] = ()) -> RaceResult:
    """Run isolated candidate workspaces concurrently; first verified non-empty diff wins."""
    permissions = normalise_permissions(permissions)
    if permissions == "full-access":
        permissions = "workspace-write"
    read_only = is_read_only_permission(permissions)
    if read_only:
        verification_commands = ()
    paths = [Path(workspace) for workspace in workspaces]
    if len(paths) < 2:
        raise ValueError("speculative_race needs at least two workspaces")
    if len({str(path) for path in paths}) != len(paths):
        raise ValueError("race workspaces must be distinct")
    policy = _without_artifact_dir(policy).with_env(env)
    for path in paths:
        policy.validate_workspace(path, spill_dir=spill_dir, store_root=store.store_root)
    if strategies is not None:
        if len(strategies) != len(paths):
            raise ValueError("strategies must match the workspace count")
        labels = list(strategies)
    else:
        labels = [""] * len(paths)
    if type(max_steps) is not int or max_steps < 1:
        raise ValueError("max_steps must be a positive integer")
    if type(recon_steps) is not int or recon_steps < 0:
        raise ValueError("recon_steps must be a non-negative integer")
    node_tree = store.node(base_node)["tree_id"]
    resolved_base_tree = node_tree if base_tree is None else base_tree
    if resolved_base_tree is not None:
        resolved_base_tree = snapshots.race_base(store.db, resolved_base_tree)
    spill = _spill_dir(spill_dir, store)

    recon_branch: str | None = None
    recon_used = 0
    fork_node = base_node
    source_branch = source_branch or store.branch_at(base_node).branch_id
    if recon_steps > 0 and resolved_base_tree is not None:
        recon_branch, fork_node, recon_used = await _run_shared_recon(
            store, base_node, task, model, runner,
            source_branch=source_branch,
            base_tree=resolved_base_tree, max_steps=recon_steps,
            spill=spill, permissions=permissions, verification_commands=verification_commands,
            policy=policy, tools_factory=tools_factory,
            default_system_prompt=default_system_prompt,
            on_event=on_event,
            prefix_context_notes=prefix_context_notes,
        )
    if logical_workspace is None:
        # Historical nodes can resolve to a retired Split or race workspace.
        origin = store.branch(source_branch).workspace
        if origin is not None and origin.is_dir():
            logical_workspace = origin
    if resolved_base_tree is not None:
        snapshots.materialize_scratch(
            store.db,
            resolved_base_tree,
            paths,
            lower_workspace=logical_workspace,
            lower_tree_id=lower_tree_id,
            share_deps=share_deps,
            protected=protected,
            strict_external=True,
        )
    used_overlay = bool(paths and snapshots.overlay.is_mounted(paths[0]))
    if not isinstance(runner, reap.ScratchRunner):
        runner = reap.ScratchRunner(runner)

    candidates = []
    for index, (path, label) in enumerate(zip(paths, labels)):
        if recon_branch is not None:
            text = (
                f"[Race candidate {index + 1}/{len(paths)}] "
                "Shared read-only recon is already in context above. "
                "Implement and verify the fix in this isolated workspace now."
                + (f"\n\nStrategy: {label}" if label else "")
            )
        else:
            text = task + (f"\n\nStrategy: {label}" if label else "")
        if resolved_base_tree is not None:
            branch = store.fork_in_place(fork_node, path,
                                         tree_id=resolved_base_tree,
                                         system_prompt=default_system_prompt,
                                         source_branch=recon_branch or source_branch)
        else:
            branch = store.fork(fork_node, workspace=path, system_prompt=default_system_prompt,
                                source_branch=recon_branch or source_branch)
        bound_ws = store.branch(branch).workspace or path.resolve()
        if setup_workspace is not None and not used_overlay:
            setup_workspace(bound_ws)
        tools = (tools_factory or Tools)(db=store.db, workspace=bound_ws, tree_id=resolved_base_tree,
                                         logical_workspace=logical_workspace,
                                         spill_dir=spill, policy=policy, permissions=permissions,
                                         verification_commands=verification_commands)
        tools._build_fanout = len(paths)
        tools.writable &= Write.TREE
        candidate_messages = mcp.missing_context_notes(store, branch, default_system_prompt, prefix_context_notes)
        if recon_branch:
            # Recon has no verifier. Introduce candidate-only obligations before its task.
            contract = loop._turn_contract(store, branch, tools, resolved_base_tree)
            note = context.pending_context_note(store.projection(branch), tools, contract)
            if note:
                candidate_messages.append(note)
        candidate_messages.append({"role": "user", "content": text})
        store.append_node(branch, candidate_messages, tree_id=resolved_base_tree)
        if hasattr(model, "inherit_rejections"):
            model.inherit_rejections(recon_branch or source_branch, branch)
        if hasattr(model, "pin_tools"):
            model.pin_tools(branch, tools.definitions())
        candidate_on_event = None
        if on_event is not None:
            def _wrap_event(event: dict, _idx: int = index, _bid: str = branch) -> None:
                wrapped = dict(event)
                wrapped["candidate"] = _idx
                wrapped.setdefault("branch_id", _bid)
                on_event(wrapped)
            candidate_on_event = _wrap_event
        candidates.append((branch, tools, candidate_on_event))

    # No process may start until every workspace and factory has succeeded.
    tasks: dict[asyncio.Task, str] = {}
    results: dict[str, object] = {}
    verification: dict[str, str] = {}
    winner: str | None = None
    try:
        for branch, tools, candidate_on_event in candidates:
            coroutine = loop.run_branch(store, branch, model, tools, runner,
                                        max_steps=max_steps, default_system_prompt=default_system_prompt,
                                        on_event=candidate_on_event)
            with llm.causal_scope(role="slice", branch=branch, parent_branch=recon_branch or source_branch):
                tasks[asyncio.create_task(coroutine)] = branch
        pending = set(tasks)
        while pending and winner is None:
            done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
            for finished in done:
                branch = tasks[finished]
                try:
                    result = finished.result()
                except asyncio.CancelledError:
                    continue
                except Exception as exc:  # noqa: BLE001 - a failed candidate is data
                    result = loop.RunResult(branch, "FAILED", 0, "", store.tree_id(branch),
                                            f"{type(exc).__name__}: {exc}", 0, {})
                    store.set_state(branch, "FAILED")
                results[branch] = result
                ver_status, _ = loop._tree_verification_state(
                    store, branch, result.tree_id, verification_commands, local=True)
                verification[branch] = ver_status
                if not read_only and result.state == "COMPLETE" and result.tree_id:
                    changed = (
                        snapshots.changed_files(store.db, resolved_base_tree, result.tree_id)
                        if resolved_base_tree else []
                    )
                    if changed and ver_status == "passed" and winner is None:
                        winner = branch
    finally:
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        for branch in tasks.values():
            if store.branch(branch).state == 'RUNNING':
                store.set_state(branch, 'INCOMPLETE')
    runner.require_fenced()

    if not read_only and winner is None and not verification_commands:
        ranked: list[tuple[int, str]] = []
        for branch, result in results.items():
            if result.state != "COMPLETE" or not result.tree_id or not resolved_base_tree:
                continue
            changed = snapshots.changed_files(store.db, resolved_base_tree, result.tree_id)
            if changed:
                ranked.append((len(changed), branch))
        if ranked:
            winner = max(ranked, key=lambda item: item[0])[1]

    cleaned: list[str] = []
    for branch in tasks.values():
        if branch == winner:
            continue
        if branch not in results:
            steps = 0
            counts = Counter()
            for node in reversed(store.raw_chain(branch)):
                if node["id"] == fork_node:
                    break
                for msg in node["messages"]:
                    if msg["role"] == "assistant":
                        steps += 1
                        counts.update(call["function"]["name"] for call in msg.get("tool_calls", ()))
            results[branch] = loop.RunResult(branch, store.branch(branch).state, steps, "",
                                             store.tree_id(branch), "cancelled", 0, dict(counts))
        if cleanup_losers:
            workspace = store.branch(branch).workspace
            if workspace is not None:
                snapshots.cleanup_scratch_workspace(workspace, db=store.db if store.is_alive() else None)
                cleaned.append(str(workspace))
    winner_tree = store.tree_id(winner) if winner else None
    winner_diff = (snapshots.tree_diff(store.db, resolved_base_tree, winner_tree)
                   if winner and resolved_base_tree and winner_tree else "")
    return RaceResult(winner, winner_tree, winner_diff, results, cleaned, verification,
                      recon_branch=recon_branch, recon_steps=recon_used)
