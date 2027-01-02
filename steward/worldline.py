"""One trunk turn, isolated slices, one optimistic publication."""
from __future__ import annotations

import asyncio
import json
import re
import shutil
import time
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field, replace
from pathlib import Path, PureWindowsPath
from typing import Callable

from . import context, race_apply, snapshots
from .tools import Tools, Write

SPLIT_CONTEXT_NOTE = (
    "Do not split small localized fixes; batch them in one `edit` patch on trunk. "
    "Establish shared interfaces and types on trunk first. Split only with disjoint file ownership "
    "(+ for new files) and local checks. To stay serial on trunk, call tools normally; only if splitting into >=2 slices, reply solely with:\n"
    'STEWARD_SPLIT: ["scope A; own=a.py,tests/test_a.py; check=pytest -q tests/test_a.py", '
    '"scope B; own=+pkg/b.py; check=pytest -q tests/test_b.py"]')
COLLAPSE_NOTE = 'Worldline collapse. Evidence is slice-local; verify the published workspace.'
PROBE_CONTEXT_NOTE = ('For deep read-only research across multiple reference docs (use direct read for 1-2 known files), '
                      'reply with STEWARD_PROBE: ["focused research topic"].')
PROBE_COLLAPSE_NOTE = 'Worldline probe collapse. Distilled read-only findings (not verification evidence):'
_MARKER = "STEWARD_SPLIT:"
_STATUS = "STEWARD_STATUS: SPLIT"
_PROBE_MARKER = "STEWARD_PROBE:"
_PROBE_STATUS = "STEWARD_STATUS: PROBE"
_MAX_PROBE_STEPS = 10
_MAX_PROBE_SLICE_BYTES = 3000
_MAX_PROBE_CARD_BYTES = 12000
MAX_SPLIT_TRUNK_STEPS = 50
_TRUNK_RESERVE = 6
_MIN_SLICE_BUDGET = 6
_MAX_SLICE_CHARS = 2400


class Declined(ValueError):
    pass


class PolicyDeclined(Declined):
    """A replayable proposal that should stay on trunk."""


def parse_split(text, maximum, *, lease=False):
    return _parse_directive(text, _MARKER, _STATUS, 2, maximum, lease=lease)


def parse_probe(text, maximum, *, lease=False):
    return _parse_directive(text, _PROBE_MARKER, _PROBE_STATUS, 1, maximum, lease=lease)


def _parse_directive(text, marker, status, min_items, max_items, *, lease=False):
    """None means ordinary reply; an invalid *request* needs serial continuation."""
    trimmed = text.strip()
    checkpoint_error = f'expected two {status.split()[-1].lower()} checkpoint lines' if lease else None
    pos = text.rfind('\n' + marker)
    if pos >= 0:
        if text[:pos].count('```') % 2 == 1 or (not lease and trimmed.endswith('```')):
            return None
        tail = text[pos + 1:]
    elif (text if lease else trimmed).startswith(marker):
        tail = text if lease else trimmed
    elif lease and (trimmed.endswith(status) or trimmed.startswith(marker)):
        raise Declined(checkpoint_error)
    else:
        return None
    if lease:
        if not tail.endswith('\n' + status):
            raise Declined(checkpoint_error)
        body = tail.removesuffix('\n' + status)
    else:
        body = tail.strip()
    try:
        tasks = json.loads(body.removeprefix(marker))
    except (ValueError, RecursionError):
        raise Declined('expected a JSON array') from None
    if not isinstance(tasks, list) or not min_items <= len(tasks) <= max_items:
        raise Declined(f'expected {min_items}–{max_items} slices')
    if not all(isinstance(t, str) and 0 < len(t.strip()) <= _MAX_SLICE_CHARS for t in tasks):
        raise Declined('invalid slice description')
    tasks = [t.strip() for t in tasks]
    if len(set(tasks)) != len(tasks):
        raise Declined('duplicate slices')
    return tasks


def _owned_path(raw):
    name = raw.strip().removeprefix('+').strip()
    if not name:
        raise PolicyDeclined('empty slice file ownership')
    try:
        path = Path(snapshots.normalise_path(name))
    except ValueError:
        raise PolicyDeclined('expected workspace-relative slice files') from None
    if '\0' in name or PureWindowsPath(path).drive or path.parts[0].startswith('~'):
        raise PolicyDeclined('expected workspace-relative slice files')
    if (path.parts[0].startswith('.steward-race-apply-') or
            any(p in ('.git', '.venv') or p.startswith('.steward-tmp') for p in path.parts)):
        raise PolicyDeclined('protected slice file ownership')
    return path


def split_budget_note(remaining: int | None, max_worldlines: int = 4) -> str:
    if remaining is None or max_worldlines < 2:
        return ''
    options = []
    for k in range(2, max_worldlines + 1):
        per_slice = (remaining - _TRUNK_RESERVE) // k
        if per_slice >= _MIN_SLICE_BUDGET:
            options.append(f'K={k} -> {per_slice} steps/slice' if not options else f'K={k} -> {per_slice}')
    if not options:
        return ''
    return (
        f'Split step budget: {remaining} steps left ({_TRUNK_RESERVE} reserved for post-collapse trunk verification; '
        f'{", ".join(options)}). Child steps count against the shared run budget and unverified INCOMPLETE slices '
        'are WITHHELD (discarded) at collapse — pick K (or stay serial on trunk) so each slice fits within its step budget.'
    )


def parse_slice_checks(tasks) -> list[str | None]:
    """Return raw `check=<cmd>` strings per slice, or None when absent/empty."""
    checks: list[str | None] = []
    for task in tasks:
        fields = [s.strip() for s in task.split(';')]
        found = [s.partition('=')[2].strip() for s in fields if re.match(r'check\s*=', s, re.I)]
        checks.append(next((c for c in reversed(found) if c), None))
    return checks


def _within_owned(changes, owned) -> bool:
    if not owned:
        return True
    return all((p := Path(c)) in owned or not owned.isdisjoint(p.parents) for c in changes)


def parse_slice_plans(tasks, known_files=()):
    """Return normalized write sets; leave legacy free-form tasks and check text opaque."""
    plans, files, directories = [], set(), set()
    for task in tasks:
        fields = [s.strip() for s in task.split(';')]
        claims = [s.partition('=')[2] for s in fields if re.match(r'own\s*=', s, re.I)]
        if not claims and len(fields) >= 3 and '=' not in fields[1]:
            # Legacy "scope; files; acceptance". Don't infer ownership from prose.
            names = [s.strip() for s in fields[1].split(',')]
            if all(name in known_files or not re.search(r'\s', name) for name in names):
                claims = [fields[1]]
        owned = {_owned_path(name) for claim in claims for name in claim.split(',')}
        parents = {parent for path in owned for parent in path.parents}
        if owned & files or owned & directories or parents & files:
            raise PolicyDeclined('overlapping slice file ownership; batch coupled edits on trunk')
        files.update(owned)
        directories.update(parents)
        plans.append(owned)
    if files and not all(plans):
        raise PolicyDeclined('declare nonempty file ownership for every slice')
    return plans


def read_paths(calls, tools):
    if tools.workspace is None:
        return
    for call in calls:
        if call.name != 'read' or not isinstance(call.arguments, dict):
            continue
        raw = call.arguments.get('file_path')
        if not isinstance(raw, str) or not raw.strip():
            continue
        try:
            path = tools.read_cache_key(raw)
        except (ValueError, OSError, RuntimeError):
            continue
        if path and not Path(path).is_absolute():
            yield path


def _clip(text, size):
    return text.encode()[:size].decode(errors='ignore')


def _entries(db, tree):
    return {e['path']: (e['sha256'], e['mode']) for e in snapshots.entries(db, tree)}


class _WorldlineBus:
    """Level-triggered slots. None is an absent file; a missing slot is silence."""

    def __init__(self, db, base):
        self.db, self.base = db, base
        self.origin = _entries(db, base)
        self.views = {}
        self.delivered = {}

    def _notice(self, writer, path, tree, value):
        origin = self.origin.get(path)
        kind = ('deleted' if value is None else 'added' if origin is None else
                'mode changed' if origin[0] == value[0] else 'modified')
        note = f'[W{writer}] {path}: {kind}'
        if value:
            note += f' ({value[0][:12]}, mode {value[1]:04o})'
        diff = snapshots.file_diff(self.db, self.base, tree, path)
        # Unified hunk coordinates include context. Label them as such.
        side = '-' if value is None else r'\+'
        ranges = [(int(n), int(n) + max(1, int(count)) - 1) for n, count in
                  re.findall(r'^@@ [^@]*?' + side + r'(\d+),(\d+)', diff, re.M)[:8]]
        if ranges:
            note += '; changed hunks: ' + ', '.join(f'{a}–{b}' for a, b in ranges)
            try:
                text = snapshots.read_text(self.db, self.base if value is None else tree, path)
            except ValueError:  # Non-UTF8 blob.
                return note.split(';')[0]
            symbols = context._nearby_symbols(text, path, ranges)
            if symbols:
                note += '; nearby symbols: ' + ', '.join(symbols)
        return note

    def prepare(self, reader, tree, reads):
        """Return hints and a synchronous commit callback. No uncommitted write is visible."""
        previous, values, interest = self.views.get(reader, (self.base, self.origin, set()))
        interest = interest.union(reads)
        if previous != tree:
            interest.update(snapshots.changed_files(self.db, previous, tree))
            values = _entries(self.db, tree)
        notices, updates = [], {}
        budget = 4000
        for writer, (other, entries, _) in sorted(self.views.items()):
            if reader == writer:
                continue
            for path in sorted(interest):
                key = reader, writer, path
                value = entries.get(path)
                active = value != self.origin.get(path) and value != values.get(path)
                if active and self.delivered.get(key, ()) != value:
                    notice = self._notice(writer, path, other, value)
                elif not active and key in self.delivered:
                    reason = 'reverted to base' if value == self.origin.get(path) else 'matches your version'
                    notice = f'[W{writer}] {path}: {reason}'
                else:
                    continue
                notice = _clip(notice, 1500)
                cost = len(notice.encode()) + 1
                if cost > budget:
                    continue
                notices.append(notice)
                updates[key] = (active, value)
                budget -= cost

        def commit():
            self.views[reader] = tree, values, interest
            for key, (active, value) in updates.items():
                if active:
                    self.delivered[key] = value
                else:
                    self.delivered.pop(key)

        return '\n'.join(notices), commit


def default_worldline_timeout(effort: str | None) -> float:
    from .llm import default_timeouts_for_effort

    return default_timeouts_for_effort(effort)[0]


@dataclass
class SplitTurn:
    trunk: str
    explicit_split: bool = False
    max_worldlines: int = 4
    max_splits: int = 1
    timeout: float | None = None
    child_tools: Callable | None = None
    splits_used: int = 0
    offered: bool = False
    declined: bool = False
    discovered: set[str] = field(default_factory=set)
    inspected: set[str] = field(default_factory=set)
    touched: set[str] = field(default_factory=set)
    allow_split: bool = True
    allow_probe: bool = False
    max_probes: int = 2
    probes_used: int = 0
    probe_declined: bool = False
    probe_offered: bool = False
    mutation_checkpoint_scheduled: bool = False

    @property
    def observed(self):
        return self.discovered | self.inspected | self.touched

    def _can_split(self):
        return (self.allow_split and not self.declined and self.splits_used < self.max_splits
                and self.max_worldlines >= 2)

    def eligible(self, remaining):
        return self._can_split() and (remaining - _TRUNK_RESERVE) // 2 >= _MIN_SLICE_BUDGET

    def probe_eligible(self, remaining):
        return (self.allow_probe and not self.probe_declined and self.probes_used < self.max_probes
                and self.max_worldlines >= 1 and remaining >= 1 + _TRUNK_RESERVE)

    def offer_ready(self, trunk_steps, remaining):
        return trunk_steps <= MAX_SPLIT_TRUNK_STEPS and self.eligible(remaining) and (
            self.offered or self.explicit_split or len(self.inspected | self.touched) >= (2 if trunk_steps >= 8 else 3))

    def split_headroom(self, model, messages):
        # A fresh child can phase-cut at the low watermark on its first step.
        soft = getattr(model, 'soft_fold_tokens', None) or getattr(model, 'hard_context_tokens', None)
        return soft is None or context.estimated_tokens(model, self.trunk, messages) < context._soft_low(model, soft) * 9 // 10

    def confirm_split_offer(self, model, messages):
        if not self.split_headroom(model, messages):
            return False
        self.offered = True
        return True

    def context_notes(self, split_eligible, remaining: int | None = None):
        self.probe_offered |= self.allow_probe
        split_note = None
        if split_eligible:
            budget = split_budget_note(remaining, self.max_worldlines)
            split_note = f'{SPLIT_CONTEXT_NOTE}\n{budget}' if budget else SPLIT_CONTEXT_NOTE
        return (split_note, PROBE_CONTEXT_NOTE if self.allow_probe else None)

    def observe(self, db, before, batch, calls, tools):
        if not self.allow_split:
            return
        inspected, discovered = set(), set()
        for call, message in zip(calls, batch.tool_results):
            if call.name == 'read' and not context.tool_result_failed(message['content']):
                inspected.update(read_paths([call], tools))
            elif call.name == 'glob':
                discovered.update(message['content'].splitlines())
            elif call.name == 'grep':
                discovered.update(re.findall(r'^(.+?):\d+: ', message['content'], re.M))
            elif call.name == 'bash':
                discovered.update(line.strip().removeprefix('./') for line in message['content'].splitlines())
        if inspected or discovered:
            files = set(snapshots.list_files(db, batch.tree_id))
            self.inspected.update(inspected & files)
            self.discovered.update(discovered & files)
        self.touched.update(batch_changes(db, before, batch))

    async def respond(self, store, model, tools, runner, reply, prefix, remaining, prompt, on_event,
                      *, lease, sent, trunk_steps=0):
        """A directive is a continuation, including when its prefix cannot be replayed."""
        from .loop import StepResult, _assistant_message

        probe = self.allow_probe or self.probe_offered
        try:
            tasks = parse_probe(reply.text, self.max_worldlines, lease=lease) if probe else None
            if tasks is None and (self.allow_split or self.offered or self.declined or self.splits_used):
                probe = False
                tasks = parse_split(reply.text, self.max_worldlines, lease=lease)
            if tasks is None:
                return None
            if remaining is None or not (self.probe_eligible(remaining) if probe else self._can_split()):
                raise Declined('offer expired')
            projection = store.projection(self.trunk, default_system_prompt=prompt)
            if not reply.prefix_reproducible or sent != [*context.hydrate_images(store, projection), *prefix]:
                raise Declined('transient request prefix')
            messages = [*prefix, _assistant_message(reply)]
            if not probe:
                if trunk_steps > MAX_SPLIT_TRUNK_STEPS:
                    raise PolicyDeclined('too late in the trunk turn')
                if not self.split_headroom(model, [*sent, messages[-1]]):
                    raise PolicyDeclined('insufficient context headroom')
                if not (self.offered or self.explicit_split):
                    raise PolicyDeclined('insufficient workset evidence')
            coordinate = self.coordinate_probe if probe else self.coordinate
            spent = await coordinate(store, model, tools, runner, messages, tasks, remaining, prompt, on_event)
        except PolicyDeclined as exc:
            # Keep the assistant boundary: otherwise a user-like note can coalesce
            # into the previous wire turn, including the lease question.
            note = f'STEWARD_SPLIT declined ({exc}). Continue serially on trunk.'
            store.append_node(self.trunk, [*messages, {'role': 'context', 'content': note}])
            self.declined = True
            spent = 0
        except Declined as exc:
            repeated = self.probe_declined if probe else self.declined
            if repeated:
                store.set_state(self.trunk, 'INCOMPLETE')
            else:
                if probe:
                    self.probe_declined = True
                else:
                    self.declined = True
                directive = "STEWARD_PROBE" if probe else "STEWARD_SPLIT"
                note = (f'{"Probe" if probe else "Split"} declined ({exc}); '
                        f'continue serially on this workspace by calling tools directly (do not emit {directive} again).')
                # Neither a transient lease question nor a malformed proposal is committed.
                notes = prefix[:-1] if lease else prefix
                store.append_node(self.trunk, [*notes, {'role': 'context', 'content': note}])
            spent = 0
        branch = store.branch(self.trunk)
        return StepResult(self.trunk, branch.head_id, branch.tree_id, branch.state, '', resume=True, child_steps=spent)

    async def _run_children(self, store, model, tools, runner, node, tree, tasks, budget, prompt, on_event,
                            *, paths=None, bus=None):
        from . import llm, loop, workflows

        system = store.branch(self.trunk).system_prompt
        probe = paths is None
        hard_timeout = (float(self.timeout) if self.timeout is not None
                        else default_worldline_timeout(getattr(model, 'reasoning_effort', None)))
        soft_margin = min(180.0, hard_timeout * 0.2)
        children, jobs = [], []

        async def run(i, bid, path):
            reason = ''
            step = 0

            def emit(event):
                nonlocal reason, step
                reason = event.get('stop_reason', reason)
                step = event.get('step', step)
                if on_event:
                    on_event({**event, ('probe' if probe else 'slice'): i, 'step': step})

            try:
                frozen = tools.definitions() if (probe or self.child_tools is None) else tools._wire_definitions
                child_policy = (replace(tools.policy, artifact_dir=None)
                                if tools.policy.artifact_dir is not None else tools.policy)
                local = (self.child_tools or Tools)(
                    db=store.db, workspace=path, tree_id=tree, permissions=tools.permissions if probe else 'workspace-write',
                    allowed=tools.allowed, spill_dir=tools.spill_dir, policy=child_policy, verification_commands=(),
                    **({'logical_workspace': tools.workspace} if not probe and tools.workspace is not None else {}),
                    **({'wire_definitions': frozen} if frozen is not None else {}),
                    **({'read_only_probe': True, 'snapshot_root': tools.workspace or tools.snapshot_root} if probe else {}))
                if not probe:
                    local._build_fanout = len(tasks)
                local.writable &= Write.TREE
                soft_deadline = time.monotonic() + max(0.0, hard_timeout - soft_margin)
                async with asyncio.timeout(hard_timeout):
                    result = await loop.run_branch(store, bid, model, local, runner, max_steps=budget,
                                                   baseline_tree=tree, default_system_prompt=prompt,
                                                   closing_spec=workflows.PROBE_CLOSING if probe else loop.AUTHOR_CLOSING,
                                                   soft_deadline=soft_deadline,
                                                   on_event=emit, channel=None if probe else (bus, i))
                summary = result.text if probe else reason or result.stop_reason or result.text
                return result.steps, result.error or summary
            except TimeoutError:
                store.set_state(bid, 'INCOMPLETE')
                return budget, 'timeout'
            except Exception as exc:
                store.set_state(bid, 'FAILED')
                return budget, str(exc)

        try:
            for i, focus in enumerate(tasks, 1):
                await asyncio.sleep(0)
                if probe:
                    path = None
                    bid = store.fork(node, workspace=None, source_branch=self.trunk, system_prompt=system, carry_history=True)
                    lens = (f'[P{i}/{len(tasks)}] Read-only diskless probe: only read, glob, and grep can execute. '
                            'Return a concise distilled contract card with exact <canon_path>#L<start>-L<end> '
                            f'citations, parameter rules, and constraints: {focus}')
                else:
                    path = paths[i - 1]
                    bid = store.fork_in_place(node, path, source_branch=self.trunk, system_prompt=system, tree_id=tree)
                    lens = (f'[W{i}/{len(tasks)}] Isolated snapshot workspace '
                            f'(no .git; budget={budget} tool steps; unverified INCOMPLETE slices are WITHHELD at collapse): '
                            'sibling [W*] notices report separate sibling disks that auto-merge at collapse '
                            '(not visible on your disk). Modify only files for this slice and run slice-local checks '
                            f'before step {budget} (leave full-suite checks to trunk): {focus}')
                children.append(bid)
                store.append_node(bid, [{'role': 'context', 'content': lens}], tree_id=tree)
                if hasattr(model, 'inherit_rejections'):
                    model.inherit_rejections(self.trunk, bid)
                if hasattr(model, 'pin_tools'):
                    model.pin_tools(bid, tools.definitions())
                with llm.causal_scope(role='probe' if probe else 'slice', branch=bid, parent_branch=self.trunk):
                    jobs.append(asyncio.create_task(run(i, bid, path)))
            await asyncio.wait(jobs)
            return children, [job.result() for job in jobs]
        finally:
            for job in jobs:
                if not job.done():
                    job.cancel()
            await asyncio.gather(*jobs, return_exceptions=True)
            for bid in children:
                if store.branch(bid).state in ('READY', 'RUNNING'):
                    store.set_state(bid, 'INCOMPLETE')

    async def coordinate_probe(self, store, model, tools, runner, messages, tasks, remaining, prompt, on_event):
        from . import loop

        if remaining < len(tasks) + _TRUNK_RESERVE:
            raise Declined('insufficient verification headroom')
        budget = min(_MAX_PROBE_STEPS, (remaining - _TRUNK_RESERVE) // len(tasks))
        tree = store.branch(self.trunk).tree_id
        node = store.append_node(self.trunk, messages, tree_id=tree)
        self.probes_used += 1
        probe_plan = [{'index': i, 'role': 'probe', 'task': t, 'budget': budget}
                      for i, t in enumerate(tasks, 1)]
        loop._emit(on_event, {'type': 'worldline.probe_split', 'branch_id': self.trunk, 'node_id': node,
                              'count': len(tasks), 'slices': probe_plan})
        try:
            children, results = await self._run_children(store, model, tools, runner, node, tree, tasks, budget,
                                                         prompt, on_event)
            lines = [PROBE_COLLAPSE_NOTE]
            probe_verdicts = []
            for i, (focus, bid, (slice_steps, summary)) in enumerate(zip(tasks, children, results), 1):
                st = store.branch(bid).state
                lines.append(f'[P{i}] {st}: {focus}; '
                             f'{_clip(summary, _MAX_PROBE_SLICE_BYTES)}')
                probe_verdicts.append({
                    'index': i, 'branchId': bid, 'role': 'probe', 'task': focus,
                    'state': st, 'steps': slice_steps, 'admitted': st == 'COMPLETE',
                    'verdict': 'admitted' if st == 'COMPLETE' else 'incomplete',
                })
            card = _clip('\n'.join(lines), _MAX_PROBE_CARD_BYTES)
            await asyncio.sleep(0)
            node = store.append_node(self.trunk, [{'role': 'context', 'content': card}], tree_id=tree)
            loop._emit(on_event, {'type': 'worldline.probe_collapse', 'branch_id': self.trunk, 'node_id': node,
                                  'tree_id': tree, 'children': children, 'steps': sum(r[0] for r in results),
                                  'slices': probe_verdicts})
            await asyncio.sleep(0)
            return sum(steps for steps, _ in results)
        except asyncio.CancelledError:
            store.set_state(self.trunk, 'INCOMPLETE')
            raise

    async def coordinate(self, store, model, tools, runner, messages, tasks, remaining, prompt, on_event):
        from . import loop, overlay, session

        budget = (remaining - _TRUNK_RESERVE) // len(tasks)
        if budget < _MIN_SLICE_BUDGET:
            raise PolicyDeclined('insufficient verification headroom')
        cwd = tools.workspace
        base = await loop._capture_workspace(store, tools, store.branch(self.trunk).tree_id)
        child_base = snapshots.race_base(store.db, base)
        files = set(snapshots.list_files(store.db, child_base))
        parsed_plans = parse_slice_plans(tasks, known_files=files)
        parsed_checks = parse_slice_checks(tasks)
        for owned in parsed_plans:
            for path in owned:
                try:
                    target = tools.write_cache_key(path.as_posix())
                except (ValueError, OSError, RuntimeError):
                    raise PolicyDeclined('protected slice file ownership') from None
                if target != path.as_posix():
                    raise PolicyDeclined('expected workspace-relative slice files')
        root = session.create_race_root(cwd, prefix='steward-split-', store_root=store.store_root)
        try:
            if root.is_relative_to(cwd):
                raise Declined('no staging directory outside the workspace')
            bus = _WorldlineBus(store.db, child_base)
            paths = [root / f'w{i}' for i in range(1, len(tasks) + 1)]
            written = snapshots.materialize_scratch(
                store.db, child_base, paths,
                lower_workspace=cwd, lower_tree_id=base,
                share_deps=True, protected=tools.protected,
            )
            if set(written) != files:
                raise Declined('incomplete external file materialization')
            if not (paths and overlay.is_mounted(paths[0])):
                for path in paths:
                    session.clone_heavy_deps(cwd, path)
            split = store.append_node(self.trunk, [*messages[:-1], {**messages[-1], 'worldline_split': True}],
                                      tree_id=base)
            self.splits_used += 1
            split_plan = [
                {
                    'index': i, 'role': 'slice', 'task': t,
                    'ownedFiles': sorted(p.as_posix() for p in owned),
                    'check': chk, 'budget': budget,
                }
                for i, (t, owned, chk) in enumerate(zip(tasks, parsed_plans, parsed_checks), 1)
            ]
            loop._emit(on_event, {'type': 'worldline.split', 'branch_id': self.trunk, 'node_id': split,
                                  'count': len(tasks), 'slices': split_plan})
            children, results = await self._run_children(store, model, tools, runner, split, child_base, tasks, budget,
                                                         prompt, on_event, paths=paths, bus=bus)
            merged, ledger, slice_verdicts, conflicts = _merge_details(
                store, child_base, tasks, children, results)

            def publish(live):
                delta = {'collapse_base': child_base, 'collapse_merged': merged}
                node = store.append_node(self.trunk, [{'role': 'context', 'content': ledger, **delta}], tree_id=live)
                loop._emit(on_event, {'type': 'worldline.collapse', 'branch_id': self.trunk, 'node_id': node,
                                      'tree_id': live, 'children': children, 'steps': sum(r[0] for r in results),
                                      'slices': slice_verdicts, 'conflicts': conflicts, **delta})

            await asyncio.sleep(0)  # Last cancellable boundary before atomic publication.
            if merged != child_base:
                race_apply.apply_tree_delta(store.db, cwd, child_base, merged, publish, protected=tools.protected)
            else:
                publish(await loop._capture_workspace(store, tools, base))
            await asyncio.sleep(0)
            return sum(steps for steps, _ in results)
        except asyncio.CancelledError:
            store.set_state(self.trunk, 'INCOMPLETE')
            raise
        finally:
            snapshots.cleanup_scratch_root(root, db=store.db if store.is_alive() else None)


def _merge_details(store, base, tasks, children, results):
    admitted, lines = [], [COLLAPSE_NOTE]
    slice_verdicts = []
    slice_checks = parse_slice_checks(tasks)
    try:
        slice_plans = parse_slice_plans(tasks, known_files=set(snapshots.list_files(store.db, base)))
    except PolicyDeclined:
        slice_plans = [set() for _ in tasks]
    for i, (focus, bid, (slice_steps, reason), parsed_check, owned) in enumerate(
            zip(tasks, children, results, slice_checks, slice_plans), 1):
        child = store.branch(bid)
        tree = child.tree_id
        changes = snapshots.changed_files(store.db, base, tree)
        local_receipts = [r for r in store.receipts(bid) if r['execution_branch_id'] == bid]
        receipt = local_receipts[-1] if local_receipts else None
        verified_incomplete = False
        if child.state == 'INCOMPLETE' and reason in ('timeout', 'step_limit_reached') and tree != base:
            contract = store.verification_contract(bid)
            cmds = contract.commands if contract and contract.commands else ((parsed_check,) if parsed_check else ())
            if cmds and _within_owned(changes, owned):
                checks = context.branch_checks(store, bid, tree, cmds, local=True)
                verified_incomplete = context.check_status(checks)[0] == 'passed'
        is_admitted = False
        withheld_reason = None
        if child.state != 'COMPLETE' and not verified_incomplete:
            label = f'WITHHELD ({child.state} — slice changes were NOT applied to workspace)'
            verdict = 'withheld'
            withheld_reason = reason if reason in ('timeout', 'step_limit_reached') else child.state.lower()
        elif tree == base:
            label = 'COMPLETE (no changes)'
            verdict = 'no_changes'
        else:
            admitted.append((i, tree))
            is_admitted = True
            if verified_incomplete:
                why = 'timed out' if reason == 'timeout' else 'step limit reached'
                label = f'Admitted ({why} after verified local receipt)'
                verdict = 'admitted_verified_incomplete'
            else:
                label = 'Admitted'
                verdict = 'admitted'
        if receipt:
            freshness = 'on final snapshot' if receipt['tree_id'] == tree else 'on earlier snapshot'
            evidence = f"{receipt['command']!r} exit={receipt['exit_code']} ({freshness})"
            receipt_info = {'command': receipt['command'], 'exitCode': receipt['exit_code'],
                            'fresh': receipt['tree_id'] == tree}
        else:
            evidence = 'none'
            receipt_info = None
        entry = {
            'index': i, 'branchId': bid, 'role': 'slice', 'task': focus,
            'state': child.state, 'steps': slice_steps, 'admitted': is_admitted,
            'verdict': verdict, 'filesChanged': changes,
            'ownedFiles': sorted(p.as_posix() for p in owned),
            'receipt': receipt_info,
        }
        if withheld_reason is not None:
            entry['withheldReason'] = withheld_reason
        slice_verdicts.append(entry)
        lines.append(f'W{i} {label}: {focus}; '
                     f'files={changes!r}; local receipt: {evidence}; {_clip(reason, 600)}')
    merge = snapshots.merge_trees(store.db, base, admitted)
    for conflict in merge['conflicts']:
        lines.append('Unresolved: ' + json.dumps(conflict, ensure_ascii=False))
    if merge['approximate_files']:
        lines.append(f"Approximate alignment: {merge['approximate_files']!r}")
    return merge['tree_id'], '\n'.join(lines), slice_verdicts, merge['conflicts']


def _merge(store, base, tasks, children, results):
    tree_id, ledger, _, _ = _merge_details(store, base, tasks, children, results)
    return tree_id, ledger


def batch_changes(db, previous, batch):
    """Interest survives a write and revert within a single committed tool batch."""
    yield from (p for p in batch.edited_paths if not Path(p).is_absolute())
    for tree in [*(t for *_, t in batch.receipts), batch.tree_id]:
        if previous != tree:
            yield from snapshots.changed_files(db, previous, tree)
            previous = tree


# The workflow layer also runs reviews, repairs and races. Bind only the named
# trunk for the duration of a genuine session turn, never a process-wide mode.
_current = ContextVar('worldline_turn', default=None)


@contextmanager
def trunk_scope(turn):
    token = _current.set(turn)
    try:
        yield
    finally:
        _current.reset(token)


def current_turn(branch_id):
    turn = _current.get()
    return turn if turn and turn.trunk == branch_id else None
