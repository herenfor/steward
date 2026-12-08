"""One trunk turn, isolated slices, one optimistic publication."""
from __future__ import annotations

import asyncio
import json
import re
import shutil
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable

from . import context, race_apply, snapshots
from .tools import Tools

SPLIT_CONTEXT_NOTE = (
    "For independent workspace slices you may reply with only STEWARD_SPLIT: and a JSON array of distinct tasks:\n"
    'STEWARD_SPLIT: ["first focused task", "second focused task"]')
COLLAPSE_NOTE = 'Worldline collapse. Evidence is slice-local; verify the published workspace.'
_MARKER = "STEWARD_SPLIT:"
_STATUS = "STEWARD_STATUS: SPLIT"
_TRUNK_RESERVE = 6
_MAX_SLICE_CHARS = 2400


class Declined(ValueError):
    pass


def parse_split(text, maximum, *, lease=False):
    """None means ordinary reply; an invalid *request* needs serial continuation."""
    trimmed = text.strip()
    pos = text.rfind('\n' + _MARKER)
    if pos >= 0:
        if text[:pos].count('```') % 2 == 1 or (not lease and trimmed.endswith('```')):
            return None
        tail = text[pos + 1:]
    elif (text if lease else trimmed).startswith(_MARKER):
        tail = text if lease else trimmed
    elif lease and (trimmed == _STATUS or trimmed.endswith(_STATUS) or text.lstrip().startswith(_MARKER)):
        raise Declined('expected two split checkpoint lines')
    else:
        return None
    if lease:
        if tail.endswith('\n') or not tail.endswith('\n' + _STATUS):
            raise Declined('expected two split checkpoint lines')
        body = tail.removesuffix('\n' + _STATUS)
    else:
        body = tail.strip()
    try:
        tasks = json.loads(body.removeprefix(_MARKER))
    except (ValueError, RecursionError):
        raise Declined('expected a JSON array') from None
    if not isinstance(tasks, list) or not 2 <= len(tasks) <= maximum:
        raise Declined(f'expected 2–{maximum} slices')
    if not all(isinstance(t, str) and 0 < len(t.strip()) <= _MAX_SLICE_CHARS for t in tasks):
        raise Declined('invalid slice description')
    tasks = [t.strip() for t in tasks]
    if len(set(tasks)) != len(tasks):
        raise Declined('duplicate slices')
    return tasks


def read_paths(calls, tools):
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
        if path and not Path(path).is_absolute() and not (tools.workspace / path).is_relative_to(tools.spill_dir):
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


@dataclass
class SplitTurn:
    trunk: str
    explicit_split: bool = False
    max_worldlines: int = 4
    max_splits: int = 1
    timeout: float = 600
    child_tools: Callable | None = None
    splits_used: int = 0
    offered: bool = False
    declined: bool = False
    observed: set = field(default_factory=set)

    def eligible(self, remaining):
        return (not self.declined and self.splits_used < self.max_splits
                and self.max_worldlines >= 2 and remaining >= 2 + _TRUNK_RESERVE)

    def awaken(self, steps, remaining):
        awake = self.explicit_split or steps >= 8 or len(self.observed) >= 5
        if awake and not self.offered and self.eligible(remaining):
            self.offered = True
            return True
        return False

    def observe(self, db, before, batch, calls, tools):
        if self.offered or self.splits_used >= self.max_splits:
            return
        paths = set()
        for call, message in zip(calls, batch.messages):
            if call.name == 'read':
                paths.update(read_paths([call], tools))
            elif call.name == 'glob':
                paths.update(message['content'].splitlines())
            elif call.name == 'grep':
                paths.update(re.findall(r'^(.+?):\d+: ', message['content'], re.M))
            elif call.name == 'bash':
                paths.update(line.strip().removeprefix('./') for line in message['content'].splitlines())
        if paths:
            self.observed.update(paths.intersection(snapshots.list_files(db, batch.tree_id)))
        self.observed.update(batch_changes(db, before, batch))

    async def respond(self, store, model, tools, runner, reply, prefix, remaining, prompt, on_event,
                      *, lease, sent, eligible):
        """A split is a continuation, including when its prefix cannot be replayed."""
        from .loop import StepResult, _assistant_message

        try:
            tasks = parse_split(reply.text, self.max_worldlines, lease=lease)
            if tasks is None:
                return None
            if not eligible:
                raise Declined('offer expired')
            projection = store.projection(self.trunk, default_system_prompt=prompt)
            if not reply.prefix_reproducible or sent != [*projection, *prefix]:
                raise Declined('transient request prefix')
            spent = await self.coordinate(store, model, tools, runner, [*prefix, _assistant_message(reply)],
                                          tasks, remaining, prompt, on_event)
        except Declined as exc:
            if self.declined:
                store.set_state(self.trunk, 'INCOMPLETE')
            else:
                self.declined = True
                note = f'Split declined ({exc}); continue serially on this workspace.'
                # Neither a transient lease question nor a malformed proposal is committed.
                notes = prefix[:-1] if lease else prefix
                store.append_node(self.trunk, [*notes, {'role': 'context', 'content': note}])
            spent = 0
        branch = store.branch(self.trunk)
        return StepResult(self.trunk, branch.head_id, branch.tree_id, branch.state, '', resume=True, child_steps=spent)

    async def coordinate(self, store, model, tools, runner, messages, tasks, remaining, prompt, on_event):
        from . import loop, session

        if remaining < len(tasks) + _TRUNK_RESERVE:
            raise Declined('insufficient verification headroom')
        cwd = tools.workspace
        branch = store.branch(self.trunk)
        base = await loop._capture_workspace(store, tools, branch.tree_id)
        child_base = snapshots.race_base(store.db, base)
        files = set(snapshots.list_files(store.db, child_base))
        children, jobs = [], []
        budget = (remaining - _TRUNK_RESERVE) // len(tasks)

        async def run(i, bid, path):
            reason = ''
            step = 0

            def emit(event):
                nonlocal reason, step
                reason = event.get('stop_reason', reason)
                step = event.get('step', step)
                if on_event:
                    on_event({**event, 'slice': i, 'step': step})

            try:
                local = (self.child_tools or Tools)(
                    db=store.db, workspace=path, tree_id=child_base, permissions='workspace-write',
                    allowed=tools.allowed, spill_dir=tools.spill_dir, env=tools.env,
                    protected=tools.protected, verification_commands=())
                async with asyncio.timeout(self.timeout):
                    result = await loop.run_branch(store, bid, model, local, runner, max_steps=budget,
                                                   baseline_tree=child_base, default_system_prompt=prompt,
                                                   on_event=emit, channel=(bus, i))
                return result.steps, result.error or reason or result.text
            except TimeoutError:
                store.set_state(bid, 'INCOMPLETE')
                return budget, 'timeout'
            except Exception as exc:
                store.set_state(bid, 'FAILED')
                return budget, str(exc)

        root = session.create_race_root(cwd, prefix='steward-split-')
        try:
            if root.is_relative_to(cwd):
                raise Declined('no staging directory outside the workspace')
            bus = _WorldlineBus(store.db, child_base)
            paths = [root / f'w{i}' for i in range(1, len(tasks) + 1)]
            for path in paths:
                path.mkdir()
                if set(snapshots.materialize(store.db, child_base, path)) != files:
                    raise Declined('incomplete external file materialization')
            split = store.append_node(self.trunk, [*messages[:-1], {**messages[-1], 'worldline_split': True}],
                                      tree_id=base)
            self.splits_used += 1
            loop._emit(on_event, {'type': 'worldline.split', 'branch_id': self.trunk, 'node_id': split})
            try:
                for i, (path, focus) in enumerate(zip(paths, tasks), 1):
                    await asyncio.sleep(0)
                    bid = store.fork_in_place(split, path, source_branch=self.trunk, system_prompt=branch.system_prompt,
                                              tree_id=child_base)
                    children.append(bid)
                    lens = (
                        f'[W{i}/{len(tasks)}] Isolated snapshot workspace: sibling [W*] notices report separate '
                        'sibling disks that auto-merge at collapse (not visible on your disk). '
                        'Modify only files for this slice and run slice-local checks '
                        f'(leave full-suite checks to trunk): {focus}'
                    )
                    store.append_node(bid, [{'role': 'context', 'content': lens}], tree_id=child_base)
                    if hasattr(model, 'bind_cache_group'):
                        model.bind_cache_group(bid, self.trunk)
                    jobs.append(asyncio.create_task(run(i, bid, path)))
                await asyncio.wait(jobs)
            finally:
                for job in jobs:
                    if not job.done():
                        job.cancel()
                await asyncio.gather(*jobs, return_exceptions=True)
            results = [job.result() for job in jobs]
            merged, ledger = _merge(store, child_base, tasks, children, results)

            def publish(live):
                delta = {'collapse_base': child_base, 'collapse_merged': merged}
                node = store.append_node(self.trunk, [{'role': 'context', 'content': ledger, **delta}], tree_id=live)
                loop._emit(on_event, {'type': 'worldline.collapse', 'branch_id': self.trunk, 'node_id': node,
                                      'tree_id': live, **delta})

            await asyncio.sleep(0)  # Last cancellable boundary before atomic publication.
            if merged != child_base:
                race_apply.apply_tree_delta(store.db, cwd, child_base, merged, publish)
            else:
                publish(await loop._capture_workspace(store, tools, base))
            await asyncio.sleep(0)
            return sum(steps for steps, _ in results)
        except asyncio.CancelledError:
            store.set_state(self.trunk, 'INCOMPLETE')
            raise
        finally:
            for bid in children:
                if store.branch(bid).state in ('READY', 'RUNNING'):
                    store.set_state(bid, 'INCOMPLETE')
            shutil.rmtree(root, ignore_errors=True)


def _merge(store, base, tasks, children, results):
    admitted, lines = [], [COLLAPSE_NOTE]
    for i, (focus, bid, (_, reason)) in enumerate(zip(tasks, children, results), 1):
        child = store.branch(bid)
        tree = child.tree_id
        changes = snapshots.changed_files(store.db, base, tree)
        if child.state != 'COMPLETE':
            label = f'WITHHELD ({child.state})'
        elif tree == base:
            label = 'COMPLETE (no changes)'
        else:
            admitted.append((i, tree))
            label = 'Admitted'
        receipt = next((r for r in store.receipts(bid, limit=1) if r['execution_branch_id'] == bid), None)
        evidence = (f"{receipt['command']!r} exit={receipt['exit_code']} tree={receipt['tree_id']}"
                    if receipt else 'none')
        lines.append(f'W{i} {label}: {focus} (branch={bid}, tree={tree}); '
                     f'files={changes!r}; local receipt: {evidence}; {_clip(reason, 600)}')
    merge = snapshots.merge_trees(store.db, base, admitted)
    for conflict in merge['conflicts']:
        lines.append('Unresolved: ' + json.dumps(conflict, ensure_ascii=False))
    if merge['approximate_files']:
        lines.append(f"Approximate alignment: {merge['approximate_files']!r}")
    return merge['tree_id'], '\n'.join(lines)


def batch_changes(db, previous, batch):
    """Interest survives a write and revert within a single committed tool batch."""
    yield from (p for p in batch.edited_paths if not Path(p).is_absolute())
    for tree in [*(t for _, _, _, t in batch.bash_results), batch.tree_id]:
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
