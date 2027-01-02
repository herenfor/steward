"""Negotiated Desk primitives. No tools, requests or events are enabled by default."""
from __future__ import annotations

import asyncio
import json
import time
import uuid
from collections import deque
from dataclasses import dataclass, field
from typing import Callable

from . import context, snapshots
from .tools import _definition

ASK_HOST = 'ask_host'
ASK_HOST_NOTE = (
    'On Trunk only, use ask_host alone to resolve a real blocker, at most twice per turn. '
    'Investigate locally first and cite concrete evidence. For product or irreversible decisions '
    'offer at least two distinct options. A host answer is information, not tool approval.'
)
TIMEOUT = 900
_INVESTIGATE = ('fact', 'convention', 'capability')
_CATEGORIES = [*_INVESTIGATE, 'product', 'irreversible']


def _string(limit):
    return dict(type='string', minLength=1, maxLength=limit, pattern=r'\S')


ASK_HOST_DEFINITION = _definition(ASK_HOST, 'Ask the host to resolve a blocker; send as the sole tool call.', {
    'category': dict(type='string', enum=_CATEGORIES),
    'question': _string(800),
    'evidence': dict(type='array', minItems=1, maxItems=5, items=dict(
        type='object', properties=dict(source=_string(240), finding=_string(400)),
        required=['source', 'finding'], additionalProperties=False)),
    'options': dict(type='array', minItems=0, maxItems=4, items=_string(300)),
}, ['category', 'question', 'evidence', 'options'])


def _text(value, limit):
    return isinstance(value, str) and 0 < len(value) <= limit and value.strip()


def _normalized(text):
    return ' '.join(text.casefold().split())


def _investigated(chain):
    # A rejected escalation (including a rejected mixed batch) is not local research.
    for node in reversed(chain):
        for msg in node['messages']:
            calls = msg.get('tool_calls')
            if calls and all(call['function']['name'] != ASK_HOST for call in calls):
                return True
    return False


def validate_question(args, questions, store, branch_id):
    """Return a dedup key; the caller spends the slot only at dispatch."""
    if not isinstance(args, dict) or set(args) != {'category', 'question', 'evidence', 'options'}:
        raise ValueError('ask_host requires category, question, evidence and options')
    category, evidence, options = args['category'], args['evidence'], args['options']
    if category not in _CATEGORIES or not _text(args['question'], 800):
        raise ValueError('invalid ask_host category or question')
    if not (isinstance(evidence, list) and 1 <= len(evidence) <= 5 and all(
            isinstance(e, dict) and set(e) == {'source', 'finding'} and _text(e['source'], 240)
            and _text(e['finding'], 400) for e in evidence)):
        raise ValueError('ask_host requires 1–5 evidence items with source and finding')
    if not (isinstance(options, list) and len(options) <= 4 and all(_text(o, 300) for o in options)):
        raise ValueError('ask_host options must list 0–4 non-empty strings of at most 300 characters')
    if category in _INVESTIGATE:
        if not _investigated(store.raw_chain(branch_id)):
            raise ValueError('investigate locally with read/glob/grep/bash/mcp_list before calling ask_host '
                             'for fact/convention/capability questions.')
    elif len(set(map(_normalized, options))) < 2:
        raise ValueError('product and irreversible questions require at least two distinct options')
    key = _normalized(args['question'])
    if key in questions:
        raise ValueError('duplicate ask_host question this turn')
    if len(questions) >= 2:
        raise ValueError('ask_host limit reached (2 per turn)')
    return key


def format_reply(reply) -> str:
    if isinstance(reply, dict):
        outcome = reply.get('outcome')
        if outcome == 'answered':
            source, answer = reply.get('source'), reply.get('answer')
            if (source in ('secretary', 'human') and isinstance(answer, str) and answer.strip()
                    and type(reply.get('selectedOption', 0)) is int):
                return f'[Host answer ({source})]: {answer.strip()[:4096]}'
        if outcome == 'retry' and type(reply.get('epoch', 0)) is int and isinstance(reply.get('note', ''), str):
            epoch = f" (epoch {reply['epoch']})" if 'epoch' in reply else ''
            return (f'Host queued capability update{epoch}. Re-evaluate using the updated capability catalog '
                    'on your next step.' + (' ' + reply['note'][:4096] if reply.get('note') else ''))
        if outcome == 'declined' and isinstance(reply.get('reason', ''), str):
            return 'Host declined escalation: ' + (reply.get('reason') or 'no reason supplied')[:4096]
    raise ValueError('malformed ask_host response')


@dataclass
class HostWait:
    request_id: str
    category: str
    future: asyncio.Future = field(default_factory=lambda: asyncio.get_running_loop().create_future())
    started: float = field(default_factory=time.monotonic)
    started_ms: int = field(default_factory=lambda: int(time.time() * 1000))

    def summary(self):
        return dict(requestId=self.request_id, category=self.category, timeoutMs=TIMEOUT * 1000,
                    startedAtMs=self.started_ms)


@dataclass
class EventBuffer:
    """Bounded per-session replay ring buffer for session/update events."""
    max_events: int = 512
    max_bytes: int = 2 * 1024 * 1024
    stream_id: str = field(default_factory=lambda: uuid.uuid4().hex[:12])
    _items: deque[tuple[int, int, dict]] = field(default_factory=deque)
    _total_bytes: int = 0

    def append(self, seq: int, event: dict) -> None:
        encoded = json.dumps(event, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        size = len(encoded)
        self._items.append((seq, size, json.loads(encoded)))
        self._total_bytes += size
        while self._items and (len(self._items) > self.max_events or self._total_bytes > self.max_bytes):
            _, old_size, _ = self._items.popleft()
            self._total_bytes -= old_size

    def snapshot(self, session_id: str, after_seq: int, current_seq: int) -> dict:
        if current_seq == 0:
            oldest_seq = 0
            truncated = False
            items: list[dict] = []
        elif not self._items:
            oldest_seq = current_seq + 1
            truncated = after_seq < current_seq
            items = []
        else:
            oldest_seq = self._items[0][0]
            truncated = after_seq + 1 < oldest_seq
            items = [ev for seq, _, ev in self._items if seq > after_seq]
        return {
            "sessionId": session_id,
            "streamId": self.stream_id,
            "oldestSeq": oldest_seq,
            "seq": current_seq,
            "truncated": truncated,
            "events": items,
        }


@dataclass
class MilestoneReducer:
    """One per live operation. Reduce committed Trunk facts, never model prose or child previews."""
    turn_id: str
    send: Callable
    base_tree: str | None
    sequence: int = 0
    step: int = 0
    reason: str | None = None
    state: str | None = None
    verification: str | None = None
    last_tree: str | None = None
    last_effect: str | None = None
    baseline_initialized: bool = False
    parallel: tuple[str, int] | None = None
    finished: bool = False

    def reset_baseline(self, base_tree: str | None, effect_id: str | None = None) -> None:
        self.base_tree = base_tree
        self.last_tree = base_tree
        self.last_effect = effect_id
        self.baseline_initialized = True

    def emit(self, kind, **data):
        if self.finished:
            return
        if kind == 'turn.finished':
            self.finished = True
        self.sequence += 1
        self.send(schema='steward.milestone.v1', turnId=self.turn_id, sequence=self.sequence,
                  kind=kind, timestampMs=int(time.time() * 1000), step=self.step, data=data)

    def committed(self, store, branch_id, commands):
        tree = store.tree_id(branch_id)
        history = store.effects(branch_id)
        if not self.baseline_initialized:
            self.last_tree = self.base_tree
            self.last_effect = history.effect_id
            self.baseline_initialized = True
        if tree != self.last_tree or history.effect_id != self.last_effect:
            self.last_tree = tree
            self.last_effect = history.effect_id
            files = snapshots.changed_files(store.db, self.base_tree, tree)
            _, summary = context.tree_blast_radius_summary(
                store, self.base_tree, tree, files=files, lightweight=True)
            self.emit('workspace.changed', filesChanged=files,
                      externalFilesChanged=history.external_files_changed,
                      effectId=history.effect_id,
                      blastRadiusSummary=summary)
        status = (context.check_status(context.branch_checks(store, branch_id, tree, commands))[0]
                  if commands else 'not_configured')
        if status != self.verification:
            previous, self.verification = self.verification, status
            self.emit('verification.changed', previous=previous, status=status)

    def parallel_start(self, strategy, count, **extra):
        if self.parallel is None:
            self.parallel = strategy, count
            self.emit('parallel.started', strategy=strategy, count=count, **extra)

    def parallel_finish(self, states, materialized, **extra):
        if self.parallel is not None:
            (strategy, count), self.parallel = self.parallel, None
            complete, failed = states.count('COMPLETE'), states.count('FAILED')
            self.emit('parallel.finished', strategy=strategy, completed=complete, failed=failed,
                      incomplete=count - complete - failed, materialized=materialized, **extra)

    def finish(self, store, branch_id, commands, state, reason, **extra):
        if self.finished:
            return
        self.parallel_finish([], False)
        self.committed(store, branch_id, commands)
        files = snapshots.changed_files(store.db, self.base_tree, store.tree_id(branch_id))
        self.emit('turn.finished', state=state, reason=reason, steps=self.step,
                  filesChanged=files, verification=self.verification, **extra)
