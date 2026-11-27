"""Explicit task continuation across composed views; state consists of original evidence references."""
from __future__ import annotations

import json
import shutil
from dataclasses import asdict, dataclass, fields
from pathlib import Path

from .artifacts import EXCLUDED, copy_verified
from .context import ContextNotReady
from .snapshots import bind, entries_for, materialize
from .views import ContextSelection, FileSelection, _compose_locked, selection_data

Selection = ContextSelection | FileSelection


@dataclass(frozen=True)
class ContinuationState:
    goals: tuple[Selection, ...]
    constraints: tuple[Selection, ...] = ()
    progress: tuple[Selection, ...] = ()
    pending: tuple[Selection, ...] = ()
    verification: tuple[Selection, ...] = ()
    negative: tuple[Selection, ...] = ()

    def __post_init__(self):
        for field in fields(self):
            value = getattr(self, field.name)
            if not isinstance(value, tuple) or any(not isinstance(ref, (ContextSelection, FileSelection)) for ref in value):
                raise ValueError("continuation fields must be tuples of context or file selection references")
        if not self.goals:
            raise ValueError("task continuation requires original goal references")


def record(store, context_id):
    row = store.db.execute("SELECT * FROM context_handoffs WHERE source=? OR target=?",
                           (context_id, context_id)).fetchone()
    if row is None:
        raise KeyError("context is not a task handoff boundary")
    return {"source_context_id": row[0], "target_context_id": row[1],
            "source_execution_id": row[2], "target_execution_id": row[3],
            "state": json.loads(row[4])["state"], "artifacts": json.loads(row[5]),
            "excluded_names": sorted(EXCLUDED), "verification_status": "evidence_only"}


def _validate_state(store, state, head):
    if not isinstance(state, ContinuationState):
        raise ValueError("state must be ContinuationState")
    allowed = {node["id"] for node in store.walk([head])}
    from .context_tools import ContextReader
    reader = ContextReader(store, head, [])
    for field in fields(state):
        for ref in getattr(state, field.name):
            if ref.context_id not in allowed:
                raise PermissionError("continuation evidence must already be in the source context graph")
            is_file = isinstance(ref, FileSelection)
            if is_file:
                from .snapshots import read_file
                read_file(store, ref.context_id, ref.path)
            page = reader.read("read_file" if is_file else "read_context", selection_data(ref))
            if (ref.offset >= page["total_chars"] and not (is_file and ref.offset == page["total_chars"] == 0)
                    or not is_file and not store.node(ref.context_id)["messages"]):
                raise ValueError("continuation reference must select existing evidence")


def transfer(store, context_id, workspace, *, state, sources, entries, inputs, tools, required_verifiers=None, probe_enabled=False, trap_enabled=None):
    if not isinstance(state, ContinuationState):
        raise ValueError("state must be ContinuationState")
    if any(isinstance(value, (str, bytes)) for value in (entries, inputs, tools)):
        raise ValueError("handoff selections must be sequences")
    if sources is not None and not isinstance(sources, dict):
        raise ValueError("sources must be a mapping")
    sources = dict(sources or {})
    if "predecessor" in sources or context_id in sources.values():
        raise ValueError("predecessor is reserved for the transferred task")
    sources["predecessor"] = context_id
    entries, inputs, tools = ("predecessor", *entries), tuple(inputs), tuple(tools)
    if required_verifiers is None:
        from .views import find_view
        view = find_view(store, store.branch_at(context_id).branch_id)
        required_verifiers = view.required_verifiers if view else ()
    required_verifiers = tuple(required_verifiers)
    if trap_enabled is None:
        from .views import find_view
        original = store.db.execute("SELECT source_cursor FROM context_handoffs WHERE source=?", (context_id,)).fetchone()
        view = find_view(store, original[0] if original else store.branch_at(context_id).branch_id)
        trap_enabled = view.trap_enabled if view else False
    if type(trap_enabled) is not bool:
        raise ValueError("trap_enabled must be a bool")
    target, created = Path(workspace).resolve(), False
    configuration = json.dumps({"state": asdict(state), "workspace": str(target), "sources": sources,
        "entries": entries, "inputs": [selection_data(ref) for ref in inputs], "tools": tools,
        **({"required_verifiers": required_verifiers} if required_verifiers else {}),
        **({"probe_enabled": True} if probe_enabled else {}),
        **({"trap_enabled": True} if trap_enabled else {})}, sort_keys=True)
    try:
        with store.db:
            store.db.execute("UPDATE context_branches SET state=state WHERE head=?", (context_id,))
            existing = store.db.execute("SELECT target_cursor, configuration FROM context_handoffs WHERE source=?",
                                        (context_id,)).fetchone()
            if existing:
                saved = json.loads(existing[1])
                saved["state"].setdefault("negative", [])
                if saved != json.loads(configuration):
                    raise ValueError("task already handed off with a different configuration")
                return store.branch(existing[0]).head_id
            source = store.branch_at(context_id)
            progress = store.execution(source.branch_id)
            if source.state != "RUNNING" or not progress or progress["phase"] != "READY":
                raise ContextNotReady("handoff requires a current RUNNING context at a READY step boundary")
            _validate_state(store, state, context_id)
            root, cursor, head, artifacts = prepare_transfer(
                store, source, progress, target, source.task, sources, entries, inputs, tools, required_verifiers,
                probe_enabled=probe_enabled, trap_enabled=trap_enabled)
            created = True
            store.db.execute("INSERT INTO context_handoffs VALUES (?, ?, ?, ?, ?, ?)",
                (context_id, root, source.branch_id, cursor, configuration, json.dumps(artifacts)))
            from .capsule import freeze
            freeze(store, root)
        return head
    except BaseException:
        if created:
            shutil.rmtree(target)
        raise


def prepare_transfer(store, source, progress, target, task, sources, entries, inputs, tools, required_verifiers=(), *, probe_enabled=False, trap_enabled=None):
    """Prepare inside the caller's transaction; caller owns rollback cleanup after success."""
    if trap_enabled is None:
        from .views import find_view
        view = find_view(store, source.branch_id)
        trap_enabled = view.trap_enabled if view else False
    root = _compose_locked(store, task, target, sources=sources, entries=entries, inputs=inputs, tools=tools,
                           required_verifiers=required_verifiers, snapshot=False, probe_enabled=probe_enabled,
                           trap_enabled=trap_enabled)
    try:
        if source.workspace is None:
            source_tree = store.node_tree(source.head_id)
            materialize(store, source_tree, target)
            artifacts = entries_for(store, source_tree)
        else:
            artifacts = copy_verified(source.workspace, target)
        tree = store.capture_tree(target)
        bind(store, root, tree, None)
        cursor = store.view(root).execution_id
        head = store._insert([{"role": "user", "content": task}], target, root)
        store.db.execute("UPDATE context_branches SET state='RUNNING', head=? WHERE id=?", (head, cursor))
        store.db.execute("INSERT INTO context_execution VALUES (?, ?, 'READY', ?, ?, ?)",
            (cursor, progress["next_step"], json.dumps(progress["failures"]),
             progress["max_steps"], progress["max_retries"]))
        store.db.execute("UPDATE context_branches SET state='TRANSFERRED' WHERE id=?", (source.branch_id,))
        store.db.execute("UPDATE context_execution SET phase='TRANSFERRED' WHERE branch=?", (source.branch_id,))
        return root, cursor, head, artifacts
    except BaseException:
        shutil.rmtree(target)
        raise
