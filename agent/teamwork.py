"""Compose isolated workspace views and drive them through the existing step boundary."""
import asyncio
import json
import shutil
from collections.abc import Mapping
from pathlib import Path

from . import attestation, probes, snapshots
from .capsule import freeze
from .packet import encode
from .views import ContextSelection, FileSelection, _compose_locked, selection_data, selection_from_data


def initialize(store):
    store.db.executescript("""
        CREATE TABLE IF NOT EXISTS context_blind_reviews (
            root TEXT PRIMARY KEY REFERENCES context_views(root),
            baseline TEXT NOT NULL REFERENCES context_nodes(id),
            candidate TEXT NOT NULL REFERENCES context_nodes(id));
        CREATE TABLE IF NOT EXISTS context_time_forks (
            root TEXT PRIMARY KEY REFERENCES context_views(root),
            historical TEXT NOT NULL REFERENCES context_nodes(id),
            dead_end TEXT REFERENCES context_nodes(id), negative TEXT NOT NULL);
    """)


def blind_baseline(store, root):
    row = store.db.execute("SELECT baseline FROM context_blind_reviews WHERE root=?", (root,)).fetchone()
    return row[0] if row else None


def guard_blind_sources(store, root, sources):
    row = store.db.execute("SELECT candidate FROM context_blind_reviews WHERE root=?", (root,)).fetchone()
    if row and any(node["id"] == row[0] for node in store.walk(sources)):
        raise PermissionError("blind review sources must not reach the candidate context")


def fork_origin(store, root):
    row = store.db.execute("SELECT historical, dead_end, negative FROM context_time_forks WHERE root=?", (root,)).fetchone()
    if row:
        return {"historical_context_id": row[0], "dead_end_context_id": row[1],
                "state": {"negative": json.loads(row[2])}}


def _tree(store, context_id):
    tree = store.node_tree(context_id)
    if tree is None:
        raise ValueError("workspace origin requires an immutable file snapshot")
    return tree


def compose_blind_review(store, task, *, candidate_context, baseline_context, contract_sources=None,
                         contract_inputs=(), probe_enabled=True):
    with store.db:
        tree = _tree(store, candidate_context)
        _tree(store, baseline_context)
        sources = dict(contract_sources or {})
        if "baseline" in sources and sources["baseline"] != baseline_context:
            raise ValueError("baseline is reserved for the comparison snapshot")
        sources["baseline"] = baseline_context
        if any(node["id"] == candidate_context for node in store.walk(sources.values())):
            raise PermissionError("blind review sources must not reach the candidate context")
        root = _compose_locked(store, task, None, sources=sources, entries=tuple(sources),
                               inputs=contract_inputs, tools=(), probe_enabled=probe_enabled, seed_tree=tree)
        store.db.execute("INSERT INTO context_blind_reviews VALUES (?, ?, ?)", (root, baseline_context, candidate_context))
    return root


def _negative(store, dead_end, references):
    if not dead_end:
        if references:
            raise ValueError("negative references require a dead_end_context")
        return []
    scope = {node["id"] for node in store.walk([dead_end])}
    refs = references or (ContextSelection(dead_end),)
    result = []
    for ref in refs:
        if isinstance(ref, str):
            ref = ContextSelection(ref)
        elif isinstance(ref, dict):
            ref = selection_from_data(ref)
        if not isinstance(ref, (ContextSelection, FileSelection)) or ref.context_id not in scope:
            raise PermissionError("negative reference must belong to the dead-end graph")
        if isinstance(ref, FileSelection):
            snapshots.read_file(store, ref.context_id, ref.path)
        elif ref.message_index is not None and ref.message_index >= len(store.node(ref.context_id)["messages"]):
            raise ValueError("negative message_index is outside the referenced node")
        result.append(selection_data(ref))
    return result


def _start_historical(store, historical, task, target, *, tree, dead_end=None, negative=(), tools=(),
                      required_verifiers=(), probe_enabled=False, trap_enabled=False):
    sources = {"historical": historical}
    if dead_end is not None:
        sources["dead_end"] = dead_end
    root = _compose_locked(store, task, target, sources=sources, entries=tuple(sources), inputs=(),
                           tools=tools, required_verifiers=required_verifiers, snapshot=False,
                           probe_enabled=probe_enabled, trap_enabled=trap_enabled, seed_tree=tree)
    try:
        snapshots.bind(store, root, snapshots.checkpoint(store, tree), None)
        store.db.execute("INSERT INTO context_time_forks VALUES (?, ?, ?, ?)", (root, historical, dead_end, encode(negative)))
        freeze(store, root)
        return root
    except BaseException:
        shutil.rmtree(target)
        raise


def _target(workspace):
    if workspace is None:
        raise ValueError("a physical workspace is required")
    path = Path(workspace).absolute()
    if any(component.is_symlink() for component in (path, *path.parents)):
        raise PermissionError("workspace must not traverse symlinks")
    return path.resolve()


def time_travel_fork(store, historical_context_id, task, workspace, *, dead_end_context=None, negative_refs=(),
                     tools=(), required_verifiers=(), probe_enabled=False, trap_enabled=False):
    target = _target(workspace)
    created = False
    try:
        with store.db:
            tree = _tree(store, historical_context_id)
            negative = _negative(store, dead_end_context, tuple(negative_refs))
            root = _start_historical(store, historical_context_id, task, target, tree=tree, dead_end=dead_end_context,
                                     negative=negative, tools=tools, required_verifiers=required_verifiers,
                                     probe_enabled=probe_enabled, trap_enabled=trap_enabled)
            created = True
        return root
    except BaseException:
        if created:
            shutil.rmtree(target)
        raise


def _per_candidate(values, names, default):
    if values is None:
        return [default] * len(names)
    if isinstance(values, Mapping):
        if set(values) - set(names):
            raise ValueError("unknown race candidate")
        return [values.get(name, default) for name in names]
    if isinstance(values, (str, bytes)):
        raise ValueError("candidate options must be a sequence or mapping")
    values = list(values)
    if len(values) != len(names):
        raise ValueError("candidate options must match the workspace count")
    return values


def _runnable(store, cursor):
    branch, progress = store.branch(cursor), store.execution(cursor)
    if branch.state == "PENDING":
        return True
    if branch.state != "RUNNING" or not progress:
        return False
    if progress["phase"] == "READY":
        return True
    if progress["phase"] == "PROBING":
        child = store.branch_at(store.active_head(cursor))
        return child.state == "RUNNING" and store.execution(child.branch_id)["phase"] == "READY"
    return False


def _park(store, cursor):
    if not _runnable(store, cursor) or store.branch(cursor).state != "RUNNING":
        return
    with store.db:
        store.db.execute("UPDATE context_branches SET head=head WHERE id=?", (cursor,))
        if store.execution(cursor)["phase"] != "PROBING" or not _runnable(store, cursor):
            return
        child = store.branch_at(store.active_head(cursor))
        store.db.execute("UPDATE context_branches SET state='INCOMPLETE' WHERE id=?", (child.branch_id,))
        store.db.execute("UPDATE context_execution SET phase='DONE' WHERE branch=?", (child.branch_id,))
        probes.pop(store, child.branch_id, None)


def _winner(store, cursor, verifiers):
    branch = store.branch(cursor)
    if branch.state != "COMPLETE":
        return False
    tree = store.node_tree(branch.head_id)
    valid = {tool for key, tool in store.db.execute(
        "SELECT id, tool FROM context_attestations WHERE branch=? AND tree_id=?", (cursor, tree))
        if attestation.status(store, key, tree)["status"] == "VALID"}
    return set(verifiers) <= valid


async def speculative_race(workbench, base_id, task, workspaces, *, strategies=None, executors=None, tools=(),
                           verifiers=(), probe_enabled=False, cleanup_losers=False):
    store = workbench.store
    if isinstance(workspaces, (str, bytes)):
        raise ValueError("workspaces must be a sequence or mapping of destinations")
    named = list(workspaces.items()) if isinstance(workspaces, Mapping) else list(enumerate(workspaces))
    names = [name for name, _ in named]
    targets = [_target(workspace) for _, workspace in named]
    if len(targets) < 2 or len(set(targets)) != len(targets):
        raise ValueError("race requires at least two distinct workspaces")
    if isinstance(tools, (str, bytes)) or isinstance(verifiers, (str, bytes)):
        raise ValueError("tools and verifiers must be sequences")
    tools, verifiers = tuple(tools), tuple(verifiers)
    if not verifiers or not set(verifiers) <= set(tools):
        raise ValueError("race requires at least one selected verifier")
    agents = _per_candidate(executors, names, workbench.executor)
    approaches = _per_candidate(strategies, names, None)
    if any(approach is not None and (not isinstance(approach, str) or not approach.strip()) for approach in approaches):
        raise ValueError("race strategies must be nonempty text")
    if any(agent.job is not None or not set(tools) <= set(agent.tools.names())
           or any(not agent.tools.is_verifier(tool) for tool in verifiers) for agent in agents):
        raise ValueError("race executors must each provide the selected tools and verifiers")
    tree = _tree(store, base_id)
    origin = fork_origin(store, base_id)
    dead_end = origin["dead_end_context_id"] if origin else None
    negative = origin["state"]["negative"] if origin else ()
    candidates, created = [], []
    try:
        with store.db:
            for name, target, approach in zip(names, targets, approaches):
                assignment = task if approach is None else f"{task}\n\nStrategy: {approach}"
                root = _start_historical(store, base_id, assignment, target, tree=tree, dead_end=dead_end,
                                         negative=negative, tools=tools, required_verifiers=verifiers,
                                         probe_enabled=probe_enabled)
                created.append(target)
                cursor = store.view(root).execution_id
                candidates.append({"name": name, "view_context_id": root, "branch_id": cursor,
                                   "workspace": str(target), "steps": 0, "error": None, "cleaned": False})
    except BaseException:
        for target in reversed(created):
            shutil.rmtree(target)
        raise

    async def step(agent, candidate):
        async with workbench._slots:
            candidate["steps"] += 1
            return await agent.step(store, store.active_head(candidate["branch_id"]))

    rounds, winner = 0, None
    while True:
        ready = [(agent, candidate) for agent, candidate in zip(agents, candidates)
                 if candidate["error"] is None and _runnable(store, candidate["branch_id"])]
        if not ready:
            break
        rounds += 1
        results = await asyncio.gather(*(step(agent, item) for agent, item in ready), return_exceptions=True)
        for (_, item), result in zip(ready, results):
            if isinstance(result, asyncio.CancelledError):
                raise result
            if isinstance(result, BaseException):
                item["error"] = {"type": type(result).__name__, "message": str(result)}
            elif winner is None and _winner(store, item["branch_id"], verifiers):
                winner = item
        if winner:
            break

    for item in candidates:
        cursor = item["branch_id"]
        if winner and item is not winner:
            _park(store, cursor)
        branch, progress = store.branch(cursor), store.execution(cursor)
        item.update(context_id=branch.head_id, state=branch.state, phase=progress["phase"] if progress else None)
        if (winner and item is not winner and cleanup_losers and branch.workspace
                and (branch.state in {"COMPLETE", "INCOMPLETE"} or item["phase"] == "READY")):
            shutil.rmtree(branch.workspace)
            item["cleaned"] = True
    return {"winner": winner, "candidates": candidates, "rounds": rounds,
            "steps": sum(item["steps"] for item in candidates)}
