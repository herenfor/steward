"""Deterministic folding of tool results over an immutable trajectory."""
import json
from collections import Counter
from pathlib import PurePosixPath

from . import attestation, snapshots
from .claims import owning_branch
from .context import ContextNotReady
from .packet import encode


def initialize(store):
    store.db.execute("""CREATE TABLE IF NOT EXISTS context_epoch_folds (
        cursor TEXT NOT NULL REFERENCES context_branches(id),
        checkpoint_context TEXT PRIMARY KEY REFERENCES context_nodes(id),
        attestation TEXT NOT NULL REFERENCES context_attestations(id),
        tree_id TEXT NOT NULL REFERENCES artifact_trees(tree_id))""")
    store.db.execute("CREATE INDEX IF NOT EXISTS context_epoch_folds_cursor ON context_epoch_folds(cursor)")


def _interval(store, base_id, head_id):
    store.links(base_id)
    nodes = []
    while head_id != base_id:
        if head_id is None:
            raise ValueError("ledger base must be a parent ancestor of head")
        node = store.node(head_id)
        nodes.append(node)
        head_id = node["parent"]
    return list(reversed(nodes))


def _latest_receipts(store, cursor, tree, contexts=None):
    if cursor is None:
        return []
    latest = {}
    for key, tool, node, checked in store.db.execute(
            "SELECT id, tool, context, tree_id FROM context_attestations WHERE branch=? ORDER BY rowid DESC", (cursor,)):
        if tool in latest or (contexts is not None and node not in contexts):
            continue
        latest[tool] = {"id": key, "tool": tool, "context_id": node, "tree_id": checked,
                        **attestation.status(store, key, tree)}
    return [latest[tool] for tool in sorted(latest)]


def causal_ledger(store, base_id, head_id):
    nodes = _interval(store, base_id, head_id)
    base, tree = store.node_tree(base_id), store.node_tree(head_id)
    touches = Counter()
    failures = []
    parts = []
    for node in nodes:
        context_id = node["id"]
        touches.update(path for (path,) in store.db.execute(
            "SELECT path FROM context_file_changes WHERE context=?", (context_id,)))
        parts.extend((message, {"context_id": context_id, "message_index": index})
                     for index, message in enumerate(node["messages"]))
    for message, origin, call, payload in _exchanges(parts):
        if payload.get("state") in {"FAILED", "TIMEOUT"}:
            failures.append({**origin, "tool_call_id": message["tool_call_id"], "tool": call["name"],
                             "state": payload["state"], "original_bytes": len(message["content"].encode("utf-8"))})
    cursor = owning_branch(store, head_id)
    lineage = {node["id"] for node in nodes} | {base_id}
    parent = store.links(base_id)["parent"]
    while parent is not None:
        lineage.add(parent)
        parent = store.links(parent)["parent"]
    return {"base_context_id": base_id, "head_context_id": head_id,
            "file_changes": [{**change, "touches": touches[change["path"]]} for change in store.tree_diff(base, tree)],
            "touches": dict(sorted(touches.items())), "covered_failures": failures,
            "attestations": _latest_receipts(store, cursor, tree, lineage)}


def fold_epoch(store, context_id):
    with store.db:
        store.db.execute("UPDATE context_branches SET head=head WHERE head=?", (context_id,))
        branch = store.branch_at(context_id)
        cursor = branch.branch_id
        progress = store.execution(cursor)
        view = store.db.execute("SELECT root FROM context_views WHERE cursor=?", (cursor,)).fetchone()
        if not view or branch.state != "RUNNING" or not progress or progress["phase"] != "READY":
            raise ContextNotReady("fold_epoch requires a composed view at RUNNING/READY")
        tree = store.node_tree(context_id)
        prior = store.db.execute("SELECT attestation FROM context_epoch_folds WHERE checkpoint_context=?", (context_id,)).fetchone()
        receipts = store.db.execute("SELECT id FROM context_attestations WHERE branch=? AND tree_id=? ORDER BY rowid DESC", (cursor, tree))
        key = prior[0] if prior else next((key for (key,) in receipts
            if attestation.status(store, key, tree)["status"] == "VALID"), None)
        if key is None or attestation.status(store, key, tree)["status"] != "VALID":
            raise ValueError("fold_epoch requires a VALID attestation on the head tree")
        if not prior:
            store.db.execute("INSERT INTO context_epoch_folds VALUES (?, ?, ?, ?)", (cursor, context_id, key, tree))
        return {**causal_ledger(store, view[0], context_id), "checkpoint_context_id": context_id,
                "attestation_id": key, "tree_id": tree}


def _exchanges(parts):
    pending = {}
    for message, origin in parts:
        if message["role"] == "assistant":
            pending = {call["id"]: call["function"] for call in message.get("tool_calls", [])}
        elif message["role"] == "tool":
            call = pending.pop(message.get("tool_call_id"), None)
            if call is None or not isinstance(message.get("content"), str):
                continue
            try:
                payload = json.loads(message["content"])
            except ValueError:
                continue
            if isinstance(payload, dict):
                yield message, origin, call, payload


def _reason(call, payload, size, hashes, lineage, cursor):
    if payload.get("state") in {"FAILED", "TIMEOUT"}:
        return "covered_execution_failure"
    if payload.get("state") != "SUCCEEDED":
        return None
    if call["name"] == "read_file":
        try:
            args = json.loads(call["arguments"])
            path = PurePosixPath(args["path"]).as_posix()
        except (KeyError, TypeError, ValueError):
            return None
        value = payload.get("value")
        if not isinstance(value, dict) or not isinstance(value.get("text"), str):
            return None
        sha = value.get("sha256")
        in_workspace = args.get("branch_id") in {"current", cursor} or args.get("context_id") in lineage
        if in_workspace and sha and len(value["text"].encode("utf-8")) > 256 and hashes.get(path) != sha:
            return "read_file_version_replaced"
    elif payload.get("returncode") == 0 and payload.get("cleanup") == "DONE" and size > 512:
        if call["name"] not in {"read_context", "read_handoff", "workspace_diff", "list_sources", "grep_files", "glob_files"}:
            return "covered_command_output"
    return None


def latest(store, cursor):
    return store.db.execute(
        "SELECT checkpoint_context, attestation, tree_id FROM context_epoch_folds WHERE cursor=? ORDER BY rowid DESC LIMIT 1",
        (cursor,)).fetchone()


def project(store, cursor, groups, parts, root):
    fold = latest(store, cursor)
    if not fold:
        return parts
    checkpoint, receipt, tree = fold
    nodes = [context_id for context_id, _, _ in reversed(groups)]
    if checkpoint not in nodes:
        return parts
    lineage = {root, *nodes[:nodes.index(checkpoint) + 1]}
    hashes = {item["path"]: item["sha256"] for item in snapshots.entries_for(store, tree)}
    replacements = {}
    for message, origin, call, payload in _exchanges(parts):
        node, index = origin["context_id"], origin.get("message_index")
        if node not in lineage:
            break
        size = len(message["content"].encode("utf-8"))
        reason = _reason(call, payload, size, hashes, lineage, cursor)
        if reason:
            replacements[node, index] = {**message, "content": encode({
                "folded_old_generation": True, "reason": reason, "checkpoint_context_id": checkpoint,
                "attestation_id": receipt, "original_bytes": size,
                "read_context": {"context_id": node, "message_index": index}})}
    return [(replacements.get((origin["context_id"], origin.get("message_index")), message), origin)
            for message, origin in parts]


def pending_regime(store, cursor, head):
    fold = latest(store, cursor)
    if not fold:
        return False
    checkpoint = fold[0]
    while head is not None and head != checkpoint:
        node = store.node(head)
        if any(message["role"] in {"assistant", "tool"} for message in node["messages"]):
            return False
        head = node["parent"]
    return head == checkpoint
