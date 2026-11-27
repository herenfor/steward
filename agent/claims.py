"""File and constraint anchors for recorded claims."""
import json
import uuid

from . import attestation, snapshots
from .packet import encode


def initialize(store):
    store.db.execute("""CREATE TABLE IF NOT EXISTS context_claims (
        id TEXT PRIMARY KEY, context TEXT NOT NULL REFERENCES context_nodes(id),
        branch TEXT REFERENCES context_branches(id), claim TEXT NOT NULL,
        file_anchors TEXT NOT NULL, constraint_ids TEXT NOT NULL)""")
    store.db.execute("CREATE INDEX IF NOT EXISTS context_claims_context ON context_claims(context)")


def owning_branch(store, context_id):
    # A non-view fork's common base belongs to its original trajectory, not the fork.
    row = store.db.execute("""WITH RECURSIVE chains(cursor, node, base, distance) AS (
        SELECT id, head, base, 0 FROM context_branches
        UNION ALL
        SELECT cursor, n.parent, base, distance+1 FROM chains JOIN context_nodes n ON n.id=node
        WHERE node<>base AND n.parent IS NOT NULL
    )
    SELECT chains.cursor FROM chains LEFT JOIN context_views v ON v.cursor=chains.cursor
    WHERE node=? AND (node<>base OR v.root=node OR distance=0)
    ORDER BY distance, chains.cursor LIMIT 1""", (context_id,)).fetchone()
    return row[0] if row else None


def record(store, context_id, claim, *, files=(), constraints=()):
    if not isinstance(claim, str) or not claim.strip() or len(claim) > 1000:
        raise ValueError("claim must contain 1..1000 characters")
    if isinstance(files, (str, bytes)) or isinstance(constraints, (str, bytes)):
        raise ValueError("files and constraints must be sequences of anchors")
    files, constraints = tuple(files), tuple(constraints)
    if not files and not constraints:
        raise ValueError("claim requires at least one explicit anchor")
    with store.db:
        store.db.execute("UPDATE context_nodes SET id=id WHERE 0")
        store.links(context_id)
        branch = owning_branch(store, context_id)
        anchors, trees = [], {}
        for ref in files:
            if isinstance(ref, str):
                node, path = context_id, ref
            elif isinstance(ref, (tuple, list)) and len(ref) == 2 and isinstance(ref[0], str):
                node, path = ref
            else:
                raise ValueError("file anchor must be a path or (context_id, path)")
            path = snapshots.relative_path(path).as_posix()
            tree = store.node_tree(node)
            if tree is None:
                raise ValueError("file anchor requires an immutable snapshot")
            if tree not in trees:
                trees[tree] = {item["path"]: item["sha256"] for item in snapshots.entries_for(store, tree)}
            if path not in trees[tree]:
                raise FileNotFoundError(path)
            anchor = {"context_id": node, "path": path, "tree_id": tree, "sha256": trees[tree][path]}
            if anchor not in anchors:
                anchors.append(anchor)
        for constraint in constraints:
            store.links(constraint)
        inherited = attestation.constraints(store, branch) if branch else []
        key = uuid.uuid4().hex
        store.db.execute("INSERT INTO context_claims VALUES (?, ?, ?, ?, ?, ?)",
                         (key, context_id, branch, claim, encode(anchors), encode(sorted(set(constraints) | set(inherited)))))
    return key


def _card(row):
    key, context_id, branch, claim, files, constraints = row
    return {"id": key, "context_id": context_id, "branch_id": branch, "claim": claim,
            "file_anchors": json.loads(files), "constraint_ids": json.loads(constraints)}


def status(store, claim_id, *, current_tree_id=None, branch_id=None):
    row = store.db.execute("SELECT * FROM context_claims WHERE id=?", (claim_id,)).fetchone()
    if row is None:
        raise KeyError("unknown claim")
    return evaluate(store, _card(row), current_tree_id=current_tree_id, branch_id=branch_id)


def evaluate(store, card, *, current_tree_id=None, branch_id=None):
    scope = branch_id if branch_id is not None else card["branch_id"]
    if current_tree_id is None:
        head = store.branch(scope).head_id if scope else card["context_id"]
        current_tree_id = snapshots.tree_for(store, head)
    if card["file_anchors"]:
        hashes = {item["path"]: item["sha256"] for item in snapshots.entries_for(store, current_tree_id)} if current_tree_id else {}
        for anchor in card["file_anchors"]:
            if hashes.get(anchor["path"]) != anchor["sha256"]:
                return {"status": "STALE", "reason": "file_modified", "path": anchor["path"]}
    for context_id in card["constraint_ids"]:
        stale = (attestation.is_superseded(store, context_id, scope) if scope else store.db.execute(
            "SELECT 1 FROM context_edges WHERE target=? AND kind='SUPERSEDES'", (context_id,)).fetchone())
        if stale:
            return {"status": "STALE", "reason": "constraint_superseded", "context_id": context_id}
    return {"status": "VALID", "reason": None}


def for_context(store, context_id, *, include_root=True):
    store.links(context_id)
    if not store.db.execute("SELECT 1 FROM context_claims LIMIT 1").fetchone():
        return []
    roots = [context_id] if include_root else store.links(context_id)["sources"]
    cards = []
    for node in store.walk(roots):
        cards.extend(_card(row) for row in store.db.execute(
            "SELECT * FROM context_claims WHERE context=? ORDER BY rowid", (node["id"],)))
    return cards
