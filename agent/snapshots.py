"""Content addressed workspace evidence, committed with ContextStore nodes."""
import hashlib
import json
import os
import stat
import time
from pathlib import Path, PurePosixPath

from .artifacts import files_under, ignore_rules
from .packet import digest, encode

MAX_BLOB_BYTES = 2 * 1024 * 1024
CHECKPOINT_INTERVAL = 32
RACY_WINDOW_NS = 1_000_000_000


def initialize(store):
    store.db.executescript("""
        CREATE TABLE IF NOT EXISTS artifact_blobs (
            sha256 TEXT PRIMARY KEY, size INTEGER NOT NULL, content BLOB NOT NULL);
        CREATE TABLE IF NOT EXISTS artifact_trees (tree_id TEXT PRIMARY KEY, entries TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS context_node_trees (
            context TEXT PRIMARY KEY REFERENCES context_nodes(id),
            tree_id TEXT NOT NULL REFERENCES artifact_trees(tree_id));
        CREATE TABLE IF NOT EXISTS workspace_stat_cache (
            workspace TEXT, path TEXT, dev INTEGER, ino INTEGER, size INTEGER, mode INTEGER,
            mtime_ns INTEGER, ctime_ns INTEGER, sha256 TEXT, captured_ns INTEGER,
            PRIMARY KEY(workspace, path));
    """)
    _initialize_file_history(store)


def _initialize_file_history(store):
    def exists():
        return store.db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='context_file_changes'").fetchone()

    if exists():
        return
    with store.db:
        store.db.execute("BEGIN IMMEDIATE")
        if exists():
            return
        store.db.execute("""CREATE TABLE context_file_changes (
            context TEXT NOT NULL REFERENCES context_nodes(id), path TEXT NOT NULL,
            kind TEXT NOT NULL, old_sha256 TEXT, new_sha256 TEXT, PRIMARY KEY(context, path))""")
        store.db.execute("CREATE INDEX context_file_changes_path ON context_file_changes(path)")
        # Legacy nodes with snapshots can be indexed without reopening their workspaces.
        for context_id, current, parent in store.db.execute("""
                SELECT n.id, current.tree_id, parent.tree_id FROM context_node_trees current
                JOIN context_nodes n ON n.id=current.context
                LEFT JOIN context_node_trees parent ON parent.context=n.parent
                WHERE parent.tree_id IS NULL OR current.tree_id<>parent.tree_id"""):
            _index_changes(store, context_id, current, parent)


def _stat(info):
    return (info.st_dev, info.st_ino, info.st_size, info.st_mode, info.st_mtime_ns, info.st_ctime_ns)


def _scan(root, excluded):
    return sorted((path, _stat(info)) for path, info in files_under(root, ignore_rules(root), excluded))


def _read(path, expected):
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
        before = os.fstat(stream.fileno())
        if _stat(before) != expected:
            raise ValueError("workspace changed during snapshot capture")
        if before.st_size > MAX_BLOB_BYTES:
            sha, payload = hashlib.file_digest(stream, "sha256").hexdigest(), None
        else:
            payload = stream.read(MAX_BLOB_BYTES + 1)
            sha = hashlib.sha256(payload).hexdigest()
        if _stat(os.fstat(stream.fileno())) != expected or (payload is not None and len(payload) != before.st_size):
            raise ValueError("workspace changed during snapshot capture")
    return sha, payload


def database_files(store):
    database = store.db.execute("PRAGMA database_list").fetchone()[2]
    return {Path(database + suffix) for suffix in ("", "-journal", "-wal", "-shm")} if database else set()


def scan_entries(store, workspace, *, persist=False):
    root = Path(workspace)
    if root.is_symlink() or not root.is_dir():
        raise ValueError("snapshot workspace must be an existing regular directory")
    root = root.resolve()
    excluded = database_files(store)
    captured_ns = time.time_ns()
    cached = {row[0]: row[1:] for row in store.db.execute(
        "SELECT c.path, c.dev, c.ino, c.size, c.mode, c.mtime_ns, c.ctime_ns, c.sha256, c.captured_ns, "
        "b.sha256 IS NOT NULL FROM workspace_stat_cache c LEFT JOIN artifact_blobs b ON b.sha256=c.sha256 "
        "WHERE c.workspace=?", (str(root),))}
    files = _scan(root, excluded)
    entries, updates = [], []
    for path, before in files:
        relative = path.relative_to(root).as_posix()
        external = before[2] > MAX_BLOB_BYTES
        prior = cached.get(relative)
        if (prior and before == prior[:6] and before[4] + RACY_WINDOW_NS < prior[7]
                and (external or prior[8])):
            sha = prior[6]
        else:
            sha, payload = _read(path, before)
            if persist and payload is not None:
                store.db.execute("INSERT OR IGNORE INTO artifact_blobs VALUES (?, ?, ?)", (sha, len(payload), payload))
            updates.append((str(root), relative, *before, sha, captured_ns))
        entry = {"path": relative, "sha256": sha, "size": before[2], "mode": before[3] & 0o777}
        if external:
            entry["external"] = True
        entries.append(entry)
    if files != _scan(root, excluded):
        raise ValueError("workspace changed during snapshot capture")
    if persist:
        store.db.executemany("INSERT OR REPLACE INTO workspace_stat_cache VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", updates)
        store.db.executemany("DELETE FROM workspace_stat_cache WHERE workspace=? AND path=?",
                             ((str(root), path) for path in cached.keys() - {entry["path"] for entry in entries}))
    return sorted(entries, key=lambda entry: entry["path"])


def _load(store, tree_id):
    deltas = []
    while True:
        row = store.db.execute("SELECT entries FROM artifact_trees WHERE tree_id=?", (tree_id,)).fetchone()
        if row is None:
            raise KeyError(f"unknown artifact tree: {tree_id}")
        data = json.loads(row[0])
        if isinstance(data, list):
            entries = {entry["path"]: entry for entry in data}
            break
        deltas.append(data)
        if len(deltas) >= CHECKPOINT_INTERVAL:
            raise ValueError("artifact tree exceeds incremental depth limit")
        tree_id = data["base"]
    for delta in reversed(deltas):
        for path in delta["deletes"]:
            entries.pop(path, None)
        entries.update((entry["path"], entry) for entry in delta["upserts"])
    return entries, len(deltas)


def entries_for(store, tree_id):
    entries, _ = _load(store, tree_id)
    return [entries[path] for path in sorted(entries)]


def checkpoint(store, tree_id):
    """Shared content IDs may already exist as deltas. Promote them for new roots."""
    row = store.db.execute("SELECT json_type(entries) FROM artifact_trees WHERE tree_id=?", (tree_id,)).fetchone()
    if row != ("array",):
        store.db.execute("UPDATE artifact_trees SET entries=? WHERE tree_id=?",
                         (encode(entries_for(store, tree_id)), tree_id))
    return tree_id


def capture(store, workspace, *, parent_tree=None):
    return save_tree(store, scan_entries(store, workspace, persist=True), parent_tree=parent_tree)


def save_tree(store, entries, *, parent_tree=None):
    tree_id = digest(encode(entries))
    if tree_id == parent_tree:
        return tree_id
    existing = store.db.execute("SELECT 1 FROM artifact_trees WHERE tree_id=?", (tree_id,)).fetchone()
    base, depth = _load(store, parent_tree) if parent_tree else ({}, CHECKPOINT_INTERVAL)
    incremental = depth + 1 < CHECKPOINT_INTERVAL
    if existing:
        return tree_id if incremental else checkpoint(store, tree_id)
    data = entries
    if incremental:
        head = {entry["path"] for entry in entries}
        data = {"base": parent_tree, "depth": depth + 1,
                "upserts": [entry for entry in entries if base.get(entry["path"]) != entry],
                "deletes": sorted(base.keys() - head)}
    store.db.execute("INSERT INTO artifact_trees VALUES (?, ?)", (tree_id, encode(data)))
    return tree_id


def tree_for(store, context_id):
    row = store.db.execute("SELECT tree_id FROM context_node_trees WHERE context=?", (context_id,)).fetchone()
    return row[0] if row else None


def diff_entries(base, head):
    left = {entry["path"]: entry for entry in base}
    right = {entry["path"]: entry for entry in head}
    return [{"path": path, "kind": "added" if path not in left else "deleted" if path not in right else "modified",
             "old_sha256": left[path]["sha256"] if path in left else None,
             "new_sha256": right[path]["sha256"] if path in right else None}
            for path in sorted(left.keys() | right.keys()) if left.get(path) != right.get(path)]


def tree_diff(store, base_tree_id, head_tree_id):
    if base_tree_id == head_tree_id:
        return []
    return diff_entries(entries_for(store, base_tree_id) if base_tree_id else [],
                        entries_for(store, head_tree_id) if head_tree_id else [])


def bind(store, context_id, tree_id, parent_tree):
    store.db.execute("INSERT INTO context_node_trees VALUES (?, ?)", (context_id, tree_id))
    _index_changes(store, context_id, tree_id, parent_tree)


def _index_changes(store, context_id, tree_id, parent_tree):
    store.db.executemany("INSERT INTO context_file_changes VALUES (?, ?, ?, ?, ?)",
        ((context_id, change["path"], change["kind"], change["old_sha256"], change["new_sha256"])
         for change in tree_diff(store, parent_tree, tree_id)))


def relative_path(path):
    if not isinstance(path, str) or not path or "\0" in path:
        raise PermissionError("file path must stay within the captured tree")
    relative = PurePosixPath(path)
    if relative.is_absolute() or ".." in relative.parts or not relative.parts:
        raise PermissionError("file path must stay within the captured tree")
    return relative


def blob(store, entry):
    if entry.get("external"):
        raise ValueError(f"external snapshot file cannot be read or materialized: {entry['path']}")
    row = store.db.execute("SELECT content FROM artifact_blobs WHERE sha256=?", (entry["sha256"],)).fetchone()
    if row is None:
        raise ValueError(f"missing snapshot blob for {entry['path']}")
    return row[0]


def read_file(store, context_id, path):
    relative = relative_path(path).as_posix()
    tree = tree_for(store, context_id)
    if tree is None:
        raise ValueError("context has no immutable file snapshot")
    entries, _ = _load(store, tree)
    if relative not in entries:
        raise FileNotFoundError(path)
    entry = entries[relative]
    return blob(store, entry), {"tree_id": tree, "sha256": entry["sha256"], "blob_sha256": entry["sha256"]}


def materialize(store, tree_id, target, *, paths=None, clean=False):
    from .materialization import restore
    return restore(store, tree_id, target, paths=paths, clean=clean)
