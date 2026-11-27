"""Content-addressed workspace evidence, committed with ContextStore nodes."""
import hashlib
import json
import os
import stat
from pathlib import Path, PurePosixPath

from .artifacts import EXCLUDED
from .packet import digest, encode


def initialize(store):
    store.db.executescript("""
        CREATE TABLE IF NOT EXISTS artifact_blobs (
            sha256 TEXT PRIMARY KEY, size INTEGER NOT NULL, content BLOB NOT NULL);
        CREATE TABLE IF NOT EXISTS artifact_trees (tree_id TEXT PRIMARY KEY, entries TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS context_node_trees (
            context TEXT PRIMARY KEY REFERENCES context_nodes(id),
            tree_id TEXT NOT NULL REFERENCES artifact_trees(tree_id));
    """)


def _raise(error):
    raise error


def _scan(root, excluded):
    files = []
    for directory, directories, names in root.walk(on_error=_raise, follow_symlinks=False):
        directories[:] = sorted(name for name in directories if name not in EXCLUDED)
        for name in sorted([*directories, *(name for name in names if name not in EXCLUDED)]):
            path = directory / name
            if path in excluded:
                continue
            info = path.lstat()
            if stat.S_ISLNK(info.st_mode):
                raise PermissionError("snapshots must not contain symlinks")
            if stat.S_ISDIR(info.st_mode):
                continue
            if not stat.S_ISREG(info.st_mode):
                raise ValueError("snapshots must contain only regular files and directories")
            files.append((path, (info.st_dev, info.st_ino, info.st_size, info.st_mode, info.st_mtime_ns, info.st_ctime_ns)))
    return sorted(files)


def capture(store, workspace):
    root = Path(workspace)
    if root.is_symlink() or not root.is_dir():
        raise ValueError("snapshot workspace must be an existing regular directory")
    database = store.db.execute("PRAGMA database_list").fetchone()[2]
    excluded = {Path(database + suffix) for suffix in ("", "-journal", "-wal", "-shm")} if database else set()
    entries, files = [], _scan(root, excluded)
    for path, before in files:
        with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
            info = os.fstat(stream.fileno())
            if not stat.S_ISREG(info.st_mode):
                raise ValueError("snapshot file changed to a special file")
            payload = stream.read()
            after = os.fstat(stream.fileno())
        if before != (after.st_dev, after.st_ino, after.st_size, after.st_mode, after.st_mtime_ns, after.st_ctime_ns):
            raise ValueError("workspace changed during snapshot capture")
        sha = hashlib.sha256(payload).hexdigest()
        store.db.execute("INSERT OR IGNORE INTO artifact_blobs VALUES (?, ?, ?)", (sha, len(payload), payload))
        entries.append({"path": path.relative_to(root).as_posix(), "sha256": sha,
                        "size": len(payload), "mode": stat.S_IMODE(after.st_mode) & 0o777})
    if files != _scan(root, excluded):
        raise ValueError("workspace changed during snapshot capture")
    entries.sort(key=lambda entry: entry["path"])
    tree = digest(encode(entries))
    store.db.execute("INSERT OR IGNORE INTO artifact_trees VALUES (?, ?)", (tree, encode(entries)))
    return tree


def tree_for(store, context_id):
    row = store.db.execute("SELECT tree_id FROM context_node_trees WHERE context=?", (context_id,)).fetchone()
    return row[0] if row else None


def read_file(store, context_id, path):
    if not isinstance(path, str) or not path or PurePosixPath(path).is_absolute() or ".." in PurePosixPath(path).parts:
        raise PermissionError("snapshot file path must stay within the captured tree")
    tree = tree_for(store, context_id)
    if tree is None:
        raise ValueError("context has no immutable file snapshot")
    entries = json.loads(store.db.execute("SELECT entries FROM artifact_trees WHERE tree_id=?", (tree,)).fetchone()[0])
    entry = next((item for item in entries if item["path"] == PurePosixPath(path).as_posix()), None)
    if entry is None:
        raise FileNotFoundError(path)
    payload = store.db.execute("SELECT content FROM artifact_blobs WHERE sha256=?", (entry["sha256"],)).fetchone()[0]
    return payload, {"tree_id": tree, "sha256": entry["sha256"], "blob_sha256": entry["sha256"]}
