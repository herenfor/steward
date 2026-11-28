"""Content-addressed workspace snapshots.

One immutable tree per capture.  Files are stored by SHA-256 in
``artifact_blobs`` (zlib-compressed above 4 KiB, hashed-only above 2 MiB),
and trees are stored as a 32-step keyframe + delta chain in
``artifact_trees``.  A one-second racy-clean stat cache avoids re-reading
unchanged files without ever trusting a same-second rewrite.

The public API is deliberately small: ``capture``, ``read_text``,
``list_files``, ``tree_diff``, ``changed_files``, ``materialize`` and
``tree_stats``.  No caller needs to know whether a tree is a keyframe or a
delta.
"""
from __future__ import annotations

import difflib
import fnmatch
import hashlib
import json
import os
import re
import sqlite3
import stat
import tempfile
import time
import zlib
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path, PurePosixPath
from typing import Iterable, Sequence

MAX_BLOB_BYTES = 2 * 1024 * 1024
COMPRESS_THRESHOLD = 4 * 1024
CHECKPOINT_INTERVAL = 32
RACY_WINDOW_NS = 1_000_000_000
DEFAULT_IGNORES = frozenset({".git", "node_modules", "target", "__pycache__", ".vite-temp"})


# ---------------------------------------------------------------------------
# Schema and path helpers
# ---------------------------------------------------------------------------

def ensure_schema(db: sqlite3.Connection) -> None:
    """Create snapshot tables and enable WAL/busy-timeout on a real database."""
    db.execute("PRAGMA busy_timeout=5000")
    try:
        db.execute("PRAGMA journal_mode=WAL")
    except sqlite3.DatabaseError:
        # In-memory and read-only databases cannot use WAL; the rest still works.
        pass
    db.execute("PRAGMA foreign_keys=ON")
    db.executescript("""
        CREATE TABLE IF NOT EXISTS artifact_blobs (
            sha256 TEXT PRIMARY KEY,
            size INTEGER NOT NULL,
            compressed INTEGER NOT NULL DEFAULT 0,
            content BLOB NOT NULL
        );
        CREATE TABLE IF NOT EXISTS artifact_trees (
            tree_id TEXT PRIMARY KEY,
            entries TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS workspace_stat_cache (
            workspace TEXT NOT NULL,
            path TEXT NOT NULL,
            dev INTEGER NOT NULL,
            ino INTEGER NOT NULL,
            size INTEGER NOT NULL,
            mode INTEGER NOT NULL,
            mtime_ns INTEGER NOT NULL,
            ctime_ns INTEGER NOT NULL,
            sha256 TEXT NOT NULL,
            captured_ns INTEGER NOT NULL,
            PRIMARY KEY (workspace, path)
        );
    """)


def database_files(db: sqlite3.Connection) -> set[Path]:
    """The database and its SQLite sidecars, which must never be snapshotted."""
    result: set[Path] = set()
    for row in db.execute("PRAGMA database_list"):
        file = row[2]
        if not file:
            continue
        base = Path(file)
        if not base.is_absolute():
            base = Path.cwd() / base
        base = base.resolve()
        result.update({base, Path(str(base) + "-wal"),
                       Path(str(base) + "-shm"), Path(str(base) + "-journal")})
    return result


def normalise_path(path: str) -> str:
    """Return a safe POSIX relative path, rejecting traversal and absolutes."""
    if not isinstance(path, str) or not path.strip():
        raise ValueError("path must be a non-empty string")
    text = path.strip().replace("\\", "/")
    while text.startswith("./"):
        text = text[2:]
    pure = PurePosixPath(text)
    if pure.is_absolute() or not pure.parts:
        raise ValueError(f"invalid relative path: {path!r}")
    if any(part in ("", ".", "..") for part in pure.parts):
        raise ValueError(f"invalid relative path: {path!r}")
    return pure.as_posix()


def _workspace_root(workspace: str | os.PathLike[str]) -> Path:
    root = Path(workspace)
    if root.is_symlink():
        raise ValueError("snapshot workspace must not be a symlink")
    try:
        root = root.resolve(strict=True)
    except OSError as exc:
        raise ValueError(f"snapshot workspace does not exist: {workspace}") from exc
    if not root.is_dir():
        raise ValueError("snapshot workspace must be a directory")
    return root


def _stat_tuple(info: os.stat_result) -> tuple[int, int, int, int, int, int]:
    return (info.st_dev, info.st_ino, info.st_size, info.st_mode,
            info.st_mtime_ns, info.st_ctime_ns)


def _excluded_paths(root: Path, protected: Iterable[str | os.PathLike[str]]) -> set[str]:
    result: set[str] = set()
    for item in protected:
        path = Path(item)
        if not path.is_absolute():
            path = root / path
        result.add(str(path.resolve()))
    return result


# ---------------------------------------------------------------------------
# .gitignore / .stewardignore
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class _IgnoreRule:
    pattern: str
    negated: bool
    dir_only: bool
    anchored: bool


def _read_ignore_file(path: Path) -> list[str]:
    try:
        if path.is_symlink() or not path.is_file():
            return []
        return path.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return []


def ignore_patterns(workspace: str | os.PathLike[str]) -> tuple[str, ...]:
    """Read ``.gitignore`` then ``.stewardignore``; the latter wins on a tie."""
    root = _workspace_root(workspace)
    patterns: list[str] = []
    for name in (".gitignore", ".stewardignore"):
        for line in _read_ignore_file(root / name):
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            if line.startswith("\\#") or line.startswith("\\!"):
                line = line[1:]
            line = line.replace("\\", "/")
            while line.startswith("./"):
                line = line[2:]
            if line:
                patterns.append(line)
    return tuple(patterns)


@lru_cache(maxsize=1024)
def _parse_rule(raw: str) -> _IgnoreRule | None:
    text = raw.strip()
    if not text or text.startswith("#"):
        return None
    negated = False
    if text.startswith("\\#") or text.startswith("\\!"):
        text = text[1:]
    elif text.startswith("!"):
        negated = True
        text = text[1:]
    text = text.replace("\\", "/")
    while text.startswith("./"):
        text = text[2:]
    dir_only = text.endswith("/")
    text = text.rstrip("/")
    anchored = text.startswith("/")
    text = text.lstrip("/")
    if not text:
        return None
    if "/" in text:
        anchored = True
    return _IgnoreRule(text, negated, dir_only, anchored)


def _parse_rules(patterns: Sequence[str]) -> tuple[_IgnoreRule, ...]:
    rules: list[_IgnoreRule] = []
    for pattern in patterns:
        rule = _parse_rule(pattern)
        if rule is not None:
            rules.append(rule)
    return tuple(rules)


def _translate_segment(segment: str) -> str:
    """Translate one path segment; ``*`` and ``?`` never cross ``/``."""
    out: list[str] = []
    index = 0
    while index < len(segment):
        char = segment[index]
        if char == "*":
            out.append("[^/]*")
        elif char == "?":
            out.append("[^/]")
        elif char == "[":
            end = index + 1
            if end < len(segment) and segment[end] in "!^":
                end += 1
            if end < len(segment) and segment[end] == "]":
                end += 1
            while end < len(segment) and segment[end] != "]":
                end += 1
            if end >= len(segment):
                out.append("\\[")
            else:
                body = segment[index + 1:end]
                if body.startswith("!"):
                    body = "^" + body[1:]
                elif body.startswith("^"):
                    body = "\\" + body
                out.append("[" + body.replace("\\", "\\\\") + "]")
                index = end
        else:
            out.append(re.escape(char))
        index += 1
    return "".join(out)


@lru_cache(maxsize=512)
def _glob_regex(pattern: str) -> re.Pattern[str]:
    segments = pattern.split("/")
    pieces: list[str] = []
    for position, segment in enumerate(segments):
        last = position == len(segments) - 1
        if segment == "**":
            pieces.append(".*" if last else "(?:[^/]+/)*")
            continue
        pieces.append(_translate_segment(segment))
        if not last:
            pieces.append("/")
    return re.compile("^" + "".join(pieces) + "$")


def _match_rule(rule: _IgnoreRule, relative: str, is_dir: bool) -> bool:
    if rule.dir_only and not is_dir:
        return False
    if rule.anchored:
        return bool(_glob_regex(rule.pattern).match(relative))
    return fnmatch.fnmatchcase(relative.rsplit("/", 1)[-1], rule.pattern)


def _is_ignored(relative: str, rules: Sequence[_IgnoreRule], *, is_dir: bool = False) -> bool:
    """Last-match-wins matching against the path and each ancestor directory."""
    parts = PurePosixPath(relative).parts
    if not parts:
        return False
    if any(part in DEFAULT_IGNORES for part in parts):
        return True
    candidates: list[tuple[str, bool]] = [
        ("/".join(parts[:index]), True) for index in range(1, len(parts))
    ]
    candidates.append((relative, is_dir))
    ignored = False
    for rule in rules:
        if any(_match_rule(rule, candidate, candidate_is_dir)
               for candidate, candidate_is_dir in candidates):
            ignored = not rule.negated
    return ignored


def is_ignored(relative: str, patterns: Sequence[str], *, is_dir: bool = False) -> bool:
    """Match a relative POSIX path using gitignore last-match-wins semantics."""
    return _is_ignored(relative, _parse_rules(patterns), is_dir=is_dir)


def _may_reinclude(relative: str, rules: Sequence[_IgnoreRule]) -> bool:
    """True when a ``!`` rule could match this directory or one of its descendants."""
    for rule in rules:
        if not rule.negated:
            continue
        pattern = rule.pattern
        if not rule.anchored:
            return True
        if pattern == relative or pattern.startswith(relative + "/"):
            return True
        if relative.startswith(pattern.rstrip("/") + "/"):
            return True
        if "**" in pattern:
            prefix = pattern.split("**", 1)[0].rstrip("/")
            if (not prefix or prefix == relative
                    or prefix.startswith(relative + "/")
                    or relative.startswith(prefix + "/")):
                return True
    return False


# ---------------------------------------------------------------------------
# Scanning and blob storage
# ---------------------------------------------------------------------------

def _scan(root: Path, patterns: Sequence[str], excluded: set[str],
          tracked: Iterable[str] = ()) -> list[tuple[Path, tuple[int, int, int, int, int, int]]]:
    rules = _parse_rules(patterns)
    tracked_paths = set(tracked)
    tracked_dirs: set[str] = set()
    for path in tracked_paths:
        parts = path.split("/")
        for index in range(1, len(parts)):
            tracked_dirs.add("/".join(parts[:index]))
    found: list[tuple[Path, tuple[int, int, int, int, int, int]]] = []
    for directory, dirnames, filenames in os.walk(root, topdown=True, followlinks=False):
        dirnames.sort()
        filenames.sort()
        current = Path(directory)
        relative_dir = current.relative_to(root).as_posix()
        kept: list[str] = []
        for name in dirnames:
            path = current / name
            relative = name if relative_dir == "." else f"{relative_dir}/{name}"
            if path.is_symlink():
                continue
            if relative in tracked_dirs:
                kept.append(name)
                continue
            default_ignored = any(part in DEFAULT_IGNORES
                                  for part in PurePosixPath(relative).parts)
            if default_ignored:
                continue
            if _is_ignored(relative, rules, is_dir=True):
                if _may_reinclude(relative, rules):
                    kept.append(name)
                continue
            kept.append(name)
        dirnames[:] = kept
        for name in filenames:
            path = current / name
            relative = name if relative_dir == "." else f"{relative_dir}/{name}"
            if _is_ignored(relative, rules) and relative not in tracked_paths:
                continue
            try:
                info = path.lstat()
            except OSError:
                continue
            if not stat.S_ISREG(info.st_mode):
                continue
            if str(path.absolute()) in excluded:
                continue
            found.append((path, _stat_tuple(info)))
    found.sort(key=lambda item: item[0].relative_to(root).as_posix())
    return found


def workspace_files(workspace: str | os.PathLike[str], *,
                    protected: Iterable[str | os.PathLike[str]] = ()) -> list[tuple[str, Path]]:
    """List regular, non-ignored files as ``(relative_path, absolute_path)``."""
    root = _workspace_root(workspace)
    files = _scan(root, ignore_patterns(root), _excluded_paths(root, protected))
    return [(path.relative_to(root).as_posix(), path) for path, _ in files]


def _read_file(path: Path, expected: tuple[int, int, int, int, int, int]) -> tuple[str, bytes | None]:
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | getattr(os, "O_CLOEXEC", 0))
    with os.fdopen(fd, "rb") as stream:
        before = os.fstat(stream.fileno())
        if _stat_tuple(before) != expected:
            raise ValueError(f"workspace changed during snapshot capture: {path}")
        if before.st_size > MAX_BLOB_BYTES:
            sha = hashlib.file_digest(stream, "sha256").hexdigest()
            payload: bytes | None = None
        else:
            payload = stream.read(MAX_BLOB_BYTES + 1)
            sha = hashlib.sha256(payload).hexdigest()
        after = os.fstat(stream.fileno())
        if _stat_tuple(after) != expected:
            raise ValueError(f"workspace changed during snapshot capture: {path}")
        if payload is not None and len(payload) != before.st_size:
            raise ValueError(f"workspace changed during snapshot capture: {path}")
    return sha, payload


def _blob_exists(db: sqlite3.Connection, sha256: str) -> bool:
    return db.execute("SELECT 1 FROM artifact_blobs WHERE sha256=?", (sha256,)).fetchone() is not None


def _store_blob(db: sqlite3.Connection, sha256: str, payload: bytes | None) -> None:
    if payload is None:
        return
    compressed = len(payload) > COMPRESS_THRESHOLD
    content = zlib.compress(payload, 6) if compressed else payload
    db.execute("INSERT OR IGNORE INTO artifact_blobs(sha256, size, compressed, content) VALUES (?, ?, ?, ?)",
               (sha256, len(payload), int(compressed), content))


def _load_blob(db: sqlite3.Connection, sha256: str) -> bytes:
    row = db.execute("SELECT size, compressed, content FROM artifact_blobs WHERE sha256=?", (sha256,)).fetchone()
    if row is None:
        raise KeyError(f"artifact blob is not stored: {sha256}")
    size, compressed, content = row
    data = zlib.decompress(content) if compressed else bytes(content)
    if len(data) != size:
        raise ValueError(f"artifact blob is corrupt: {sha256}")
    return data


# ---------------------------------------------------------------------------
# Tree encoding: keyframes and Bonsai deltas
# ---------------------------------------------------------------------------

def _tree_id(entries: list[dict]) -> str:
    payload = json.dumps(entries, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def _load_entries(db: sqlite3.Connection, tree_id: str | None) -> dict[str, dict]:
    if tree_id is None:
        return {}
    deltas: list[dict] = []
    current = tree_id
    for _ in range(CHECKPOINT_INTERVAL + 2):
        row = db.execute("SELECT entries FROM artifact_trees WHERE tree_id=?", (current,)).fetchone()
        if row is None:
            raise KeyError(f"unknown artifact tree: {current}")
        data = json.loads(row[0])
        if isinstance(data, list):
            entries = {entry["path"]: entry for entry in data}
            break
        if not isinstance(data, dict) or "base" not in data:
            raise ValueError("invalid artifact tree encoding")
        deltas.append(data)
        current = data["base"]
    else:
        raise ValueError("artifact tree exceeds incremental depth limit")
    for delta in reversed(deltas):
        for path in delta.get("deletes", []):
            entries.pop(path, None)
        for entry in delta.get("upserts", []):
            entries[entry["path"]] = entry
    return entries


def _tree_depth(db: sqlite3.Connection, tree_id: str) -> int:
    row = db.execute("SELECT entries FROM artifact_trees WHERE tree_id=?", (tree_id,)).fetchone()
    if row is None:
        raise KeyError(f"unknown artifact tree: {tree_id}")
    data = json.loads(row[0])
    if isinstance(data, list):
        return 0
    return int(data.get("depth", 0))


def capture(db: sqlite3.Connection, workspace: str | os.PathLike[str], *,
            base_tree_id: str | None = None,
            protected: Iterable[str | os.PathLike[str]] = ()) -> str:
    """Capture the workspace as an immutable tree, reusing the stat cache when safe.

    Returns ``base_tree_id`` unchanged when nothing changed, so a no-op step
    creates no new tree row.
    """
    ensure_schema(db)
    root = _workspace_root(workspace)
    patterns = ignore_patterns(root)
    excluded = _excluded_paths(root, protected) | {str(path) for path in database_files(db)}
    captured_ns = time.time_ns()

    cached: dict[str, tuple[int, int, int, int, int, int, str, int]] = {}
    for row in db.execute(
            "SELECT path, dev, ino, size, mode, mtime_ns, ctime_ns, sha256, captured_ns "
            "FROM workspace_stat_cache WHERE workspace=?", (str(root),)):
        cached[row[0]] = (row[1], row[2], row[3], row[4], row[5], row[6], row[7], row[8])

    base_entries = _load_entries(db, base_tree_id)
    tracked = set(base_entries)
    files = _scan(root, patterns, excluded, tracked)
    entries: list[dict] = []
    blobs: list[tuple[str, bytes | None]] = []
    updates: list[tuple] = []
    for path, info in files:
        relative = path.relative_to(root).as_posix()
        external = info[2] > MAX_BLOB_BYTES
        prior = cached.get(relative)
        reuse = bool(
            prior
            and info == prior[:6]
            and info[4] + RACY_WINDOW_NS < prior[7]
            and (external or _blob_exists(db, prior[6]))
        )
        if reuse:
            sha256 = prior[6]
        else:
            sha256, payload = _read_file(path, info)
            blobs.append((sha256, payload))
            updates.append((str(root), relative, *info, sha256, captured_ns))
        entry = {"path": relative, "sha256": sha256, "size": info[2],
                 "mode": stat.S_IMODE(info[3])}
        if external:
            entry["external"] = True
        entries.append(entry)

    if files != _scan(root, patterns, excluded, tracked):
        raise ValueError("workspace changed during snapshot capture")

    tree_id = _tree_id(entries)
    current_paths = {entry["path"] for entry in entries}
    with db:
        for sha256, payload in blobs:
            _store_blob(db, sha256, payload)
        if db.execute("SELECT 1 FROM artifact_trees WHERE tree_id=?", (tree_id,)).fetchone() is None:
            if base_tree_id is not None and _tree_depth(db, base_tree_id) + 1 < CHECKPOINT_INTERVAL:
                depth = _tree_depth(db, base_tree_id) + 1
                data = {
                    "base": base_tree_id,
                    "depth": depth,
                    "upserts": [entry for entry in entries if base_entries.get(entry["path"]) != entry],
                    "deletes": sorted(set(base_entries) - current_paths),
                }
            else:
                data = entries
            db.execute("INSERT INTO artifact_trees(tree_id, entries) VALUES (?, ?)",
                       (tree_id, json.dumps(data, ensure_ascii=False, separators=(",", ":"))))
        db.executemany(
            "INSERT OR REPLACE INTO workspace_stat_cache"
            "(workspace, path, dev, ino, size, mode, mtime_ns, ctime_ns, sha256, captured_ns) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", updates)
        db.executemany("DELETE FROM workspace_stat_cache WHERE workspace=? AND path=?",
                       ((str(root), path) for path in cached.keys() - current_paths))
    return tree_id


# ---------------------------------------------------------------------------
# Read-only snapshot API
# ---------------------------------------------------------------------------

def entries(db: sqlite3.Connection, tree_id: str) -> list[dict]:
    """All entries of a tree, sorted by path."""
    loaded = _load_entries(db, tree_id)
    return [loaded[path] for path in sorted(loaded)]


def list_files(db: sqlite3.Connection, tree_id: str) -> list[str]:
    return sorted(_load_entries(db, tree_id))


def read_text(db: sqlite3.Connection, tree_id: str, path: str) -> str:
    """Read a stored text file without touching a physical workspace."""
    relative = normalise_path(path)
    entry = _load_entries(db, tree_id).get(relative)
    if entry is None:
        raise FileNotFoundError(f"path not in snapshot: {relative}")
    if entry.get("external"):
        raise ValueError(f"file is external (too large to store): {relative}")
    try:
        return _load_blob(db, entry["sha256"]).decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ValueError(f"file is not valid UTF-8 text: {relative}") from exc


def _entry_data(db: sqlite3.Connection, entry: dict | None) -> bytes | None:
    if entry is None or entry.get("external"):
        return None
    return _load_blob(db, entry["sha256"])


def _diff_chunk(db: sqlite3.Connection, path: str, before: dict | None, after: dict | None) -> str:
    before_data = _entry_data(db, before)
    after_data = _entry_data(db, after)
    if (before is not None and after is not None
            and before["sha256"] == after["sha256"]):
        if before.get("mode") != after.get("mode"):
            return (f"--- base/{path}\n+++ head/{path}\n@@ mode @@\n"
                    f"-{before.get('mode', 0):04o}\n+{after.get('mode', 0):04o}\n")
        return ""
    if before is not None and before.get("external"):
        return f"External file base/{path} changed (content not stored, sha256 {before['sha256']})\n"
    if after is not None and after.get("external"):
        return f"External file head/{path} changed (content not stored, sha256 {after['sha256']})\n"
    left = before_data or b""
    right = after_data or b""
    if b"\0" in left or b"\0" in right:
        return f"Binary files base/{path} and head/{path} differ\n"
    fromfile = f"base/{path}" if before is not None else "/dev/null"
    tofile = f"head/{path}" if after is not None else "/dev/null"
    lines = list(difflib.unified_diff(
        left.decode("utf-8", errors="replace").splitlines(keepends=True),
        right.decode("utf-8", errors="replace").splitlines(keepends=True),
        fromfile=fromfile, tofile=tofile))
    if not lines:
        return ""
    text = "".join(lines)
    if not text.endswith("\n"):
        text += "\n"
    return text


def tree_diff(db: sqlite3.Connection, base_tree: str | None, head_tree: str | None) -> str:
    """Return a standard unified diff between two immutable trees."""
    if base_tree == head_tree:
        return ""
    before = _load_entries(db, base_tree)
    after = _load_entries(db, head_tree)
    chunks: list[str] = []
    for path in sorted(before.keys() | after.keys()):
        if before.get(path) == after.get(path):
            continue
        chunks.append(_diff_chunk(db, path, before.get(path), after.get(path)))
    return "".join(chunks)


def file_diff(db: sqlite3.Connection, base_tree: str | None, head_tree: str | None,
              path: str) -> str:
    """Return the unified diff for one path between two immutable trees."""
    relative = normalise_path(path)
    before = _load_entries(db, base_tree)
    after = _load_entries(db, head_tree)
    return _diff_chunk(db, relative, before.get(relative), after.get(relative))


def changed_files(db: sqlite3.Connection, base_tree: str | None, head_tree: str | None) -> list[str]:
    """Sorted relative paths whose content or mode differs between two trees."""
    if base_tree == head_tree:
        return []
    before = _load_entries(db, base_tree)
    after = _load_entries(db, head_tree)
    return sorted(path for path in before.keys() | after.keys()
                  if before.get(path) != after.get(path))


def _selected(relative: str, paths: Sequence[str] | str | None) -> bool:
    if paths is None:
        return True
    if isinstance(paths, str):
        paths = [paths]
    for item in paths:
        prefix = normalise_path(item)
        if relative == prefix or relative.startswith(prefix + "/"):
            return True
    return False


def _safe_destination(root: Path, relative: str) -> Path:
    pure = PurePosixPath(normalise_path(relative))
    destination = root.joinpath(*pure.parts)
    if destination.exists() and destination.is_symlink():
        raise ValueError(f"refusing to materialize over a symlink: {relative}")
    current = root
    for part in pure.parts[:-1]:
        current = current / part
        if current.exists() and current.is_symlink():
            raise ValueError(f"refusing to traverse a symlink: {relative}")
    destination.parent.mkdir(parents=True, exist_ok=True)
    return destination


def materialize(db: sqlite3.Connection, tree_id: str, target: str | os.PathLike[str], *,
                paths: Sequence[str] | str | None = None) -> list[str]:
    """Write a full or sparse tree to disk; returns the relative paths written."""
    destination_root = Path(target)
    if destination_root.is_symlink():
        raise ValueError("materialize target must not be a symlink")
    if destination_root.exists() and not destination_root.is_dir():
        raise ValueError("materialize target must be a directory")
    destination_root.mkdir(parents=True, exist_ok=True)
    all_entries = _load_entries(db, tree_id)
    written: list[str] = []
    for relative in sorted(all_entries):
        if not _selected(relative, paths):
            continue
        entry = all_entries[relative]
        if entry.get("external"):
            raise ValueError(f"cannot materialize external file: {relative}")
        data = _load_blob(db, entry["sha256"])
        destination = _safe_destination(destination_root, relative)
        fd, temporary = tempfile.mkstemp(prefix=".steward-", dir=destination.parent)
        try:
            with os.fdopen(fd, "wb") as stream:
                stream.write(data)
                stream.flush()
                os.fsync(stream.fileno())
            os.chmod(temporary, int(entry.get("mode", 0o644)))
            os.replace(temporary, destination)
        except BaseException:
            try:
                os.unlink(temporary)
            except OSError:
                pass
            raise
        written.append(relative)
    return written


def tree_stats(db: sqlite3.Connection) -> dict:
    """Objective storage statistics for the snapshot graph."""
    trees = db.execute(
        "SELECT COUNT(*), COALESCE(SUM(length(CAST(entries AS BLOB))), 0), "
        "COALESCE(SUM(CASE WHEN json_type(entries)='array' THEN 1 ELSE 0 END), 0), "
        "COALESCE(SUM(CASE WHEN json_type(entries)='array' THEN length(CAST(entries AS BLOB)) ELSE 0 END), 0), "
        "COALESCE(SUM(CASE WHEN json_type(entries)='array' THEN 0 ELSE length(CAST(entries AS BLOB)) END), 0) "
        "FROM artifact_trees").fetchone()
    blobs = db.execute(
        "SELECT COUNT(*), COALESCE(SUM(size), 0), COALESCE(SUM(length(content)), 0) "
        "FROM artifact_blobs").fetchone()
    cache = db.execute(
        "SELECT COUNT(*), COUNT(DISTINCT workspace) FROM workspace_stat_cache").fetchone()
    return {
        "trees": trees[0],
        "tree_json_bytes": trees[1],
        "keyframes": trees[2],
        "deltas": trees[0] - trees[2],
        "keyframe_bytes": trees[3],
        "delta_bytes": trees[4],
        "blobs": blobs[0],
        "blob_raw_bytes": blobs[1],
        "blob_stored_bytes": blobs[2],
        "stat_cache_rows": cache[0],
        "workspaces": cache[1],
    }
