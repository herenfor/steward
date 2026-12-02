"""Content-addressed workspace snapshots, backed by the Rust kernel bridge.

The Python layer keeps only path/ignore helpers for tests and tool ergonomics.
All snapshot storage, SHA-256, zlib, Bonsai delta encoding and SQL live in the
Rust kernel; every function here forwards to a ``KernelBridge``.
"""
from __future__ import annotations

import fnmatch
import os
import re
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path, PurePosixPath
from typing import Iterable, Sequence

from .bridge import KernelBridge

DEFAULT_IGNORES = frozenset({".git", "node_modules", "target", "__pycache__", ".vite-temp", ".venv"})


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


# ---------------------------------------------------------------------------
# .gitignore / .stewardignore (pure helpers kept for tool/test compatibility)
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
# Bridge-backed snapshot API
# ---------------------------------------------------------------------------

def database_files(db: KernelBridge) -> set[Path]:
    """The database and its SQLite sidecars, which must never be snapshotted."""
    return {Path(path) for path in db.request("database_files")["files"]}


def workspace_files(workspace: str | os.PathLike[str], *,
                    protected: Iterable[str | os.PathLike[str]] = (),
                    db: KernelBridge | None = None) -> list[tuple[str, Path]]:
    """List regular, non-ignored files as ``(relative_path, absolute_path)``."""
    root = _workspace_root(workspace)
    owned = db is None
    kernel = KernelBridge(":memory:") if owned else db
    try:
        result = kernel.request(
            "workspace_files",
            workspace_dir=str(root),
            protected=[str(Path(path)) for path in protected],
        )
    finally:
        if owned:
            kernel.close()
    return [(relative, root / relative) for relative in result["files"]]


def capture(db: KernelBridge, workspace: str | os.PathLike[str], *,
            base_tree_id: str | None = None,
            protected: Iterable[str | os.PathLike[str]] = ()) -> str:
    """Capture the workspace as an immutable tree, reusing the Rust stat cache."""
    result = db.request(
        "capture",
        workspace_dir=str(Path(workspace)),
        base_tree_id=base_tree_id,
        protected=[str(Path(path)) for path in protected],
    )
    return result["tree_id"]


def race_base(db: KernelBridge, tree_id: str) -> str:
    """Filter legacy virtual environments from an immutable race baseline."""
    return db.request("race_base", tree_id=tree_id)["tree_id"]


def entries(db: KernelBridge, tree_id: str) -> list[dict]:
    """All entries of a tree, sorted by path."""
    return sorted(db.request("entries", tree_id=tree_id)["entries"],
                  key=lambda entry: entry["path"])


def list_files(db: KernelBridge, tree_id: str) -> list[str]:
    return sorted(db.request("list_files", tree_id=tree_id)["files"])


def read_text(db: KernelBridge, tree_id: str, path: str) -> str:
    """Read a stored text file without touching a physical workspace."""
    return db.request("read_text", tree_id=tree_id, path=path)["text"]


def changed_files(db: KernelBridge, base_tree: str | None,
                  head_tree: str | None) -> list[str]:
    """Sorted relative paths whose content or mode differs between two trees."""
    return db.request("changed_files", base_tree=base_tree, head_tree=head_tree)["files"]


def file_diff(db: KernelBridge, base_tree: str | None, head_tree: str | None,
              path: str) -> str:
    """Return the unified diff for one path between two immutable trees."""
    return db.request("file_diff", base_tree=base_tree, head_tree=head_tree,
                      path=path)["diff"]


def tree_diff(db: KernelBridge, base_tree: str | None, head_tree: str | None) -> str:
    """Return a standard unified diff between two immutable trees."""
    return db.request("tree_diff", base_tree=base_tree, head_tree=head_tree)["diff"]


def materialize(db: KernelBridge, tree_id: str, target: str | os.PathLike[str], *,
                paths: Sequence[str] | str | None = None) -> list[str]:
    """Write a full or sparse tree to disk; returns the relative paths written."""
    if paths is None:
        selected: list[str] = []
    elif isinstance(paths, str):
        selected = [normalise_path(paths)]
    else:
        selected = [normalise_path(path) for path in paths]
    return db.request("materialize", tree_id=tree_id, target=str(Path(target)),
                      paths=selected)["paths"]


def tree_stats(db: KernelBridge) -> dict:
    """Objective storage statistics for the snapshot graph."""
    stats = db.request("tree_stats")
    return {
        "trees": stats["trees"],
        "tree_json_bytes": stats["tree_json_bytes"],
        "keyframes": stats["keyframes"],
        "deltas": stats["deltas"],
        "keyframe_bytes": stats["keyframe_bytes"],
        "delta_bytes": stats["delta_bytes"],
        "blobs": stats["blobs"],
        "blob_raw_bytes": stats["blob_bytes"],
        "blob_stored_bytes": stats["stored_bytes"],
        "stat_cache_rows": stats["cached_paths"],
        "workspaces": stats["cached_workspaces"],
    }
