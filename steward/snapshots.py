"""Content-addressed workspace snapshots, backed by the Rust kernel bridge.

The Python layer keeps only path/ignore helpers for tests and tool ergonomics.
All snapshot storage, SHA-256, zlib, Bonsai delta encoding and SQL live in the
Rust kernel; every function here forwards to a ``KernelBridge``.
"""
from __future__ import annotations

import base64
import os
from pathlib import Path, PurePosixPath
import shutil
import time
from typing import Iterable, Sequence

from . import overlay, telemetry
from .bridge import KernelBridge
from .config import sensitive_paths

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


def ignore_patterns(workspace: str | os.PathLike[str]) -> tuple[str, ...]:
    """Return the kernel's ordered, workspace-relative ignore patterns."""
    with KernelBridge(":memory:") as kernel:
        return tuple(kernel.request("ignore_patterns", workspace_dir=str(workspace)))


def is_ignored(relative: str, patterns: Sequence[str], *, is_dir: bool = False) -> bool:
    with KernelBridge(":memory:") as kernel:
        return kernel.request("is_ignored", relative=relative, patterns=list(patterns), is_dir=is_dir)


def database_files(db: KernelBridge) -> set[Path]:
    """The database and its SQLite sidecars, which must never be snapshotted."""
    return {Path(path) for path in db.request("database_files")["files"]}


def sensitive_in_workspace(workspace: Path, *, protected: Iterable[str | os.PathLike[str]] = ()) -> set[Path]:
    """Combine sensitive paths and caller exclusions for delta preflight and capture."""
    root = workspace.resolve()
    sensitive = {path.resolve() for path in sensitive_paths()}
    if root in sensitive or not sensitive.isdisjoint(root.parents):
        raise ValueError(f"refusing to access a protected workspace: {root}")
    return {path for path in sensitive if path.is_relative_to(root)} | {root / path for path in protected}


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
    """Capture an immutable tree subject to the kernel's all-or-nothing workspace budget.

    The kernel also excludes the DB, sidecars and pool. Large repositories may
    opt in to higher file and inline-byte limits through Steward's environment.
    """
    t0 = time.perf_counter()
    try:
        result = db.request(
            "capture",
            workspace_dir=str(Path(workspace)),
            base_tree_id=base_tree_id,
            protected=[str(path) for path in sensitive_in_workspace(Path(workspace), protected=protected)],
        )
        return result["tree_id"]
    finally:
        telemetry.record_phase("snapshot_ms", (time.perf_counter() - t0) * 1000.0)


def merge_trees(db: KernelBridge, base_tree: str, slices: Sequence[tuple[int, str]]) -> dict:
    """Merge immutable slice trees against their common base, without a workspace."""
    t0 = time.perf_counter()
    try:
        return db.request("merge_trees", base_tree=base_tree,
                          slices=[{"slice": i, "tree_id": tree} for i, tree in slices])
    finally:
        telemetry.record_phase("snapshot_ms", (time.perf_counter() - t0) * 1000.0)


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


def read_bytes(db: KernelBridge, tree_id: str, path: str, max_bytes: int | None = None) -> bytes:
    """Read stored bytes only, never falling back to a live workspace."""
    result = db.request("read_bytes", tree_id=tree_id, path=path, max_bytes=max_bytes)
    if result["external"]:
        raise ValueError(f"file is external or too large ({result['size']} bytes): {path}")
    return base64.b64decode(result["data_b64"])


def grep_candidates(
    db: KernelBridge, tree_id: str, *, paths: Sequence[str] = (),
    literals: Sequence[str] = (), max_bytes: int | None = None,
) -> tuple[dict[str, str], list[tuple[str, str]]]:
    result = db.request("grep_candidates", tree_id=tree_id, paths=paths,
                        literals=literals, max_bytes=max_bytes)
    return result["blobs"], [(path, sha) for path, sha in result["files"]]


def changed_files(db: KernelBridge, base_tree: str | None,
                  head_tree: str | None) -> list[str]:
    """Sorted relative paths whose content or mode differs between two trees."""
    return db.request("changed_files", base_tree=base_tree, head_tree=head_tree)["files"]


def diff_batch(db: KernelBridge, base_tree: str | None, head_tree: str | None, *,
               paths: Sequence[str] = (), max_files: int | None = None,
               max_bytes: int | None = None, max_file_bytes: int | None = None) -> dict:
    """Return all changed paths and optionally bounded patches in requested order."""
    return db.request("diff_batch", base_tree=base_tree, head_tree=head_tree, paths=paths,
                      max_files=max_files, max_bytes=max_bytes, max_file_bytes=max_file_bytes)


def file_diff(db: KernelBridge, base_tree: str | None, head_tree: str | None,
              path: str) -> str:
    """Return the unified diff for one path between two immutable trees."""
    return db.request("file_diff", base_tree=base_tree, head_tree=head_tree,
                      path=path)["diff"]


def tree_diff(db: KernelBridge, base_tree: str | None, head_tree: str | None) -> str:
    """Return a standard unified diff between two immutable trees."""
    return db.request("tree_diff", base_tree=base_tree, head_tree=head_tree)["diff"]


def materialize(db: KernelBridge, tree_id: str, target: str | os.PathLike[str], *,
                paths: Sequence[str] | str | None = None, strict_external: bool = False) -> list[str]:
    """Write a full or sparse tree to disk; returns the relative paths written."""
    if paths is None:
        selected: list[str] = []
    elif isinstance(paths, str):
        selected = [normalise_path(paths)]
    else:
        selected = [normalise_path(path) for path in paths]
    return db.request("materialize", tree_id=tree_id, target=str(Path(target)),
                      paths=selected, strict_external=strict_external)["paths"]


def materialize_scratch(
    db: KernelBridge,
    tree_id: str,
    targets: Sequence[str | os.PathLike[str]],
    *,
    strict_external: bool = False,
    lower_workspace: str | os.PathLike[str] | None = None,
    lower_tree_id: str | None = None,
    share_deps: bool = True,
    protected: Iterable[str | os.PathLike[str]] = (),
) -> list[str]:
    """Fan out one snapshot into private disposable workspaces (zero-copy OverlayFS when available)."""
    if isinstance(targets, (str, bytes, os.PathLike)):
        raise ValueError('expected a sequence of scratch targets')
    target_paths = [Path(t) for t in targets]
    if lower_workspace is not None:
        eff_lower_tree = lower_tree_id
        if eff_lower_tree is None and overlay.overlay_mode() == "require":
            eff_lower_tree = capture(db, lower_workspace, protected=protected)
        if eff_lower_tree is not None:
            t_ovl = time.perf_counter()
            paths, used_overlay = overlay.mount_scratch_overlays(
                db,
                tree_id=tree_id,
                lower_workspace=Path(lower_workspace),
                lower_tree_id=eff_lower_tree,
                targets=target_paths,
                share_deps=share_deps,
                protected=protected,
                strict_external=strict_external,
            )
            if used_overlay:
                telemetry.record_phase("scratch_fork_ms", (time.perf_counter() - t_ovl) * 1000.0)
                telemetry.record_scratch_mount(len(target_paths), overlay=True)
                return paths
    t_cp = time.perf_counter()
    try:
        out = db.request('materialize_scratch', tree_id=tree_id, targets=[str(t) for t in target_paths],
                         strict_external=strict_external, timeout=max(db.timeout, 60 * len(target_paths)))["paths"]
        telemetry.record_scratch_mount(len(target_paths), overlay=False)
        return out
    finally:
        telemetry.record_phase("scratch_fork_ms", (time.perf_counter() - t_cp) * 1000.0)


def cleanup_scratch_workspace(path: str | os.PathLike[str], *, db: KernelBridge | None = None) -> None:
    target = Path(path)
    overlay.unmount_workspace(target, db=db, promote_upper=True)
    shutil.rmtree(target, ignore_errors=True)


def cleanup_scratch_root(root: str | os.PathLike[str], *, db: KernelBridge | None = None) -> None:
    target = Path(root)
    overlay.unmount_under(target, db=db)
    shutil.rmtree(target, ignore_errors=True)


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
