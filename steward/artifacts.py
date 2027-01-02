"""Off-Bonsai session deliverable staging and deterministic manifest hashing."""
from __future__ import annotations

import errno
import hashlib
import os
import stat
from contextlib import contextmanager
from pathlib import Path

from .paths import DIRECTORY_FLAGS, READ_FLAGS, absolute_parent

ARTIFACT_ENV = "STEWARD_ARTIFACT_DIR"
_CHUNK_BYTES = 1024 * 1024
_MIME_AND_KIND: dict[str, tuple[str, str]] = {
    ".png": ("image/png", "image"),
    ".jpg": ("image/jpeg", "image"),
    ".jpeg": ("image/jpeg", "image"),
    ".webp": ("image/webp", "image"),
    ".gif": ("image/gif", "image"),
    ".bmp": ("image/bmp", "image"),
    ".svg": ("image/svg+xml", "image"),
    ".mp4": ("video/mp4", "video"),
    ".webm": ("video/webm", "video"),
    ".mov": ("video/quicktime", "video"),
    ".mkv": ("video/x-matroska", "video"),
    ".avi": ("video/x-msvideo", "video"),
    ".wav": ("audio/wav", "audio"),
    ".mp3": ("audio/mpeg", "audio"),
    ".ogg": ("audio/ogg", "audio"),
    ".flac": ("audio/flac", "audio"),
    ".m4a": ("audio/mp4", "audio"),
    ".aac": ("audio/aac", "audio"),
    ".opus": ("audio/opus", "audio"),
    ".glb": ("model/gltf-binary", "model"),
    ".gltf": ("model/gltf+json", "model"),
    ".obj": ("model/obj", "model"),
    ".stl": ("model/stl", "model"),
    ".ply": ("application/x-ply", "model"),
    ".fbx": ("application/octet-stream", "model"),
    ".usd": ("model/vnd.usd", "model"),
    ".usda": ("model/vnd.usda", "model"),
    ".usdc": ("model/vnd.usdc", "model"),
    ".usdz": ("model/vnd.usdz+zip", "model"),
    ".blend": ("application/x-blender", "model"),
    ".pdf": ("application/pdf", "document"),
    ".md": ("text/markdown", "document"),
    ".txt": ("text/plain", "document"),
    ".html": ("text/html", "document"),
    ".json": ("application/json", "document"),
    ".csv": ("text/csv", "document"),
    ".zip": ("application/zip", "file"),
    ".tar": ("application/x-tar", "file"),
    ".gz": ("application/gzip", "file"),
}


@contextmanager
def open_artifact_dir(artifact_dir: Path, *, create: bool = False):
    """Open artifact_dir with every ancestor pinned (refusing any symlink along the path)."""
    path = Path(os.path.abspath(artifact_dir))
    try:
        with absolute_parent(path, create=create, mode=0o700) as (parent_fd, name):
            if create:
                try:
                    os.mkdir(name, 0o700, dir_fd=parent_fd)
                except FileExistsError:
                    pass
            fd = os.open(name, DIRECTORY_FLAGS, dir_fd=parent_fd)
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            raise PermissionError(f"refusing symlink artifact path: {artifact_dir}") from exc
        if exc.errno == errno.ENOTDIR:
            cur = Path(path.anchor)
            for part in path.parts[1:]:
                cur /= part
                if cur.is_symlink():
                    raise PermissionError(f"refusing symlink artifact path: {artifact_dir}") from exc
            raise PermissionError(f"artifact path is not a directory: {artifact_dir}") from exc
        raise
    try:
        yield fd
    finally:
        os.close(fd)


def ensure_artifact_dir(artifact_dir: Path) -> Path:
    with open_artifact_dir(artifact_dir, create=True):
        pass
    return artifact_dir


def _hash_fd(fd: int) -> tuple[int, str] | None:
    st0 = os.fstat(fd)
    if not stat.S_ISREG(st0.st_mode) or st0.st_nlink > 1:
        return None
    digest = hashlib.sha256()
    total = 0
    while chunk := os.read(fd, _CHUNK_BYTES):
        digest.update(chunk)
        total += len(chunk)
    st1 = os.fstat(fd)
    if (st1.st_dev, st1.st_ino, st1.st_size, st1.st_mtime_ns) != (
        st0.st_dev, st0.st_ino, st0.st_size, st0.st_mtime_ns
    ) or total != st0.st_size:
        return None
    return total, digest.hexdigest()


def snapshot_artifacts(artifact_dir: Path | None) -> dict[str, tuple[int, str]]:
    if artifact_dir is None:
        return {}
    out: dict[str, tuple[int, str]] = {}

    def _walk(dir_fd: int, prefix: str, depth: int) -> None:
        if depth > 16:
            return
        with os.scandir(dir_fd) as it:
            entries = sorted(it, key=lambda e: e.name)
        for entry in entries:
            name = entry.name
            if name.startswith(".") or name.endswith(".tmp"):
                continue
            rel = f"{prefix}/{name}" if prefix else name
            try:
                if entry.is_dir(follow_symlinks=False):
                    child_fd = os.open(name, DIRECTORY_FLAGS, dir_fd=dir_fd)
                    try:
                        _walk(child_fd, rel, depth + 1)
                    finally:
                        os.close(child_fd)
                elif entry.is_file(follow_symlinks=False):
                    ffd = os.open(name, READ_FLAGS, dir_fd=dir_fd)
                    try:
                        if hashed := _hash_fd(ffd):
                            out[rel] = hashed
                    finally:
                        os.close(ffd)
            except OSError:
                continue

    try:
        with open_artifact_dir(artifact_dir, create=False) as root_fd:
            _walk(root_fd, "", 0)
    except FileNotFoundError:
        return {}
    return out


def collect_deliverables(artifact_dir: Path | None,
                         baseline: dict[str, tuple[int, str]] | None = None) -> list[dict]:
    if artifact_dir is None:
        return []
    current = snapshot_artifacts(artifact_dir)
    items: list[dict] = []
    for rel in sorted(current, key=lambda s: s.encode("utf-8", "surrogateescape")):
        size, sha = current[rel]
        suffix = Path(rel).suffix.lower()
        mime, kind = _MIME_AND_KIND.get(suffix, ("application/octet-stream", "file"))
        updated = baseline is None or baseline.get(rel) != (size, sha)
        items.append({
            "name": rel,
            "path": str(artifact_dir / rel),
            "mimeType": mime,
            "bytes": size,
            "sha256": sha,
            "kind": kind,
            "updatedThisTurn": updated,
        })
    return items
