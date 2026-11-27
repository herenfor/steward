"""Verified workspace copies for task handoff, without running commands or following symlinks."""
from __future__ import annotations

import hashlib
import shutil


EXCLUDED = frozenset({".git", ".venv", "__pycache__", ".pytest_cache"})


def manifest(root):
    files = []
    for directory, directories, names in root.walk(follow_symlinks=False):
        directories[:] = sorted(name for name in directories if name not in EXCLUDED)
        for name in sorted([*directories, *(name for name in names if name not in EXCLUDED)]):
            path = directory / name
            if path.is_symlink():
                raise PermissionError("handoff workspaces must not contain symlinks")
            if path.is_dir():
                continue
            if not path.is_file():
                raise ValueError("handoff workspaces must contain only regular files and directories")
            checksum = hashlib.sha256()
            with path.open("rb") as stream:
                while chunk := stream.read(1024 * 1024):
                    checksum.update(chunk)
            files.append({"path": path.relative_to(root).as_posix(), "sha256": checksum.hexdigest(),
                          "size": path.stat().st_size, "mode": path.stat().st_mode & 0o777})
    return sorted(files, key=lambda item: item["path"])


def copy_verified(source, target):
    before = manifest(source)
    shutil.copytree(source, target, dirs_exist_ok=True, symlinks=True,
                    ignore=shutil.ignore_patterns(*EXCLUDED))
    if manifest(source) != before or manifest(target) != before:
        raise ValueError("workspace changed during handoff; no task was transferred")
    return before
