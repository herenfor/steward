"""Verified workspace copies for task handoff, without running commands or following symlinks."""
from __future__ import annotations

import hashlib
import shutil
import stat
from pathlib import Path
from fnmatch import fnmatchcase


EXCLUDED = frozenset({
    ".git", ".venv", "__pycache__", ".pytest_cache", "node_modules", ".mypy_cache",
    ".ruff_cache", "dist", "build", ".tox", ".nox",
})


def ignore_rules(root):
    path = root / ".stewardignore"
    if path.is_symlink():
        raise PermissionError(".stewardignore must not be a symlink")
    if not path.is_file():
        return ()
    return parse_rules(path.read_text(encoding="utf-8"))


def parse_rules(text):
    return tuple(line for raw in text.splitlines() if (line := raw.strip()) and not line.startswith("#"))


def ignored(path, rules):
    return path.as_posix() != ".stewardignore" and (
        any(part in EXCLUDED for part in path.parts)
        or any(fnmatchcase(path.as_posix(), rule) for rule in rules)
    )


def _raise(error):
    raise error


def files_under(root, rules, excluded=()):
    for directory, directories, names in root.walk(on_error=_raise, follow_symlinks=False):
        directories[:] = sorted(name for name in directories if not ignored((directory / name).relative_to(root), rules))
        for name in sorted([*directories, *names]):
            path = directory / name
            if path in excluded or ignored(path.relative_to(root), rules):
                continue
            info = path.lstat()
            if stat.S_ISLNK(info.st_mode):
                raise PermissionError("workspaces must not contain symlinks")
            if stat.S_ISDIR(info.st_mode):
                continue
            if not stat.S_ISREG(info.st_mode):
                raise ValueError("workspaces must contain only regular files and directories")
            yield path, info


def manifest(root):
    files = []
    for path, info in files_under(root, ignore_rules(root)):
        with path.open("rb") as stream:
            sha = hashlib.file_digest(stream, "sha256").hexdigest()
        files.append({"path": path.relative_to(root).as_posix(), "sha256": sha,
                      "size": info.st_size, "mode": info.st_mode & 0o777})
    return sorted(files, key=lambda item: item["path"])


def copy_workspace(source, target):
    rules = ignore_rules(source)
    shutil.copytree(source, target, dirs_exist_ok=True, symlinks=True,
        ignore=lambda directory, names: [name for name in names
            if ignored((Path(directory) / name).relative_to(source), rules)])


def copy_verified(source, target):
    before = manifest(source)
    copy_workspace(source, target)
    if manifest(source) != before or manifest(target) != before:
        raise ValueError("workspace changed during handoff; no task was transferred")
    return before
