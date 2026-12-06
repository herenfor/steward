"""Resolve tool paths and pin directories for physical workspace I/O."""
import os
from contextlib import contextmanager
from pathlib import Path, PurePosixPath

DIRECTORY_FLAGS = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
VALID_PERMISSIONS = ("read-only", "workspace-write", "full-access")
DEFAULT_PERMISSIONS = "workspace-write"


def normalise_permissions(value, *, default=DEFAULT_PERMISSIONS):
    if value is None or value == "":
        value = default
    if isinstance(value, str):
        value = value.strip().lower()
    if value not in VALID_PERMISSIONS:
        raise ValueError(f"invalid permissions: {value!r}; expected one of {', '.join(VALID_PERMISSIONS)}")
    return value


def workspace_relative(raw: str, workspace: Path | None) -> str:
    """Canonical tool and receipt path, relative to the same physical or snapshot root."""
    path = Path(raw.strip().replace("\\", "/"))
    if workspace is None:
        if path.is_absolute() or ".." in path.parts:
            raise ValueError("this view contains only snapshot-relative paths and session spill files")
        return path.as_posix()
    lexical = Path(os.path.abspath(workspace / path))
    if not lexical.is_relative_to(workspace):
        raise ValueError(f"path or symlink is outside workspace {workspace}: {raw}. "
                         "Use a file inside this workspace or start a session with --cwd at the intended repository.")
    cur = Path(path.anchor) if path.is_absolute() else workspace
    for part in (path.parts[1:] if path.is_absolute() else path.parts):
        if part in ("", "."):
            continue
        if part == "..":
            cur = cur.parent
            continue
        cur = cur / part
        if cur.is_symlink():
            raise ValueError(f"refusing to follow a symlink: {raw}")
    return lexical.relative_to(workspace).as_posix()


@contextmanager
def file_parent(root: int | Path, path: str, *, create: bool = False):
    """Pin the parent directory, refusing symlinks on every descent."""
    parts = PurePosixPath(path).parts
    fd = os.dup(root) if isinstance(root, int) else os.open(root, DIRECTORY_FLAGS)
    try:
        for part in parts[:-1]:
            if create:
                try:
                    os.mkdir(part, dir_fd=fd)
                except FileExistsError:
                    pass
            child = os.open(part, DIRECTORY_FLAGS, dir_fd=fd)
            os.close(fd)
            fd = child
        yield fd, parts[-1]
    finally:
        os.close(fd)


def absolute_parent(path: Path, *, create: bool = False):
    """Pin every component of a canonical absolute path, including its ancestors."""
    if not path.name:
        raise ValueError(f"not a file: {path}")
    return file_parent(path.anchor, path.relative_to(path.anchor).as_posix(), create=create)
