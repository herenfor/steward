"""Resolve tool paths and pin directories for physical workspace I/O."""
import os
from contextlib import contextmanager
from pathlib import Path, PurePosixPath

DIRECTORY_FLAGS = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)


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
    rel = lexical.relative_to(workspace)
    cur = workspace
    for part in rel.parts:
        cur = cur / part
        if cur.is_symlink():
            raise ValueError(f"refusing to follow a symlink: {raw}")
    return rel.as_posix()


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
