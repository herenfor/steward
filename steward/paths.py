"""Resolve tool paths and pin directories for physical workspace I/O."""
import os
import stat
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

DIRECTORY_FLAGS = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
READ_FLAGS = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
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


def workspace_relative(raw: str, workspace: Path | None, *, snapshot_root: Path | None = None) -> str:
    """Canonical tool and receipt path, relative to the same physical or snapshot root."""
    cleaned = raw.strip().replace("\\", "/")
    path = Path(cleaned)
    if workspace is None:
        home_rel = cleaned == "~" or cleaned.startswith("~/")
        if snapshot_root is not None and (path.is_absolute() or home_rel):
            candidate = path.expanduser() if home_rel else path
            if candidate.is_relative_to(snapshot_root):
                parts: list[str] = []
                for part in candidate.relative_to(snapshot_root).parts:
                    if part in ("", "."):
                        continue
                    if part == "..":
                        if not parts:
                            raise ValueError("this view contains only snapshot-relative paths and session spill files")
                        parts.pop()
                    else:
                        parts.append(part)
                return "/".join(parts) if parts else "."
        if path.is_absolute() or ".." in path.parts or home_rel:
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


def validate_relative_parts(path: str) -> tuple[str, ...]:
    parts = tuple(path.split("/"))
    if any(p in ("", ".", "..") or "\0" in p for p in parts):
        raise ValueError(f"invalid relative file path: {path!r}")
    return parts


@contextmanager
def file_parent(root: int | Path, path: str, *, create: bool = False, mode: int = 0o777):
    """Pin the parent directory, refusing symlinks on every descent."""
    parts = validate_relative_parts(path)
    fd = os.dup(root) if isinstance(root, int) else os.open(root, DIRECTORY_FLAGS)
    try:
        for part in parts[:-1]:
            if create:
                try:
                    os.mkdir(part, mode, dir_fd=fd)
                except FileExistsError:
                    pass
            child = os.open(part, DIRECTORY_FLAGS, dir_fd=fd)
            os.close(fd)
            fd = child
        yield fd, parts[-1]
    finally:
        os.close(fd)


def absolute_parent(path: Path, *, create: bool = False, mode: int = 0o777):
    """Pin every component of a canonical absolute path, including its ancestors."""
    if not path.name:
        raise ValueError(f"not a file: {path}")
    return file_parent(path.anchor, path.relative_to(path.anchor).as_posix(), create=create, mode=mode)


@dataclass(frozen=True)
class ReadMount:
    alias: Path
    canon: Path
    index: str | None = None

    @classmethod
    def directory(cls, raw: str | Path):
        alias = Path(os.path.abspath(Path(raw).expanduser()))
        canon = alias.resolve(strict=True)
        if not canon.is_dir():
            raise ValueError(f"not a directory: {canon}")
        return cls(alias, canon)


@contextmanager
def open_directory(path, parent=None):
    fd = os.open(path, DIRECTORY_FLAGS, dir_fd=parent)
    try:
        yield fd
    finally:
        os.close(fd)


def _mount_index(root):
    with open_directory(root) as fd:
        for name in ("llms.txt", "INDEX.md"):
            try:
                index = os.open(name, READ_FLAGS, dir_fd=fd)
            except OSError:
                continue
            try:
                if stat.S_ISREG(os.fstat(index).st_mode):
                    return name
            finally:
                os.close(index)
    return None


def mount_read_roots(raw_roots, *, workspace=None, spill_dir=None, protected=(),
                     skip_overlapping_workspace=False) -> tuple[ReadMount, ...]:
    def overlaps(a, b):
        return a.is_relative_to(b) or b.is_relative_to(a)

    raw_roots = tuple(raw_roots)
    if not raw_roots:
        return ()
    workspace = Path(workspace).resolve() if workspace is not None else None
    excluded = {Path(p).resolve() for p in protected}
    if spill_dir is not None:
        excluded.add(Path(spill_dir).resolve())
    mounts = {}
    for raw in raw_roots:
        mount = raw if isinstance(raw, ReadMount) else ReadMount.directory(raw)
        canon = mount.canon
        if workspace is not None and overlaps(canon, workspace):
            if skip_overlapping_workspace:
                continue
            raise ValueError(f"read-only mount overlaps workspace: {canon}")
        if canon in mounts:
            continue
        if any(overlaps(canon, p) for p in (*excluded, *mounts)):
            raise ValueError(f"read-only mount overlaps another mount, spill or protected path: {canon}")
        mounts[canon] = mount if isinstance(raw, ReadMount) else ReadMount(mount.alias, canon, _mount_index(canon))
    return tuple(mounts.values())


def validate_path_prepend(entries) -> tuple[Path, ...]:
    paths = tuple(Path(p) for p in entries)
    for p in paths:
        if (not p.is_absolute() or any(c in str(p) for c in ":\r\n\0")
                or p != p.resolve() or not p.is_dir()):
            raise ValueError(f"path_prepend requires canonical absolute directories: {p!r}")
    return paths


@dataclass(frozen=True)
class ExecutionPolicy:
    read_roots: tuple[ReadMount, ...] = ()
    path_prepend: tuple[Path, ...] = ()
    env: tuple[tuple[str, str], ...] = ()
    context_notes: tuple[str, ...] = ()

    def env_dict(self) -> dict[str, str]:
        return dict(self.env)

    def validate_workspace(self, workspace: Path) -> None:
        mount_read_roots(self.read_roots, workspace=workspace)

    def tool_options(self, env=None):
        return dict(read_roots=self.read_roots, path_prepend=self.path_prepend, context_notes=self.context_notes,
                    env={**self.env_dict(), **(env or {})})


def make_execution_policy(*, read_roots=(), path_prepend=(), env=None, context_notes=(),
                          **mount_options) -> ExecutionPolicy:
    return ExecutionPolicy(mount_read_roots(read_roots, **mount_options), validate_path_prepend(path_prepend),
                           tuple((env or {}).items()), tuple(context_notes))
