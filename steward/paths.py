"""Resolve tool paths and pin directories for physical workspace I/O."""
import os
import stat
from contextlib import contextmanager
from dataclasses import dataclass, replace
from pathlib import Path

DIRECTORY_FLAGS = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
READ_FLAGS = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
VALID_PERMISSIONS = ("read-only", "read-only-exec", "workspace-write", "full-access")
DEFAULT_PERMISSIONS = "workspace-write"


def is_read_only_permission(value: str) -> bool:
    return value in ("read-only", "read-only-exec")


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


def _overlaps(a: Path, b: Path) -> bool:
    return a.is_relative_to(b) or b.is_relative_to(a)


def mount_read_roots(raw_roots, *, workspace=None, spill_dir=None, protected=(),
                     skip_overlapping_workspace=False) -> tuple[ReadMount, ...]:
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
        if workspace is not None and _overlaps(canon, workspace):
            if skip_overlapping_workspace:
                continue
            raise ValueError(f"read-only mount overlaps workspace: {canon}")
        if canon in mounts:
            continue
        if any(_overlaps(canon, p) for p in (*excluded, *mounts)):
            raise ValueError(f"read-only mount overlaps another mount, spill or protected path: {canon}")
        mounts[canon] = mount if isinstance(raw, ReadMount) else ReadMount(mount.alias, canon, _mount_index(canon))
    return tuple(mounts.values())


def mount_write_roots(raw_roots, *, workspace=None, spill_dir=None, store_root=None,
                      read_roots=(), protected=()) -> tuple[ReadMount, ...]:
    """Validate Off-Bonsai grants without creating directories or touching store state."""
    if not raw_roots:
        return ()
    if isinstance(raw_roots, (str, Path)):
        raise ValueError('write roots must be a sequence of directories')
    from . import config

    home = Path.home()
    state_parents = {home / '.local/state', config._configured_state_dir().parent}
    if local := os.environ.get('LOCALAPPDATA'):
        state_parents.add(Path(local))
    excluded = set(map(Path, protected)) | {p for p in (
        workspace, spill_dir, store_root, config._home_override(), config._store_override(),
        config.config_path().parent, config._configured_state_dir(), config._private_state_dir(),
        home / '.config/steward', home / '.config/steward-desk',
        home / '.ssh', home / '.gnupg', home / '.aws',
    ) if p is not None}
    excluded.update(Path('/') / name for name in
                    ('etc', 'usr', 'bin', 'sbin', 'lib', 'lib64', 'proc', 'sys', 'dev', 'boot'))
    if os.name == 'nt':
        system_drive = Path(os.environ.get('SystemDrive', 'C:') + '/')
        excluded.update(system_drive / name for name in ('Windows', 'Program Files', 'Program Files (x86)'))
    for parent in state_parents:
        excluded.add(parent / 'steward')  # Also deny an ancestor of a not-yet-created state directory.
        excluded.update(parent.glob('steward*'))
    excluded.update(p for m in read_roots for p in (m.alias, m.canon))
    excluded = {p.absolute() for p in excluded}
    excluded.update(p.resolve() for p in tuple(excluded))

    mounts = {}
    bound_paths = set()
    for raw in raw_roots:
        # A bound grant must not silently retarget if its alias has changed.
        if isinstance(raw, ReadMount):
            mount = raw
            if mount.canon.resolve(strict=True) != mount.canon:
                raise ValueError(f'writable mount is no longer canonical: {mount.canon}')
        else:
            path = Path(raw).expanduser()
            canon = path.resolve(strict=True)
            alias = Path(os.path.abspath(path))
            if '..' in path.parts and alias.resolve() != canon:
                raise ValueError(f'ambiguous symlink traversal in writable mount: {raw}')
            mount = ReadMount(alias, canon)
        if not mount.canon.is_dir():
            raise ValueError(f'not a directory: {mount.canon}')
        paths = (mount.canon, mount.alias)
        for path in paths:
            if path == Path(path.anchor) or any(_overlaps(path, p) for p in excluded):
                raise ValueError(f'writable mount overlaps workspace, read-only mount or protected path: {path}')
        if mount.canon in mounts:
            continue
        if any(_overlaps(path, p) for path in paths for p in bound_paths):
            raise ValueError(f'writable mount overlaps another writable mount: {mount.canon}')
        mounts[mount.canon] = mount
        bound_paths.update(paths)
    return tuple(mounts.values())


def validate_path_prepend(entries) -> tuple[Path, ...]:
    paths = tuple(Path(p) for p in entries)
    for p in paths:
        if (not p.is_absolute() or any(c in str(p) for c in ":\r\n\0")
                or p != p.resolve() or not p.is_dir()):
            raise ValueError(f"path_prepend requires canonical absolute directories: {p!r}")
    return paths


@dataclass(frozen=True)
class DeclaredTool:
    name: str
    description: str
    input_schema: dict
    read_only: bool = False
    timeout_ms: int = 120_000
    executable: str | None = None


@dataclass(frozen=True)
class DeclaredToolPack:
    name: str
    root: Path
    tools: tuple[DeclaredTool, ...] = ()


@dataclass(frozen=True)
class ExecutionPolicy:
    read_roots: tuple[ReadMount, ...] = ()
    path_prepend: tuple[Path, ...] = ()
    env: tuple[tuple[str, str], ...] = ()
    context_notes: tuple[str, ...] = ()
    workspace_exclusions: tuple[str, ...] = ()
    published_log_roots: tuple[Path, ...] = ()
    write_roots: tuple[ReadMount, ...] = ()
    tool_packs: tuple[DeclaredToolPack, ...] = ()
    artifact_dir: Path | None = None

    def __post_init__(self):
        if isinstance(self.workspace_exclusions, str) or isinstance(self.published_log_roots, str):
            raise ValueError('expected a sequence of paths, not a single string')
        relative = []
        for raw in self.workspace_exclusions:
            if not isinstance(raw, str) or not raw.strip() or "\\" in raw:
                raise ValueError(f"invalid workspace exclusion: {raw!r}")
            path = Path(raw).as_posix()
            validate_relative_parts(path)
            relative.append(path)
        roots = tuple(dict.fromkeys(Path(p) for p in self.published_log_roots))
        for root in roots:
            if not root.is_absolute() or root != root.resolve() or not root.is_dir():
                raise ValueError(f"published_log_roots requires canonical absolute directories: {root}")
        object.__setattr__(self, 'workspace_exclusions', tuple(dict.fromkeys(relative)))
        object.__setattr__(self, 'published_log_roots', roots)

    def protected_for(self, workspace: Path | None) -> set[Path]:
        """Bind exclusions to this workspace, or to virtual snapshot-relative names."""
        if workspace is None:
            return set(map(Path, self.workspace_exclusions))
        root = Path(workspace).resolve()
        return {root / name for name in self.workspace_exclusions} | {
            path for path in self.published_log_roots if path.is_relative_to(root)
        }

    def env_dict(self) -> dict[str, str]:
        return dict(self.env)

    def with_env(self, overrides=None) -> 'ExecutionPolicy':
        if not overrides:
            return self
        return replace(self, env=tuple({**self.env_dict(), **overrides}.items()))

    def validate_workspace(self, workspace: Path, *, spill_dir=None, store_root=None) -> None:
        root = Path(workspace).resolve()
        if any(root.is_relative_to(p) for p in self.published_log_roots):
            raise ValueError("workspace inside published log root")
        mount_read_roots(self.read_roots, workspace=root, protected=self.published_log_roots)
        mount_write_roots(self.write_roots, workspace=root, spill_dir=spill_dir, store_root=store_root,
                          read_roots=self.read_roots, protected=self.published_log_roots)

    def tool_options(self, env=None):
        """Compatibility for callers that still construct Tools via **options."""
        return dict(policy=self.with_env(env))


def make_execution_policy(*, read_roots=(), write_roots=(), path_prepend=(), env=None, context_notes=(),
                          workspace_exclusions=(), published_log_roots=(), store_root=None,
                          **mount_options) -> ExecutionPolicy:
    roots = mount_read_roots(read_roots, **mount_options)
    writable = mount_write_roots(write_roots, workspace=mount_options.get('workspace'),
                                 spill_dir=mount_options.get('spill_dir'), store_root=store_root,
                                 read_roots=roots, protected=(*mount_options.get('protected', ()), *published_log_roots))
    return ExecutionPolicy(read_roots=roots, write_roots=writable,
                           path_prepend=validate_path_prepend(path_prepend),
                           env=tuple((env or {}).items()), context_notes=tuple(context_notes),
                           workspace_exclusions=workspace_exclusions, published_log_roots=published_log_roots)
