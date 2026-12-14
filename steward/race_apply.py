"""Apply an immutable tree delta to a live POSIX workspace."""
from __future__ import annotations

import hashlib
import json
import logging
import os
import shutil
import signal
import stat
import tempfile
import threading
from contextlib import contextmanager
from pathlib import Path, PurePosixPath
from typing import Callable, Iterable

from . import snapshots
from .bridge import KernelBridge

from .paths import DIRECTORY_FLAGS, file_parent


class WorkspaceConflict(ValueError):
    pass


def _conflict(path: str) -> WorkspaceConflict:
    return WorkspaceConflict(f"workspace conflict at {path!r}")


def _ancestors(path: str) -> list[str]:
    parts = PurePosixPath(path).parts
    return ["/".join(parts[:end]) for end in range(1, len(parts))]


def _stat(parent: int, name: str) -> os.stat_result | None:
    try:
        return os.stat(name, dir_fd=parent, follow_symlinks=False)
    except FileNotFoundError:
        return None


def _signature(info: os.stat_result) -> tuple[int, ...]:
    return (info.st_dev, info.st_ino, info.st_size, info.st_mode,
            info.st_mtime_ns, info.st_ctime_ns)


def _matches(parent: int, name: str, entry: dict) -> bool:
    before = _stat(parent, name)
    if (before is None or not stat.S_ISREG(before.st_mode)
            or stat.S_IMODE(before.st_mode) != entry["mode"]
            or before.st_size != entry["size"]):
        return False
    try:
        fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
    except FileNotFoundError:
        return False
    with os.fdopen(fd, "rb") as stream:
        if _signature(os.fstat(stream.fileno())) != _signature(before):
            return False
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
        after = _stat(parent, name)
        return (after is not None and _signature(after) == _signature(before)
                and digest == entry["sha256"])


@contextmanager
def _defer_sigint():
    """Defer interrupts through a file operation and its journal update."""
    if threading.current_thread() is not threading.main_thread():
        yield
        return
    previous = {}
    pending = []

    def remember(signum, frame):
        pending.append((signum, frame))

    try:
        for signum in (signal.SIGINT, signal.SIGTERM):
            handler = signal.getsignal(signum)
            if handler is None or handler == signal.SIG_IGN:
                continue
            previous[signum] = handler
            signal.signal(signum, remember)
        yield
    finally:
        for signum, handler in previous.items():
            signal.signal(signum, handler)
        for signum, frame in pending:
            handler = previous[signum]
            if callable(handler):
                handler(signum, frame)
            else:
                signal.raise_signal(signum)


def _placeholder(journal: int, name: str) -> None:
    fd = os.open(name, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600, dir_fd=journal)
    os.close(fd)


def _path_state(root: int, path: str) -> os.stat_result | None:
    try:
        with file_parent(root, path) as (parent, name):
            return _stat(parent, name)
    except FileNotFoundError:
        return None


def _preflight(root: int, base: dict[str, dict], removed: set[str], added: set[str]
               ) -> tuple[dict[str, os.stat_result], list[str]]:
    """Find topology changes and reject entries the candidate does not own."""
    for path in sorted(removed):
        try:
            with file_parent(root, path) as (parent, name):
                if not _matches(parent, name, base[path]):
                    raise _conflict(path)
        except (FileNotFoundError, NotADirectoryError) as exc:
            raise _conflict(path) from exc

    base_dirs = {directory for path in base for directory in _ancestors(path)}
    to_retire: dict[str, os.stat_result] = {}
    to_create: set[str] = set()
    for path in sorted(added):
        if path in removed:
            continue
        blocked_by_old_file = False
        for ancestor in _ancestors(path):
            if blocked_by_old_file:
                to_create.add(ancestor)
                continue
            info = _path_state(root, ancestor)
            if ancestor in removed:
                blocked_by_old_file = True
                to_create.add(ancestor)
            elif info is None:
                to_create.add(ancestor)
            elif not stat.S_ISDIR(info.st_mode):
                raise _conflict(ancestor)
        if blocked_by_old_file:
            continue
        info = _path_state(root, path)
        if info is None:
            continue
        if path not in base_dirs or not stat.S_ISDIR(info.st_mode):
            raise _conflict(path)

        directories = {d for d in base_dirs if d == path or d.startswith(path + "/")}
        for directory in sorted(directories):
            with file_parent(root, directory) as (parent, name):
                fd = os.open(name, DIRECTORY_FLAGS, dir_fd=parent)
                try:
                    fstat = os.fstat(fd)
                    for child in os.listdir(fd):
                        relative = f"{directory}/{child}"
                        if relative not in directories and relative not in removed:
                            raise _conflict(relative)
                    to_retire[directory] = fstat
                finally:
                    os.close(fd)
    return to_retire, sorted(to_create)


def _restore(root: int, journal: int, installed: dict, created: dict,
             retired: dict, moved: dict) -> list[str]:
    """Roll back without replacing any path saved independently since apply."""
    unresolved: list[str] = []
    for index, (path, (identity, entry)) in enumerate(reversed(installed.items())):
        try:
            with file_parent(root, path) as (parent, name):
                current = _stat(parent, name)
                if current is None or not os.path.samestat(current, identity):
                    continue
                recovery = f"rollback-{index}"
                _placeholder(journal, recovery)
                try:
                    os.rename(name, recovery, src_dir_fd=parent, dst_dir_fd=journal)
                except OSError:
                    os.unlink(recovery, dir_fd=journal)
                    raise
                displaced = _stat(journal, recovery)
                if (displaced is None or not os.path.samestat(displaced, identity)
                        or not _matches(journal, recovery, entry)):
                    # An in-place save or path replacement is user content.
                    # Restore it by creating a new name exclusively.
                    os.link(recovery, name, src_dir_fd=journal, dst_dir_fd=parent,
                            follow_symlinks=False)
                os.unlink(recovery, dir_fd=journal)
        except (OSError, ValueError):
            unresolved.append(path)
    for path, identity in reversed(created.items()):
        try:
            with file_parent(root, path) as (parent, name):
                current = _stat(parent, name)
                if current is not None and os.path.samestat(current, identity):
                    os.rmdir(name, dir_fd=parent)
        except OSError:
            unresolved.append(path)
    for path, mode in reversed(retired.items()):
        try:
            with file_parent(root, path) as (parent, name):
                os.mkdir(name, mode, dir_fd=parent)
        except OSError:
            unresolved.append(path)
    for path, backup in reversed(moved.items()):
        try:
            with file_parent(root, path) as (parent, name):
                os.link(backup, name, src_dir_fd=journal, dst_dir_fd=parent,
                        follow_symlinks=False)
        except OSError:
            unresolved.append(path)
    return unresolved


def apply_tree_delta(db: KernelBridge, workspace: Path, base_tree: str, target_tree: str,
                     publish: Callable[[str], None], *, protected: Iterable[str | Path] = ()) -> str:
    """Apply base → target and publish the merged snapshot inside the rollback boundary."""
    base = {entry["path"]: entry for entry in snapshots.entries(db, base_tree)}
    target = {entry["path"]: entry for entry in snapshots.entries(db, target_tree)}
    changed = set(snapshots.changed_files(db, base_tree, target_tree))
    removed = changed & base.keys()
    added = changed & target.keys()
    protected = snapshots.sensitive_in_workspace(workspace, protected=protected) | snapshots.database_files(db)
    root_path = workspace.resolve()
    for path in changed:
        location = root_path / path
        if (location in protected or not protected.isdisjoint(location.parents) or ".venv" in PurePosixPath(path).parts
                or path.startswith(".steward-race-apply-")):
            raise _conflict(path)

    try:
        staging = Path(tempfile.mkdtemp(prefix=".steward-race-apply-", dir=workspace.parent))
    except PermissionError:
        staging = Path(tempfile.mkdtemp(prefix=".steward-race-apply-", dir=workspace))
    if staging.stat().st_dev != workspace.stat().st_dev:
        staging.rmdir()
        staging = Path(tempfile.mkdtemp(prefix=".steward-race-apply-", dir=workspace))
    keep_journal = False
    root = journal = staged = None
    try:
        payload = staging / "payload"
        payload.mkdir()
        if added:
            written = set(snapshots.materialize(db, target_tree, payload, paths=sorted(added)))
            if written != added:
                raise ValueError("staging did not materialize the full tree delta")
        root = os.open(workspace, DIRECTORY_FLAGS)
        journal = os.open(staging, DIRECTORY_FLAGS)
        staged = os.open(payload, DIRECTORY_FLAGS)
        to_retire, to_create = _preflight(root, base, removed, added)

        backups = {path: f'original-{i}' for i, path in enumerate(sorted(removed))}
        with (staging / 'manifest.json').open('x', encoding='utf-8') as manifest:
            json.dump(dict(base_tree=base_tree, target_tree=target_tree, moved=backups), manifest)
            manifest.flush()
            os.fsync(manifest.fileno())
        os.fsync(journal)
        moved: dict[str, str] = {}
        retired: dict[str, int] = {}
        created: dict[str, os.stat_result] = {}
        installed: dict[str, tuple[os.stat_result, dict]] = {}
        committed = False
        try:
            for path, backup in backups.items():
                _placeholder(journal, backup)
                with file_parent(root, path) as (parent, name):
                    # An existing regular destination makes rename reject a
                    # directory swapped in concurrently at the source.
                    with _defer_sigint():
                        os.rename(name, backup, src_dir_fd=parent, dst_dir_fd=journal)
                        moved[path] = backup
                if not _matches(journal, backup, base[path]):
                    raise _conflict(path)

            for path in sorted(to_retire, reverse=True):
                with file_parent(root, path) as (parent, name), _defer_sigint():
                    identity = _stat(parent, name)
                    if identity is None or not os.path.samestat(identity, to_retire[path]):
                        raise _conflict(path)
                    os.rmdir(name, dir_fd=parent)
                    retired[path] = stat.S_IMODE(identity.st_mode)
            for path in to_create:
                with file_parent(root, path) as (parent, name), _defer_sigint():
                    os.mkdir(name, dir_fd=parent)
                    created[path] = os.stat(name, dir_fd=parent, follow_symlinks=False)

            for path in sorted(added):
                with file_parent(root, path) as (parent, name), _defer_sigint():
                    identity = os.stat(path, dir_fd=staged, follow_symlinks=False)
                    os.link(path, name, src_dir_fd=staged, dst_dir_fd=parent,
                            follow_symlinks=False)
                    installed[path] = (identity, target[path])

            merged = snapshots.capture(db, workspace, base_tree_id=target_tree,
                                       protected=protected | {staging})
            actual = {entry["path"]: entry for entry in snapshots.entries(db, merged)}
            for path in changed:
                if actual.get(path) != target.get(path):
                    raise _conflict(path)
            for path, backup in moved.items():
                if not _matches(journal, backup, base[path]):
                    raise _conflict(path)

            with _defer_sigint():
                publish(merged)
                committed = True
            return merged
        except BaseException as exc:
            if not committed:
                # Preserve the originals even if a second signal, filesystem
                # problem, or concurrent save prevents complete restoration.
                keep_journal = True
                with _defer_sigint():
                    unresolved = _restore(root, journal, installed, created, retired, moved)
                    keep_journal = bool(unresolved)
                    if unresolved:
                        names = ", ".join(sorted(set(unresolved)))
                        exc.add_note(f"rollback preserved recovery data in {staging} for {names}")
                        try:
                            relocated = {
                                path: f"rollback-{index}"
                                for index, path in enumerate(reversed(installed))
                                if _stat(journal, f"rollback-{index}") is not None
                            }
                            (staging / "recovery.json").write_text(json.dumps({
                                "originals": moved, "relocated_saves": relocated,
                                "unresolved": sorted(set(unresolved)),
                            }, indent=2), encoding="utf-8")
                        except OSError:
                            pass
            raise
    finally:
        for fd in (staged, journal, root):
            if fd is not None:
                os.close(fd)
        if not keep_journal:
            try:
                shutil.rmtree(staging)
            except OSError as exc:
                logging.warning('Could not remove race staging directory %s (%s)', staging, exc)
