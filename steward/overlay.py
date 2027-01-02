"""Unprivileged Linux userns + kernel OverlayFS zero-copy scratch workspaces.

Enters a 1:1 UID/GID user+mount namespace once while single-threaded, drops
effective capabilities to 0 (preserving ordinary POSIX chmod/DAC semantics),
and mounts zero-copy kernel OverlayFS workspaces over warm host directories
with O(1) dummy-unlink whiteouts and zero host mount-table leakage.
"""
from __future__ import annotations

from contextlib import contextmanager, suppress
import atexit
import ctypes
import errno
import os
from pathlib import Path
import shutil
import stat
import sys
import threading
from typing import Iterable, Sequence

CLONE_NEWNS = 0x00020000
CLONE_NEWUSER = 0x10000000
MS_BIND = 4096
MS_REC = 16384
MS_PRIVATE = 1 << 18
MS_SHARED = 1 << 20
MNT_DETACH = 2
_LINUX_CAPABILITY_VERSION_3 = 0x20080522


class _CapHeader(ctypes.Structure):
    _fields_ = [("version", ctypes.c_uint32), ("pid", ctypes.c_int)]


class _CapData(ctypes.Structure):
    _fields_ = [
        ("effective", ctypes.c_uint32),
        ("permitted", ctypes.c_uint32),
        ("inheritable", ctypes.c_uint32),
    ]


_LOCK = threading.RLock()
_LIBC: ctypes.CDLL | None = None
_NS_READY: bool | None = None
_SAVED_PERMITTED: tuple[int, int] = (0, 0)
_PROBE_DEVS: dict[int, bool] = {}
_ACTIVE_MOUNTS: dict[Path, tuple[Path, Path]] = {}


def _configure_libc(lib: ctypes.CDLL) -> ctypes.CDLL:
    lib.unshare.argtypes = [ctypes.c_int]
    lib.unshare.restype = ctypes.c_int
    lib.mount.argtypes = [
        ctypes.c_char_p, ctypes.c_char_p, ctypes.c_char_p, ctypes.c_ulong, ctypes.c_void_p,
    ]
    lib.mount.restype = ctypes.c_int
    lib.umount2.argtypes = [ctypes.c_char_p, ctypes.c_int]
    lib.umount2.restype = ctypes.c_int
    lib.capget.argtypes = [ctypes.POINTER(_CapHeader), ctypes.POINTER(_CapData)]
    lib.capget.restype = ctypes.c_int
    lib.capset.argtypes = [ctypes.POINTER(_CapHeader), ctypes.POINTER(_CapData)]
    lib.capset.restype = ctypes.c_int
    return lib


def _load_libc() -> ctypes.CDLL | None:
    global _LIBC
    if _LIBC is not None:
        return _LIBC
    if sys.platform != "linux":
        return None
    for soname in ("libc.so.6", None):
        with suppress(OSError):
            _LIBC = _configure_libc(ctypes.CDLL(soname, use_errno=True))
            return _LIBC
    return None


def _umount_checked(libc: ctypes.CDLL, target: Path) -> bool:
    if libc.umount2(os.fsencode(target), MNT_DETACH) == 0:
        return True
    return ctypes.get_errno() in (errno.EINVAL, errno.ENOENT)


def _set_effective_caps(libc: ctypes.CDLL, enabled: bool) -> bool:
    hdr = _CapHeader(_LINUX_CAPABILITY_VERSION_3, 0)
    data = (_CapData * 2)()
    p0, p1 = _SAVED_PERMITTED
    data[0].permitted, data[1].permitted = p0, p1
    data[0].effective = p0 if enabled else 0
    data[1].effective = p1 if enabled else 0
    data[0].inheritable = data[1].inheritable = 0
    return libc.capset(ctypes.byref(hdr), data) == 0


@contextmanager
def _elevated_mount_caps():
    libc = _load_libc()
    if libc is None or not _NS_READY:
        raise OSError("overlay user namespace is not initialized")
    with _LOCK:
        if not _set_effective_caps(libc, True):
            err = ctypes.get_errno()
            raise OSError(err, os.strerror(err) or "capset enable failed")
        try:
            yield libc
        finally:
            if not _set_effective_caps(libc, False):
                err = ctypes.get_errno()
                raise RuntimeError(f"failed to drop effective mount capabilities: {os.strerror(err)}")


def overlay_mode() -> str:
    raw = (os.environ.get("STEWARD_OVERLAY") or "auto").strip().lower()
    if raw in ("0", "false", "no", "off"):
        return "off"
    if raw in ("1", "true", "yes", "require"):
        return "require"
    if raw == "auto":
        return "auto"
    raise ValueError(f"invalid STEWARD_OVERLAY value {raw!r}; expected auto, off, or require")


def is_namespace_ready() -> bool:
    """Return True if the unprivileged user+mount namespace is active in this process."""
    with _LOCK:
        return bool(_NS_READY)


def ensure_namespace() -> bool:
    """Enter a private 1:1 user+mount namespace once while single-threaded."""
    global _NS_READY, _SAVED_PERMITTED
    mode = overlay_mode()
    if mode == "off":
        return False
    with _LOCK:
        if _NS_READY is not None:
            return _NS_READY
        libc = _load_libc()
        try:
            single_task = len(os.listdir("/proc/self/task")) == 1
        except OSError:
            single_task = False
        if libc is None or not single_task:
            return False
        uid, gid = os.getuid(), os.getgid()
        if libc.unshare(CLONE_NEWUSER | CLONE_NEWNS) != 0:
            _NS_READY = False
            return False
        try:
            Path("/proc/self/uid_map").write_text(f"{uid} {uid} 1\n", encoding="ascii")
            with suppress(OSError):
                Path("/proc/self/setgroups").write_text("deny\n", encoding="ascii")
            Path("/proc/self/gid_map").write_text(f"{gid} {gid} 1\n", encoding="ascii")
            if libc.mount(None, b"/", None, MS_REC | MS_PRIVATE, None) != 0:
                _NS_READY = False
                return False
            hdr = _CapHeader(_LINUX_CAPABILITY_VERSION_3, 0)
            saved = (_CapData * 2)()
            if libc.capget(ctypes.byref(hdr), saved) != 0:
                _NS_READY = False
                return False
            _SAVED_PERMITTED = (int(saved[0].permitted), int(saved[1].permitted))
            if not _set_effective_caps(libc, False):
                _NS_READY = False
                return False
            _NS_READY = True
            return True
        except OSError:
            _NS_READY = False
            return False


def _same_mnt_ns(pid: int | None) -> bool:
    if not pid:
        return False
    try:
        a = os.stat("/proc/self/ns/mnt")
        b = os.stat(f"/proc/{pid}/ns/mnt")
        return (a.st_dev, a.st_ino) == (b.st_dev, b.st_ino)
    except OSError:
        return False


def _rmtree_ovl(path: Path) -> None:
    try:
        st = os.lstat(path)
    except OSError:
        return
    if not stat.S_ISDIR(st.st_mode):
        with suppress(OSError):
            os.unlink(path)
        return
    if (st.st_mode & 0o700) != 0o700:
        with suppress(OSError):
            os.chmod(path, 0o700)
    with suppress(OSError):
        with os.scandir(path) as it:
            entries = list(it)
        for entry in entries:
            _rmtree_ovl(Path(entry.path))
    with suppress(OSError):
        os.rmdir(path)


def _probe_upper_fs(ovl_root: Path) -> bool:
    dev = os.stat(ovl_root.parent).st_dev
    with _LOCK:
        cached = _PROBE_DEVS.get(dev)
    if cached is not None:
        return cached
    probe_l, probe_u, probe_w, probe_m = (
        ovl_root / "_pl", ovl_root / "_pu", ovl_root / "_pw", ovl_root / "_pm",
    )
    ok = False
    try:
        for p in (probe_l, probe_u, probe_w, probe_m):
            p.mkdir(parents=True, exist_ok=True)
        with _elevated_mount_caps() as libc:
            _mount_overlay_once(libc, probe_l, probe_u, probe_w, probe_m)
            libc.umount2(os.fsencode(probe_m), MNT_DETACH)
        ok = True
    except OSError:
        ok = False
    finally:
        _rmtree_ovl(ovl_root)
    with _LOCK:
        _PROBE_DEVS[dev] = ok
    return ok


def _escape_overlay_opt(path: Path) -> str:
    raw = str(path)
    if "\0" in raw or "\n" in raw:
        raise OSError("unsupported control character in overlay path")
    return raw.replace("\\", "\\\\").replace(":", "\\:").replace(",", "\\,")


def _mount_overlay_once(libc: ctypes.CDLL, lower: Path, upper: Path, work: Path, target: Path) -> None:
    base_opts = (
        f"lowerdir={_escape_overlay_opt(lower)},"
        f"upperdir={_escape_overlay_opt(upper)},"
        f"workdir={_escape_overlay_opt(work)}"
    )
    dst = os.fsencode(target)
    for suffix in (",userxattr", ""):
        opts = (base_opts + suffix).encode("utf-8")
        if libc.mount(b"overlay", dst, b"overlay", 0, opts) == 0:
            return
    err = ctypes.get_errno()
    raise OSError(err, os.strerror(err) or "overlay mount failed")


def _collect_hide_paths(lower: Path, *, share_deps: bool, protected: Iterable[os.PathLike[str] | str]) -> list[str]:
    hides: set[str] = {".git"}
    with suppress(OSError):
        with os.scandir(lower) as it:
            for entry in it:
                if entry.name.startswith((".steward-race-apply-", ".steward-tmp")):
                    hides.add(entry.name)
    if not share_deps:
        hides.update(("node_modules", ".venv", "target"))
    for item in protected:
        p = Path(item)
        cand = p if p.is_absolute() else (lower / p)
        with suppress(OSError, ValueError):
            rel = cand.resolve().relative_to(lower)
            if rel.parts:
                hides.add(rel.as_posix())
    return sorted(hides)


def mount_scratch_overlays(
    db,
    *,
    tree_id: str,
    lower_workspace: Path,
    lower_tree_id: str,
    targets: Sequence[Path],
    share_deps: bool = True,
    protected: Iterable[os.PathLike[str] | str] = (),
    strict_external: bool = False,
) -> tuple[list[str], bool]:
    mode = overlay_mode()
    if mode == "off" or not targets:
        return [], False
    if not ensure_namespace():
        if mode == "require":
            raise RuntimeError("required kernel OverlayFS namespace is unavailable")
        return [], False
    if not _same_mnt_ns(getattr(db, "pid", None)):
        if mode == "require":
            raise RuntimeError("kernel bridge is not in the active OverlayFS mount namespace")
        return [], False
    lower = Path(lower_workspace).resolve(strict=True)
    parent = Path(targets[0]).resolve().parent
    parent.mkdir(parents=True, exist_ok=True)
    if parent == lower or parent.is_relative_to(lower) or lower.is_relative_to(parent):
        if mode == "require":
            raise RuntimeError(f"scratch staging {parent} overlaps lower workspace {lower}")
        return [], False
    ovl_root = parent / ".ovl"
    if not _probe_upper_fs(ovl_root):
        if mode == "require":
            raise RuntimeError(f"scratch staging {parent} does not support kernel OverlayFS")
        return [], False
    uppers = [ovl_root / f"u{i}" for i in range(len(targets))]
    works = [ovl_root / f"wk{i}" for i in range(len(targets))]
    dummy = ovl_root / "dummy"
    mounted: list[Path] = []
    try:
        hide_paths = _collect_hide_paths(lower, share_deps=share_deps, protected=protected)
        res = db.request(
            "materialize_scratch",
            tree_id=tree_id,
            strict_external=strict_external,
            overlay={
                "lower_tree_id": lower_tree_id,
                "lower_workspace": str(lower),
                "uppers": [str(u) for u in uppers],
                "hide_paths": hide_paths,
            },
            timeout=max(db.timeout, 60 * len(targets)),
        )
        whiteouts: list[str] = list(res.get("whiteouts") or ())
        if whiteouts:
            dummy.mkdir(parents=True, exist_ok=True)
            for rel in whiteouts:
                dp = dummy / rel
                dp.parent.mkdir(parents=True, exist_ok=True)
                dp.write_bytes(b"")
        for target, upper, work in zip(targets, uppers, works):
            t_path = Path(target)
            t_path.mkdir(parents=True, exist_ok=True)
            work.mkdir(parents=True, exist_ok=True)
            with _elevated_mount_caps() as libc:
                if whiteouts:
                    _mount_overlay_once(libc, dummy, upper, work, t_path)
                    try:
                        for rel in whiteouts:
                            os.unlink(t_path / rel)
                    finally:
                        if not _umount_checked(libc, t_path):
                            raise OSError(ctypes.get_errno(), "failed to detach whiteout staging overlay")
                    _rmtree_ovl(work)
                    work.mkdir(parents=True, exist_ok=True)
                _mount_overlay_once(libc, lower, upper, work, t_path)
            canon_t = t_path.resolve(strict=True)
            with _LOCK:
                _ACTIVE_MOUNTS[canon_t] = (upper.resolve(), work.resolve())
            mounted.append(canon_t)
        if res.get("complete", True):
            db.request(
                "register_overlays",
                base_tree_id=tree_id,
                mounts=[{"workspace": str(t), "upper_dir": str(u)} for t, u in zip(mounted, uppers)],
            )
        else:
            with suppress(Exception):
                db.request("unregister_overlays", workspaces=[])
        return list(res["paths"]), True
    except ValueError:
        for t in reversed(mounted):
            unmount_workspace(t, db=db)
        _rmtree_ovl(ovl_root)
        raise
    except OSError:
        for t in reversed(mounted):
            unmount_workspace(t, db=db)
        _rmtree_ovl(ovl_root)
        if mode == "require":
            raise
        return [], False
    except BaseException:
        for t in reversed(mounted):
            unmount_workspace(t, db=db)
        _rmtree_ovl(ovl_root)
        raise


def is_mounted(path: os.PathLike[str] | str) -> bool:
    target = Path(path)
    with suppress(OSError):
        target = target.resolve()
    with _LOCK:
        return target in _ACTIVE_MOUNTS


def unmount_workspace(path: os.PathLike[str] | str, *, db=None, promote_upper: bool = False) -> bool:
    target = Path(path)
    with suppress(OSError):
        target = target.resolve()
    with _LOCK:
        backing = _ACTIVE_MOUNTS.pop(target, None)
    if backing is None:
        return False
    upper, work = backing
    if db is not None:
        with suppress(Exception):
            db.request("unregister_overlays", workspaces=[str(target)])
    detached = False
    with suppress(OSError), _elevated_mount_caps() as libc:
        detached = _umount_checked(libc, target)
    if not detached:
        with _LOCK:
            _ACTIVE_MOUNTS[target] = (upper, work)
        return False
    _rmtree_ovl(work)
    if promote_upper and upper.is_dir():
        with suppress(OSError):
            target.rmdir()
            upper.replace(target)
    else:
        _rmtree_ovl(upper)
    return True


def unmount_under(root: os.PathLike[str] | str, *, db=None) -> None:
    base = Path(root)
    with suppress(OSError):
        base = base.resolve()
    with _LOCK:
        matching = sorted(
            (m for m in _ACTIVE_MOUNTS if m == base or m.is_relative_to(base)),
            key=lambda p: len(p.parts),
            reverse=True,
        )
    all_detached = True
    if matching:
        if db is not None:
            with suppress(Exception):
                db.request("unregister_overlays", workspaces=[str(m) for m in matching])
        for m in matching:
            with _LOCK:
                backing = _ACTIVE_MOUNTS.pop(m, None)
            detached = False
            with suppress(OSError), _elevated_mount_caps() as libc:
                detached = _umount_checked(libc, m)
            if not detached:
                all_detached = False
                if backing is not None:
                    with _LOCK:
                        _ACTIVE_MOUNTS[m] = backing
                continue
            if backing is not None:
                _rmtree_ovl(backing[0])
                _rmtree_ovl(backing[1])
    if all_detached:
        _rmtree_ovl(base / ".ovl")


def _atexit_cleanup() -> None:
    with _LOCK:
        remaining = list(_ACTIVE_MOUNTS)
    parents: set[Path] = set()
    for m in remaining:
        parents.add(m.parent)
        unmount_workspace(m, db=None, promote_upper=True)
    for parent in parents:
        _rmtree_ovl(parent / ".ovl")


atexit.register(_atexit_cleanup)
