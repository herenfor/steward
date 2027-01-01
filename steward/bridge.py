"""Thread-safe JSONL client for the prebuilt Steward Rust kernel bridge.

The client deliberately owns one child process per ``Store``.  Requests are
single-line JSON written under a lock, so concurrent read-only tools cannot
interleave half a request or half a response.  The Rust process is synchronous
and deterministic; no model, network, or subprocess execution happens here.
"""
from __future__ import annotations

import errno
import json
import os
import selectors
import shutil
import sys
import subprocess
import threading
from pathlib import Path
from typing import Any

from . import overlay

_REPO_ROOT = Path(__file__).resolve().parent.parent
_BINARY_LOCK = threading.Lock()
_BINARY_PATH: Path | None = None


def _bridge_execution_error(binary: Path, exc: OSError) -> OSError:
    """Add a useful cross-platform diagnosis without inventing executable shims."""
    if exc.errno not in (errno.ENOEXEC, errno.EACCES):
        return exc
    if exc.errno == errno.ENOEXEC:
        reason = "it is not a native executable for this operating system or architecture"
    else:
        reason = "the file is not executable or its permissions deny execution"
    message = (
        f"cannot execute steward-kernel-bridge at {binary}: {reason} ({exc}). "
        "Install a bridge built for this platform, or run the Linux build inside WSL2 "
        "on Windows; this may be a cross-OS binary in a shared checkout."
    )
    return OSError(exc.errno, message, str(binary))


def _find_cargo() -> Path | None:
    for candidate in (
        os.environ.get("CARGO"),
        shutil.which("cargo"),
        Path.home() / ".cargo" / "bin" / "cargo",
    ):
        if candidate and Path(candidate).is_file():
            return Path(candidate)
    return None


def _build_binary() -> Path:
    cargo_path = _find_cargo()
    if cargo_path is None:
        raise FileNotFoundError(
            "steward-kernel-bridge is missing and cargo was not found; "
            "set STEWARD_KERNEL_BIN or install the Rust toolchain"
        )
    environment = dict(os.environ)
    environment["PATH"] = (
        str(cargo_path.parent) + os.pathsep + environment.get("PATH", "")
    )
    result = subprocess.run(
        [str(cargo_path), "build", "--release", "-p", "steward-kernel-bridge"],
        cwd=_REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
        env=environment,
    )
    binary = _REPO_ROOT / "target" / "release" / "steward-kernel-bridge"
    if result.returncode != 0 or not binary.is_file():
        detail = (result.stderr or result.stdout or "").strip()[-2000:]
        raise RuntimeError(f"failed to build steward-kernel-bridge: {detail}")
    return binary


def resolve_binary() -> Path:
    """Resolve an installed bridge, or build only from a source checkout."""
    global _BINARY_PATH
    with _BINARY_LOCK:
        configured = os.environ.get("STEWARD_KERNEL_BIN", "").strip()
        if configured:
            binary = Path(configured).expanduser()
            if not binary.is_file():
                raise FileNotFoundError(f"STEWARD_KERNEL_BIN does not exist: {binary}")
            return binary.resolve()
        package = Path(__file__).resolve().parent
        pkg_parent = package.parent
        argv0 = sys.argv[0] if sys.argv else ""
        has_argv_path = bool(argv0) and (
            os.sep in argv0 or (os.altsep is not None and os.altsep in argv0)
        )
        argv_candidates: tuple[Path, ...] = ()
        if has_argv_path:
            argv_dir = Path(argv0).resolve().parent
            argv_candidates = (
                argv_dir / "steward-kernel-bridge",
                argv_dir.parent / "libexec" / "steward-kernel-bridge",
                argv_dir.parent / "libexec" / "steward" / "steward-kernel-bridge",
            )
        candidates = (
            package / "_bin" / "steward-kernel-bridge",
            pkg_parent / "steward-kernel-bridge",
            pkg_parent / "bin" / "steward-kernel-bridge",
            pkg_parent / "libexec" / "steward-kernel-bridge",
            *argv_candidates,
        )
        for candidate in candidates:
            if candidate.is_file():
                return candidate
        if binary := shutil.which("steward-kernel-bridge"):
            return Path(binary).absolute()
        if (_REPO_ROOT / "Cargo.toml").is_file():
            for candidate in (_REPO_ROOT / "target/release/steward-kernel-bridge",
                             _REPO_ROOT / "target/debug/steward-kernel-bridge"):
                if candidate.is_file():
                    return candidate
            if _BINARY_PATH is None or not _BINARY_PATH.is_file():
                _BINARY_PATH = _build_binary()
            return _BINARY_PATH
        raise FileNotFoundError(
            "steward-kernel-bridge not found; install a prebuilt Steward release archive/wheel, "
            "set STEWARD_KERNEL_BIN, or build from a git checkout with cargo"
        )


def bridge_version(binary: Path | None = None) -> str:
    binary = Path(binary or resolve_binary())
    try:
        return subprocess.check_output(
            [str(binary), "--version"], text=True, timeout=5
        ).strip()
    except OSError as exc:
        raise _bridge_execution_error(binary, exc) from exc


def _mapped_error(message: str) -> Exception:
    if "path not in snapshot:" in message:
        return FileNotFoundError(message)
    budget_marker = "workspace snapshot budget exceeded:"
    if budget_marker in message:
        return ValueError(message[message.index(budget_marker):])
    if any(marker in message for marker in (
        "unknown node:",
        "unknown branch:",
        "unknown artifact tree:",
        "artifact blob is not stored:",
    )):
        return KeyError(message)
    return ValueError(message)


class KernelBridge:
    """One long-lived ``steward-kernel-bridge`` child process."""

    def __init__(self, db_path: str | Path, *, blob_pool: str | Path | None = None, timeout: float = 30.0,
                 read_only: bool = False, pass_fds: tuple[int, ...] = ()) -> None:
        if timeout <= 0:
            raise ValueError("bridge timeout must be positive")
        self.db_path = str(db_path)
        self.timeout = float(timeout)
        self._lock = threading.Lock()
        self._closed = False
        self._initializing = True
        if not read_only:
            with overlay._LOCK:
                try:
                    overlay.ensure_namespace()
                except ValueError:
                    pass
        binary = resolve_binary()
        args = [str(binary), self.db_path]
        if blob_pool is not None:
            args.extend(["--blob-pool", str(blob_pool)])
        if read_only:
            args.append("--read-only")
        try:
            self._process = subprocess.Popen(
                args,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                encoding="utf-8",
                bufsize=1,
                start_new_session=True,
                pass_fds=pass_fds,
            )
        except OSError as exc:
            raise _bridge_execution_error(binary, exc) from exc

    @property
    def pid(self) -> int | None:
        # The EOF watchdog must not wait for a wedged request's I/O lock.
        return self._process.pid if self._process.poll() is None else None

    def is_alive(self) -> bool:
        with self._lock:
            return not self._closed and self._process.poll() is None

    def __enter__(self) -> "KernelBridge":
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()

    def _stop_process(self, *, force: bool) -> None:
        process = self._process
        if force:
            try:
                process.kill()
            except OSError:
                pass
        try:
            if process.stdin is not None:
                process.stdin.close()
        except OSError:
            pass
        if not force:
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.terminate()
                try:
                    process.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=2)
        if force:
            try:
                process.wait(timeout=2)
            except subprocess.TimeoutExpired:
                pass
        for stream in (process.stdout, process.stderr):
            try:
                if stream is not None:
                    stream.close()
            except OSError:
                pass

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._stop_process(force=False)

    def request(self, op: str, *, timeout: float | None = None, **payload: Any) -> Any:
        """Send one request and return its ``result`` object."""
        heavy = self._initializing or op in {
            "create_root", "capture", "fork", "fork_in_place", "materialize", "merge_trees",
        }
        wait_seconds = (max(self.timeout, 60.0) if heavy else self.timeout) if timeout is None else float(timeout)
        if wait_seconds <= 0:
            raise ValueError("bridge request timeout must be positive")
        with self._lock:
            if self._closed:
                raise RuntimeError("kernel bridge is closed")
            request = {"op": op, **payload}
            line = json.dumps(request, ensure_ascii=False, separators=(",", ":")) + "\n"
            try:
                assert self._process.stdin is not None
                self._process.stdin.write(line)
                self._process.stdin.flush()
                assert self._process.stdout is not None
                with selectors.DefaultSelector() as selector:
                    selector.register(self._process.stdout, selectors.EVENT_READ)
                    if not selector.select(wait_seconds):
                        self._closed = True
                        self._stop_process(force=True)
                        raise TimeoutError(
                            f"kernel bridge timed out after {wait_seconds:g}s handling {op!r}")
                response_line = self._process.stdout.readline()
            except KeyboardInterrupt:
                # A response to an interrupted request can still be in the pipe.
                # Dispose of that conversation before any recovery RPC.
                self._closed = True
                self._stop_process(force=True)
                raise
            except TimeoutError:
                raise
            except OSError as exc:
                self._closed = True
                self._stop_process(force=True)
                raise RuntimeError(f"kernel bridge request failed: {exc}") from exc
            if not response_line:
                stderr = ""
                if self._process.stderr is not None:
                    stderr = self._process.stderr.read().strip()
                raise RuntimeError(
                    f"kernel bridge exited while handling {op!r}"
                    + (f": {stderr[-2000:]}" if stderr else "")
                )
            try:
                response = json.loads(response_line)
            except json.JSONDecodeError as exc:
                raise RuntimeError(
                    f"kernel bridge returned invalid JSON for {op!r}: {response_line[:500]!r}"
                ) from exc
            if response.get("ok") is not True:
                raise _mapped_error(str(response.get("error", "kernel bridge error")))
            self._initializing = False
            return response.get("result")

    def ping(self) -> dict:
        return self.request("ping")
