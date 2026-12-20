"""Side-effect-free POSIX capability preflight for Steward.

The preflight deliberately only inspects the standard-library capability tables.
It does not open files, take locks, start processes, or inspect ``/proc``.  The
Linux ``/proc`` value is an optional diagnostic only: process-group fencing is
the required, portable POSIX boundary and is also the supported macOS path.
"""
from __future__ import annotations

import os
import signal
import sys
from typing import Any

try:  # Windows has no fcntl module; importing this module must still be safe.
    import fcntl  # type: ignore[import-not-found]
except ImportError:  # pragma: no cover - exercised on Windows builds
    fcntl = None  # type: ignore[assignment]


__all__ = ["preflight", "supported", "diagnostic", "capabilities", "check_platform"]


_DIR_FD_PRIMITIVES = {
    "os.open": os.open,
    "os.stat": os.stat,
    "os.unlink": os.unlink,
    "os.mkdir": os.mkdir,
    "os.rename": os.rename,
}


def _has_dir_fd(function: Any) -> bool:
    """Return whether *function* is advertised as accepting ``dir_fd``."""
    return function in getattr(os, "supports_dir_fd", ())


def preflight() -> dict[str, Any]:
    """Return the platform capability report used by imports, CLI, and doctor.

    The returned object is JSON-compatible and freshly built on every call so
    tests and embedders can inspect a current interpreter without any mutable
    global state.  ``required`` names are intentionally explicit: a missing
    item is actionable rather than being hidden behind a generic ``posix`` bit.
    """
    required = {
        "posix": os.name == "posix",
        "descriptor_relative.os.open": _has_dir_fd(_DIR_FD_PRIMITIVES["os.open"]),
        "descriptor_relative.os.stat": _has_dir_fd(_DIR_FD_PRIMITIVES["os.stat"]),
        "descriptor_relative.os.unlink": _has_dir_fd(_DIR_FD_PRIMITIVES["os.unlink"]),
        "descriptor_relative.os.mkdir": _has_dir_fd(_DIR_FD_PRIMITIVES["os.mkdir"]),
        "descriptor_relative.os.rename": _has_dir_fd(_DIR_FD_PRIMITIVES["os.rename"]),
        "os.O_DIRECTORY": hasattr(os, "O_DIRECTORY"),
        "os.O_NOFOLLOW": hasattr(os, "O_NOFOLLOW"),
        "os.O_NONBLOCK": hasattr(os, "O_NONBLOCK"),
        "fcntl.flock": fcntl is not None and callable(getattr(fcntl, "flock", None)),
        "os.getpgrp": callable(getattr(os, "getpgrp", None)),
        "os.killpg": callable(getattr(os, "killpg", None)),
        "signal.SIGTERM": hasattr(signal, "SIGTERM"),
        "signal.SIGKILL": hasattr(signal, "SIGKILL"),
    }
    missing = [name for name, available in required.items() if not available]

    # Escapee discovery makes diagnostics better on Linux, but is not part of
    # the safety contract.  In particular, false here must never reject macOS.
    proc_available = sys.platform.startswith("linux") and os.path.isdir("/proc")
    optional = {
        "proc_escapee_discovery": proc_available,
        "linux_proc_escapee_discovery": proc_available,
    }
    supported = not missing
    report: dict[str, Any] = {
        "ok": supported,
        "supported": supported,
        "system": os.name,
        "implementation": sys.platform,
        "required": required,
        "missing": missing,
        "optional": optional,
    }
    if not supported:
        report["hint"] = (
            "Steward requires POSIX descriptor-relative filesystem and process-group "
            "capabilities. Windows users should run the Linux build inside WSL2."
        )
    return report


def supported() -> bool:
    """Return whether this interpreter has all required Steward capabilities."""
    return bool(preflight()["ok"])


# Descriptive aliases keep the tiny module convenient for embedders without
# introducing a second implementation or any import-time side effects.
capabilities = preflight
check_platform = preflight


def diagnostic(report: dict[str, Any] | None = None) -> str:
    """Render a short actionable diagnostic for unsupported interpreters."""
    report = preflight() if report is None else report
    if report.get("ok"):
        return "required POSIX capabilities are available"
    missing = ", ".join(report.get("missing", ())) or "unknown capability"
    return f"missing required POSIX capabilities: {missing}. {report.get('hint', '')}".strip()
