"""Local-only telemetry, diagnostics, and usage collector (never uploaded).

All collector artifacts live under ``<state_dir>/telemetry/`` (mode ``0o700``):
  - ``runs.jsonl``: per-turn flight recorder + kernel sub-phase timings
  - ``errors.jsonl``: API retry/stall/timeout and failed-turn troubleshooting log
  - ``usage/<session_id>.jsonl``: ``steward.usage.v1`` per-request token ledger
"""
from __future__ import annotations

from collections import Counter
from contextlib import contextmanager
import contextvars
import json
import os
from pathlib import Path
import re
import stat
import tempfile
import time
from typing import Any

TELEMETRY_SCHEMA = "steward.telemetry.v1"
RUN_SCHEMA = "steward.telemetry.run.v1"
ERROR_SCHEMA = "steward.telemetry.error.v1"
USAGE_SCHEMA = "steward.usage.v1"
PHASE_KEYS = ("tool_exec_ms", "bash_exec_ms", "snapshot_ms", "scratch_fork_ms")

_TRUE_VALUES = frozenset({"1", "true", "on", "yes", "enable", "enabled"})
_FALSE_VALUES = frozenset({"0", "false", "off", "no", "disable", "disabled"})
_SESSION_ID = re.compile(r"[A-Za-z0-9_.-]{1,120}")
_SECRET_KEYS = frozenset({
    "api_key", "apikey", "authorization", "password", "secret", "token",
    "access_token", "refresh_token", "client_secret", "id_token",
})

_ACTIVE_TELEMETRY: contextvars.ContextVar[Any] = contextvars.ContextVar("_ACTIVE_TELEMETRY", default=None)
_ACTIVE_ROOT: contextvars.ContextVar[Path | None] = contextvars.ContextVar("_ACTIVE_ROOT", default=None)
_ACTIVE_ENABLED: contextvars.ContextVar[bool | None] = contextvars.ContextVar("_ACTIVE_ENABLED", default=None)


def normalise_toggle(value: Any) -> bool:
    """Parse a boolean or CLI/env string toggle into True/False."""
    if isinstance(value, bool):
        return value
    if isinstance(value, dict) and isinstance(value.get("enabled"), bool):
        return value["enabled"]
    if isinstance(value, str):
        tok = value.strip().lower()
        if tok in _TRUE_VALUES:
            return True
        if tok in _FALSE_VALUES:
            return False
    raise ValueError(f"invalid telemetry toggle: {value!r} (expected on/off, true/false, or 1/0)")


def validate_session_id(session_id: str) -> str:
    if not isinstance(session_id, str) or not _SESSION_ID.fullmatch(session_id) or ".." in session_id or session_id == ".":
        raise ValueError(f"invalid session id: {session_id!r}")
    return session_id


def sanitize(value: Any) -> Any:
    if isinstance(value, dict):
        return {k: sanitize(v) for k, v in value.items() if str(k).lower() not in _SECRET_KEYS}
    if isinstance(value, list):
        return [sanitize(v) for v in value]
    return value


def resolve_status(cfg: dict | None = None) -> tuple[bool, str]:
    """Return ``(enabled, source)`` where source is ``'env'``, ``'config'``, or ``'default'``."""
    raw_env = os.environ.get("STEWARD_TELEMETRY", "").strip()
    if raw_env:
        return normalise_toggle(raw_env), "env"
    active = _ACTIVE_ENABLED.get()
    if active is not None and cfg is None:
        return active, "pinned"
    if cfg is None:
        from . import config

        cpath = config.config_path()
        if not cpath.is_file():
            return True, "default"
        try:
            cfg = json.loads(cpath.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return True, "default"
    if isinstance(cfg, dict) and "telemetry" in cfg and cfg["telemetry"] is not None:
        return normalise_toggle(cfg["telemetry"]), "config"
    return True, "default"


def is_enabled(cfg: dict | None = None) -> bool:
    return resolve_status(cfg)[0]


def _telemetry_override() -> Path | None:
    raw = os.environ.get("STEWARD_TELEMETRY_DIR", "").strip()
    return Path(raw).expanduser() if raw else None


def telemetry_dir(root: Path | None = None) -> Path:
    if root is not None:
        p = Path(root)
        return p if p.name == "telemetry" else p / "telemetry"
    pinned = _ACTIVE_ROOT.get()
    if pinned is not None:
        return pinned
    if override := _telemetry_override():
        return override.resolve()
    from . import config

    return config.state_dir().resolve() / "telemetry"


def runs_path(root: Path | None = None) -> Path:
    return telemetry_dir(root) / "runs.jsonl"


def errors_path(root: Path | None = None) -> Path:
    return telemetry_dir(root) / "errors.jsonl"


def usage_dir(root: Path | None = None) -> Path:
    return telemetry_dir(root) / "usage"


def session_usage_path(session_id: str, root: Path | None = None) -> Path:
    return usage_dir(root) / f"{validate_session_id(session_id)}.jsonl"


def _ensure_dir_chain(paths: tuple[Path, ...]) -> None:
    for idx, path in enumerate(paths):
        if not path.is_symlink():
            path.mkdir(mode=0o700, parents=(idx == 0), exist_ok=True)
        info = path.lstat()
        mode = stat.S_IMODE(info.st_mode)
        if not stat.S_ISDIR(info.st_mode):
            raise PermissionError(f"unsafe telemetry directory {path}")
        if mode != 0o700:
            path.chmod(0o700)
        if not os.access(path, os.W_OK):
            raise PermissionError(path)


def _merge_jsonl_bytes(legacy_bytes: bytes, current_bytes: bytes, *, key_field: str | None = None) -> bytes:
    out: list[bytes] = []
    seen_keys: set[str] = set()
    seen_lines: set[bytes] = set()
    for blob in (legacy_bytes, current_bytes):
        for raw in blob.splitlines():
            line = raw.strip()
            if not line:
                continue
            dedup_key = None
            if key_field is not None:
                try:
                    obj = json.loads(line)
                    if isinstance(obj, dict) and isinstance(obj.get(key_field), str) and obj[key_field]:
                        dedup_key = obj[key_field]
                except ValueError:
                    pass
            if dedup_key is not None:
                if dedup_key in seen_keys:
                    continue
                seen_keys.add(dedup_key)
            elif line in seen_lines:
                continue
            seen_lines.add(line)
            out.append(line + b"\n")
    return b"".join(out)


def _atomic_write_bytes(path: Path, data: bytes) -> None:
    fd, tmp = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        os.chmod(tmp, 0o600)
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def _has_legacy_artifacts(parent: Path) -> bool:
    for name in ("runs.jsonl", "usage"):
        cand = parent / name
        try:
            st = cand.lstat()
        except OSError:
            continue
        if not stat.S_ISLNK(st.st_mode):
            return True
    return False


def migrate_legacy_telemetry(state_root: Path | None = None, *, target: Path | None = None) -> dict[str, Any]:
    """Idempotently migrate pre-v2.15 ``runs.jsonl`` and ``usage/*.jsonl`` into ``telemetry/``."""
    dst = Path(target) if target is not None else telemetry_dir(state_root)
    src = Path(state_root) if state_root is not None else dst.parent
    migrated_runs = False
    migrated_usage = 0
    legacy_runs = src / "runs.jsonl"
    try:
        st_runs = legacy_runs.lstat()
    except OSError:
        st_runs = None
    if st_runs is not None and stat.S_ISREG(st_runs.st_mode):
        _ensure_dir_chain((dst.parent, dst))
        dst_runs = dst / "runs.jsonl"
        if not dst_runs.exists():
            os.replace(legacy_runs, dst_runs)
            os.chmod(dst_runs, 0o600)
        else:
            merged = _merge_jsonl_bytes(legacy_runs.read_bytes(), dst_runs.read_bytes())
            _atomic_write_bytes(dst_runs, merged)
            legacy_runs.unlink(missing_ok=True)
        migrated_runs = True

    legacy_usage = src / "usage"
    try:
        st_usage = legacy_usage.lstat()
    except OSError:
        st_usage = None
    if st_usage is not None and stat.S_ISDIR(st_usage.st_mode):
        dst_usage = dst / "usage"
        _ensure_dir_chain((dst.parent, dst, dst_usage))
        for item in sorted(legacy_usage.iterdir()):
            if item.suffix != ".jsonl":
                continue
            try:
                ist = item.lstat()
            except OSError:
                continue
            if not stat.S_ISREG(ist.st_mode):
                continue
            dst_file = dst_usage / item.name
            if not dst_file.exists():
                os.replace(item, dst_file)
                os.chmod(dst_file, 0o600)
            else:
                merged = _merge_jsonl_bytes(item.read_bytes(), dst_file.read_bytes(), key_field="request_id")
                _atomic_write_bytes(dst_file, merged)
                item.unlink(missing_ok=True)
            migrated_usage += 1
        try:
            legacy_usage.rmdir()
        except OSError:
            pass
    return {"migrated_runs": migrated_runs, "migrated_usage_files": migrated_usage, "telemetry_dir": str(dst)}


def ensure_telemetry_dir(root: Path | None = None, *, need_usage: bool = False) -> Path:
    base = telemetry_dir(root)
    chain = (base.parent, base, base / "usage") if need_usage else (base.parent, base)
    _ensure_dir_chain(chain)
    if _has_legacy_artifacts(base.parent):
        try:
            migrate_legacy_telemetry(base.parent, target=base)
        except OSError:
            pass
    return base


@contextmanager
def telemetry_scope(telemetry_obj: Any = None, *, root: Path | None = None, enabled: bool | None = None):
    """Bind active Telemetry collector, pinned directory, and toggle across async/thread boundaries."""
    tokens: list[tuple[contextvars.ContextVar, contextvars.Token]] = []
    if telemetry_obj is not None:
        tokens.append((_ACTIVE_TELEMETRY, _ACTIVE_TELEMETRY.set(telemetry_obj)))
    if root is not None:
        pinned = Path(root)
        tokens.append((_ACTIVE_ROOT, _ACTIVE_ROOT.set(pinned if pinned.name == "telemetry" else pinned / "telemetry")))
    if enabled is not None:
        tokens.append((_ACTIVE_ENABLED, _ACTIVE_ENABLED.set(bool(enabled))))
    try:
        yield
    finally:
        for var, tok in reversed(tokens):
            var.reset(tok)


def record_phase(phase: str, elapsed_ms: float) -> None:
    tel = _ACTIVE_TELEMETRY.get()
    if tel is not None and elapsed_ms >= 0.0:
        add = getattr(tel, "add_phase", None)
        if add is not None:
            add(phase, elapsed_ms)


def record_scratch_mount(count: int, *, overlay: bool) -> None:
    tel = _ACTIVE_TELEMETRY.get()
    if tel is not None and count > 0:
        rec = getattr(tel, "add_scratch_mount", None)
        if rec is not None:
            rec(count, overlay=overlay)


def _append_jsonl(path: Path, payload: bytes, *, fsync: bool = False) -> None:
    if path.is_symlink():
        raise PermissionError(f"refusing symlink telemetry file {path}")
    data = memoryview(payload)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
    try:
        while data:
            written = os.write(fd, data)
            if not written:
                raise OSError("empty write to telemetry ledger")
            data = data[written:]
        if fsync:
            os.fsync(fd)
    finally:
        os.close(fd)


def append_usage(
    session_id: str,
    record: dict,
    root: Path | None = None,
    *,
    enabled: bool | None = None,
) -> bool:
    sid = validate_session_id(session_id)
    if not isinstance(record, dict):
        raise ValueError("usage record must be a JSON object")
    if not (is_enabled() if enabled is None else enabled):
        return False
    base = ensure_telemetry_dir(root, need_usage=True)
    target = base / "usage" / f"{sid}.jsonl"
    payload = (json.dumps(sanitize(record), ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")
    _append_jsonl(target, payload)
    return True


def append_error(
    record: dict,
    root: Path | None = None,
    *,
    enabled: bool | None = None,
) -> bool:
    if not isinstance(record, dict):
        raise ValueError("error record must be a JSON object")
    if not (is_enabled() if enabled is None else enabled):
        return False
    base = ensure_telemetry_dir(root)
    row = sanitize(record)
    row.setdefault("schema", ERROR_SCHEMA)
    row.setdefault("ts_ms", int(time.time() * 1000))
    row.setdefault("timestamp", time.strftime("%Y-%m-%dT%H:%M:%S%z"))
    payload = (json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")
    _append_jsonl(base / "errors.jsonl", payload)
    return True


def append_run(
    record: dict,
    root: Path | None = None,
    *,
    enabled: bool | None = None,
) -> bool:
    """Append one flight-recorder line; secret-looking keys are dropped."""
    if not isinstance(record, dict):
        raise ValueError("run record must be a JSON object")
    eff_enabled = is_enabled() if enabled is None else enabled
    if not eff_enabled:
        return False
    base = ensure_telemetry_dir(root)
    row = sanitize(record)
    row.setdefault("schema", RUN_SCHEMA)
    row.setdefault("timestamp", time.strftime("%Y-%m-%dT%H:%M:%S%z"))
    payload = (json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")
    _append_jsonl(base / "runs.jsonl", payload, fsync=True)
    if row.get("error") and row.get("state") in {"FAILED", "INCOMPLETE"}:
        try:
            append_error({
                "kind": "run_failed" if row.get("state") == "FAILED" else "run_incomplete",
                "session_id": row.get("session_id"), "branch_id": row.get("branch_id"),
                "cwd": row.get("cwd"), "model": row.get("model"), "state": row.get("state"),
                "steps": row.get("steps"), "elapsed_ms": row.get("elapsed_ms"), "error": row.get("error"),
            }, base, enabled=True)
        except OSError:
            pass
    return True


def _read_jsonl(path: Path) -> list[dict]:
    if not path.is_file() or path.is_symlink():
        return []
    rows: list[dict] = []
    try:
        for line in path.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            try:
                val = json.loads(line)
            except ValueError:
                continue
            if isinstance(val, dict):
                rows.append(val)
    except OSError:
        return []
    return rows


def read_runs(root: Path | None = None) -> list[dict]:
    base = telemetry_dir(root)
    if _has_legacy_artifacts(base.parent):
        try:
            migrate_legacy_telemetry(base.parent, target=base)
        except OSError:
            pass
    return _read_jsonl(base / "runs.jsonl")


def read_errors(root: Path | None = None, *, limit: int = 20, session_id: str | None = None) -> list[dict]:
    rows = _read_jsonl(errors_path(root))
    if session_id:
        rows = [r for r in rows if r.get("session_id") == session_id]
    return rows[-limit:] if limit > 0 else rows


def clear_telemetry(root: Path | None = None) -> dict[str, Any]:
    """Delete collected telemetry files inside ``telemetry/`` without touching causal sessions."""
    base = telemetry_dir(root)
    removed = 0
    freed = 0
    if not base.exists():
        return {"schema": TELEMETRY_SCHEMA, "action": "clear", "telemetry_dir": str(base),
                "removed_files": 0, "freed_bytes": 0}
    if base.is_symlink():
        raise PermissionError(f"unsafe telemetry directory {base}")
    for rel in ("runs.jsonl", "errors.jsonl"):
        target = base / rel
        if target.exists() and not target.is_symlink() and target.is_file():
            freed += target.stat().st_size
            target.unlink()
            removed += 1
    udir = base / "usage"
    if udir.exists() and not udir.is_symlink() and udir.is_dir():
        for item in sorted(udir.glob("*.jsonl")):
            if not item.is_symlink() and item.is_file():
                freed += item.stat().st_size
                item.unlink()
                removed += 1
    return {"schema": TELEMETRY_SCHEMA, "action": "clear", "telemetry_dir": str(base),
            "removed_files": removed, "freed_bytes": freed}


def _readonly_telemetry_dir(root: Path | None = None) -> Path:
    if root is not None:
        p = Path(root)
        return p if p.name == "telemetry" else p / "telemetry"
    if pinned := _ACTIVE_ROOT.get():
        return pinned
    if override := _telemetry_override():
        return override
    from . import config

    cand = config._configured_state_dir()
    return (cand.resolve() if cand.exists() else cand) / "telemetry"


def status_report(root: Path | None = None, cfg: dict | None = None) -> dict[str, Any]:
    enabled, source = resolve_status(cfg)
    base = _readonly_telemetry_dir(root)
    runs_f, errs_f, udir = base / "runs.jsonl", base / "errors.jsonl", base / "usage"
    runs_b = runs_f.stat().st_size if runs_f.is_file() and not runs_f.is_symlink() else 0
    errs_b = errs_f.stat().st_size if errs_f.is_file() and not errs_f.is_symlink() else 0
    u_files = [p for p in udir.glob("*.jsonl") if p.is_file() and not p.is_symlink()] if (udir.is_dir() and not udir.is_symlink()) else []
    usage_b = sum(p.stat().st_size for p in u_files)
    return {
        "schema": TELEMETRY_SCHEMA, "enabled": enabled, "source": source,
        "local_only": True, "uploaded": False, "telemetry_dir": str(base),
        "paths": {"runs": str(runs_f), "errors": str(errs_f), "usage_dir": str(udir)},
        "runs_bytes": runs_b, "errors_bytes": errs_b, "usage_bytes": usage_b,
        "usage_sessions": len(u_files), "total_bytes": runs_b + errs_b + usage_b,
        "legacy_pending": _has_legacy_artifacts(base.parent),
    }


def summarise_runs(root: Path | None = None) -> dict[str, Any]:
    rows = read_runs(root)
    total = len(rows)
    completed = sum(1 for r in rows if r.get("state") == "COMPLETE")
    steps = [r.get("steps", 0) for r in rows if isinstance(r.get("steps"), int)]
    prompt = sum((r.get("telemetry") or {}).get("prompt_tokens", 0) for r in rows if isinstance(r.get("telemetry"), dict))
    cached = sum((r.get("telemetry") or {}).get("cached_tokens", 0) for r in rows if isinstance(r.get("telemetry"), dict))
    comp = sum((r.get("telemetry") or {}).get("completion_tokens", 0) for r in rows if isinstance(r.get("telemetry"), dict))
    rates = [r["telemetry"].get("append_only_rate") for r in rows
             if isinstance(r.get("telemetry"), dict) and isinstance(r["telemetry"].get("append_only_rate"), (int, float))]
    vetoes = Counter(r.get("review_verdict") for r in rows if r.get("review_verdict"))
    timings = {k: round(sum(float((r.get("timings_ms") or {}).get(k, 0.0)) for r in rows), 3)
               for k in ("llm_ms", *PHASE_KEYS)}
    ovl = sum(int((r.get("scratch") or {}).get("overlay_mounts", 0)) for r in rows if isinstance(r.get("scratch"), dict))
    cpy = sum(int((r.get("scratch") or {}).get("copy_mounts", 0)) for r in rows if isinstance(r.get("scratch"), dict))
    err_cnt = len(_read_jsonl(_readonly_telemetry_dir(root) / "errors.jsonl"))
    return {
        "schema": TELEMETRY_SCHEMA, "total_runs": total, "completed": completed,
        "completion_rate": round(completed / total, 4) if total else 0.0,
        "average_steps": round(sum(steps) / len(steps), 2) if steps else 0.0,
        "total_prompt_tokens": prompt, "total_completion_tokens": comp,
        "total_tokens": prompt + comp, "total_cached_tokens": cached,
        "cache_hit_rate": round(cached / prompt, 4) if prompt else 0.0,
        "average_append_only_rate": round(sum(rates) / len(rates), 4) if rates else None,
        "total_folds": sum(r.get("folded", 0) for r in rows if isinstance(r.get("folded"), int)),
        "review_verdicts": dict(vetoes), "timings_ms": timings,
        "overlay_mounts": ovl, "copy_mounts": cpy, "error_events": err_cnt,
    }
