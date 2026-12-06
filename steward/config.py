"""Standard configuration, session locations, and the append-only flight recorder."""
from __future__ import annotations

import json
import os
import re
import stat
import tempfile
import time
import uuid
from collections import Counter
from functools import lru_cache
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlparse
from urllib.request import ProxyHandler, Request, build_opener, urlopen

from .llm import VALID_REASONING_EFFORTS as VALID_EFFORTS, normalise_api, normalise_service_tier
from .paths import normalise_permissions

_CONFIG_NAME = "config.json"
_SESSION_ID = re.compile(r"[A-Za-z0-9_.-]{1,120}")
_SECRET_KEYS = frozenset({
    "api_key", "apikey", "authorization", "password", "secret", "token",
})


def _home_override() -> Path | None:
    value = os.environ.get("STEWARD_HOME")
    return Path(value).expanduser() if value else None


def config_path() -> Path:
    home = _home_override()
    if home is not None:
        return home / _CONFIG_NAME
    base = os.environ.get("XDG_CONFIG_HOME")
    root = Path(base).expanduser() if base else Path.home() / ".config"
    return root / "steward" / _CONFIG_NAME


def _configured_state_dir() -> Path:
    home = _home_override()
    xdg = os.environ.get("XDG_STATE_HOME")
    base = Path(xdg).expanduser() if xdg else Path.home() / ".local" / "state"
    return home / "state" if home else base / "steward"


def _private_state_dir() -> Path:
    # Unlike gettempdir(), computing protected paths must not probe disk.
    tmp = tempfile.tempdir or _first_env(("TMPDIR", "TEMP", "TMP")) or "/tmp"
    return Path(tmp) / f"steward-state-{os.getuid()}"


def sensitive_paths() -> tuple[Path, ...]:
    return (config_path(), *(root / name for root in (_configured_state_dir(), _private_state_dir())
                             for name in ("sessions", "usage", "runs.jsonl")))


def state_dir() -> Path:
    path = _configured_state_dir()
    try:
        _prepare_state(path)
        return path
    except OSError as exc:
        if os.environ.get("STEWARD_HOME") or os.environ.get("XDG_STATE_HOME"):
            source = "STEWARD_HOME" if _home_override() else "XDG_STATE_HOME"
            raise PermissionError(f"state directory {path} is not writable ({source})") from exc

    uid = os.getuid()
    private = Path(tempfile.gettempdir()) / f"steward-state-{uid}"
    _prepare_state(private, owner=uid)
    return private


def _prepare_state(root: Path, *, owner: int | None = None) -> None:
    for index, path in enumerate((root, root / "sessions", root / "usage")):
        if not path.is_symlink():
            path.mkdir(mode=0o700, parents=(index == 0 and owner is None), exist_ok=True)
        info = path.lstat()
        mode = stat.S_IMODE(info.st_mode)
        if not stat.S_ISDIR(info.st_mode) or (owner is not None and (info.st_uid != owner or mode != 0o700)):
            raise PermissionError(f"unsafe temporary state directory {path}; set XDG_STATE_HOME")
        if owner is None and mode != 0o700:
            path.chmod(0o700)
        if not os.access(path, os.W_OK):
            raise PermissionError(path)
        if path == root / "sessions":
            _probe_sessions(path, info.st_dev, info.st_ino)


@lru_cache(maxsize=1)
def _probe_sessions(path: Path, device: int, inode: int) -> None:
    # Some sandboxes allow access(W_OK) but deny creation. Probe once at setup
    # with mkdir/rmdir so even a cold usage append opens only the ledger file.
    os.rmdir(tempfile.mkdtemp(dir=path))


def sessions_dir() -> Path:
    return state_dir() / "sessions"


def usage_dir() -> Path:
    return state_dir() / "usage"


def session_usage_path(session_id: str) -> Path:
    if not isinstance(session_id, str) or not _SESSION_ID.fullmatch(session_id):
        raise ValueError(f"invalid session id: {session_id!r}")
    return usage_dir() / f"{session_id}.jsonl"


def index_path() -> Path:
    return sessions_dir() / "index.json"


def runs_path() -> Path:
    return state_dir() / "runs.jsonl"


def session_db_path(session_id: str) -> Path:
    if not isinstance(session_id, str) or not _SESSION_ID.fullmatch(session_id):
        raise ValueError(f"invalid session id: {session_id!r}")
    return sessions_dir() / f"{session_id}.db"


def session_live_path(session_id: str) -> Path:
    if not isinstance(session_id, str) or not _SESSION_ID.fullmatch(session_id):
        raise ValueError(f"invalid session id: {session_id!r}")
    return sessions_dir() / f"{session_id}.live.json"


def read_live_state(session_id: str | None) -> dict:
    if not isinstance(session_id, str) or not session_id:
        return {}
    try:
        path = session_live_path(session_id)
        if not path.is_file():
            return {}
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError):
        return {}


def write_live_state(session_id: str, state: dict) -> None:
    path = session_live_path(session_id)
    _atomic_write(path, json.dumps(_sanitize(state), ensure_ascii=False) + "\n", 0o600)


def new_session_id() -> str:
    return time.strftime("%Y%m%d-%H%M%S") + "-" + uuid.uuid4().hex[:8]


def pid_namespace_id() -> int | None:
    try:
        return os.stat("/proc/self/ns/pid").st_ino
    except OSError:
        return None


def proc_start_token(pid: int) -> str | None:
    """OS process-creation token (Linux /proc/<pid>/stat field 22) when available."""
    try:
        raw = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8")
        return raw.rsplit(")", 1)[1].split()[19]
    except (OSError, IndexError, ValueError):
        return None


def is_pid_alive(pid: Any, token: str | None = None) -> bool:
    """True when ``pid`` exists and matches ``token`` if process-start tracking is available."""
    if type(pid) is not int or pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        pass
    if token is not None:
        observed = proc_start_token(pid)
        if observed is not None and observed != token:
            return False
    return True


def ensure_state_dir() -> None:
    state_dir()


def _atomic_write(path: Path, data: str, mode: int = 0o600) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.chmod(temporary, mode)
        os.replace(temporary, path)
    except BaseException:
        try:
            os.unlink(temporary)
        except OSError:
            pass
        raise


def load_config() -> dict:
    path = config_path()
    if not path.exists():
        return {"default_profile": "default", "profiles": {}}
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise ValueError(f"cannot read config {path}: {exc}") from exc
    if not isinstance(value, dict):
        raise ValueError("config root must be a JSON object")
    profiles = value.get("profiles")
    if profiles is None:
        profiles = {}
    if not isinstance(profiles, dict):
        raise ValueError("config profiles must be a JSON object")
    value["profiles"] = profiles
    value.setdefault("default_profile", "default")
    return value


def save_config(config: dict) -> Path:
    if not isinstance(config, dict):
        raise ValueError("config must be a JSON object")
    profiles = config.get("profiles")
    if not isinstance(profiles, dict):
        raise ValueError("config profiles must be a JSON object")
    path = config_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    _atomic_write(path, json.dumps(config, ensure_ascii=False, indent=2) + "\n", 0o600)
    return path


def normalise_base_url(base_url: str) -> str:
    if not isinstance(base_url, str) or not base_url.strip():
        raise ValueError("base_url must be non-empty text")
    text = base_url.strip().rstrip("/")
    for suffix in ("/chat/completions", "/responses"):
        if text.endswith(suffix):
            text = text[:-len(suffix)].rstrip("/")
            break
    text = re.sub(r"(?:/v1)+$", "/v1", text)
    if not text.startswith(("http://", "https://")):
        raise ValueError("base_url must start with http:// or https://")
    return text


def mask_api_key(api_key: str | None) -> str:
    if not api_key:
        return "***"
    if len(api_key) <= 8:
        return "*" * len(api_key)
    return f"{api_key[:3]}...{api_key[-4:]}"


def _open_url(request: Request, timeout: float):
    host = (urlparse(request.full_url).hostname or "").lower()
    if host in {"127.0.0.1", "localhost", "::1"}:
        return build_opener(ProxyHandler({})).open(request, timeout=timeout)
    return urlopen(request, timeout=timeout)


def list_remote_models(base_url: str, api_key: str = "", timeout: float = 10.0) -> list[str]:
    url = normalise_base_url(base_url) + "/models"
    headers = {"Accept": "application/json", "User-Agent": "steward-v2/1.0"}
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
    request = Request(url, headers=headers, method="GET")
    try:
        with _open_url(request, timeout=timeout) as response:
            payload = json.loads(response.read().decode("utf-8"))
    except HTTPError as exc:
        code = exc.code
        exc.close()
        raise RuntimeError(f"models request failed: HTTP {code}") from None
    except (URLError, TimeoutError, OSError) as exc:
        raise RuntimeError(f"models request failed: {exc}") from None
    except ValueError as exc:
        raise RuntimeError(f"models response is not valid JSON: {exc}") from exc
    items = payload.get("data") if isinstance(payload, dict) else None
    if not isinstance(items, list):
        raise RuntimeError("models response has no data list")
    models = []
    for item in items:
        if isinstance(item, dict) and isinstance(item.get("id"), str):
            models.append(item["id"])
    return sorted(set(models))


def _first_env(names: tuple[str, ...]) -> str | None:
    for name in names:
        value = os.environ.get(name)
        if value:
            return value
    return None


def _resolve_effort(value: Any) -> str | None:
    if value is None or value == "" or value == "none":
        return None
    if value not in VALID_EFFORTS:
        raise ValueError(f"invalid reasoning_effort: {value!r}")
    return value


def normalise_fold_tokens(value: Any) -> int | None:
    if value is None or value == "" or value == "none":
        return None
    if type(value) is int:
        tokens = value
    elif isinstance(value, str):
        clean = value.strip().lower().replace("_", "")
        if clean == "none":
            return None
        mult = 1_000_000 if clean.endswith("m") else 1_000 if clean.endswith("k") else 1
        digits = clean[:-1] if mult > 1 else clean
        if not digits.isdecimal():
            raise ValueError(f"invalid fold_tokens: {value!r}")
        tokens = int(digits) * mult
    else:
        raise ValueError(f"invalid fold_tokens: {value!r}")
    if tokens < 8_000:
        raise ValueError("fold_tokens must be >= 8000")
    return tokens


def resolve_profile(config: dict | None = None, profile: str | None = None,
                    overrides: dict | None = None) -> dict:
    cfg = config if config is not None else load_config()
    overrides = overrides or {}
    explicit_profile = bool(profile)
    name = profile or cfg.get("default_profile") or "default"
    profiles = cfg.get("profiles") or {}
    selected = profiles.get(name)
    if not isinstance(selected, dict):
        selected = {}

    def pick(cli_key: str, steward_env: str, cfg_key: str,
             fallback_env: tuple[str, ...] = (), default: Any = None) -> Any:
        value = overrides.get(cli_key)
        if value is not None and value != "":
            return value
        cfg_value = selected.get(cfg_key)
        has_cfg = cfg_value is not None and cfg_value != ""
        env_value = _first_env((steward_env,))
        if explicit_profile:
            if has_cfg:
                return cfg_value
            if env_value is not None:
                return env_value
        else:
            if env_value is not None:
                return env_value
            if has_cfg:
                return cfg_value
        fallback = _first_env(fallback_env)
        if fallback is not None:
            return fallback
        return cfg_value if cfg_value is not None else default

    base_url = pick("base_url", "STEWARD_BASE_URL", "base_url", ("OPENAI_BASE_URL",), "")
    url_api = (
        "responses"
        if isinstance(base_url, str) and base_url.strip().rstrip("/").endswith("/responses")
        else None
    )
    api = normalise_api(pick("api", "STEWARD_API", "api", (), url_api))
    service_tier = normalise_service_tier(
        pick("service_tier", "STEWARD_SERVICE_TIER", "service_tier", (), None))
    api_key = pick("api_key", "STEWARD_API_KEY", "api_key", ("OPENAI_API_KEY",), "")
    model = pick("model", "STEWARD_MODEL", "model", ("OPENAI_MODEL",), "")
    effort = pick("effort", "STEWARD_EFFORT", "reasoning_effort", (), None)
    max_tokens = pick("max_tokens", "STEWARD_MAX_TOKENS", "max_tokens")
    if isinstance(max_tokens, str) and max_tokens.isdecimal():
        max_tokens = int(max_tokens)
    if max_tokens is not None and (type(max_tokens) is not int or max_tokens < 1):
        raise ValueError("max_tokens must be a positive integer")
    fold_tokens = normalise_fold_tokens(
        pick("fold_tokens", "STEWARD_FOLD_TOKENS", "fold_tokens"))
    commands = overrides.get("verification_commands")
    if commands is None:
        commands = selected.get("verification_commands", [])
    if (not isinstance(commands, (list, tuple))
            or any(not isinstance(command, str) or not command.strip() or len(command) >= 4000
                   for command in commands)):
        raise ValueError("verification_commands must list exact shell commands of 1–3999 characters")
    resolved = {
        "profile": name,
        "permissions": normalise_permissions(pick("permissions", "STEWARD_PERMISSIONS", "permissions")),
        "base_url": normalise_base_url(base_url) if base_url else "",
        "api": api,
        "service_tier": service_tier,
        "api_key": str(api_key or ""),
        "model": str(model or ""),
        "max_tokens": max_tokens,
        "fold_tokens": fold_tokens,
        "reasoning_effort": _resolve_effort(effort),
        "verification_commands": tuple(dict.fromkeys(commands)),
    }
    return resolved


def load_workspace_guide(workspace: str | Path, *, enabled: bool = True,
                         max_bytes: int = 16 * 1024) -> str:
    if not enabled:
        return ""
    root = Path(workspace)
    for name in ("AGENTS.md", "CLAUDE.md"):
        path = root / name
        try:
            if path.is_symlink() or not path.is_file():
                continue
            data = path.read_bytes()[:max_bytes]
        except OSError:
            continue
        text = data.decode("utf-8", errors="replace").strip()
        if text:
            return f"Workspace guide ({name}):\n{text}"
    return ""


def load_index() -> dict:
    path = index_path()
    if not path.exists():
        return {}
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return value if isinstance(value, dict) else {}


def save_index(index: dict) -> None:
    if not isinstance(index, dict):
        raise ValueError("session index must be a JSON object")
    _atomic_write(index_path(), json.dumps(index, ensure_ascii=False, indent=2) + "\n", 0o600)


def update_session_index(workspace: str | Path, entry: dict) -> None:
    index = load_index()
    index[str(Path(workspace).resolve())] = entry
    save_index(index)


def lookup_session(workspace: str | Path) -> dict | None:
    entry = load_index().get(str(Path(workspace).resolve()))
    if not isinstance(entry, dict):
        return None
    live = read_live_state(entry.get("session_id"))
    return {**entry, **live} if live else dict(entry)


def _sanitize(value: Any) -> Any:
    if isinstance(value, dict):
        return {
            key: _sanitize(item)
            for key, item in value.items()
            if str(key).lower() not in _SECRET_KEYS
        }
    if isinstance(value, list):
        return [_sanitize(item) for item in value]
    return value


def append_usage(session_id: str, record: dict) -> None:
    if not isinstance(record, dict):
        raise ValueError("usage record must be a JSON object")
    line = json.dumps(_sanitize(record), ensure_ascii=False, separators=(",", ":")) + "\n"
    data = memoryview(line.encode("utf-8"))
    fd = os.open(session_usage_path(session_id), os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
    try:
        while data:
            written = os.write(fd, data)
            if not written:
                raise OSError("empty write to usage ledger")
            data = data[written:]
    finally:
        os.close(fd)


def append_run(record: dict) -> None:
    """Append one flight-recorder line; secret-looking keys are dropped."""
    if not isinstance(record, dict):
        raise ValueError("run record must be a JSON object")
    row = _sanitize(record)
    row.setdefault("timestamp", time.strftime("%Y-%m-%dT%H:%M:%S%z"))
    line = json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n"
    path = runs_path()
    with path.open("a", encoding="utf-8") as stream:
        stream.write(line)
        stream.flush()
        os.fsync(stream.fileno())
    try:
        os.chmod(path, 0o600)
    except OSError:
        pass


def read_runs() -> list[dict]:
    path = runs_path()
    if not path.exists():
        return []
    rows = []
    try:
        for line in path.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            try:
                value = json.loads(line)
            except ValueError:
                continue
            if isinstance(value, dict):
                rows.append(value)
    except OSError:
        return []
    return rows


def summarise_runs() -> dict:
    rows = read_runs()
    total = len(rows)
    completed = sum(1 for row in rows if row.get("state") == "COMPLETE")
    steps = [row.get("steps", 0) for row in rows if isinstance(row.get("steps"), int)]
    prompt = sum((row.get("telemetry") or {}).get("prompt_tokens", 0)
                 for row in rows if isinstance(row.get("telemetry"), dict))
    cached = sum((row.get("telemetry") or {}).get("cached_tokens", 0)
                 for row in rows if isinstance(row.get("telemetry"), dict))
    completion = sum((row.get("telemetry") or {}).get("completion_tokens", 0)
                     for row in rows if isinstance(row.get("telemetry"), dict))
    append_rates = [
        row["telemetry"].get("append_only_rate")
        for row in rows
        if isinstance(row.get("telemetry"), dict)
        and isinstance(row["telemetry"].get("append_only_rate"), (int, float))
    ]
    vetoes = Counter(row.get("review_verdict") for row in rows
                     if row.get("review_verdict"))
    return {
        "total_runs": total,
        "completed": completed,
        "completion_rate": round(completed / total, 4) if total else 0.0,
        "average_steps": round(sum(steps) / len(steps), 2) if steps else 0.0,
        "total_prompt_tokens": prompt,
        "total_completion_tokens": completion,
        "total_tokens": prompt + completion,
        "total_cached_tokens": cached,
        "cache_hit_rate": round(cached / prompt, 4) if prompt else 0.0,
        "average_append_only_rate": (
            round(sum(append_rates) / len(append_rates), 4) if append_rates else None
        ),
        "total_folds": sum(row.get("folded", 0) for row in rows
                           if isinstance(row.get("folded"), int)),
        "review_verdicts": dict(vetoes),
    }
