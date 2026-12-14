"""Standard configuration, session locations, and the append-only flight recorder."""
from __future__ import annotations

import fcntl
import json
import math
import os
import re
import socket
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
EFFORT_ORDER = ("none", "minimal", "low", "medium", "high", "xhigh", "max", "ultra")
EFFORT_LABELS = {e: "Extra high" if e == "xhigh" else e.title() for e in EFFORT_ORDER}
TIMEOUT_FIELDS = ("timeout", "idle_timeout", "worldline_timeout")
_MODEL_FIELDS = {"api", "service_tier", "reasoning_effort", "max_tokens", "fold_tokens", *TIMEOUT_FIELDS}
_SESSION_ID = re.compile(r"[A-Za-z0-9_.-]{1,120}")
_SECRET_KEYS = frozenset({
    "api_key", "apikey", "authorization", "password", "secret", "token",
    "access_token", "refresh_token", "client_secret", "id_token",
})
_DYNAMIC_TOKEN_KEYS = {"access_token", "refresh_token", "id_token"}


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
                             for name in ("sessions", "usage", "runs.jsonl", "blobs", "spill",
                                          "storage.lock", "auth.json", "auth.lock", "auth.tmp")))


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
    for index, path in enumerate((root, root / "sessions", root / "usage", root / "blobs")):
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
    root = state_dir()
    lock = storage_lock_path(root)
    if not lock.exists():
        os.close(os.open(lock, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600))
    return root / "sessions"


def blob_pool_path(state_dir: Path | None = None) -> Path:
    root = sessions_dir().parent if state_dir is None else Path(state_dir)
    return root / "blobs" / "blobs.db"


def storage_lock_path(state_dir: Path | None = None) -> Path:
    return (sessions_dir().parent if state_dir is None else Path(state_dir)) / "storage.lock"


def auth_path(state_dir: Path | None = None) -> Path:
    return _auth_file("auth.json", state_dir)


def auth_lock_path(state_dir: Path | None = None) -> Path:
    return _auth_file("auth.lock", state_dir)


def _auth_file(name: str, root: Path | None) -> Path:
    return (state_dir() if root is None else Path(root)) / name


def storage_lock(root: Path | None = None, *, exclusive: bool = False):
    # A busy GC need not probe the sessions directory (or change its mtime).
    fast = exclusive and root is None and storage_lock_path(_configured_state_dir()).is_file()
    path = storage_lock_path(_configured_state_dir() if fast else root)
    fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_CLOEXEC | os.O_NOFOLLOW, 0o600)
    lock = os.fdopen(fd, 'rb+')
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB if exclusive else fcntl.LOCK_SH)
        if fast and not os.path.samefile(fd, storage_lock_path()):
            # State setup selected the private fallback instead.
            lock.close()
            return storage_lock(state_dir(), exclusive=True)
    except BaseException:
        lock.close()
        raise
    return lock


def validate_session_id(session_id: str) -> str:
    if not isinstance(session_id, str) or not _SESSION_ID.fullmatch(session_id) or '..' in session_id or session_id == '.':
        raise ValueError(f"invalid session id: {session_id!r}")
    return session_id


def session_spill_dir(session_id: str) -> Path:
    sid = validate_session_id(session_id)
    return state_dir() / 'spill' / f's-{sid}'


def usage_dir() -> Path:
    return state_dir() / "usage"


def session_usage_path(session_id: str) -> Path:
    return usage_dir() / f"{validate_session_id(session_id)}.jsonl"


def index_path() -> Path:
    return sessions_dir() / "index.json"


def runs_path() -> Path:
    return state_dir() / "runs.jsonl"


def session_db_path(session_id: str) -> Path:
    return sessions_dir() / f"{validate_session_id(session_id)}.db"


def session_live_path(session_id: str) -> Path:
    return sessions_dir() / f"{validate_session_id(session_id)}.live.json"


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
    state = {**state, "host_id": state.get("host_id") or host_id()}
    _atomic_write(path, json.dumps(_sanitize(state), ensure_ascii=False) + "\n", 0o600)


def new_session_id() -> str:
    return time.strftime("%Y%m%d-%H%M%S") + "-" + uuid.uuid4().hex[:8]


def host_id() -> str:
    """Stable host identity, independent of reboot and shared home directories."""
    try:
        value = Path("/etc/machine-id").read_text(encoding="utf-8").strip()
        if value:
            return value
    except (OSError, UnicodeError):
        pass
    return socket.gethostname()


def boot_id() -> str | None:
    """OS boot identifier (Linux /proc/sys/kernel/random/boot_id) when available."""
    try:
        value = Path("/proc/sys/kernel/random/boot_id").read_text(encoding="utf-8").strip()
        return value or None
    except OSError:
        return None


def boot_time_ms() -> int | None:
    """OS boot timestamp in ms (Linux /proc/stat btime) when available."""
    try:
        for line in Path("/proc/stat").read_text(encoding="utf-8").splitlines():
            if line.startswith("btime "):
                return int(line.split()[1]) * 1000
    except (OSError, IndexError, ValueError):
        pass
    return None


def pid_namespace_id() -> int | None:
    try:
        return os.stat("/proc/self/ns/pid").st_ino
    except OSError:
        return None


def proc_start_token(pid: int) -> str | None:
    """OS process-creation token (Linux /proc/<pid>/stat field 22) when available."""
    try:
        raw = Path(f"/proc/{pid}/stat").read_bytes()
        return raw.rsplit(b")", 1)[1].split()[19].decode()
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


def _atomic_write(path: Path, data: str, mode: int = 0o600, *, temp_dir: Path | None = None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=f".{path.name}.", dir=temp_dir or path.parent)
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


def profile_models(profile: dict) -> dict[str, dict]:
    raw = profile.get("models")
    if isinstance(raw, list):
        return {m.strip(): {} for m in raw if isinstance(m, str) and m.strip()}
    if isinstance(raw, dict):
        return {k: (v if isinstance(v, dict) else {}) for k, v in raw.items() if isinstance(k, str) and k}
    return {}


def path_list(data: dict, key: str) -> list[str]:
    paths = data.get(key, [])
    if not isinstance(paths, list) or any(not isinstance(p, str) or not p.strip() for p in paths):
        raise ValueError(f"{key} must list non-empty strings")
    return paths


def check_commands(commands, field="verification_commands") -> tuple[str, ...]:
    if (not isinstance(commands, (list, tuple))
            or any(not isinstance(c, str) or not c.strip() or len(c) >= 4000 for c in commands)):
        raise ValueError(f"{field} must list exact shell commands of 1–3999 characters")
    return tuple(dict.fromkeys(commands))


def _reject_dynamic_tokens(value) -> None:
    if isinstance(value, dict):
        if any(str(key).lower() in _DYNAMIC_TOKEN_KEYS for key in value):
            raise ValueError("OAuth tokens belong in auth.json, not config.json")
        for item in value.values():
            _reject_dynamic_tokens(item)
    elif isinstance(value, (list, tuple)):
        for item in value:
            _reject_dynamic_tokens(item)


def _profile_oauth(profile: dict) -> dict | None:
    if "oauth" not in profile:
        return None
    from .auth import AuthError, _declarative_metadata

    try:
        return _declarative_metadata(profile["oauth"])
    except AuthError as exc:
        raise ValueError(f"profile oauth: {exc}") from None


def _prepare_config(cfg, profiles):
    _reject_dynamic_tokens(cfg)
    if "mcp_servers" in cfg:
        from .mcp import validate_servers

        validate_servers(cfg["mcp_servers"])
    for profile in profiles.values():
        if not isinstance(profile, dict):
            continue
        _profile_oauth(profile)
        if isinstance(profile.get("models"), list):
            profile["models"] = profile_models(profile)
    for section in (cfg, *profiles.values()):
        if isinstance(section, dict):
            for key in ("read_dirs", "packs"):
                path_list(section, key)
            for key in ("timeout", "idle_timeout", "worldline_timeout"):
                if key in section:
                    normalise_positive_seconds(section[key], key)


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
    _prepare_config(value, profiles)
    value.setdefault("default_profile", "default")
    return value


def save_config(config: dict) -> Path:
    if not isinstance(config, dict):
        raise ValueError("config must be a JSON object")
    profiles = config.get("profiles")
    if not isinstance(profiles, dict):
        raise ValueError("config profiles must be a JSON object")
    _prepare_config(config, profiles)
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


def discover_remote_models(base_url: str, api_key: str = "", timeout: float = 10.0) -> list[dict[str, Any]]:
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
    endpoints: dict[str, dict[str, None]] = {}
    for item in items:
        if isinstance(item, dict) and isinstance(item.get("id"), str):
            types = endpoints.setdefault(item["id"], {})
            tokens = item.get("supported_endpoint_types")
            if isinstance(tokens, list) and all(isinstance(t, str) for t in tokens):
                types.update(dict.fromkeys(tokens))
    models = []
    for mid, types in sorted(endpoints.items()):
        tokens = {t.lower() for t in types}
        api = None
        if tokens & {"openai-response", "openai-responses", "responses"}:
            api = "responses"
        elif tokens & {"openai", "chat", "chat-completions", "openai-completions"}:
            api = "chat"
        models.append({"id": mid, "api": api, "endpoint_types": tuple(types)})
    return models


def list_remote_models(base_url: str, api_key: str = "", timeout: float = 10.0) -> list[str]:
    return [m["id"] for m in discover_remote_models(base_url, api_key, timeout)]


def _first_env(names: tuple[str, ...]) -> str | None:
    for name in names:
        value = os.environ.get(name)
        if value:
            return value
    return None


def normalise_effort(value: Any) -> str | None:
    if value in (None, "", "none", "off"):
        return None
    if value not in VALID_EFFORTS:
        raise ValueError(f"invalid reasoning_effort: {value!r}")
    return value


def normalise_efforts(values) -> tuple[str, ...]:
    if not isinstance(values, (list, tuple)):
        raise ValueError("reasoning_efforts must be a list of efforts")
    tokens = ["none" if e == "off" else e for e in values]
    for token in tokens:
        if token not in EFFORT_ORDER:
            raise ValueError(f"invalid reasoning_efforts token: {token!r}")
    return tuple(e for e in EFFORT_ORDER if e in tokens)


def family_efforts(model_id: str) -> tuple[str, ...]:
    stem = model_id.rsplit("/", 1)[-1].lower()
    if stem.startswith("deepseek"):
        return ("none", "low", "high", "max")
    if stem.startswith(("gpt-5", "gpt-6", "codex")):
        return ("none", "low", "medium", "high", "xhigh")
    if stem.startswith("claude"):
        return ("none", "low", "medium", "high", "max")
    if stem.startswith("gemini"):
        return ("none", "minimal", "low", "medium", "high")
    return ("none", "low", "medium", "high")  # o1/o3/o4 and unknown models


def allowed_efforts(model_id: str, *, profile_cfg=None, model_cfg=None, explicit_effort=None) -> tuple[str, ...]:
    for cfg in (model_cfg, profile_cfg):
        if cfg and "reasoning_efforts" in cfg:
            return normalise_efforts(cfg["reasoning_efforts"])
    family = family_efforts(model_id)
    if explicit_effort in VALID_EFFORTS and explicit_effort not in family:
        return normalise_efforts((*family, explicit_effort))
    return family


def model_efforts(mid: str, profile: dict, cli_effort: str | None = None) -> tuple[str, ...]:
    """Only defaults belonging to this model can extend its family levels."""
    entry = profile_models(profile).get(mid, {})
    default = profile.get("reasoning_effort") if mid == (profile.get("model") or "") else None
    levels = allowed_efforts(mid, profile_cfg=profile, model_cfg=entry,
                             explicit_effort=entry.get("reasoning_effort", default))
    if cli_effort in VALID_EFFORTS and "reasoning_efforts" not in entry and "reasoning_efforts" not in profile:
        return normalise_efforts((*levels, cli_effort))
    return levels


def converge_effort(effort: str | None, allowed: tuple[str, ...]) -> str | None:
    if not allowed:
        return None
    rank = EFFORT_ORDER.index
    target = rank(normalise_effort(effort) or "none")
    best = min(allowed, key=lambda e: (abs(rank(e) - target), e == "none", rank(e)))
    return None if best == "none" else best


def parse_model_selector(config: dict, selector: str) -> tuple[str | None, str | None]:
    profiles = config.get("profiles", {})
    if selector in profiles:
        return selector, None
    name, _, mid = selector.partition("/")
    if name in profiles and mid:
        return name, mid
    return None, selector


def model_catalog(cfg: dict) -> list[dict]:
    profiles = {p: v for p, v in cfg.get("profiles", {}).items() if isinstance(v, dict)}
    entries = []
    for name, profile in profiles.items():
        models = profile_models(profile)
        for mid in models or (profile.get("model") or "",):
            label = mid or name
            if len(profiles) > 1 and (models or label != name):
                label = f"{label} ({name})"
            entries.append({"id": f"{name}/{mid}" if models else name, "name": label,
                            "profile": name, "model": mid, "efforts": model_efforts(mid, profile)})
    return entries


def normalise_positive_seconds(value: Any, name: str) -> float | None:
    if value is None or value == "":
        return None
    if isinstance(value, bool):
        raise ValueError(f"{name} must be a positive number of seconds")
    if isinstance(value, (int, float)):
        seconds = float(value)
    elif isinstance(value, str):
        try:
            seconds = float(value.strip())
        except ValueError:
            raise ValueError(f"{name} must be a positive number of seconds") from None
    else:
        raise ValueError(f"{name} must be a positive number of seconds")
    if not math.isfinite(seconds) or seconds <= 0:
        raise ValueError(f"{name} must be a positive number of seconds")
    return seconds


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
    model_arg = overrides.get("model")
    selector = profile or model_arg
    if selector and "/" in selector and not (profile and model_arg):
        pool, mid = parse_model_selector(cfg, selector)
        if pool and mid:
            profile = pool
            overrides = {**overrides, "model": mid}
    explicit_profile = bool(profile)
    name = profile or cfg.get("default_profile") or "default"
    profiles = cfg.get("profiles") or {}
    selected = profiles.get(name)
    if not isinstance(selected, dict):
        selected = {}
    model_cfg = {}

    def pick(key: str, *, cli_key: str | None = None, openai: bool = False,
             top_level: bool = False, default=None):
        cli_key = cli_key or key
        value = overrides.get(cli_key)
        if value is not None and value != "":
            return value
        env_value = os.getenv(f"STEWARD_{cli_key.upper()}") or None
        if not explicit_profile and env_value is not None:
            return env_value
        if key in _MODEL_FIELDS and key in model_cfg:
            if key == "reasoning_effort" or model_cfg[key] not in (None, ""):
                return model_cfg[key]
        cfg_value = selected.get(key)
        if cfg_value not in (None, "") or (key in selected and not env_value):
            if key == "reasoning_effort" and (model != selected.get("model")
                    or "reasoning_efforts" in selected or "reasoning_efforts" in model_cfg):
                return converge_effort(cfg_value, model_efforts(model, selected))
            if cfg_value not in (None, ""):
                return cfg_value
        if env_value is not None:
            return env_value
        if top_level and cfg.get(key) not in (None, ""):
            return cfg[key]
        return (os.getenv(f"OPENAI_{key.upper()}") if openai else None) or default

    model = pick("model", openai=True, default="")
    model_cfg = profile_models(selected).get(model, {})
    base_url = pick("base_url", openai=True, default="")
    url_api = (
        "responses"
        if isinstance(base_url, str) and base_url.strip().rstrip("/").endswith("/responses")
        else None
    )
    api = normalise_api(pick("api", default=url_api))
    service_tier = normalise_service_tier(pick("service_tier"))
    api_key = pick("api_key", openai=True, default="")
    effort = pick("reasoning_effort", cli_key="effort")
    max_tokens = pick("max_tokens")
    if isinstance(max_tokens, str) and max_tokens.isdecimal():
        max_tokens = int(max_tokens)
    if max_tokens is not None and (type(max_tokens) is not int or max_tokens < 1):
        raise ValueError("max_tokens must be a positive integer")
    fold_tokens = normalise_fold_tokens(pick("fold_tokens"))
    timeout = normalise_positive_seconds(pick("timeout", top_level=True), "timeout")
    idle_timeout = normalise_positive_seconds(pick("idle_timeout", top_level=True), "idle_timeout")
    worldline_timeout = normalise_positive_seconds(pick("worldline_timeout", top_level=True), "worldline_timeout")
    commands = overrides.get("verification_commands")
    checks_configured = commands is not None or "verification_commands" in selected
    if commands is None:
        commands = selected.get("verification_commands", [])
    resolved = {
        "profile": name,
        "permissions": normalise_permissions(pick("permissions")),
        "base_url": normalise_base_url(base_url) if base_url else "",
        "api": api,
        "service_tier": service_tier,
        "api_key": str(api_key or ""),
        "oauth": _profile_oauth(selected),
        "model": str(model or ""),
        "max_tokens": max_tokens,
        "fold_tokens": fold_tokens,
        "timeout": timeout,
        "idle_timeout": idle_timeout,
        "worldline_timeout": worldline_timeout,
        "reasoning_effort": normalise_effort(effort),
        "verification_commands": check_commands(commands),
        "checks_configured": checks_configured,
        **{k: tuple(dict.fromkeys(path_list(cfg, k) + path_list(selected, k))) for k in ("read_dirs", "packs")},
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
    # Never copy a transient process identity table into the durable workspace index.
    index[str(Path(workspace).resolve())] = {k: v for k, v in entry.items()
                                             if k not in ('process_groups', 'bridges', 'boot_id')}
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
