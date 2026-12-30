"""Multi-harness onboarding (`steward connect`): compliant auth + 4-harness wiring.

Wires Steward into Claude Code (`cc`), OpenAI Codex (`codex`), Google Antigravity
(`agy`), and DeepSeek Harness (`dsh`) with atomic, reversible configuration edits,
while strictly enforcing vendor credential compliance:
- Never touches Claude Code consumer OAuth (`~/.claude/.credentials.json`, `sk-ant-oat*`),
  Gemini/Antigravity internal OAuth, or Codex CLI's single-use rotating `refresh_token`.
- Supports local switchboards (Magpie `127.0.0.1:3425`), OpenAI official Sign in with
  ChatGPT (`SIWC` dynamic public client), user-confirmed DSH standard API routes, and
  standard environment API keys.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import re
import shutil
import sys
import tomllib
from typing import Any
from urllib.error import URLError
from urllib.request import ProxyHandler, Request, build_opener

from . import __version__, auth, config, mcp

CONNECT_SCHEMA = "steward.connect.v1"
HARNESS_IDS = ("claude", "codex", "dsh", "antigravity")
HARNESS_LABELS = {
    "claude": "Claude Code (cc)",
    "codex": "OpenAI Codex (codex)",
    "dsh": "DeepSeek Harness (dsh)",
    "antigravity": "Google Antigravity (agy)",
}
_MANAGED_MARK = "<!-- steward-managed -->"
_TOML_MARK = "# steward-managed"
_DSH_PATCH_HEADER = "- insert: # steward"

_SLASH_COMMANDS: dict[str, tuple[str, str]] = {
    "steward": (
        "Delegate context-isolated multi-file coding or refactoring to Steward.",
        (
            f"{_MANAGED_MARK}\n"
            "Delegate the user's request to Steward using the `steward_run` MCP tool "
            "(passing `cwd`, deterministic `checks` when available, and a self-contained `prompt`). "
            "Because `max_steps` (default `120`) is shared across trunk + `--split` slices "
            "(`(remaining - 6) // K` per slice), raise `max_steps` (e.g. `200-320`) alongside "
            "`timeout_seconds` for heavy 3-4 slice `split=true` refactors. Long MCP runs "
            "automatically yield a `state: \"RUNNING\"` handle around ~110s so ~3-minute host MCP "
            "timeouts never kill Steward mid-step; whenever `state: \"RUNNING\"` is returned, call "
            "`steward_manage(action=\"wait\", job_id=...)` until completion. "
            "Once `steward_run` returns `state: COMPLETE` with `verified: true`, report the "
            "delivery summary and `files_changed` directly without re-reading all modified files "
            "into this outer conversation.\n"
        ),
    ),
    "steward-race": (
        "Race 2-4 parallel candidate fixes in Steward against a tight verification check.",
        (
            f"{_MANAGED_MARK}\n"
            "Identify a tight deterministic test or build check for the bug, then call the "
            "`steward_race` MCP tool (`cwd`, `checks`, `recon=true`, optional per-candidate "
            "`max_steps`, and optional distinct `strategies`) so Steward races isolated candidates "
            "and materializes only the first passing winner. Long MCP races automatically yield a "
            "`state: \"RUNNING\"` handle around ~110s so ~3-minute host MCP timeouts never kill "
            "Steward mid-step; whenever `state: \"RUNNING\"` is returned, call "
            "`steward_manage(action=\"wait\", job_id=...)` until completion.\n"
        ),
    ),
    "steward-review": (
        "Run a zero-history blind code review on current workspace changes via Steward.",
        (
            f"{_MANAGED_MARK}\n"
            "Call the `steward_review` MCP tool on the current workspace `cwd` (passing any user "
            "review focus in `prompt`) to execute an independent, zero-history read-only audit of "
            "the uncommitted diff and report its findings.\n"
        ),
    ),
}


def resolve_steward_command() -> tuple[str, list[str]]:
    argv0 = Path(sys.argv[0]).expanduser() if sys.argv and sys.argv[0] else None
    candidates = [
        *( [argv0] if argv0 and argv0.name == "steward" and argv0.is_file() else [] ),
        Path.home() / ".local" / "bin" / "steward",
        *( [Path(w)] if (w := shutil.which("steward")) else [] ),
        Path(__file__).resolve().parent.parent / "bin" / "steward",
    ]
    for cand in candidates:
        if cand.is_file() and os.access(cand, os.X_OK):
            return str(cand.absolute()), ["mcp-serve"]
    return sys.executable, ["-m", "steward", "mcp-serve"]


def bundled_skill_text() -> str:
    repo_root = Path(__file__).resolve().parent.parent
    candidates = (
        repo_root / "skills" / "steward" / "SKILL.md",
        repo_root.parent.parent / "share" / "steward" / "skills" / "steward" / "SKILL.md",
        Path.home() / ".local" / "share" / "steward" / "skills" / "steward" / "SKILL.md",
    )
    for path in candidates:
        if path.is_file():
            return path.read_text(encoding="utf-8")
    raise FileNotFoundError("bundled skills/steward/SKILL.md not found")


def _harness_paths(home: Path, env: dict[str, str]) -> dict[str, dict[str, Path]]:
    claude_dir = Path(env["CLAUDE_CONFIG_DIR"]).expanduser() if env.get("CLAUDE_CONFIG_DIR") else home / ".claude"
    claude_json = (claude_dir / ".claude.json") if claude_dir != (home / ".claude") else (home / ".claude.json")
    codex_dir = Path(env["CODEX_HOME"]).expanduser() if env.get("CODEX_HOME") else home / ".codex"
    dsh_dir = Path(env["DSH_HOME"]).expanduser() if env.get("DSH_HOME") else home / ".dsh"
    agy_dir = home / ".gemini" / "config"
    return {
        "claude": {"dir": claude_dir, "mcp": claude_json},
        "codex": {"dir": codex_dir, "mcp": codex_dir / "config.toml"},
        "dsh": {"dir": dsh_dir},
        "antigravity": {"dir": agy_dir, "plugin": agy_dir / "plugins" / "steward"},
    }


def detect_harnesses(
    *,
    home: Path | None = None,
    env: dict[str, str] | None = None,
    check_path: bool = True,
) -> dict[str, dict[str, Any]]:
    eff_home = (home or Path.home()).expanduser()
    eff_env = dict(os.environ if env is None else env)
    locs = _harness_paths(eff_home, eff_env)
    bins = {"claude": "claude", "codex": "codex", "dsh": "dsh", "antigravity": "agy"}
    found: dict[str, dict[str, Any]] = {}
    for hid in HARNESS_IDS:
        info = locs[hid]
        root = info["dir"]
        has_dir = root.is_dir() or ("mcp" in info and info["mcp"].is_file())
        has_bin = bool(check_path and shutil.which(bins[hid]))
        wired = _is_harness_wired(hid, info)
        found[hid] = {
            "id": hid,
            "label": HARNESS_LABELS[hid],
            "detected": bool(has_dir or has_bin),
            "wired": wired,
            "dir": str(root),
        }
    return found


def _is_harness_wired(hid: str, info: dict[str, Path]) -> bool:
    try:
        if hid == "antigravity":
            return (info["plugin"] / "plugin.json").is_file()
        if hid == "claude":
            if not info["mcp"].is_file():
                return False
            data = json.loads(info["mcp"].read_text(encoding="utf-8"))
            return isinstance(data, dict) and "steward" in (data.get("mcpServers") or {})
        if hid == "codex":
            if not info["mcp"].is_file():
                return False
            data = tomllib.loads(info["mcp"].read_text(encoding="utf-8"))
            return "steward" in (data.get("mcp_servers") or {})
        if hid == "dsh":
            return (info["dir"] / "skills" / "steward" / "SKILL.md").is_file()
    except (OSError, ValueError):
        return False
    return False


def _write_text_atomic(path: Path, text: str, mode: int = 0o644) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    config._atomic_write(path, text, mode, temp_dir=path.parent)


def _rmtree_or_unlink(path: Path) -> bool:
    if path.is_symlink() or path.is_file():
        path.unlink(missing_ok=True)
        return True
    if path.is_dir():
        shutil.rmtree(path, ignore_errors=True)
        return True
    return False


_AGY_LOGO_SVG = """<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 14 14" width="128" height="128" shape-rendering="crispEdges">
  <path fill="#BBD9B5" fill-rule="evenodd" d="M3 2H4V1H9V2H10V3H12V4H9V3H3Z"/>
  <path fill="#C49A7E" fill-rule="evenodd" d="M5 4H6V3H8V4H7V5H5Z"/>
  <path fill="#F3D5C0" fill-rule="evenodd" d="M1 7H2V6H3V5H11V6H12V7H13V9H12V10H11V13H9V11H5V13H3V10H2V9H1ZM5 7V9H6V7ZM8 7V9H9V7Z"/>
  <path fill="#2D2520" fill-rule="evenodd" d="M5 7H6V9H5ZM8 7H9V9H8Z"/>
</svg>
"""


def _remove_managed_md(path: Path) -> bool:
    if not path.is_file():
        return False
    try:
        content = path.read_text(encoding="utf-8")
    except OSError:
        return False
    if _MANAGED_MARK not in content:
        return False
    path.unlink(missing_ok=True)
    return True


_TOML_HEADER_RE = re.compile(r"^\s*\[([^\]]+)\]")


def _upsert_codex_toml(existing: str, command: str, args: list[str]) -> str:
    stripped = _remove_codex_toml(existing).rstrip()
    block = "\n".join([
        f"[mcp_servers.steward] {_TOML_MARK}",
        f"command = {json.dumps(command)}",
        f"args = [{', '.join(json.dumps(a) for a in args)}]",
        "startup_timeout_sec = 15.0",
        "tool_timeout_sec = 2400.0",
    ])
    candidate = f"{stripped}\n\n{block}\n" if stripped else f"{block}\n"
    tomllib.loads(candidate)
    return candidate


def _remove_codex_toml(existing: str) -> str:
    if not existing.strip():
        return ""
    out_lines: list[str] = []
    skipping = False
    for line in existing.splitlines():
        match = _TOML_HEADER_RE.match(line)
        if match:
            table_name = match.group(1).strip().strip('"').strip("'")
            skipping = table_name == "mcp_servers.steward" or table_name.startswith("mcp_servers.steward.")
        if not skipping:
            out_lines.append(line)
    cleaned = "\n".join(out_lines).rstrip()
    result = f"{cleaned}\n" if cleaned else ""
    if result:
        tomllib.loads(result)
    return result


def _dsh_patch_block(command: str, args: list[str]) -> str:
    args_yaml = "\n".join(f"          - {json.dumps(a)}" for a in args)
    return (
        f"{_DSH_PATCH_HEADER}\n"
        "    - id: steward-mcp\n"
        '      name: "@deepseek-ai/dsh-mcp-client"\n'
        "      config:\n"
        "        serverName: steward\n"
        "        transport: stdio\n"
        f"        command: {json.dumps(command)}\n"
        "        args:\n"
        f"{args_yaml}\n"
    )


def _strip_dsh_patch(existing: str) -> str:
    if _DSH_PATCH_HEADER not in existing:
        return existing
    lines = existing.splitlines()
    out: list[str] = []
    skipping = False
    for line in lines:
        if line.strip() == _DSH_PATCH_HEADER:
            skipping = True
            continue
        if skipping:
            stripped = line.strip()
            if line.startswith("- ") or (stripped and not line.startswith(" ") and not stripped.startswith("#")):
                skipping = False
            else:
                continue
        out.append(line)
    cleaned = "\n".join(out).rstrip()
    return f"{cleaned}\n" if cleaned else ""


def _upsert_dsh_patch(existing: str, command: str, args: list[str]) -> str:
    base = _strip_dsh_patch(existing).rstrip()
    block = _dsh_patch_block(command, args)
    if not base or base == "[]":
        return block
    return f"{base}\n\n{block}"


def _materialize_dsh_plugin(command: str, args: list[str]) -> Path:
    plugin_dir = config.state_dir() / "integrations" / "dsh-plugin-steward"
    plugin_dir.mkdir(parents=True, exist_ok=True)
    pkg = {
        "name": "dsh-plugin-steward",
        "version": __version__,
        "description": "Steward context-isolated multi-worldline worker, speculative racing, and blind diff review.",
        "keywords": ["dsh-plugin", "deepseek-harness", "dsh", "steward", "mcp"],
        "license": "Apache-2.0",
        "type": "module",
        "dsh": {"bundle": {"patch": "./cordis.patch.yml"}},
        "files": ["cordis.patch.yml", "README.md"],
    }
    _write_text_atomic(plugin_dir / "package.json", json.dumps(pkg, indent=2) + "\n")
    _write_text_atomic(plugin_dir / "cordis.patch.yml", _dsh_patch_block(command, args))
    _write_text_atomic(
        plugin_dir / "README.md",
        "# dsh-plugin-steward\n\nManaged by `steward connect`.\n",
    )
    return plugin_dir


def wire_harness(
    hid: str,
    *,
    home: Path | None = None,
    env: dict[str, str] | None = None,
    command: tuple[str, list[str]] | None = None,
    skill_text: str | None = None,
    try_dsh_cli: bool = True,
) -> dict[str, Any]:
    if hid not in HARNESS_IDS:
        raise ValueError(f"unknown harness: {hid!r}")
    eff_home = (home or Path.home()).expanduser()
    eff_env = dict(os.environ if env is None else env)
    cmd, args = command if command is not None else resolve_steward_command()
    skill = skill_text if skill_text is not None else bundled_skill_text()
    locs = _harness_paths(eff_home, eff_env)[hid]
    touched: list[str] = []

    if hid == "antigravity":
        pdir = locs["plugin"]
        plugin_json = {
            "name": "steward",
            "displayName": "Steward Microkernel",
            "version": __version__,
            "description": "Context-isolated multi-worldline coding worker, speculative racing, and blind diff review.",
            "logo": "assets/logo.svg",
            "repository": "https://github.com/herenfor/steward",
            "suggestedPrompts": [
                "Use Steward to refactor this module across parallel worldlines and verify tests",
                "Use Steward to race 3 candidate fixes against our failing test command",
                "Run a zero-history Steward blind review on the uncommitted git changes",
            ],
        }
        mcp_json = {"mcpServers": {"steward": {"command": cmd, "args": args}}}
        _write_text_atomic(pdir / "plugin.json", json.dumps(plugin_json, indent=2) + "\n")
        _write_text_atomic(pdir / "assets" / "logo.svg", _AGY_LOGO_SVG)
        _write_text_atomic(pdir / "mcp_config.json", json.dumps(mcp_json, indent=2) + "\n")
        _write_text_atomic(pdir / "skills" / "steward" / "SKILL.md", skill)
        touched.extend([
            str(pdir / "plugin.json"),
            str(pdir / "assets/logo.svg"),
            str(pdir / "mcp_config.json"),
            str(pdir / "skills/steward/SKILL.md"),
        ])
        # Avoid duplicate loose skill alongside the unified Antigravity plugin bundle.
        _rmtree_or_unlink(locs["dir"] / "skills" / "steward")
        return {"harness": hid, "mode": "plugin", "files": touched}

    if hid == "claude":
        mcp_path = locs["mcp"]
        existing_data: dict[str, Any] = {}
        if mcp_path.is_file():
            loaded = json.loads(mcp_path.read_text(encoding="utf-8"))
            if not isinstance(loaded, dict):
                raise ValueError(f"{mcp_path} root must be a JSON object")
            existing_data = loaded
        servers = existing_data.setdefault("mcpServers", {})
        if not isinstance(servers, dict):
            raise ValueError(f"{mcp_path} mcpServers must be a JSON object")
        servers["steward"] = {"type": "stdio", "command": cmd, "args": args, "timeout": 2400000}
        _write_text_atomic(mcp_path, json.dumps(existing_data, indent=2, ensure_ascii=False) + "\n", mode=0o600)
        touched.append(str(mcp_path))

        skill_path = locs["dir"] / "skills" / "steward" / "SKILL.md"
        _write_text_atomic(skill_path, skill)
        touched.append(str(skill_path))
        for cname, (desc, body) in _SLASH_COMMANDS.items():
            cpath = locs["dir"] / "commands" / f"{cname}.md"
            _write_text_atomic(cpath, f"---\ndescription: {desc}\n---\n\n{body}")
            touched.append(str(cpath))
        return {"harness": hid, "mode": "mcp+skill+commands", "files": touched}

    if hid == "codex":
        mcp_path = locs["mcp"]
        old_toml = mcp_path.read_text(encoding="utf-8") if mcp_path.is_file() else ""
        new_toml = _upsert_codex_toml(old_toml, cmd, args)
        _write_text_atomic(mcp_path, new_toml, mode=0o600)
        touched.append(str(mcp_path))

        skill_path = locs["dir"] / "skills" / "steward" / "SKILL.md"
        _write_text_atomic(skill_path, skill)
        touched.append(str(skill_path))
        for pname, (desc, body) in _SLASH_COMMANDS.items():
            ppath = locs["dir"] / "prompts" / f"{pname}.md"
            _write_text_atomic(ppath, f"---\ndescription: {desc}\n---\n\n{body}")
            touched.append(str(ppath))
        return {"harness": hid, "mode": "mcp+skill+prompts", "files": touched}

    # DeepSeek Harness (dsh): global SKILL.md + native zero-coupling bundle plugin (with no-pnpm fallback).
    dsh_root = locs["dir"]
    skill_path = dsh_root / "skills" / "steward" / "SKILL.md"
    _write_text_atomic(skill_path, skill)
    touched.append(str(skill_path))

    plugin_dir = _materialize_dsh_plugin(cmd, args)
    profiles_dir = dsh_root / "profiles"
    profile_dirs = sorted(p for p in profiles_dir.iterdir() if p.is_dir()) if profiles_dir.is_dir() else []
    dsh_bin = shutil.which("dsh") if try_dsh_cli else None
    pnpm_bin = shutil.which("pnpm") if try_dsh_cli else None
    plugin_installed = False
    if dsh_bin and pnpm_bin and profile_dirs:
        ok_all = True
        for pdir in profile_dirs:
            rc, _, _ = mcp.run_peripheral_command(
                [dsh_bin, "plugin", "--profile", pdir.name, "add", str(plugin_dir)],
                timeout=45,
                env={**eff_env, "DSH_HOME": str(dsh_root)},
            )
            if rc != 0:
                ok_all = False
                break
        plugin_installed = ok_all

    if plugin_installed:
        return {"harness": hid, "mode": "dsh-plugin+skill", "plugin_dir": str(plugin_dir), "files": touched}

    patched_profiles = 0
    for pdir in profile_dirs:
        patch_file = pdir / "cordis.patch.yml"
        old_patch = patch_file.read_text(encoding="utf-8") if patch_file.is_file() else ""
        _write_text_atomic(patch_file, _upsert_dsh_patch(old_patch, cmd, args))
        touched.append(str(patch_file))
        patched_profiles += 1
    mode = "cordis-patch+skill" if patched_profiles else "skill"
    return {"harness": hid, "mode": mode, "plugin_dir": str(plugin_dir), "files": touched}


def unwire_harness(
    hid: str,
    *,
    home: Path | None = None,
    env: dict[str, str] | None = None,
    try_dsh_cli: bool = True,
) -> dict[str, Any]:
    if hid not in HARNESS_IDS:
        raise ValueError(f"unknown harness: {hid!r}")
    eff_home = (home or Path.home()).expanduser()
    eff_env = dict(os.environ if env is None else env)
    locs = _harness_paths(eff_home, eff_env)[hid]
    removed: list[str] = []

    if hid == "antigravity":
        for target in (locs["plugin"], locs["dir"] / "skills" / "steward"):
            if _rmtree_or_unlink(target):
                removed.append(str(target))
        return {"harness": hid, "removed": removed}

    if hid == "claude":
        mcp_path = locs["mcp"]
        if mcp_path.is_file():
            loaded = json.loads(mcp_path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict) and isinstance(loaded.get("mcpServers"), dict):
                if loaded["mcpServers"].pop("steward", None) is not None:
                    _write_text_atomic(mcp_path, json.dumps(loaded, indent=2, ensure_ascii=False) + "\n", mode=0o600)
                    removed.append(str(mcp_path))
        sdir = locs["dir"] / "skills" / "steward"
        if _rmtree_or_unlink(sdir):
            removed.append(str(sdir))
        for cname in _SLASH_COMMANDS:
            cpath = locs["dir"] / "commands" / f"{cname}.md"
            if _remove_managed_md(cpath):
                removed.append(str(cpath))
        return {"harness": hid, "removed": removed}

    if hid == "codex":
        mcp_path = locs["mcp"]
        if mcp_path.is_file():
            old_toml = mcp_path.read_text(encoding="utf-8")
            new_toml = _remove_codex_toml(old_toml)
            if new_toml != old_toml:
                _write_text_atomic(mcp_path, new_toml, mode=0o600)
                removed.append(str(mcp_path))
        sdir = locs["dir"] / "skills" / "steward"
        if _rmtree_or_unlink(sdir):
            removed.append(str(sdir))
        for pname in _SLASH_COMMANDS:
            ppath = locs["dir"] / "prompts" / f"{pname}.md"
            if _remove_managed_md(ppath):
                removed.append(str(ppath))
        return {"harness": hid, "removed": removed}

    dsh_root = locs["dir"]
    sdir = dsh_root / "skills" / "steward"
    if _rmtree_or_unlink(sdir):
        removed.append(str(sdir))
    profiles_dir = dsh_root / "profiles"
    if profiles_dir.is_dir():
        dsh_bin = shutil.which("dsh") if try_dsh_cli else None
        pnpm_bin = shutil.which("pnpm") if try_dsh_cli else None
        for pdir in sorted(p for p in profiles_dir.iterdir() if p.is_dir()):
            if dsh_bin and pnpm_bin:
                mcp.run_peripheral_command(
                    [dsh_bin, "plugin", "--profile", pdir.name, "remove", "dsh-plugin-steward"],
                    timeout=30,
                    env={**eff_env, "DSH_HOME": str(dsh_root)},
                )
            patch_file = pdir / "cordis.patch.yml"
            if patch_file.is_file():
                old_patch = patch_file.read_text(encoding="utf-8")
                new_patch = _strip_dsh_patch(old_patch)
                if new_patch != old_patch:
                    _write_text_atomic(patch_file, new_patch)
                    removed.append(str(patch_file))
    return {"harness": hid, "removed": removed}


def _probe_local_magpie(home: Path, env: dict[str, str], timeout: float = 0.6) -> dict[str, Any] | None:
    xdg = env.get("XDG_CONFIG_HOME")
    cfg_root = Path(xdg).expanduser() if xdg else home / ".config"
    settings_path = cfg_root / "magpie" / "settings.json"
    port = 3425
    if settings_path.is_file():
        try:
            raw = json.loads(settings_path.read_text(encoding="utf-8"))
            if isinstance(raw, dict) and isinstance(raw.get("port"), int) and 1 <= raw["port"] <= 65535:
                port = raw["port"]
        except (OSError, ValueError):
            pass
    hello_url = f"http://127.0.0.1:{port}/api/hello"
    req = Request(hello_url, headers={"Accept": "application/json"}, method="GET")
    try:
        with build_opener(ProxyHandler({})).open(req, timeout=timeout) as resp:
            payload = json.loads(resp.read(4096).decode("utf-8"))
    except (URLError, TimeoutError, OSError, ValueError):
        return None
    if isinstance(payload, dict) and payload.get("name") == "magpie":
        return {
            "id": "magpie",
            "label": f"Local Magpie gateway (127.0.0.1:{port})",
            "profile": "magpie",
            "base_url": f"http://127.0.0.1:{port}/v1",
            "api_key": "magpie-steward",
            "api": None,
            "discover": True,
        }
    return None


def _parse_dotenv(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if not path.is_file():
        return values
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except OSError:
        return values
    for raw in lines:
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[7:].strip()
        if "=" not in line:
            continue
        key, _, val = line.partition("=")
        key = key.strip()
        val = val.strip().strip('"').strip("'")
        # Explicitly reject consumer Claude OAuth setup tokens (`sk-ant-oat*`).
        if key and val and not val.startswith("sk-ant-oat"):
            values[key] = val
    return values


def discover_credential_sources(
    *,
    home: Path | None = None,
    env: dict[str, str] | None = None,
    probe_magpie: bool = True,
) -> list[dict[str, Any]]:
    """Discover strictly compliant model/subscription sources without reading OAuth vaults."""
    eff_home = (home or Path.home()).expanduser()
    eff_env = dict(os.environ if env is None else env)
    sources: list[dict[str, Any]] = []

    if probe_magpie and (mag := _probe_local_magpie(eff_home, eff_env)):
        sources.append(mag)

    # DSH standard API keys from ~/.dsh/.env (never consumer OAuth vaults).
    dsh_dir = Path(eff_env["DSH_HOME"]).expanduser() if eff_env.get("DSH_HOME") else eff_home / ".dsh"
    dsh_env = _parse_dotenv(dsh_dir / ".env")
    if ds_key := dsh_env.get("DEEPSEEK_API_KEY"):
        sources.append({
            "id": "dsh-deepseek",
            "label": f"DSH DeepSeek API key ({config.mask_api_key(ds_key)})",
            "profile": "deepseek",
            "base_url": "https://api.deepseek.com/v1",
            "api_key": ds_key,
            "api": "chat",
            "model": "deepseek-reasoner",
            "discover": False,
        })

    for env_key, sid, prof, url, api_proto, default_model in (
        ("OPENAI_API_KEY", "env-openai", "openai", "https://api.openai.com/v1", "responses", "gpt-5.4"),
        ("DEEPSEEK_API_KEY", "env-deepseek", "deepseek", "https://api.deepseek.com/v1", "chat", "deepseek-reasoner"),
        ("ANTHROPIC_API_KEY", "env-anthropic", "anthropic", "https://api.anthropic.com", "anthropic", "claude-sonnet-4-6"),
        ("GEMINI_API_KEY", "env-gemini", "gemini", "https://generativelanguage.googleapis.com", "gemini", "gemini-2.5-pro"),
        ("GOOGLE_API_KEY", "env-google", "gemini", "https://generativelanguage.googleapis.com", "gemini", "gemini-2.5-pro"),
    ):
        val = (eff_env.get(env_key) or "").strip()
        if not val or val.startswith("sk-ant-oat"):
            continue
        if any(s["profile"] == prof and s.get("api_key") == val for s in sources):
            continue
        sources.append({
            "id": sid,
            "label": f"{env_key} ({config.mask_api_key(val)})",
            "profile": prof,
            "base_url": url,
            "api_key": val,
            "api": api_proto,
            "model": default_model,
            "discover": False,
        })
    return sources


def apply_credential_source(source: dict[str, Any], *, set_default: bool = True) -> dict[str, Any]:
    cfg = config.load_config()
    prof_name = str(source["profile"])
    prof = cfg.setdefault("profiles", {}).setdefault(prof_name, {})
    prof["base_url"] = config.normalise_base_url(str(source["base_url"]))
    prof["api_key"] = str(source["api_key"])
    if source.get("api"):
        prof["api"] = str(source["api"])
    discovered_count = 0
    if source.get("discover"):
        try:
            remote = config.discover_remote_models(prof["base_url"], prof["api_key"], api=prof.get("api"))
            if remote:
                discovered_count = len(remote)
                models_map: dict[str, dict[str, Any]] = {}
                for item in remote:
                    entry: dict[str, Any] = {}
                    if item.get("api") in {"responses", "anthropic", "gemini"}:
                        entry["api"] = item["api"]
                    models_map[item["id"]] = entry
                prof["models"] = models_map
                if not prof.get("model"):
                    prof["model"] = remote[0]["id"]
        except RuntimeError:
            pass
    if source.get("model") and not prof.get("model"):
        prof["model"] = str(source["model"])
    if set_default or not cfg.get("default_profile"):
        cfg["default_profile"] = prof_name
    saved_path = config.save_config(cfg)
    return {
        "profile": prof_name,
        "base_url": prof["base_url"],
        "model": prof.get("model"),
        "discovered_models": discovered_count,
        "config_path": str(saved_path),
    }


def setup_chatgpt_siwc(
    profile: str = "chatgpt",
    *,
    model: str = "gpt-5.4",
    set_default: bool = True,
    no_browser: bool = False,
    **login_kwargs,
) -> dict[str, Any]:
    login_info = auth.login_openai_siwc(profile, no_browser=no_browser, **login_kwargs)
    cfg = config.load_config()
    prof = cfg.setdefault("profiles", {}).setdefault(profile, {})
    prof.pop("api_key", None)
    prof["base_url"] = login_info["base_url"]
    prof["api"] = "responses"
    oauth_overrides = {
        k: login_kwargs[k]
        for k in ("issuer", "authorize_url", "token_url", "resource")
        if k in login_kwargs
    }
    prof["oauth"] = auth.openai_siwc_oauth_config(**oauth_overrides)
    if not prof.get("model"):
        prof["model"] = model
    if set_default or not cfg.get("default_profile"):
        cfg["default_profile"] = profile
    saved_path = config.save_config(cfg)
    return {**login_info, "model": prof["model"], "config_path": str(saved_path)}
