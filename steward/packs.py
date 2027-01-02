"""Expand an explicitly authorized domain pack into ordinary tool policy."""
import json
import math
import os
import re
import stat
from collections.abc import Sequence
from contextlib import contextmanager
from dataclasses import dataclass, replace
from pathlib import Path

from . import config, skills
from .paths import (READ_FLAGS, DeclaredTool, DeclaredToolPack, ExecutionPolicy, ReadMount, _mount_index, file_parent,
                    is_read_only_permission, mount_read_roots, mount_write_roots, open_directory,
                    validate_path_prepend)

PACK_SCHEMA = "steward.pack.v1"
MOUNT_NOTE_PREFIX = "Reference mounts (read-only): "
WRITE_MOUNT_NOTE_PREFIX = "Off-Bonsai writable mounts (trunk only): "
_PACK_NAME = re.compile(r"^[A-Za-z0-9_.-]{1,64}$")
_ALLOWED_KEYS = frozenset({"schema", "name", "version", "index", "bin", "checks", "tools"})
_TOOL_KEYS = frozenset({"name", "description", "readOnly", "timeoutMs", "inputSchema"})
_MAX_TOOL_TIMEOUT_MS = 1_800_000


@dataclass(frozen=True)
class DomainPack:
    name: str
    mount: ReadMount
    version: str | None = None
    bin_dir: Path | None = None
    checks: tuple[str, ...] = ()
    tools: tuple[DeclaredTool, ...] = ()


def verify_pack_executable(pack_root: Path, raw_exec: str) -> str:
    """Verify a pack tool executable inside pack_root without following symlinks."""
    if (not isinstance(raw_exec, str) or not raw_exec.strip() or "\\" in raw_exec
            or "\0" in raw_exec or raw_exec.startswith("/") or raw_exec.endswith("/")):
        raise ValueError(f"tool exec must be a relative POSIX path: {raw_exec!r}")
    if ".." in raw_exec.split("/"):
        raise ValueError(f"tool exec must stay inside pack root: {raw_exec!r}")
    rel = Path(raw_exec).as_posix()
    with file_parent(pack_root, rel) as (parent, leaf):
        fd = os.open(leaf, READ_FLAGS, dir_fd=parent)
        try:
            st = os.fstat(fd)
            if not stat.S_ISREG(st.st_mode):
                raise ValueError(f"tool exec is not a regular file: {pack_root / rel}")
            if not (st.st_mode & 0o111):
                raise ValueError(f"tool exec is not executable: {pack_root / rel}")
        finally:
            os.close(fd)
    return rel


def parse_declared_tools(raw_list, *, require_exec: bool, pack_root: Path | None = None) -> tuple[DeclaredTool, ...]:
    """Validate declared tool descriptors for a Domain Pack or ACP host."""
    if not isinstance(raw_list, list):
        raise ValueError("tools must be a list")
    if require_exec and pack_root is None:
        raise ValueError("pack_root is required when require_exec is True")
    allowed = _TOOL_KEYS | {"exec"} if require_exec else _TOOL_KEYS
    seen: set[str] = set()
    parsed: list[DeclaredTool] = []
    for item in raw_list:
        if not isinstance(item, dict):
            raise ValueError("each declared tool must be an object")
        if not require_exec and "exec" in item:
            raise ValueError("host tools must not declare exec")
        if unknown := set(item) - allowed:
            raise ValueError(f"unknown declared tool keys: {', '.join(sorted(unknown))}")
        name = item.get("name")
        if not isinstance(name, str) or not _PACK_NAME.fullmatch(name):
            raise ValueError(f"invalid declared tool name: {name!r}")
        if name in seen:
            raise ValueError(f"duplicate declared tool name: {name}")
        seen.add(name)
        desc = item.get("description")
        if not isinstance(desc, str) or not desc.strip() or len(desc) > 1024:
            raise ValueError(f"tool {name}: description must be a non-empty string (<= 1024 chars)")
        read_only = item.get("readOnly", False)
        if not isinstance(read_only, bool):
            raise ValueError(f"tool {name}: readOnly must be a boolean")
        timeout_ms = item.get("timeoutMs", 120_000)
        if type(timeout_ms) is not int or not (1 <= timeout_ms <= _MAX_TOOL_TIMEOUT_MS):
            raise ValueError(f"tool {name}: timeoutMs must be an integer in 1..{_MAX_TOOL_TIMEOUT_MS}")
        raw_schema = item["inputSchema"] if "inputSchema" in item else {"type": "object"}
        if not isinstance(raw_schema, dict) or raw_schema.get("type") != "object":
            raise ValueError(f"tool {name}: inputSchema must be a JSON Schema object with type 'object'")
        if "properties" in raw_schema:
            props = raw_schema["properties"]
            if not isinstance(props, dict) or any(not isinstance(k, str) or not isinstance(v, dict)
                                                  for k, v in props.items()):
                raise ValueError(f"tool {name}: inputSchema.properties must map names to schema objects")
        if "required" in raw_schema:
            req = raw_schema["required"]
            if not isinstance(req, list) or any(not isinstance(k, str) for k in req):
                raise ValueError(f"tool {name}: inputSchema.required must be a list of strings")
        if "additionalProperties" in raw_schema and not isinstance(raw_schema["additionalProperties"], (bool, dict)):
            raise ValueError(f"tool {name}: inputSchema.additionalProperties must be a boolean or object")
        try:
            schema = json.loads(json.dumps(raw_schema))
        except (TypeError, ValueError) as exc:
            raise ValueError(f"tool {name}: inputSchema must be JSON-serializable") from exc
        executable = None
        if require_exec:
            if "exec" not in item:
                raise ValueError(f"tool {name}: pack tool requires exec")
            try:
                executable = verify_pack_executable(pack_root, item["exec"])
            except OSError as exc:
                raise ValueError(f"tool {name}: invalid exec {item['exec']!r}: {exc}") from exc
        parsed.append(DeclaredTool(name, desc, schema, read_only=read_only,
                                   timeout_ms=timeout_ms, executable=executable))
    return tuple(parsed)


def _matches_json_type(value, expected: str) -> bool:
    if expected == "string":
        return isinstance(value, str)
    if expected == "boolean":
        return isinstance(value, bool)
    if expected == "integer":
        return type(value) is int
    if expected == "number":
        return not isinstance(value, bool) and isinstance(value, (int, float)) and math.isfinite(value)
    if expected == "array":
        return isinstance(value, list)
    if expected == "object":
        return isinstance(value, dict)
    if expected == "null":
        return value is None
    return True


def validate_declared_arguments(tool: DeclaredTool, arguments: dict) -> dict:
    """Validate tool call arguments against a DeclaredTool's top-level inputSchema."""
    if not isinstance(arguments, dict):
        raise ValueError(f"{tool.name}: arguments must be an object")
    schema = tool.input_schema if isinstance(tool.input_schema, dict) else {"type": "object"}
    props = schema.get("properties") if isinstance(schema.get("properties"), dict) else {}
    required = schema.get("required") if isinstance(schema.get("required"), list) else []
    missing = [k for k in required if k not in arguments]
    if missing:
        raise ValueError(f"{tool.name}: missing required arguments: {', '.join(missing)}")
    if schema.get("additionalProperties") is False:
        extra = sorted(set(arguments) - set(props))
        if extra:
            raise ValueError(f"{tool.name}: unexpected arguments: {', '.join(extra)}")
    for key, value in arguments.items():
        prop = props.get(key)
        if not isinstance(prop, dict):
            continue
        expected = prop.get("type")
        if isinstance(expected, str):
            if not _matches_json_type(value, expected):
                raise ValueError(f"{tool.name}: argument {key!r} must have type {expected}")
        elif isinstance(expected, list) and expected:
            if not any(_matches_json_type(value, t) for t in expected if isinstance(t, str)):
                raise ValueError(f"{tool.name}: argument {key!r} must match one of {expected}")
        if "enum" in prop and isinstance(prop["enum"], list):
            if not any(value == opt and (type(value) is bool) == (type(opt) is bool) for opt in prop["enum"]):
                raise ValueError(f"{tool.name}: argument {key!r} must be one of {prop['enum']}")
    return dict(arguments)


@contextmanager
def _regular_file(root, rel):
    with file_parent(root, rel) as (parent, name):
        with open(name, encoding="utf-8", opener=lambda n, _: os.open(n, READ_FLAGS, dir_fd=parent)) as f:
            if not stat.S_ISREG(os.fstat(f.fileno()).st_mode):
                raise ValueError(f"not a regular file: {root / rel}")
            yield f


def _load_manifest(mount: ReadMount) -> DomainPack:
    root = mount.canon
    try:
        with _regular_file(root, "pack.json") as f:
            data = json.load(f)
    except OSError as exc:
        raise ValueError(f"missing pack.json in {root}; pass bare directories with --read-dir") from exc
    if not isinstance(data, dict):
        raise ValueError("pack.json must be an object")
    if unknown := set(data) - _ALLOWED_KEYS:
        raise ValueError(f"unknown pack.json keys: {', '.join(sorted(unknown))}")
    if data.get("schema") != PACK_SCHEMA:
        raise ValueError(f"expected schema {PACK_SCHEMA}")
    name, version = data.get("name"), data.get("version")
    if not isinstance(name, str) or not _PACK_NAME.fullmatch(name):
        raise ValueError("invalid pack name")
    if "version" in data and not (isinstance(version, str) and version.strip() and len(version) <= 64):
        raise ValueError("invalid pack version")

    for key in ("index", "bin"):
        if key in data and not isinstance(data[key], str):
            raise ValueError(f"pack {key} must be a relative path")
    bin_dir = None
    try:
        if "index" in data:
            index = data["index"]
            with _regular_file(root, index):
                pass
        else:
            index = _mount_index(root)
        if "bin" in data:
            with file_parent(root, data["bin"]) as (fd, leaf), open_directory(leaf, fd):
                bin_dir, = validate_path_prepend([root / data["bin"]])
    except OSError as exc:
        raise ValueError(f"invalid pack path in {root}: {exc}") from exc
    checks = config.check_commands(data.get("checks", []), "checks")
    tools = parse_declared_tools(data["tools"], require_exec=True, pack_root=root) if "tools" in data else ()
    return DomainPack(name, replace(mount, index=index), version, bin_dir, checks, tools)


def load_pack(raw_dir: str | Path) -> DomainPack:
    return _load_manifest(ReadMount.directory(raw_dir))


def format_mount_note(read_roots: Sequence[ReadMount], packs_by_canon: dict[Path, DomainPack]) -> str:
    if not read_roots:
        return ""
    items = []
    for m in read_roots:
        details = []
        if pack := packs_by_canon.get(m.canon):
            details.append(f"pack {pack.name}")
        if m.index:
            details.append(f"index: {m.canon / m.index}")
        items.append(f"{m.canon} ({', '.join(details)})" if details else str(m.canon))
    return MOUNT_NOTE_PREFIX + "; ".join(items).replace("\r", "\\r").replace("\n", "\\n")


def resolve_execution_policy(*, explicit_read_dirs=(), explicit_packs=(), ambient_read_dirs=(), ambient_packs=(),
                             explicit_write_dirs=(), ambient_write_dirs=(), write_workspace=None, store_root=None,
                             selected_skills=None, explicit_skills=None, no_skills=False, cfg=None,
                             workspace=None, spill_dir=None, protected=(), base_policy: ExecutionPolicy | None = None
                             ) -> tuple[ExecutionPolicy, tuple[str, ...]]:
    base = base_policy or ExecutionPolicy()
    explicit_read_dirs = (*base.read_roots, *explicit_read_dirs)
    protected = (*protected, *config.sensitive_paths(), *base.published_log_roots)
    options = dict(workspace=workspace, spill_dir=spill_dir, protected=protected)
    roots, pack_mounts = [], {}
    for dirs, packs, skip in ((explicit_read_dirs, explicit_packs, False), (ambient_read_dirs, ambient_packs, True)):
        for m in mount_read_roots(map(ReadMount.directory, packs), **options, skip_overlapping_workspace=skip):
            pack_mounts.setdefault(m.canon, m)
            roots.append(m)
        roots.extend(mount_read_roots(dirs, **options, skip_overlapping_workspace=skip))
    # Validate the combined layout before opening any manifests.
    roots = mount_read_roots(roots)
    by_canon = {canon: _load_manifest(m) for canon, m in pack_mounts.items()}
    roots = tuple(by_canon[m.canon].mount if m.canon in by_canon else m for m in roots)
    note = format_mount_note(roots, by_canon)
    if selected_skills is None:
        selected_skills = skills.select_skills(config.load_config() if cfg is None else cfg, cwd=workspace,
                                                explicit_skills=explicit_skills, no_skills=no_skills)
    cwd = Path(workspace).resolve() if workspace is not None else None
    for skill in selected_skills:
        if cwd is not None and skill.canon.is_relative_to(cwd):
            continue
        if not any(skill.canon.is_relative_to(m.canon) for m in roots):
            roots = mount_read_roots((*roots, ReadMount(skill.path, skill.canon, 'SKILL.md')), **options)
    # Skill-only grants have their own catalog, never a pack or a PATH entry.
    skill_note = skills.format_skill_note(selected_skills, cwd)
    # A fork keeps reference discovery relative to its source, but writes bind to its destination.
    writable = mount_write_roots((*base.write_roots, *explicit_write_dirs, *ambient_write_dirs),
                                 workspace=workspace if write_workspace is None else write_workspace,
                                 spill_dir=spill_dir, protected=protected, store_root=store_root, read_roots=roots)
    write_note = (WRITE_MOUNT_NOTE_PREFIX + '; '.join(str(m.canon) for m in writable)
                  .replace('\r', '\\r').replace('\n', '\\n')) if writable else ''
    prefixes = (MOUNT_NOTE_PREFIX, skills.SKILL_NOTE_PREFIX, WRITE_MOUNT_NOTE_PREFIX)
    notes = tuple(n for n in base.context_notes if not n.startswith(prefixes))
    bins = tuple(p.bin_dir for p in by_canon.values() if p.bin_dir)
    existing_tool_packs = tuple(tp for tp in base.tool_packs if tp.root not in by_canon)
    tool_packs = existing_tool_packs + tuple(
        DeclaredToolPack(p.name, p.mount.canon, p.tools) for p in by_canon.values() if p.tools)
    seen_pack_names: set[str] = set()
    for tp in tool_packs:
        if tp.name in seen_pack_names:
            raise ValueError(f"duplicate tool pack name: {tp.name}")
        seen_pack_names.add(tp.name)
    policy = replace(base, read_roots=roots, write_roots=writable,
                     path_prepend=tuple(dict.fromkeys(base.path_prepend + bins)),
                     context_notes=tuple(filter(None, (note, write_note, skill_note, *notes))),
                     tool_packs=tool_packs)
    return policy, tuple(dict.fromkeys(c for p in by_canon.values() for c in p.checks))


def apply_pack_checks(resolved, checks):
    if checks and not resolved.get("checks_configured"):
        resolved["verification_commands"] = () if is_read_only_permission(resolved["permissions"]) else checks
