"""Expand an explicitly authorized domain pack into ordinary tool policy."""
import json
import os
import re
import stat
from collections.abc import Sequence
from contextlib import contextmanager
from dataclasses import dataclass, replace
from pathlib import Path

from . import config, skills
from .paths import (READ_FLAGS, ExecutionPolicy, ReadMount, _mount_index, file_parent, is_read_only_permission,
                    mount_read_roots, mount_write_roots, open_directory, validate_path_prepend)

PACK_SCHEMA = "steward.pack.v1"
MOUNT_NOTE_PREFIX = "Reference mounts (read-only): "
WRITE_MOUNT_NOTE_PREFIX = "Off-Bonsai writable mounts (trunk only): "
_PACK_NAME = re.compile(r"^[A-Za-z0-9_.-]{1,64}$")
_ALLOWED_KEYS = frozenset({"schema", "name", "version", "index", "bin", "checks"})


@dataclass(frozen=True)
class DomainPack:
    name: str
    mount: ReadMount
    version: str | None = None
    bin_dir: Path | None = None
    checks: tuple[str, ...] = ()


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
    return DomainPack(name, replace(mount, index=index), version, bin_dir, checks)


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
    policy = replace(base, read_roots=roots, write_roots=writable,
                     path_prepend=tuple(dict.fromkeys(base.path_prepend + bins)),
                     context_notes=tuple(filter(None, (note, write_note, skill_note, *notes))))
    return policy, tuple(dict.fromkeys(c for p in by_canon.values() for c in p.checks))


def apply_pack_checks(resolved, checks):
    if checks and not resolved.get("checks_configured"):
        resolved["verification_commands"] = () if is_read_only_permission(resolved["permissions"]) else checks
