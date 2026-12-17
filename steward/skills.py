"""Passive reference bundles. Only their bounded frontmatter enters the catalog."""
from __future__ import annotations

import json
import re
from dataclasses import dataclass, replace
from pathlib import Path

from . import config
from .paths import ReadMount

SKILL_SCHEMA = 'steward.skills.v1'
SKILL_NOTE_PREFIX = 'Available skills (read SKILL.md on demand): '
_NAME = re.compile(r'[A-Za-z0-9_.-]{1,64}')


@dataclass(frozen=True)
class Skill:
    name: str
    description: str
    path: Path
    canon: Path
    scope: str
    registered: bool
    enabled: bool
    valid: bool

    @property
    def skill_file(self) -> Path:
        return self.canon / 'SKILL.md'

    def summary(self) -> dict:
        return dict(name=self.name, description=self.description, path=str(self.path), skill_file=str(self.skill_file),
                    scope=self.scope, registered=self.registered, enabled=self.enabled, valid=self.valid)


def validate_registry(entries: dict) -> None:
    if not isinstance(entries, dict):
        raise ValueError('skills must be an object')
    for name, entry in entries.items():
        if not isinstance(name, str) or not _NAME.fullmatch(name) or not isinstance(entry, dict):
            raise ValueError(f'invalid skill entry: {name!r}')
        path = entry.get('path')
        if not isinstance(path, str) or not path.startswith(('/', '~/')) or '\0' in path:
            raise ValueError(f'skill {name}: expected an absolute or ~/ path')
        if not isinstance(entry.get('enabled', True), bool):
            raise ValueError(f'skill {name}: enabled must be a boolean')


def _frontmatter(root: Path) -> tuple[str, str]:
    from .packs import _regular_file

    with _regular_file(root, 'SKILL.md') as stream:
        # Bound bytes, not characters. Never decode the (possibly much larger) body.
        data = stream.buffer.read(16 * 1024)
    match = re.match(rb'\A---[ \t]*\r?\n(.*?)^---[ \t]*\r?$', data, re.M | re.S)
    if not match:
        raise ValueError('missing skill frontmatter')
    lines = match[1].decode('utf-8').splitlines()
    fields = {}
    for i, line in enumerate(lines):
        key, colon, value = line.partition(':')
        if not colon or key not in ('name', 'description'):
            continue
        value = value.strip()
        if value in ('', '>', '>-', '>+', '|', '|-', '|+'):
            block = []
            for part in lines[i + 1:]:
                if part and not part[0].isspace():
                    break
                block.append(part.strip())
            value = ' '.join(block).strip()
        elif value.startswith('"'):
            value = json.loads(value)
        elif value.startswith("'"):
            if not re.fullmatch("'(?:[^']|'')*'", value):
                raise ValueError('invalid quoted scalar')
            value = value[1:-1].replace("''", "'")
        elif value.startswith(('[', '{', '#')):
            raise ValueError('expected scalar')
        fields[key] = value
    name = fields.get('name', '')
    description = ' '.join(fields.get('description', '').split()).replace(';', r'\;')[:240]
    if not (_NAME.fullmatch(name) and description):
        raise ValueError('expected a skill name and description')
    return name, description


def load_skill(path, scope='registered') -> Skill:
    alias = canon = Path(path).expanduser().absolute()
    try:
        mount = ReadMount.directory(alias)
        alias, canon = mount.alias, mount.canon
        if scope == 'workspace' and alias != canon:
            raise ValueError('workspace skills cannot be symlinks')
        name, description = _frontmatter(canon)
    except (OSError, ValueError, RuntimeError):
        name, description = alias.name, ''
    return Skill(name, description, alias, canon, scope, scope == 'registered', scope != 'external', bool(description))


def discover_skills(cfg, *, cwd=None, discover_external=False) -> list[Skill]:
    found = {}

    def scan(root, scope):
        if not root.is_dir():
            return
        for entry in sorted(root.iterdir()):
            if entry.name.startswith('.') or not (entry.is_dir() or entry.is_symlink()):
                continue
            skill = load_skill(entry, scope)
            # A workspace symlink is not a grant, nor may it shadow a real grant.
            key = skill.path if scope == 'workspace' and not skill.valid else skill.canon
            found.setdefault(key, skill)

    if cwd is not None:
        for parent in ('.steward', '.agents'):
            scan(Path(cwd).resolve() / parent / 'skills', 'workspace')
    scan(config.config_path().parent / 'skills', 'global')
    for alias, entry in cfg.get('skills', {}).items():
        skill = load_skill(entry['path'])
        found[skill.canon] = replace(found.get(skill.canon, skill), name=alias, registered=True,
                                     enabled=entry.get('enabled', True))
    if discover_external:
        for parent in ('.claude', '.codex', '.gemini/config'):
            scan(Path.home() / parent / 'skills', 'external')
    return list(found.values())


def select_skills(cfg, *, cwd=None, explicit_skills=None, no_skills=False) -> tuple[Skill, ...]:
    if no_skills and explicit_skills:
        raise ValueError('cannot combine --skill with --no-skills')
    if no_skills or (explicit_skills is not None and not explicit_skills):
        return ()
    inventory = discover_skills(cfg, cwd=cwd)
    if explicit_skills is None:
        return tuple(s for s in inventory if s.enabled and s.valid)
    selected = {}
    for target in explicit_skills:
        if not str(target).strip():
            raise ValueError('expected a skill name or directory')
        skill = next((s for s in inventory if s.name == target), None)
        if skill is None:
            path = Path(target).expanduser()
            if cwd is not None:
                path = Path(cwd) / path
            skill = load_skill(path)
            skill = next((s for s in inventory if s.path == skill.path or (s.valid and s.canon == skill.canon)), skill)
        if not skill.valid:
            raise ValueError(f'unknown or invalid skill: {target}')
        selected[skill.canon] = skill
    return tuple(selected.values())


def format_skill_note(selected, workspace: Path | None) -> str:
    items = []
    for skill in selected:
        path = skill.skill_file
        if workspace is not None and path.is_relative_to(workspace):
            path = path.relative_to(workspace)
        display = path.as_posix().replace(';', r'\;').replace('\r', r'\r').replace('\n', r'\n')
        items.append(f'{skill.name} — {skill.description} [{display}]')
    return SKILL_NOTE_PREFIX + '; '.join(items) if items else ''
