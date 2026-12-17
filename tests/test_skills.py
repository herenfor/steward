"""SKILL.md discovery, selection, grants and tail catalogs."""
import json
import os
from pathlib import Path
from types import SimpleNamespace

import pytest

from steward import cli, config, context, mcp, packs, skills
from steward.dag import Store, VerificationContract
from steward.tools import Tools
from test_acp import install_replies, workspace
from steward.llm import ModelReply


def bundle(path, name='manual', description='>-\n  One; two\n  three.'):
    path.mkdir(parents=True)
    (path / 'SKILL.md').write_text(f'---\nname: {name}\ndescription: {description}\n---\nBODY')
    return path


def test_inventory_and_registry(workspace, tmp_path, monkeypatch, capsys):
    monkeypatch.setenv('HOME', str(tmp_path))
    global_root = config.config_path().parent / 'skills'
    global_root.mkdir()
    target = bundle(tmp_path / 'other')
    link = global_root / 'manual'
    link.symlink_to(target)
    bundle(global_root / '.system')
    internal = bundle(workspace / '.agents/skills/inside', "'inside'", '"do it"')
    for parent in ('.claude', '.gemini/config', '.codex'):
        root = tmp_path / parent / 'skills'
        bundle(root / 'it', parent.split('/')[0][1:])
        (root / 'duplicate').symlink_to(target)
        bundle(root / '.git')

    def inventory(*args):
        assert cli.main(['skill', 'list', '--output', 'json', *args]) == 0
        result = json.loads(capsys.readouterr().out)
        assert result['schema'] == 'steward.skills.v1'
        return result['skills']

    [row] = inventory()
    assert row == dict(name='manual', description=r'One\; two three.', path=str(link), skill_file=str(target / 'SKILL.md'),
                       scope='global', registered=False, enabled=True, valid=True)
    rows = inventory('--cwd', str(workspace), '--discover-external')
    assert [s['scope'] for s in rows] == ['workspace', 'global', 'external', 'external', 'external']
    assert all(not s['registered'] and not s['enabled'] and s['valid'] for s in rows[2:])
    for action in ('disable', 'enable'):
        assert cli.main(['skill', action, 'manual']) == 0
        assert inventory() == [dict(row, registered=True, enabled=action == 'enable')]
    assert cli.main(['skill', 'remove', 'manual']) == 0 and link.is_symlink()
    assert cli.main(['skill', 'add', 'alias', str(target), '--disabled']) == 0
    assert inventory() == [dict(row, registered=True, enabled=False, name='alias')]
    assert cli.main(['skill', 'add', str(internal)]) == 0
    assert inventory('--cwd', str(workspace))[0]['registered']
    assert cli.main(['skill', 'remove', 'inside']) == 0 and internal.exists()
    assert cli.main(['skill', 'add', str(tmp_path)]) == 1
    assert cli.main(['skill', 'enable', 'missing']) == 1
    cfg = config.load_config()
    assert not skills.select_skills(cfg)
    assert [s.name for s in skills.select_skills(cfg, cwd=workspace)] == ['inside']
    assert not skills.select_skills(cfg, cwd=workspace, explicit_skills=[])
    assert not skills.select_skills(cfg, cwd=workspace, no_skills=True)
    selected = skills.select_skills(cfg, cwd=workspace, explicit_skills=['alias', str(tmp_path / '.codex/skills/it')])
    assert [s.name for s in selected] == ['alias', 'codex']
    with pytest.raises(ValueError):
        skills.select_skills(cfg, explicit_skills=['codex'])


@pytest.mark.parametrize('description', ['', '|', '|-', '|+', '>', '>-', '>+'])
def test_frontmatter_bound_and_real_bundle(workspace, description):
    skill = bundle(workspace / 'test', '"first"', description + '\n  Help\n  now')
    assert skills.load_skill(skill).description == 'Help now'
    file = skill / 'SKILL.md'
    file.write_bytes(file.read_bytes() + b'\xff' * 20000)
    assert skills.load_skill(skill).valid
    file.write_text('---\nname: hi\ndescription: ' + '猫' * 6000 + '\n---\n')
    assert not skills.load_skill(skill).valid
    real = skills.load_skill(Path(__file__).parents[1] / 'skills/steward')
    assert real.name == 'steward' and real.valid and len(real.description) <= 240


@pytest.mark.parametrize('registry', [[], {'foo': []}, {'foo': {'path': 'relative'}},
                                     {'foo': {'path': '/opt/skill', 'enabled': 1}}, {'a b': {'path': '~/skill'}}])
def test_invalid_registry(workspace, registry):
    with pytest.raises(ValueError):
        config.save_config(dict(profiles={}, skills=registry))


def test_workspace_and_external_read_authority(workspace, tmp_path):
    root = workspace / '.steward/skills'
    bundle(root / 'a', 'inside')
    outer = bundle(tmp_path / 'ref/bundle', 'outside')
    (root / 'linked').symlink_to(outer)
    (root / 'unsafe').mkdir()
    (root / 'unsafe/SKILL.md').symlink_to(outer / 'SKILL.md')
    (root / 'pipe').mkdir()
    os.mkfifo(root / 'pipe/SKILL.md')
    assert {s.name: s.valid for s in skills.discover_skills({}, cwd=workspace)} == {
        'inside': True, 'linked': False, 'unsafe': False, 'pipe': False}
    for target in ('linked', 'unsafe', 'pipe'):
        with pytest.raises(ValueError):
            packs.resolve_execution_policy(workspace=workspace, explicit_skills=[target])
    policy, checks = packs.resolve_execution_policy(workspace=workspace)
    assert not policy.read_roots and not checks
    assert '.steward/skills/a/SKILL.md' in policy.context_notes[0]
    args = dict(workspace=workspace, explicit_skills=[str(outer)])
    policy, checks = packs.resolve_execution_policy(**args)
    assert not policy.path_prepend and not checks and len(policy.read_roots) == 1
    assert policy.read_roots[0].index == 'SKILL.md'
    [note] = policy.context_notes
    assert note.startswith(skills.SKILL_NOTE_PREFIX) and str(outer / 'SKILL.md') in note and 'BODY' not in note
    with Store(tmp_path / 'db') as store:
        view = Tools(db=store.db, workspace=workspace, policy=policy)
        assert 'BODY' in view._read({'file_path': str(outer / 'SKILL.md')})
        (outer / 'escape').symlink_to(workspace / 'note.txt')
        with pytest.raises((OSError, ValueError)):
            view._read({'file_path': str(outer / 'escape')})
    policy, _ = packs.resolve_execution_policy(**args, explicit_read_dirs=[outer.parent])
    assert len(policy.read_roots) == 1 and len(policy.context_notes) == 2
    with pytest.raises(ValueError):
        packs.resolve_execution_policy(**args, protected=[outer / 'secret'])
    with pytest.raises(ValueError):
        packs.resolve_execution_policy(**args, spill_dir=outer)
    with pytest.raises(ValueError):
        packs.resolve_execution_policy(workspace=outer / 'child', explicit_skills=[str(outer)])


@pytest.mark.parametrize('command', ['acp', 'run', 'race'])
def test_flags(command):
    args = cli._parser().parse_args(['--skill', 'a', command, '--skill', 'b'])
    assert args.skills == ['a', 'b']
    with pytest.raises(SystemExit) as exc:
        cli.main(['--no-skills', command, '--skill', 'b'])
    assert exc.value.code == 2


def test_cli_skill_selection(workspace, monkeypatch):
    bundle(workspace / '.agents/skills/a')
    calls = install_replies(monkeypatch, ModelReply(text='ok'), ModelReply(text='ok'))
    for options in ([], ['--no-skills']):
        assert cli.main(['run', '--cwd', str(workspace), *options, 'Inspect']) == 0
    first, second = [payload for _, payload in calls]
    assert first['tools'] == second['tools'] and first['messages'][0] == second['messages'][0]
    assert skills.SKILL_NOTE_PREFIX in str(first) and skills.SKILL_NOTE_PREFIX not in str(second)


@pytest.mark.parametrize('prefix', [skills.SKILL_NOTE_PREFIX, packs.MOUNT_NOTE_PREFIX, mcp.MCP_CATALOG_PREFIX])
def test_catalog_transition_and_fold(prefix):
    tools = SimpleNamespace(has_verifier=lambda: False, workspace=None, context_notes=())
    messages = []

    def pending():
        return context.pending_context_note(messages, tools, VerificationContract(None, ()))

    assert pending() is None
    for value in ('A', 'B', 'A', 'none'):
        tools.context_notes = (prefix + value,) if value != 'none' else ()
        note = pending()
        assert note == dict(role='context', content=prefix + value)
        messages.append(note)
        assert pending() is None
    messages.clear()
    assert pending() is None
    tools.context_notes = (prefix + 'A',)
    assert pending()['content'] == prefix + 'A'
