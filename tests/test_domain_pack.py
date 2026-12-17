"""Domain Pack Contract v1: one grant, ordinary reads, ordinary bash receipts."""
import asyncio
import json
import re
import sqlite3
from contextlib import closing

import pytest

from steward import cli, config, context, mcp, packs, snapshots, worldline
from steward.dag import Store, VerificationContract
from steward.llm import ModelReply, OpenAIStreamClient, ToolCall
from steward.paths import ExecutionPolicy, ReadMount
from steward.session import open_session
from steward.tools import DEFAULT_SYSTEM_PROMPT, TOOL_NAMES, Tools
from test_acp import install_replies, server, workspace


@pytest.fixture
def pack(tmp_path):
    root = tmp_path / 'Toy EDA'
    (root / 'bin').mkdir(parents=True)
    (root / 'reference').mkdir()
    (root / 'pack.json').write_text(json.dumps({
        'schema': 'steward.pack.v1', 'name': 'toy-eda', 'version': '1',
        'index': 'llms.txt', 'bin': 'bin', 'checks': ['dsl-lint'],
    }))
    (root / 'llms.txt').write_text('set_clock, E_CLOCK: reference/set_clock.md\n')
    (root / 'reference/set_clock.md').write_text('''# set_clock
## Syntax
set_clock NAME PERIOD
## Arguments
NAME is the clock signal. PERIOD is measured in ns.
## Constraints
PERIOD must be a positive integer.
## Diagnostics
E_CLOCK: check syntax and period.
''')
    lint = root / 'bin/dsl-lint'
    lint.write_text('''#!/usr/bin/env python3
from pathlib import Path
import re

doc = Path(__file__).resolve().parents[1] / 'reference/set_clock.md'
for path in Path.cwd().glob('*.dsl'):
    for line in path.read_text().splitlines():
        if not re.fullmatch(r'set_clock [A-Za-z_]+ [1-9][0-9]*', line):
            print(f'E_CLOCK: {line}\\n[DOC] {doc}#L6-L7')
            raise SystemExit(1)
print('dsl-lint: OK')
''')
    lint.chmod(0o755)
    return root


def request(call_id, name, **args):
    return ModelReply(tool_calls=[ToolCall(call_id, name, args)])


@pytest.mark.parametrize('transport', ['cli', 'acp'])
def test_toy_eda_closed_loop(pack, workspace, monkeypatch, transport):
    index, doc = pack / 'llms.txt', pack / 'reference/set_clock.md'
    note = f'{packs.MOUNT_NOTE_PREFIX}{pack} (pack toy-eda, index: {index}) {worldline.PROBE_CONTEXT_NOTE}'
    card = f'set_clock NAME PERIOD takes a positive integer period in ns. {doc}#L6-L7'
    clients = set()

    def stream(client, payload, on_delta=None):
        clients.add(client)
        msgs = payload['messages']
        prompt = DEFAULT_SYSTEM_PROMPT + ('\n\n' + mcp.MCP_NOTE if transport == 'acp' else '')
        assert msgs[0] == {'role': 'system', 'content': prompt}
        assert {t['function']['name'] for t in payload['tools']} == set(TOOL_NAMES) | (
            {'mcp_list', 'mcp_call'} if transport == 'acp' else set())
        last = msgs[-1]
        text, call_id = last['content'], last.get('tool_call_id')
        if text.startswith('[P1/1]'):
            return request('router', 'read', file_path=str(index))
        if call_id == 'router':
            rel = re.search(r'E_CLOCK: (\S+)', text)[1]
            return request('outline', 'read', file_path=str(pack / rel), outline=True)
        if call_id == 'outline':
            start = int(re.search(r'(\d+): ## Constraints', text)[1])
            return request('slice', 'read', file_path=str(doc), offset=start, limit=2)
        if call_id == 'slice':
            assert '7: PERIOD must be a positive integer.' in text
            return ModelReply(text=card)
        if text.startswith(worldline.PROBE_COLLAPSE_NOTE):
            assert card in text
            return request('bug', 'write', file_path='clock.dsl', content='set_clock clk 0\n')
        if call_id in ('bug', 'fix'):
            return request('fail' if call_id == 'bug' else 'pass', 'bash', command='dsl-lint')
        if call_id == 'fail':
            assert '[exit code: 1]' in text
            path, a, b = re.search(r'\[DOC\] (.+)#L(\d+)-L(\d+)', text).groups()
            return request('one-hop', 'read', file_path=path, offset=int(a), limit=int(b) - int(a) + 1)
        if call_id == 'one-hop':
            assert '7: PERIOD must be a positive integer.' in text
            return request('fix', 'edit', file_path='clock.dsl', old_string='clk 0', new_string='clk 10')
        if call_id == 'pass':
            assert 'dsl-lint: OK\n[exit code: 0]' in text
            return ModelReply(text='Clock verified.')
        assert note in text.split('\n\n') and text.count('STEWARD_PROBE:') == 1
        assert context.CHECK_NOTE_PREFIX + '["dsl-lint"]' in text
        return ModelReply(text='STEWARD_PROBE: ["Look up set_clock"]')

    monkeypatch.setattr(OpenAIStreamClient, '_stream_once', stream)

    async def run_acp():
        async with server('--permissions', 'full-access') as wire:
            sid = await wire.new(workspace, _meta={'steward': {'packs': [str(pack)]}})
            await wire.prompt(sid, 'Set up the clock.')

    if transport == 'cli':
        assert cli.main(['run', '--cwd', str(workspace), '--pack', str(pack), 'Set up the clock.']) == 0
    else:
        asyncio.run(run_acp())
    assert (workspace / 'clock.dsl').read_text() == 'set_clock clk 10\n'
    client, = clients
    assert client.telemetry.summary()['append_only_rate'] == 1.0
    assert len(TOOL_NAMES) == 6
    entry = config.lookup_session(workspace)
    with Store(config.session_db_path(entry['session_id'])) as store:
        trunk = store.branch(entry['branch_id'])
        probe, = [b for b in store.branches() if b.branch_id != trunk.branch_id]
        assert probe.workspace is None and probe.state == trunk.state == 'COMPLETE'
        assert not store.receipts(probe.branch_id)
        messages = store.projection(trunk.branch_id)
        blocks = [b for m in messages if m['role'] == 'context' for b in m['content'].split('\n\n')]
        assert blocks.count(note) == 1 and worldline.PROBE_CONTEXT_NOTE not in blocks
        receipts = store.receipts(trunk.branch_id)
        assert [(r['command'], r['exit_code']) for r in receipts] == [('dsl-lint', 1), ('dsl-lint', 0)]
        outputs = {m['tool_call_id']: m['content'] for m in messages if m['role'] == 'tool'}
        assert [r['output'] for r in receipts] == [outputs['fail'], outputs['pass']]
        assert receipts[1]['tree_id'] == trunk.tree_id != receipts[0]['tree_id']
        with closing(sqlite3.connect(store.path)) as db:
            for tree, in db.execute('SELECT tree_id FROM artifact_trees'):
                assert set(snapshots.list_files(store.db, tree)) <= {'note.txt', 'clock.dsl'}


@pytest.mark.parametrize('field,value', [
    ('schema', 'unknown'), ('name', 'two words'), ('name', 'a' * 65), ('unknown', 1),
    ('version', ''), ('version', 'a' * 65), ('bin', '../bin'), ('index', '../llms.txt'), ('index', '/etc'),
    ('checks', 'dsl-lint'), ('checks', ['  ']), ('checks', ['a' * 4000]), ('checks', [0]),
])
def test_invalid_manifest(pack, field, value):
    path = pack / 'pack.json'
    path.write_text(json.dumps(json.loads(path.read_text()) | {field: value}))
    with pytest.raises(ValueError):
        packs.load_pack(pack)


@pytest.mark.parametrize('rel', ['pack.json', 'llms.txt', 'bin', 'reference'])
def test_no_manifest_symlinks(pack, rel):
    if rel == 'reference':
        path = pack / 'pack.json'
        path.write_text(json.dumps(json.loads(path.read_text()) | {'index': 'reference/set_clock.md'}))
    target = (pack / rel).rename(pack / 'target')
    (pack / rel).symlink_to(target)
    with pytest.raises(ValueError):
        packs.load_pack(pack)


def test_pack_macro_layout(pack, tmp_path, workspace):
    alias = tmp_path / 'alias'
    alias.symlink_to(pack)
    manifest = pack / 'pack.json'
    data = json.loads(manifest.read_text())
    del data['index']
    data['checks'] += ['  true  ', 'dsl-lint']
    manifest.write_text(json.dumps(data))
    m = ReadMount(alias, pack, 'llms.txt')
    assert packs.load_pack(alias) == packs.DomainPack('toy-eda', m, '1', pack / 'bin', ('dsl-lint', '  true  '))
    data['index'] = 'reference/set_clock.md'
    manifest.write_text(json.dumps(data))
    bare = tmp_path / 'bare'
    bare.mkdir()
    with pytest.raises(ValueError, match='missing pack.json.*--read-dir'):
        packs.load_pack(bare)
    policy, checks = packs.resolve_execution_policy(explicit_read_dirs=[pack, bare], ambient_packs=[alias])
    assert checks == ('dsl-lint', '  true  ') and policy.path_prepend == (pack / 'bin',)
    assert policy.read_roots == (packs.load_pack(alias).mount, ReadMount(bare, bare))
    note, = policy.context_notes
    assert str(pack / data['index']) in note and str(bare) in note and 'STEWARD_PROBE:' not in note
    for opts in ({'explicit_read_dirs': [pack / 'bin']}, {'spill_dir': pack}, {'protected': [pack / 'llms.txt']}):
        with pytest.raises(ValueError, match='overlap'):
            packs.resolve_execution_policy(ambient_packs=[pack], **opts)
    with pytest.raises(ValueError, match='overlap'):
        packs.resolve_execution_policy(explicit_read_dirs=[config.config_path().parent])
    manifest.unlink()  # Editing a broken pack must work too: skip before parsing.
    for cwd in (pack, pack / 'bin', pack.parent):
        assert packs.resolve_execution_policy(workspace=cwd, ambient_packs=[alias]) == (ExecutionPolicy(), ())
        with pytest.raises(ValueError, match='overlaps workspace'):
            packs.resolve_execution_policy(workspace=cwd, explicit_packs=[alias])


@pytest.mark.parametrize('command', ['run', 'race', 'acp'])
def test_mount_flags_accumulate_across_subcommand(command):
    args = cli._parser().parse_args(['--pack', 'first', '--read-dir', 'a', command,
                                     '--read-dir', 'b', '--pack', 'second', '--pack', 'third'])
    assert args.packs == ['first', 'second', 'third']
    assert args.read_dirs == ['a', 'b']


def test_self_bootstrap_before_cli_snapshot(pack, workspace, monkeypatch, capsys):
    config.save_config(config.load_config() | {'packs': [str(pack)]})
    requests = install_replies(monkeypatch, ModelReply(text='Edit the pack.'))
    assert cli.main(['run', '--cwd', str(pack), 'Inspect the pack']) == 0
    text = str(requests[0][1]['messages'])
    assert packs.MOUNT_NOTE_PREFIX not in text and context.CHECK_NOTE_PREFIX not in text
    monkeypatch.setattr(Store, 'create_root', lambda *_: pytest.fail('captured overlapping workspace'))
    assert cli.main(['run', '--cwd', str(pack), '--pack', str(pack), 'Inspect']) == 1
    capsys.readouterr()
    assert cli.main(['--pack', str(pack), 'run', '--cwd', str(pack), 'inspect']) == 1
    assert 'overlaps workspace' in capsys.readouterr().err


def test_config_paths(pack, workspace, capsys):
    cfg = config.load_config()
    primary = cfg['profiles']['primary']
    cfg.update(read_dirs=['a', 'b'], packs=[str(pack)])
    primary.update(read_dirs=['b', 'c'], packs=[str(pack), 'other'])
    config.save_config(cfg)
    resolved = config.resolve_profile()
    assert resolved['read_dirs'] == ('a', 'b', 'c') and resolved['packs'] == (str(pack), 'other')
    assert cli.main(['config', '--show']) == 0
    shown = capsys.readouterr().out
    assert 'read_dirs: ["a", "b"]' in shown and 'read_dirs: ["b", "c"]' in shown and 'other' in shown
    for section, key, bad in [(primary, 'read_dirs', 'a'), (cfg, 'packs', [' '])]:
        section[key] = bad
        config.config_path().write_text(json.dumps(cfg))
        with pytest.raises(ValueError, match=key):
            config.load_config()
        del section[key]


@pytest.mark.parametrize('profile,flags,expected', [
    (None, [], 'dsl-lint'), ([], [], None), (['profile'], [], 'profile'),
    (['profile'], ['--check', '  cli  '], '  cli  '), (None, ['--permissions', 'read-only'], None),
])
def test_cli_check_precedence(pack, workspace, monkeypatch, profile, flags, expected):
    cfg = config.load_config()
    if profile is not None:
        cfg['profiles']['primary']['verification_commands'] = profile
    config.save_config(cfg)
    calls = install_replies(monkeypatch, ModelReply(text='Inspected.'))
    assert cli.main(['run', '--cwd', str(workspace), '--pack', str(pack), *flags, 'Inspect']) == 0
    content = calls[0][1]['messages'][-1]['content']
    assert packs.MOUNT_NOTE_PREFIX in content
    assert [b for b in content.split('\n\n') if b.startswith(context.CHECK_NOTE_PREFIX)] == (
        [context.CHECK_NOTE_PREFIX + json.dumps([expected])] if expected else [])


@pytest.mark.parametrize('transport', ['cli', 'acp'])
def test_pending_branch_lock_wins(pack, workspace, monkeypatch, transport):
    cfg = config.load_config()
    cfg['profiles']['primary']['verification_commands'] = ['profile']
    config.save_config(cfg)
    calls = install_replies(monkeypatch, ModelReply(text='Inspected.'))

    def lock():
        entry = config.lookup_session(workspace)
        with Store(config.session_db_path(entry['session_id'])) as store:
            store.require_verification(entry['branch_id'], entry['base_tree'], ('locked',), warned=False)

    async def run_acp():
        async with server('--pack', str(pack)) as wire:
            sid = await wire.new(workspace)
            lock()
            contract = await wire.call('_steward/contract', sessionId=sid, commands=['override'])
            assert contract['commands'] == ['locked'] and contract['locked']
            await wire.prompt(sid, 'Inspect')

    if transport == 'cli':
        with open_session(cwd=workspace):
            lock()
        assert cli.main(['run', '-c', '--cwd', str(workspace), '--pack', str(pack), '--check', 'override', 'Inspect']) == 0
    else:
        asyncio.run(run_acp())
    assert context.CHECK_NOTE_PREFIX + '["locked"]' in calls[0][1]['messages'][-1]['content']


def test_acp_session_grants_and_clear(pack, workspace, monkeypatch, tmp_path):
    cfg = config.load_config()
    cfg['profiles']['second']['packs'] = ['does-not-exist']
    config.save_config(cfg)
    read = request('router', 'read', file_path=str(pack / 'llms.txt'))
    calls = install_replies(monkeypatch, *([read, ModelReply(text='OK.')] * 4))
    meta = {'steward': {'packs': [str(pack)]}}

    async def exercise():
        async with server() as wire:
            for key, bad in [('readDirs', 'a'), ('packs', [None]), ('readDirs', [''])]:
                await wire.invalid('session/new', cwd=str(workspace), _meta={'steward': {key: bad}})
            with monkeypatch.context() as m:
                m.setattr(Store, 'create_root', lambda *_: pytest.fail('captured overlapping workspace'))
                await wire.invalid('session/new', cwd=str(pack), _meta=meta)
            sid = await wire.new(workspace, _meta=meta)
            p = {'sessionId': sid}
            assert (await wire.call('_steward/contract', **p))['commands'] == ['dsl-lint']
            await wire.call('_steward/contract', **p, commands=[])
            await wire.call('session/set_config_option', **p, configId='model', value='second')
            await wire.call('session/set_mode', **p, modeId='read-only')
            await wire.prompt(sid, 'Inspect')
            assert 'reference/set_clock.md' in calls[-1][1]['messages'][-1]['content']
            await wire.call('session/set_mode', **p, modeId='accept-edits')
            assert (await wire.call('_steward/contract', **p))['commands'] == []
            assert packs.MOUNT_NOTE_PREFIX in calls[-2][1]['messages'][-1]['content']
            with monkeypatch.context() as m:
                for method in ('fork', 'fork_in_place'):
                    m.setattr(Store, method, lambda *a, **kw: pytest.fail('fork before preflight'))
                for cwd in (pack, pack / 'fork'):
                    await wire.invalid('session/fork', **p, cwd=str(cwd))
            fork = await wire.call('session/fork', **p, cwd=str(tmp_path / 'fork'), _meta={'steward': {'carryHistory': False}})
            await wire.prompt(fork['sessionId'], 'Inspect fork')
            assert 'pack toy-eda' in calls[-2][1]['messages'][-1]['content']
            await wire.call('session/close', **p)
            for method in ('session/resume', 'session/load'):
                await wire.invalid(method, **p, cwd=str(pack), _meta=meta)
                authorize = method == 'session/load'
                await wire.call(method, **p, _meta=meta if authorize else {})
                assert (await wire.call('_steward/contract', **p))['commands'] == (['dsl-lint'] if authorize else [])
                await wire.call('session/set_mode', **p, modeId='read-only')
                await wire.prompt(sid, 'Recheck access')
                output = calls[-1][1]['messages'][-1]['content']
                assert ('reference/set_clock.md' in output) == authorize
                assert output.startswith('Error:') != authorize
                await wire.call('session/close', **p)

    asyncio.run(exercise())


def test_acp_startup_mount_is_ambient(pack, workspace):
    async def exercise():
        async with server('--pack', str(pack)) as wire:
            sid = await wire.new(pack)
            assert (await wire.call('_steward/contract', sessionId=sid))['commands'] == []
            await wire.invalid('session/new', cwd=str(pack), _meta={'steward': {'readDirs': [str(pack)]}})
            sid = await wire.new(workspace)
            await wire.call('session/close', sessionId=sid)
            await wire.invalid('session/fork', sessionId=sid, cwd=str(pack / 'fork'))

    asyncio.run(exercise())


def test_read_only_note_restored_once_after_fold(pack, workspace, tmp_path):
    policy, _ = packs.resolve_execution_policy(explicit_packs=[pack], workspace=workspace)
    extra = (worldline.PROBE_CONTEXT_NOTE,)
    with Store(tmp_path / 'store') as store:
        bid = store.create_root(workspace, DEFAULT_SYSTEM_PROMPT)
        tools = Tools(db=store.db, permissions='read-only', **policy.tool_options())
        contract = VerificationContract(None, ())

        def prepare():
            return context.prepare_step_messages(store, bid, DEFAULT_SYSTEM_PROMPT, tools, contract, None, extra)

        messages, note = prepare()
        assert 'STEWARD_PROBE:' not in policy.context_notes[0]
        assert note == {'role': 'context', 'content': f'{policy.context_notes[0]} {worldline.PROBE_CONTEXT_NOTE}'}
        assert '\n\n' not in note['content'] and note['content'].count('STEWARD_PROBE:') == 1
        node = store.append_node(bid, [note])
        assert prepare()[1] is None
        store.record_fold(bid, node, store.tree_id(bid), 'Earlier research folded.')
        restored, pending = prepare()
        assert pending == note and restored[0] == messages[0] == {'role': 'system', 'content': DEFAULT_SYSTEM_PROMPT}
