"""Scoped Off-Bonsai IO and live ACP capability epochs."""
import asyncio
import json
import threading
from pathlib import Path

import pytest

from agent_runtime.batch import BatchRunner
from steward import Tools, Write, cli, config, context, llm, loop, packs, session, snapshots
from steward.dag import EFFECT_INTENT
from steward.llm import ModelReply, ToolCall
from steward.paths import make_execution_policy, mount_read_roots, mount_write_roots
from test_acp import blocks, install_replies, server, workspace  # noqa: F401
from test_read_mounts import call
from test_skills import bundle


def test_writable_root_validation(workspace, tmp_path, monkeypatch):
    monkeypatch.setenv('HOME', str(tmp_path / 'home'))
    local_app_data = tmp_path / 'local-app-data'
    monkeypatch.setenv('LOCALAPPDATA', str(local_app_data))
    ext = tmp_path / 'export'
    child = ext / 'child'
    child.mkdir(parents=True)
    alias = tmp_path / 'alias'
    alias.symlink_to(ext, target_is_directory=True)
    assert [m.canon for m in mount_write_roots([alias, ext], workspace=workspace)] == [ext]
    nested = tmp_path / 'nested-alias'
    nested.symlink_to(child, target_is_directory=True)
    with pytest.raises(ValueError, match='ambiguous symlink traversal'):
        mount_write_roots([nested / '..'])
    for kwargs in (dict(workspace=child), dict(workspace=ext.parent), dict(spill_dir=child),
                   dict(store_root=child), dict(protected=[ext]), dict(read_roots=mount_read_roots([child]))):
        with pytest.raises(ValueError, match='overlaps'):
            mount_write_roots([alias], **kwargs)
    with pytest.raises(ValueError, match='another writable mount'):
        mount_write_roots([ext, child])
    with pytest.raises(FileNotFoundError):
        mount_write_roots([ext / 'missing'])
    with pytest.raises(ValueError, match='not a directory'):
        mount_write_roots([workspace / 'note.txt'])

    home = Path.home()
    for root in (Path('/'), Path('/etc'), Path('/usr'), config.config_path().parent,
                 home / '.config/steward', home / '.config/steward-desk', home / '.local/state',
                 home / '.local/state/steward-backup', local_app_data,
                 local_app_data / 'steward-desk', home / '.ssh', home / '.gnupg', home / '.aws'):
        if root.is_relative_to(tmp_path):
            root.mkdir(parents=True, exist_ok=True)
        with pytest.raises(ValueError, match='protected path'):
            mount_write_roots([root])
    with pytest.raises(ValueError, match='protected path'):
        make_execution_policy(write_roots=[ext], published_log_roots=[child])
    (ext / 'pack.json').write_text(json.dumps({'name': 'ext', 'schema': packs.PACK_SCHEMA}))
    with pytest.raises(ValueError, match='read-only mount'):
        packs.resolve_execution_policy(workspace=workspace, explicit_packs=[ext], explicit_write_dirs=[ext])
    skill = bundle(child / 'skill')
    with pytest.raises(ValueError, match='read-only mount'):
        packs.resolve_execution_policy(workspace=workspace, explicit_skills=[str(skill)], explicit_write_dirs=[ext])


@pytest.mark.parametrize('permissions', ['workspace-write', 'full-access'])
def test_mounted_file_tools_and_hard_denials(workspace, tmp_path, permissions):
    ext = tmp_path / 'bound' / 'export'
    ext.mkdir(parents=True)
    left = ext / 'nested' / 'a.txt'
    right = ext / 'b.txt'
    ref = tmp_path / 'ref'
    ref.mkdir()
    (ref / 'data').write_text('read only')
    policy, _ = packs.resolve_execution_policy(workspace=workspace, explicit_write_dirs=[ext], explicit_read_dirs=[ref])
    with session.open_session(cwd=workspace, policy=policy) as handle:
        kwargs = dict(db=handle.store.db, tree_id=handle.entry['base_tree'], policy=policy)
        tools = Tools(workspace=workspace, permissions=permissions, **kwargs)
        args = dict(file_path=str(left), content='alpha\nbeta\n')
        assert tools.effect('write', args).writes == Write.EXTERNAL
        assert call(tools, 'write', **args).startswith('Wrote')
        assert '2 edits applied' in call(tools, 'edit', file_path=str(left), edits=[
            dict(old_string='alpha', new_string='A'), dict(old_string='beta', new_string='B')])
        patch = (f'*** Begin Patch\n*** Update File: {left}\n*** Move to: {right}\n@@\n-A\n+C\n'
                 f'*** Add File: {ext}/new\n+other\n*** End Patch')
        assert tools.effect('edit', dict(patch=patch)).writes == Write.EXTERNAL
        assert call(tools, 'edit', patch=patch).startswith('Success')
        assert not left.exists() and right.read_text() == 'C\nB\n'
        assert call(tools, 'glob', pattern=str(ext / '**/*.txt')) == str(right)
        assert call(tools, 'grep', path=str(ext), pattern='^C$') == f'{right}:1: C'
        for restricted in (Tools(snapshot_root=workspace, permissions='read-only', **kwargs),
                           Tools(snapshot_root=workspace, read_only_probe=True, **kwargs),
                           Tools(workspace=workspace, writable=Write.TREE, **kwargs)):
            assert '1: C' in call(restricted, 'read', file_path=str(right))
            assert str(right) == call(restricted, 'glob', path=str(ext), pattern='*.txt')
            assert str(right) in call(restricted, 'grep', path=str(right), pattern='C')
            assert restricted.effect('write', args).writes == Write.EXTERNAL
            if restricted.permissions == 'read-only':
                with pytest.raises(ValueError, match='not available'):
                    call(restricted, 'write', **args)
            else:
                assert call(restricted, 'write', **args).startswith('Error:')
        assert not left.exists()
        assert 'read-only mount' in call(tools, 'write', file_path=str(ref / 'data'), content='no')
        assert 'outside workspace' in call(Tools(workspace=workspace, policy=policy, db=handle.store.db),
                                           'write', file_path=str(tmp_path / 'ungranted'), content='no')
        (ext / 'linked').symlink_to(workspace, target_is_directory=True)
        (ext / 'leaf').symlink_to(workspace / 'note.txt')
        for raw, reason in ((ext / '../workspace/note.txt', 'escapes'), (ext / 'linked/note.txt', 'symlink'),
                            (ext / 'linked/../b.txt', 'symlink'), (ext / 'leaf', 'symlink')):
            for name, args in [('read', dict(file_path=str(raw))), ('grep', dict(path=str(raw), pattern='.')),
                               ('glob', dict(path=str(raw))), ('write', dict(file_path=str(raw), content='no'))]:
                assert reason in call(tools, name, **args)
        bad_patch = f'*** Begin Patch\n*** Add File: {left}\n+no\n*** Delete File: {ext}/leaf\n*** End Patch'
        assert 'symlink' in call(tools, 'edit', patch=bad_patch) and not left.exists()
        if permissions == 'full-access':
            (workspace / 'indirect').symlink_to(ext, target_is_directory=True)
            for name, args in [('read', dict(file_path='indirect/b.txt')), ('grep', dict(path='indirect', pattern='.')),
                               ('write', dict(file_path='indirect/b.txt', content='no'))]:
                assert 'symlink' in call(tools, name, **args)

        # Swap a canonical ancestor after binding. Root opens pin the full ancestry.
        ext.parent.rename(tmp_path / 'displaced')
        assert call(tools, 'write', file_path=str(right), content='no').startswith('Error:')
        assert not ext.parent.exists()
        rogue = tmp_path / 'rogue'
        (rogue / 'export').mkdir(parents=True)
        (rogue / 'export/b.txt').write_text('not authorized')
        ext.parent.symlink_to(rogue, target_is_directory=True)
        for name, args in [('read', dict(file_path=str(right))), ('glob', dict(path=str(ext))),
                           ('grep', dict(path=str(ext), pattern='.')), ('write', dict(file_path=str(right), content='no'))]:
            assert call(tools, name, **args).startswith('Error:')
        assert (rogue / 'export/b.txt').read_text() == 'not authorized'
        assert (workspace / 'note.txt').read_text() == 'hello\n'


@pytest.mark.parametrize('parallel', ['worldline', 'race'])
def test_parallel_views_can_read_but_cannot_write_shared_root(workspace, tmp_path, parallel):
    ext = tmp_path / 'external'
    ext.mkdir()
    outside = ext / 'common'
    outside.write_text('external data')
    policy = make_execution_policy(write_roots=[ext])
    visited = set()
    with session.open_session(cwd=workspace, policy=policy) as h:
        trunk = h.branch_id

        class Model:
            async def complete(self, messages, tools, branch_id):
                if branch_id == trunk:
                    if branch_id not in visited:
                        visited.add(branch_id)
                        return ModelReply(text='STEWARD_SPLIT: ["first", "second"]')
                elif branch_id not in visited:
                    visited.add(branch_id)
                    return ModelReply(tool_calls=[
                        ToolCall('read', 'read', dict(file_path=str(outside))),
                        ToolCall('write', 'write', dict(file_path=str(outside), content='no')),
                    ])
                return ModelReply(text='done')

        if parallel == 'worldline':
            asyncio.run(session.execute_turn(h, 'try splits', {'explicit_split': True}, None,
                                             model_factory=lambda *_: Model()))
        else:
            asyncio.run(session.run_race(h, 'try race', {}, strategies=['a', 'b'], model_factory=lambda *_: Model()))
        children = visited - {trunk}
        assert len(children) == 2
        for branch in children:
            results = [msg['content'] for _, msg in h.store.young_messages(branch) if msg['role'] == 'tool']
            assert any('external data' in r for r in results)
            assert any('external actions are trunk-only' in r for r in results)
            assert not h.store.effects(branch).operations
        assert outside.read_text() == 'external data'


def test_cli_flag_overlay_and_external_effect_reporting(workspace, tmp_path, monkeypatch, capsys):
    ext, extra = tmp_path / 'first', tmp_path / 'second'
    ext.mkdir()
    extra.mkdir()
    opts = ['--profile', 'primary', '--model', 'auto/example', '--cwd', str(workspace), '--output', 'json',
            '--max-steps', '7', '--fold-tokens', '512k', '--write-dir', str(ext)]
    args = cli._parser().parse_args([*opts, 'run', '--write-dir', str(extra), 'report'])
    assert (args.profile, args.model, args.cwd, args.output, args.max_steps, args.fold_tokens, args.write_dirs) == (
        'primary', 'auto/example', str(workspace), 'json', 7, '512k', [str(ext), str(extra)])
    assert cli._parser().parse_args([*opts, 'run', '--model', 'second-model']).model == 'second-model'

    cfg = config.load_config()
    cfg['write_dirs'] = [str(ext)]
    cfg['profiles']['primary']['write_dirs'] = [str(ext), str(extra)]
    config.save_config(cfg)
    assert config.resolve_profile(cfg)['write_dirs'] == (str(ext), str(extra))
    a, b, failed = str(ext / 'a.txt'), str(extra / 'b.txt'), str(extra / 'failed.txt')
    text = 'long line\n' * 180
    (ext / 'a.txt').write_text(text)
    (extra / 'failed.txt').write_text('unchanged')
    requests = install_replies(monkeypatch, ModelReply(tool_calls=[
        ToolCall('r1', 'read', dict(file_path=a)), ToolCall('w1', 'write', dict(file_path=b, content='more')),
        ToolCall('w2', 'write', dict(file_path=a, content=text)), ToolCall('r2', 'read', dict(file_path=a)),
        ToolCall('w3', 'write', dict(file_path=a, content='after')), ToolCall('bad', 'edit', dict(
            file_path=failed, old_string='not present', new_string='failed')),
    ]), ModelReply(text='done'))
    assert cli.main(['--cwd', str(workspace), '--output', 'json', 'run', 'report']) == 0
    result = json.loads(capsys.readouterr().out)
    assert result['files_changed'] == [] and result['external_files_changed'] == [a, b]
    output = {m['tool_call_id']: m['content'] for m in requests[-1][1]['messages'] if m['role'] == 'tool'}
    assert output['r2'] == output['r1'] and '180: long line' in output['r2']
    assert cli.main(['status', '--cwd', str(workspace), '--output', 'json']) == 0
    status = json.loads(capsys.readouterr().out)
    assert status['files_changed'] == [] and status['external_files_changed'] == [a, b]
    assert status['external_effects'] == 4 and status['pending_effects'] == 0
    with session.open_existing(cwd=workspace, read_only=True) as handle:
        chain = handle.store.raw_chain(handle.branch_id)
        assert sum(m['role'] == EFFECT_INTENT for n in chain for m in n['messages']) == 4
        assert all(n['tree_id'] == handle.entry['base_tree'] for n in chain)
        assert snapshots.list_files(handle.store.db, handle.entry['base_tree']) == ['note.txt']
        history = handle.store.effects(handle.branch_id)
        assert [op['edited_paths'] for op in history.operations if not op['failed']] == [[b], [a], [a]]


def test_failed_external_writes_do_not_count_as_progress(workspace, tmp_path):
    from test_v2_kernel import ScriptedModel

    ext = tmp_path / 'ext'
    ext.mkdir()
    target = ext / 'data'
    target.write_text('initial')
    policy = make_execution_policy(write_roots=[ext])
    with session.open_session(cwd=workspace, policy=policy) as handle:
        store, branch = handle.store, handle.branch_id
        store.append_user(branch, 'edit')
        tools = Tools(db=store.db, workspace=workspace, policy=policy)
        progress = context.ProgressTracker()
        args = dict(file_path=str(target), new_string='fixed')
        calls = [ToolCall(str(i), 'edit', dict(args, old_string=f'absent-{i}')) for i in range(3)]
        calls += [ToolCall(str(i), 'write', dict(file_path=str(target), content=str(i))) for i in range(3, 5)]
        model = ScriptedModel([ModelReply(tool_calls=[call]) for call in calls])
        for i in range(5):
            result = asyncio.run(loop.step(store, branch, model, tools, BatchRunner(1), _progress=progress))
            assert progress.error_streak == (i + 1 if i < 3 else 0)
            assert progress.stall_warned == (i in (2, 3))
            if i == 2:
                messages = store.node(result.head_id)['messages']
                assert messages[-1]['role'] == 'tool' and context.STALL_HINT in messages[-1]['content']
        assert len(store.effects(branch).operations) == 5


def test_acp_write_dirs_and_fold_tokens_open_fork_reset(workspace, tmp_path, monkeypatch):
    ext, other = tmp_path / 'export', tmp_path / 'other'
    ext.mkdir()
    other.mkdir()
    target = ext / 'result'
    requests = install_replies(monkeypatch,
                               ModelReply(tool_calls=[ToolCall('w', 'write', dict(file_path=str(target), content='ok'))]),
                               ModelReply(text='done'), ModelReply(text='after remove'), ModelReply(text='after reset'))

    async def exercise():
        async with server('--fold-tokens', '400k', '--soft-fold-tokens', '120k') as wire:
            init = (await wire.call('initialize'))['agentCapabilities']['_meta']['steward']
            assert init['writeDirs'] and init['foldTokens'] and init['softFoldTokens']
            for bad in ({'writeDirs': [str(workspace)]}, {'writeDirs': str(ext)}, {'foldTokens': 7900}, {'foldTokens': False}):
                await wire.invalid('session/new', cwd=str(workspace), _meta={'steward': bad})
            sid = await wire.new(workspace, _meta={'steward': {'writeDirs': [str(ext)], 'foldTokens': '512k',
                                                               'softFoldTokens': '312k'}})

            async def status(sid):
                return await wire.call('_steward/status', sessionId=sid)

            def check(state, directories, fold, effective=None):
                catalog = state['capabilities']
                assert (catalog['writeDirs'], catalog['foldTokens'], catalog['effectiveFoldTokens']) == (
                    directories, fold, effective or fold)

            check(await status(sid), [str(ext)], 512_000)
            await wire.prompt(sid, 'export')  # An unexpected reverse permission request fails Wire.reply.
            before = await status(sid)
            assert before['filesChanged'] == [] and before['externalFilesChanged'] == [str(target)]
            assert before['externalEffects'] == 1 and target.read_text() == 'ok'
            await wire.invalid('session/fork', sessionId=sid, cwd=str(ext))
            child = (await wire.call('session/fork', sessionId=sid, cwd=str(tmp_path / 'child')))['sessionId']
            check(await status(child), [str(ext)], 512_000)
            assert (await status(child))['capabilities']['softFoldTokens'] == 312_000
            source_grant = {'steward': {'writeDirs': [str(workspace)], 'foldTokens': '1m'}}
            await wire.invalid('session/fork', sessionId=sid, cwd=str(workspace / 'nested'), _meta=source_grant)
            override = (await wire.call('session/fork', sessionId=sid, cwd=str(tmp_path / 'override'),
                                        _meta=source_grant))['sessionId']
            check(await status(override), [str(workspace)], 1_000_000)
            for bad in ({'writeDirs': [str(workspace)]}, {'foldTokens': 7999}, {'foldTokens': 8000.5}, {'softFoldTokens': 7999}):
                await wire.invalid('_steward/reconfigure', sessionId=sid, **bad)
                assert (await status(sid))['capabilities']['epoch'] == 0
            reply = await wire.call('_steward/reconfigure', sessionId=sid, writeDirs=[], foldTokens='1m')
            assert (reply['status'], reply['writeDirs'], reply['foldTokens']) == ('applied', [], 1_000_000)
            assert wire.updates[-2]['changed'] == ['writeDirs', 'foldTokens']
            assert wire.updates[-1]['size'] == 1_000_000
            await wire.prompt(sid, 'remove')
            for reset in (0, None, '', 'none'):
                await wire.call('_steward/reconfigure', sessionId=sid, foldTokens='512k')
                reply = await wire.call('_steward/reconfigure', sessionId=sid, foldTokens=reset, softFoldTokens=reset)
                assert reply['softFoldTokens'] == 120_000
                check(await status(sid), [], 400_000)
            await wire.prompt(sid, 'reset')
            await wire.call('session/close', sessionId=sid)
        async with server() as wire:
            await wire.call('session/resume', sessionId=sid,
                            _meta={'steward': {'writeDirs': [str(other)], 'foldTokens': None}})
            state = await wire.call('_steward/status', sessionId=sid)
            check(state, [str(other)], None, llm.SOFT_FOLD_TOKENS)
            assert state['externalFilesChanged'] == [str(target)]

    asyncio.run(exercise())
    assert [model.fold_tokens for model, _ in requests] == [512_000, 512_000, 1_000_000, 400_000]
    assert [model.soft_fold_tokens for model, _ in requests] == [312_000, 312_000, 312_000, 120_000]
    first = requests[0][1]
    assert packs.WRITE_MOUNT_NOTE_PREFIX + str(ext) in str(first['messages'])
    assert packs.WRITE_MOUNT_NOTE_PREFIX + 'none' in str(requests[2][1]['messages'])
    assert all(p['messages'][0] == first['messages'][0] and p['tools'] == first['tools'] for _, p in requests)


@pytest.mark.parametrize('grant', ['session', 'ambient'])
def test_acp_fold_only_reconfigure_keeps_bound_write_roots(workspace, tmp_path, monkeypatch, grant):
    original, moved, alias = (tmp_path / name for name in ('original', 'moved', 'alias'))
    original.mkdir()
    moved.mkdir()
    alias.symlink_to(original, target_is_directory=True)

    def write_attempts(name):
        return ModelReply(tool_calls=[
            ToolCall('bound', 'write', dict(file_path=str(alias / name), content='allowed')),
            ToolCall('unbound', 'write', dict(file_path=str(moved / name), content='not allowed')),
        ])

    install_replies(monkeypatch, write_attempts('parent'), ModelReply(text='done'),
                    write_attempts('child'), ModelReply(text='done'))

    async def exercise():
        flags = ('--write-dir', str(alias)) if grant == 'ambient' else ()
        explicit = [str(alias)] if grant == 'session' else []
        async with server(*flags) as wire:
            sid = await wire.new(workspace, _meta={'steward': {'writeDirs': explicit}})
            alias.unlink()
            alias.symlink_to(moved, target_is_directory=True)
            reply = await wire.call('_steward/reconfigure', sessionId=sid, foldTokens='512k')
            assert reply['writeDirs'] == explicit and reply['status'] == 'applied'
            assert wire.updates[-1]['changed'] == ['foldTokens']

            async def check(target_sid, name):
                await wire.prompt(target_sid, 'test the write grant')
                status = await wire.call('_steward/status', sessionId=target_sid)
                assert str(original / name) in status['externalFilesChanged']
                assert (original / name).read_text() == 'allowed'
                assert not (moved / name).exists()

            await check(sid, 'parent')
            fork = await wire.call('session/fork', sessionId=sid, cwd=str(tmp_path / 'fork'))
            await check(fork['sessionId'], 'child')

            if explicit:
                await wire.call('_steward/reconfigure', sessionId=sid, writeDirs=explicit)
                capability_update = wire.updates[-1]
                assert capability_update['writeDirs'] == explicit and capability_update['changed'] == ['writeDirs']

    asyncio.run(exercise())


def test_acp_queued_reconfigure_updates_the_live_model_at_a_committed_step(workspace, tmp_path, monkeypatch):
    ext = tmp_path / 'new-grant'
    ext.mkdir()
    moved = tmp_path / 'moved'
    moved.mkdir()
    alias = tmp_path / 'alias'
    alias.symlink_to(ext, target_is_directory=True)
    target = ext / 'new.txt'
    entered, release = threading.Event(), threading.Event()
    requests = []

    def stream(model, payload, on_delta=None):
        requests.append((model, model.fold_tokens, payload))
        if len(requests) == 1:
            entered.set()
            assert release.wait(3)
            return ModelReply(tool_calls=[ToolCall('r', 'read', dict(file_path='note.txt'))])
        if len(requests) == 2:
            return ModelReply(tool_calls=[ToolCall('w', 'write', dict(file_path=str(target), content='yes'))])
        return ModelReply(text='done')

    monkeypatch.setattr(llm.OpenAIStreamClient, '_stream_once', stream)

    async def exercise():
        async with server() as wire:
            sid = await wire.new(workspace)
            pending = wire.send('session/prompt', dict(sessionId=sid, prompt=blocks('start')))
            try:
                assert await asyncio.to_thread(entered.wait, 3)
                reply = await wire.call('_steward/reconfigure', sessionId=sid, writeDirs=[str(alias)], foldTokens='512k')
                assert (reply['status'], reply['activeEpoch'], reply['pendingEpoch']) == ('queued', 0, 1)
                alias.unlink()
                alias.symlink_to(moved, target_is_directory=True)
                reply = await wire.call('_steward/reconfigure', sessionId=sid, foldTokens='1m', softFoldTokens='500k')
                assert (reply['status'], reply['activeEpoch'], reply['pendingEpoch']) == ('queued', 0, 2)
                assert reply['writeDirs'] == [str(alias)]
                caps = (await wire.call('_steward/status', sessionId=sid))['capabilities']
                assert not caps['writeDirs'] and caps['foldTokens'] is None
            finally:
                release.set()
            assert (await wire.reply(pending))['result']['stopReason'] == 'end_turn'
            assert any(u['sessionUpdate'] == 'usage_update' and u['size'] == 1_000_000 for u in wire.updates)

    asyncio.run(exercise())
    assert target.read_text() == 'yes'
    assert [size for _, size, _ in requests] == [None, 1_000_000, 1_000_000]
    first_model, _, first = requests[0]
    assert first_model.soft_fold_tokens == 500_000
    assert all(model is first_model and p['messages'][0] == first['messages'][0] and p['tools'] == first['tools']
               for model, _, p in requests)
