"""Read-only diagnostics require a fresh approval for every shell command."""
import asyncio
import io
import json
import os
import sys

import pytest

from steward import ApprovalRequest, RoutedTools, Tools, Write, cli, session, worldline
from steward.llm import ModelReply, ToolCall
from steward.paths import VALID_PERMISSIONS, is_read_only_permission, make_execution_policy
from test_acp import blocks, install_replies, server, tool_names, workspace  # noqa: F401
from test_domain_pack import pack  # noqa: F401
from test_read_mounts import call


READ_TOOLS = {'read', 'glob', 'grep'}


def test_read_only_exec_tool_policy(workspace, tmp_path):
    assert VALID_PERMISSIONS == ('read-only', 'read-only-exec', 'workspace-write', 'full-access')
    assert set(filter(is_read_only_permission, VALID_PERMISSIONS)) == {'read-only', 'read-only-exec'}
    out = tmp_path / 'exports'
    out.mkdir()
    target = out / 'data.txt'
    target.write_text('mounted')
    policy = make_execution_policy(workspace=workspace, write_roots=[out])
    with session.open_session(cwd=workspace, policy=policy) as handle:
        options = dict(db=handle.store.db, tree_id=handle.entry['base_tree'], policy=policy,
                       spill_dir=tmp_path / 'spill', verification_commands=('false',))
        tools = Tools(workspace=workspace, permissions='read-only-exec', **options)
        assert tools.allowed == tool_names({'tools': tools.definitions()}) == READ_TOOLS | {'bash'}
        assert tools.writable == Write(0) and tools.verification_commands == ()
        assert not tools.has_verifier()
        assert RoutedTools(tools, hot=['save']).definitions() == tools.definitions()
        assert '1: hello' in call(tools, 'read', file_path='note.txt')
        assert '1: mounted' in call(tools, 'read', file_path=str(target))
        assert call(tools, 'glob', path=str(out)) == str(target)
        assert call(tools, 'grep', path=str(out), pattern='mounted') == f'{target}:1: mounted'
        for name, args in [('edit', dict(file_path='note.txt', old_string='hello', new_string='changed')),
                           ('write', dict(file_path=str(target), content='changed'))]:
            with pytest.raises(ValueError, match='not available'):
                call(tools, name, **args)
        assert target.read_text() == 'mounted' and (workspace / 'note.txt').read_text() == 'hello\n'

        command = {'command': 'pwd'}
        effect = tools.effect('bash', command)
        assert effect.approval == ApprovalRequest('bash', scope=None)
        assert effect.exclusive and effect.writes == Write(0) and effect.check == 'pwd'
        for mode in ('workspace-write', 'full-access'):
            writable = Tools(workspace=workspace, permissions=mode, **options)
            assert writable.has_verifier()
            assert writable.effect('bash', command).approval.scope == 'bash'

        probe = Tools(snapshot_root=workspace, permissions='read-only-exec', read_only_probe=True, **options)
        assert probe.allowed == tool_names({'tools': probe.definitions()}) == READ_TOOLS
        assert probe.writable == Write(0) and probe.verification_commands == ()
        assert probe.effect('bash', command).approval is None
        assert 'read-only probe' in call(probe, 'bash', **command)
        assert '1: hello' in call(probe, 'read', file_path='note.txt')


@pytest.mark.parametrize('mode', ['read-only', 'read-only-exec'])
def test_read_only_file_tools_deny_unmounted_paths(workspace, tmp_path, mode):
    outside = tmp_path / 'outside'
    outside.mkdir()
    (outside / 'private.txt').write_text('secret')
    (outside / 'picture.png').write_bytes(b'secret')
    (workspace / 'linked').symlink_to(outside, target_is_directory=True)
    with session.open_session(cwd=workspace) as handle:
        tools = Tools(db=handle.store.db, workspace=workspace, permissions=mode, spill_dir=tmp_path / 'spill')
        for path in (str(outside), '../outside', 'linked'):
            for name, args in [('read', dict(file_path=f'{path}/private.txt')),
                               ('read', dict(file_path=f'{path}/picture.png')),
                               ('glob', dict(path=path)), ('grep', dict(path=path, pattern='secret'))]:
                result = call(tools, name, **args)
                assert result.startswith('Error:') and ('outside workspace' in result or 'symlink' in result)


@pytest.mark.parametrize('interactive', [False, True])
def test_cli_requires_terminal_approval_for_each_command(workspace, monkeypatch, capsys, interactive):
    requests = install_replies(monkeypatch, ModelReply(tool_calls=[
        ToolCall('first', 'bash', {'command': 'cat note.txt'}),
        ToolCall('second', 'bash', {'command': 'touch forbidden'}),
    ]), ModelReply(text='Done.'))
    args = ['run', '--cwd', str(workspace), '--permissions', 'read-only-exec', '--split', '--probe',
            '--check', 'false', '--output', 'json', 'Inspect']
    monkeypatch.setattr(sys.stderr, 'isatty', lambda: True)
    if interactive:
        master, slave = os.openpty()
        with os.fdopen(master, 'wb', buffering=0) as terminal, os.fdopen(slave) as responses:
            monkeypatch.setattr(sys, 'stdin', responses)
            terminal.write(b'yes\nn\n')
            assert cli.main(args) == 0
    else:
        monkeypatch.setattr(sys, 'stdin', io.StringIO('yes\nyes\n'))
        assert cli.main(args) == 0
    assert not (workspace / 'forbidden').exists()
    assert tool_names(requests[0][1]) == READ_TOOLS | {'bash'}
    messages = requests[0][1]['messages']
    assert worldline.PROBE_CONTEXT_NOTE in messages[-1]['content']
    assert worldline.SPLIT_CONTEXT_NOTE not in messages[-1]['content']
    results = [m['content'] for m in requests[-1][1]['messages'] if m['role'] == 'tool']
    if interactive:
        assert capsys.readouterr().err.count('Allow bash to run') == 2
        assert results[0] == 'hello\n[exit code: 0]' and 'permission denied' in results[1]
    else:
        assert len(results) == 2 and all('requires per-command approval' in result for result in results)


def test_resumed_cli_can_finish_inspection_at_step_limit(workspace, monkeypatch, capsys):
    with session.open_session(cwd=workspace) as handle:
        sid = handle.session_id
    (workspace / 'note.txt').write_text('editor change\n')
    requests = install_replies(monkeypatch,
        ModelReply(tool_calls=[ToolCall('read', 'read', {'file_path': 'note.txt'})]),
        ModelReply(text='Inspected.\nSTEWARD_STATUS: COMPLETE'))

    code = cli.main(['run', '--session', sid, '--cwd', str(workspace), '--permissions', 'read-only-exec',
                     '--max-steps', '1', '--output', 'json', 'Inspect the note'])
    result = json.loads(capsys.readouterr().out)
    assert 'step_limit_reached' in requests[-1][1]['messages'][-1]['content']
    assert result['files_changed'] == ['note.txt']
    assert result['state'] == 'COMPLETE' and code == 0


@pytest.mark.parametrize('first_reply', ['allow_once', 'allow_always'])
def test_acp_requests_bash_permission_each_time(workspace, monkeypatch, first_reply):
    requests = install_replies(monkeypatch, ModelReply(tool_calls=[
        ToolCall('first', 'bash', {'command': 'pwd'}),
        ToolCall('second', 'bash', {'command': 'cat note.txt'}),
        ToolCall('edit', 'edit', {'file_path': 'note.txt', 'old_string': 'hello', 'new_string': 'bad'}),
        ToolCall('write', 'write', {'file_path': 'new', 'content': 'bad'}),
    ]), ModelReply(text='Inspected.'))

    async def exercise():
        async with server('--permissions', 'read-only-exec', '--no-mcp', '--split') as wire:
            sid = await wire.new(workspace)
            before = await wire.call('_steward/status', sessionId=sid)
            prompt = wire.send('session/prompt', {'sessionId': sid, 'prompt': blocks('Inspect')})
            for call_id, command, answer in [('first', 'pwd', first_reply), ('second', 'cat note.txt', 'allow_once')]:
                request = await wire.permission()
                params = request['params']
                assert params['sessionId'] == sid
                assert params['toolCall']['toolCallId'] == call_id
                assert params['toolCall']['rawInput'] == {'command': command}
                assert [o['optionId'] for o in params['options']] == ['allow_once', 'reject_once']
                wire.select(request, answer)
            assert (await wire.reply(prompt))['result']['stopReason'] == 'end_turn'
            assert tool_names(requests[0][1]) == READ_TOOLS | {'bash'}
            assert all(worldline.SPLIT_CONTEXT_NOTE not in m['content'] for m in requests[0][1]['messages'])
            results = [m['content'] for m in requests[-1][1]['messages'] if m['role'] == 'tool']
            if first_reply == 'allow_once':
                assert results[0] == f'{workspace}\n[exit code: 0]'
            else:
                assert 'permission denied' in results[0]
            assert results[1] == 'hello\n[exit code: 0]'
            assert 'not available' in results[2] and 'not available' in results[3]
            after = await wire.call('_steward/status', sessionId=sid)
            assert after['treeId'] == before['treeId'] and after['filesChanged'] == []
            assert len(after['receipts']) == (2 if first_reply == 'allow_once' else 1)
            assert not (workspace / 'new').exists() and (workspace / 'note.txt').read_text() == 'hello\n'

    asyncio.run(exercise())


def test_acp_diagnostic_receipt_tracks_edit_during_approval(workspace, monkeypatch):
    command = 'grep -qx saved note.txt'
    install_replies(monkeypatch, ModelReply(tool_calls=[ToolCall('check', 'bash', {'command': command})]),
                    ModelReply(text='Checked.'), ModelReply(text='Observed.'))

    async def exercise():
        async with server('--permissions', 'read-only-exec') as wire:
            sid = await wire.new(workspace)
            await wire.call('_steward/contract', sessionId=sid, commands=[command])
            prompt = wire.send('session/prompt', {'sessionId': sid, 'prompt': blocks('Check the note')})
            permission = await wire.permission()
            initial = await wire.call('_steward/status', sessionId=sid)
            (workspace / 'note.txt').write_text('saved\n')
            wire.select(permission, 'allow_once')
            assert (await wire.reply(prompt))['result']['stopReason'] == 'end_turn'

            checked = await wire.call('_steward/status', sessionId=sid)
            receipt, = checked['receipts']
            assert receipt['exit_code'] == 0
            assert checked['treeId'] == initial['treeId'] != receipt['tree_id']
            assert checked['verification']['status'] == 'unknown'

            await wire.prompt(sid, 'Observe the saved note')
            observed = await wire.call('_steward/status', sessionId=sid)
            assert observed['treeId'] == receipt['tree_id']
            assert observed['verification']['status'] == 'passed'

    asyncio.run(exercise())


def test_acp_switch_modes_preserves_authored_baseline(workspace, monkeypatch, pack):
    requests = install_replies(monkeypatch,
        ModelReply(tool_calls=[ToolCall('w', 'write', {'file_path': 'authored', 'content': 'first'})]),
        ModelReply(text='Created.'), ModelReply(text='Inspected.'),
        ModelReply(tool_calls=[ToolCall('blocked', 'bash', {'command': 'touch forbidden'})]),
        ModelReply(text='No shell.'))

    async def exercise():
        async with server('--no-mcp') as wire:
            init = await wire.call('initialize')
            assert init['agentCapabilities']['_meta']['steward']['readOnlyExec'] is True
            opened = await wire.call('session/new', cwd=str(workspace))
            assert {'id': 'read-only-exec', 'name': 'Read only (gated shell)'} in opened['modes']['availableModes']
            sid = opened['sessionId']
            params = {'sessionId': sid}
            await wire.prompt(sid, 'Create a file')
            authored = await wire.call('_steward/status', **params)
            assert authored['filesChanged'] == ['authored']
            await wire.call('session/set_mode', **params, modeId='read-only')
            for alias in ('read_only_exec', 'readOnlyExec', 'read-only-exec'):
                await wire.call('session/set_mode', **params, modeId=alias)
                assert (await wire.call('_steward/status', **params))['mode'] == 'read-only-exec'
            await wire.call('_steward/reconfigure', **params, packs=[str(pack)])
            assert (await wire.call('_steward/contract', **params))['commands'] == []
            await wire.invalid('_steward/undo', **params)
            await wire.invalid('_steward/reap', **params, undo=True)
            await wire.invalid('_steward/race', **params, prompt='Change a file')
            (workspace / 'editor').write_text('keep')
            await wire.prompt(sid, 'Observe the workspace')
            assert tool_names(requests[-1][1]) == READ_TOOLS | {'bash'}
            observed = await wire.call('_steward/status', **params)
            assert observed['baseTree'] == authored['baseTree'] and observed['baseNode'] == authored['baseNode']
            await wire.call('session/set_mode', **params, modeId='read-only')
            await wire.prompt(sid, 'Inspect without shell')
            assert tool_names(requests[-1][1]) == READ_TOOLS
            assert 'not available' in requests[-1][1]['messages'][-1]['content']
            assert not (workspace / 'forbidden').exists()
            await wire.call('session/set_mode', **params, modeId='accept-edits')
            assert (await wire.call('_steward/contract', **params))['commands'] == ['dsl-lint']
            await wire.call('_steward/undo', **params)
            assert not (workspace / 'authored').exists() and (workspace / 'editor').read_text() == 'keep'

    asyncio.run(exercise())
