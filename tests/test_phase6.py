"""Permission, transport and lifecycle contracts at the kernel boundaries (offline)."""
import asyncio
import errno
import inspect
import io
import json
import os
from email.utils import formatdate
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from agent_runtime.batch import BatchRunner
from steward import Store, Tools, acp, cli, config, context, llm, loop, session, snapshots, workflows
from steward.llm import ModelHTTPError, ModelReply, OpenAIStreamClient, ToolCall
from steward.paths import DEFAULT_PERMISSIONS, VALID_PERMISSIONS, is_read_only_permission, normalise_permissions


@pytest.fixture
def repo(tmp_path, monkeypatch):
    ws = tmp_path / 'ws'
    ws.mkdir()
    (ws / 'file').write_text('original')
    monkeypatch.setenv('STEWARD_HOME', str(ws / '.steward'))
    monkeypatch.setenv('HOME', str(tmp_path))
    monkeypatch.delenv('STEWARD_PERMISSIONS', raising=False)
    with Store(tmp_path / 'store.db') as store:
        yield store, ws


def call(tools, name, **args):
    invocation = tools.invocation(name, args, 'test')
    report = asyncio.run(BatchRunner(1).run([invocation.spec]))
    return invocation.finish(report.records[0])


def patch(tools, body):
    return call(tools, 'edit', patch=f'*** Begin Patch\n{body}\n*** End Patch')


def test_failed_patch_move_keeps_source(repo, tmp_path, monkeypatch):
    store, ws = repo
    tools = Tools(db=store.db, workspace=ws, permissions='full-access')
    destination = tmp_path / 'destination'

    def deny_replace(src, dst, **kwargs):
        assert dst == destination.name
        raise PermissionError('cannot publish destination')

    monkeypatch.setattr(os, 'replace', deny_replace)
    result = patch(tools, f'*** Update File: file\n*** Move to: {destination}\n@@\n-original\n+updated')
    assert result == 'Error: cannot publish destination'
    assert (ws / 'file').read_text() == 'original' and not destination.exists()


def test_diskless_protection_is_lexical_and_spill_protection_resolves(repo, tmp_path, monkeypatch):
    store, ws = repo
    (ws / 'private').mkdir()
    (ws / 'private/secret').write_text('secret')
    (ws / 'token').write_text('secret')
    spill = tmp_path / 'spill'
    spill.mkdir()
    (spill / 'logs').mkdir()
    log = spill / 'logs' / ('bash-' + '0' * 32 + '.log')
    log.touch()
    alias = tmp_path / 'link'
    alias.symlink_to(spill)
    tree = snapshots.capture(store.db, ws)
    with pytest.raises(OSError):
        Tools(db=store.db, tree_id=tree, spill_dir=alias)
    tools = Tools(db=store.db, tree_id=tree, spill_dir=spill, protected=['private', '/token', log])
    assert 'protected' in call(tools, 'read', file_path=str(log))
    # A relative snapshot exclusion must never exclude the corresponding host directory.
    closed = Tools(db=store.db, tree_id=tools.tree_id, spill_dir=spill, protected=['.'])
    assert 'protected' in call(closed, 'read', file_path='file')
    assert not call(closed, 'read', file_path=str(log)).startswith('Error:')
    # Snapshot paths must never be resolved or opened on the host.
    def no_host(*args, **kwargs):
        pytest.fail('host I/O during snapshot lookup')

    monkeypatch.setattr(Path, 'resolve', no_host)
    monkeypatch.setattr(tools, '_open_binary', no_host)
    for raw in ('private/secret', './token'):
        assert 'protected' in call(tools, 'read', file_path=raw)
        assert 'protected' in call(tools, 'glob', path=raw)
        assert 'protected' in call(tools, 'grep', path=raw, pattern='.')
    for missing in ('missing', 'no/such/dir'):
        assert 'path not found' in call(tools, 'glob', path=missing)
        assert 'path not found' in call(tools, 'grep', path=missing, pattern='.')
    assert call(tools, 'glob') == 'file'
    assert call(tools, 'grep', pattern='.') == 'file:1: original'


def test_index_and_glob_path_normalization(repo, tmp_path):
    store, ws = repo
    tools = Tools(db=store.db, workspace=ws)
    (ws / '.gitignore').write_text('ignored\n')
    (ws / 'src/pkg').mkdir(parents=True)
    for file in ('src/pkg/ok', 'src/pkg/ignored'):
        (ws / file).write_text('match')
    for raw in (' src/pkg', r'src\pkg', 'src/pkg/../pkg'):
        assert call(tools, 'glob', path=raw) == 'src/pkg/ok'
        assert call(tools, 'grep', path=raw, pattern='match') == 'src/pkg/ok:1: match'
    assert call(tools, 'glob', path='src/pkg', pattern='../pkg/*') == 'src/pkg/ok'
    for pattern in (f'{ws}/*', '~/ws/*', '*/../*'):
        assert call(tools, 'glob', path='src', pattern=pattern).startswith('Error:')
    # Symlink before '..' must resolve consistently across read, glob, and grep.
    ext = tmp_path / 'ext'
    (ext / 'sub').mkdir(parents=True)
    (ext / 'other.txt').write_text('from-ext\n')
    (ws / 'other.txt').write_text('from-ws\n')
    (ws / 'sym').symlink_to(ext / 'sub', target_is_directory=True)
    assert 'from-ext' in call(tools, 'read', file_path='sym/../other.txt')
    assert call(tools, 'glob', path='sym/../other.txt') == str(ext / 'other.txt')
    assert call(tools, 'grep', path='sym/../other.txt', pattern='from-ext') == f'{ext}/other.txt:1: from-ext'
    ro = Tools(db=store.db, workspace=ws, permissions='read-only')
    assert 'symlink' in call(ro, 'read', file_path='sym/../other.txt')
    assert 'symlink' in call(ro, 'grep', path='sym/../other.txt', pattern='from-')


@pytest.mark.parametrize('error', [FileNotFoundError, PermissionError])
def test_scan_skips_inaccessible_children_not_explicit_root(repo, tmp_path, monkeypatch, error):
    store, ws = repo
    tools = Tools(db=store.db, workspace=ws)
    root = tmp_path / 'external'
    (root / 'bad-dir').mkdir(parents=True)
    for name in ('bad-stat', 'bad-open', 'ok'):
        (root / name).write_text('match')

    def deny(fn, target):
        def access(path, *args, **kwargs):
            if Path(path) == root / target:
                raise error(errno.ENOENT if error is FileNotFoundError else errno.EACCES, 'unavailable', str(path))
            return fn(path, *args, **kwargs)
        return access

    monkeypatch.setattr(os, 'scandir', deny(os.scandir, 'bad-dir'))
    monkeypatch.setattr(Path, 'lstat', deny(Path.lstat, 'bad-stat'))
    monkeypatch.setattr(tools, '_open_binary', deny(tools._open_binary, 'bad-open'))
    assert call(tools, 'glob', path=str(root)).splitlines() == [str(root / n) for n in ('bad-open', 'ok')]
    assert call(tools, 'grep', path=str(root), pattern='match') == f'{root}/ok:1: match'
    assert 'unavailable' in call(tools, 'glob', path=str(root / 'bad-dir'))
    assert 'unavailable' in call(tools, 'grep', path=str(root / 'bad-open'), pattern='match')


def test_permission_precedence(repo, monkeypatch):
    profiles = {'profiles': {'default': {'permissions': 'full-access'}}}
    assert config.resolve_profile({})['permissions'] == DEFAULT_PERMISSIONS
    assert config.resolve_profile(profiles)['permissions'] == 'full-access'
    monkeypatch.setenv('STEWARD_PERMISSIONS', 'read-only')
    assert config.resolve_profile(profiles)['permissions'] == 'read-only'
    assert config.resolve_profile(profiles, 'default')['permissions'] == 'full-access'
    assert config.resolve_profile(profiles, 'default', {'permissions': 'workspace-write'})['permissions'] == 'workspace-write'
    assert normalise_permissions(None, default='read-only') == 'read-only'
    monkeypatch.setenv('STEWARD_PERMISSIONS', 'admin')
    with pytest.raises(ValueError, match='permissions'):
        config.resolve_profile(profiles)


@pytest.mark.parametrize('mode', VALID_PERMISSIONS)
def test_permissions_and_sensitive_files(repo, tmp_path, mode):
    store, ws = repo
    sensitive = config.sensitive_paths()
    assert config.config_path() in sensitive and not (ws / '.steward').exists()
    paths = [config.config_path(), config.session_db_path('other'), config.session_usage_path('other'),
             config.runs_path(), config.errors_path()]
    for path in paths:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text('confidential')
    custom = tmp_path / 'private'
    custom.mkdir()
    (custom / 'notes').write_text('confidential')
    paths += [custom / 'notes', Path(store.path)]
    spill = config.session_spill_dir('test')
    tools = Tools(db=store.db, workspace=ws, spill_dir=spill, permissions=mode, protected=[custom])
    (spill / 'ok.log').write_text('ordinary output')
    assert 'protected' in call(tools, 'read', file_path=str(spill / 'ok.log'))
    assert 'protected' in call(tools, 'grep', path=str(spill / 'ok.log'), pattern='output')
    for i, path in enumerate(paths):
        alias = ws / f'link{i}'
        alias.symlink_to(path.parent, target_is_directory=True)
        for target in (path, alias / path.name):
            target = str(target)
            assert call(tools, 'read', file_path=target).startswith('Error:')
            assert call(tools, 'grep', path=target, pattern='.').startswith('Error:')
            assert call(tools, 'glob', path=target).startswith('Error:')
            if not is_read_only_permission(mode):
                assert call(tools, 'write', file_path=target, content='changed').startswith('Error:')
                assert patch(tools, f'*** Delete File: {target}').startswith('Error:')
    if is_read_only_permission(mode):
        expected = {'read', 'glob', 'grep'}
        if mode == 'read-only-exec':
            expected.add('bash')
        assert tools.allowed == expected
        for name in {'bash', 'edit', 'write'} - expected:
            with pytest.raises(ValueError, match='not available'):
                tools.invocation(name, {}, 'x')
    # A physical root captured for a later diskless reviewer must be clean too.
    tree = store.tree_id(store.create_root(ws))
    assert set(snapshots.list_files(store.db, tree)) == {'file'}
    assert call(tools, 'grep', pattern='confidential') == '(no matches)'


@pytest.mark.parametrize('mode', VALID_PERMISSIONS)
def test_fifo_and_diskless(repo, tmp_path, mode):
    store, ws = repo
    fifo = ws / 'fifo'
    os.mkfifo(fifo)
    spill = tmp_path / 'spill'
    tools = Tools(db=store.db, workspace=ws, spill_dir=spill, permissions=mode)
    assert 'not a regular file' in call(tools, 'read', file_path='fifo')
    assert 'not a regular file' in call(tools, 'grep', path='fifo', pattern='.')
    if not is_read_only_permission(mode):
        assert 'not a regular file' in call(tools, 'write', file_path='fifo', content='bad')
        assert 'not a regular file' in patch(tools, '*** Delete File: fifo')
    assert fifo.is_fifo()
    diskless = Tools(db=store.db, tree_id=snapshots.capture(store.db, ws), permissions=mode, spill_dir=spill)
    (ws / 'file').write_text('changed')
    log = spill / 'logs' / ('bash-' + '0' * 32 + '.log')
    log.write_text('spilled')
    (spill / 'escape').symlink_to(ws / 'file')
    assert 'original' in call(diskless, 'read', file_path='file')
    assert 'spilled' in call(diskless, 'read', file_path=str(log))
    for raw in (str(ws / 'file'), str(spill / 'escape'), '../ws/file', '~/ws/file'):
        assert 'changed' not in call(diskless, 'read', file_path=raw)
        assert 'changed' not in call(diskless, 'grep', path=raw, pattern='changed')
        assert str(ws / 'file') not in call(diskless, 'glob', pattern=raw).splitlines()
    if not is_read_only_permission(mode):
        assert call(diskless, 'write', file_path=str(ws / 'file'), content='bad').startswith('Error:')
        assert patch(diskless, f'*** Delete File: {ws}/file').startswith('Error:')
    if mode != 'read-only':
        assert 'physical workspace' in call(diskless, 'bash', command='exit 42')
    assert (ws / 'file').read_text() == 'changed'


def test_host_search_and_strict_audit(repo, tmp_path):
    store, ws = repo
    deps = ws / 'node_modules'
    deps.mkdir()
    host = tmp_path / 'registry' / 'pkg'
    host.mkdir(parents=True)
    (deps / 'package').symlink_to(host, target_is_directory=True)
    (deps / 'ignored').write_text('needle')
    (host / 'lib.py').write_text('needle')
    (host / '.git').mkdir()
    (host / '.git' / 'secret.py').write_text('needle')
    (host / 'linked.py').symlink_to(ws / 'file')
    os.mkfifo(host / 'pipe.py')
    (ws / '.gitignore').write_text('hidden/\n')
    (ws / 'hidden').mkdir()
    (ws / 'hidden' / 'f').write_text('needle')
    for mode in VALID_PERMISSIONS:
        tools = Tools(db=store.db, workspace=ws, spill_dir=tmp_path / 'spill', permissions=mode)
        for base in ({}, {'path': '.'}):
            assert call(tools, 'glob', **base).splitlines() == ['.gitignore', 'file']
            assert call(tools, 'grep', pattern='needle', **base) == '(no matches)'
        for raw in ('node_modules/package', str(host), '~/registry/pkg', '../registry/pkg'):
            args = {'path': raw}
            if is_read_only_permission(mode):
                assert 'needle' not in call(tools, 'grep', **args, pattern='needle')
                assert 'needle' not in call(tools, 'read', file_path=f'{raw}/lib.py')
                continue
            listed = call(tools, 'glob', **args, pattern='*.py').splitlines()
            assert len(listed) == 1
            assert 'needle' in call(tools, 'read', file_path=listed[0])
            assert call(tools, 'grep', **args, pattern='needle') == f'{listed[0]}:1: needle'
            assert 'needle' in call(tools, 'read', file_path=f'{raw}/lib.py')
        if not is_read_only_permission(mode):
            assert call(tools, 'glob', pattern='~/registry/**/*.py') == str(host / 'lib.py')
            assert call(tools, 'glob', pattern=f'{host}/*.py') == str(host / 'lib.py')
            assert call(tools, 'glob', path='hidden') == 'hidden/f'
            assert call(tools, 'grep', path='node_modules', pattern='needle') == 'node_modules/ignored:1: needle'
    tools = Tools(db=store.db, workspace=ws, spill_dir=tmp_path / 'spill')
    (ws / 'file').write_text('\n'.join(f'row {n}' for n in range(50)))
    assert len(call(tools, 'grep', pattern='row 25', context=999).splitlines()) == 41
    for invalid in (-1, 1.1, '20', True):
        assert call(tools, 'grep', pattern='row', context=invalid).startswith('Error:')


def test_external_write_patch_and_alias_dedup(repo, tmp_path):
    store, ws = repo
    external = tmp_path / 'pkg'
    external.mkdir()
    (ws / 'pkg').symlink_to(external, target_is_directory=True)
    leaf = ws / 'leaf'
    leaf.symlink_to(external / 'a')
    body = 'a' * 600
    for mode in ('workspace-write', 'full-access'):
        tools = Tools(db=store.db, workspace=ws, spill_dir=tmp_path / 'spill', permissions=mode)
        assert call(tools, 'write', file_path='leaf', content='bad').startswith('Error:')
        assert patch(tools, '*** Add File: local\n+ok\n*** Add File: leaf\n+bad').startswith('Error:')
        assert not (ws / 'local').exists()
        result = call(tools, 'write', file_path='pkg/a', content=body)
        if mode == 'workspace-write':
            assert result.startswith('Error:')
            assert patch(tools, '*** Add File: pkg/a\n+bad').startswith('Error:')
            continue
        assert (external / 'a').read_text() == body
        assert not call(tools, 'edit', file_path='pkg/a', old_string=body, new_string=body + 'b').startswith('Error:')
        assert patch(tools, '*** Add File: ~/pkg/b\n+old').startswith('Success')
        assert patch(tools, '*** Update File: pkg/b\n*** Move to: pkg/new/c\n@@\n-old\n+new').startswith('Success')
        assert not (external / 'b').exists() and (external / 'new/c').read_text() == 'new\n'
        assert patch(tools, '*** Delete File: pkg/new/c').startswith('Success')
        branch = store.create_root(ws)
        store.append_user(branch, 'read twice, rewrite identical content, then inspect')
        reads = [ToolCall('one', 'read', {'file_path': 'leaf'}), ToolCall('two', 'read', {'file_path': '~/pkg/a'})]
        write = ToolCall('three', 'write', {'file_path': 'pkg/a', 'content': body + 'b'})
        last = ToolCall('four', 'read', {'file_path': str(external / 'a')})
        model = Script(ModelReply(tool_calls=reads), ModelReply(tool_calls=[write]), ModelReply(tool_calls=[last]), ModelReply(text='done'))
        assert asyncio.run(loop.run_branch(store, branch, model, tools, BatchRunner(2))).state == 'COMPLETE'
        outputs = [m['content'] for m in store.projection(branch) if m['role'] == 'tool']
        assert outputs[1].startswith('[Unchanged in context:') and outputs[0] == outputs[-1]


class Script:
    def __init__(self, *replies):
        self.replies = iter(replies)
        self.requests = []

    async def complete(self, messages, tools=None, *, branch_id):
        self.requests.append((messages, tools, branch_id))
        reply = next(self.replies)
        if isinstance(reply, Exception):
            raise reply
        return reply


def test_http_backoff_and_retry_after(monkeypatch):
    now = 1_700_000_000
    headers = iter([{}, {}, {'Retry-After': '7'}, {'Retry-After': formatdate(now + 13, usegmt=True)},
                    {'Retry-After': '120'}, {'Retry-After': 'bad header'}])

    def unavailable(*args, **kwargs):
        response = io.BytesIO(b'busy')
        response.status, response.headers = 503, next(headers)
        return response

    monkeypatch.setattr(llm.time, 'time', lambda: now)
    sleep = AsyncMock()
    monkeypatch.setattr(asyncio, 'sleep', sleep)
    client = OpenAIStreamClient('http://offline', 'test')
    monkeypatch.setattr(client._pool, 'response', unavailable)
    with pytest.raises(ModelHTTPError, match='503') as caught:
        asyncio.run(client.complete([{'role': 'user', 'content': 'hi'}]))
    assert caught.value.retry_after is None
    assert [c.args for c in sleep.await_args_list] == [(1,), (2,), (7,), (13,), (120,)]
    assert all(a.retryable and a.http_status == 503 for a in client.telemetry.attempts)


@pytest.mark.parametrize('api', ['responses', 'chat'])
@pytest.mark.parametrize('event,error,retry', [
    ('error', {'message': 'Upstream HTTP/2 stream failed'}, True),
    ('error', {'message': 'Service temporarily unavailable'}, True),
    ('response.failed', {'code': 'server_error'}, True),
    ('response.failed', {'code': 'rate_limit_exceeded'}, True),
    ('error', {'status': 503, 'message': 'busy'}, True),
    ('error', {'type': 'invalid_request_error', 'message': 'upstream failed'}, False),
    ('response.failed', {'code': 'context_length_exceeded'}, False),
])
def test_provider_sse_errors(monkeypatch, api, event, error, retry):
    payload = {'error': error} if event == 'error' else {'response': {'error': error}}
    first = {'choices': [{'delta': {'content': 'part'}}]} if api == 'chat' else {'type': 'response.output_text.delta', 'delta': 'part'}
    stream = io.BytesIO(f'data: {json.dumps(first)}\n\nevent: {event}\ndata: {json.dumps(payload)}\n\n'.encode())
    client = OpenAIStreamClient('http://offline', 'test', api=api, retry_backoff=0)
    parser = client._parse_responses_sse if api == 'responses' else client._parse_sse
    replies = iter([lambda: parser(stream), lambda: ModelReply(text='recovered')])
    monkeypatch.setattr(client, '_stream_once', lambda _: next(replies)())
    sleep = AsyncMock()
    monkeypatch.setattr(asyncio, 'sleep', sleep)
    request = client.complete([{'role': 'user', 'content': 'hi'}])
    if retry:
        assert asyncio.run(request).text == 'recovered'
        assert client.telemetry.attempts[0].error_type == 'ModelTransportError'
        assert client.telemetry.attempts[0].ttft_ms is not None
        assert len(client.telemetry.attempts) == 2
    else:
        with pytest.raises(llm.ModelResponseError):
            asyncio.run(request)
        assert len(client.telemetry.attempts) == 1
    sleep.assert_not_awaited()


@pytest.mark.parametrize('message', ['HTTP/2', 'stream reset', 'stream closed', 'broken pipe', 'try again'])
def test_responses_json_provider_errors(message):
    client = OpenAIStreamClient('http://offline', 'test')
    with pytest.raises(llm.ModelTransportError):
        client._parse_responses_json(json.dumps({'error': {'message': message}}).encode())
    with pytest.raises(llm.ModelResponseError):
        client._parse_responses_json(json.dumps({'error': {'code': 'invalid_request', 'message': message}}).encode())


FAIL = ModelHTTPError('model HTTP 503: busy', status=503, retryable=True)
READ = ModelReply(reasoning='inspect', tool_calls=[ToolCall('r', 'read', {'file_path': 'file'})])
WRITE = ModelReply(tool_calls=[ToolCall('w', 'write', {'file_path': 'file', 'content': 'updated'})])


@pytest.mark.parametrize('same_batch', [False, True])
def test_external_edit_invalidates_check_even_at_baseline(repo, tmp_path, same_batch):
    store, ws = repo
    branch = store.create_root(ws)
    base = store.tree_id(branch)
    ext = tmp_path / 'external'
    ext.write_text('before')
    tools = Tools(db=store.db, workspace=ws, verification_commands=('true',), permissions='full-access')
    check = ToolCall('check', 'bash', {'command': 'true'})
    edit = ToolCall('edit', 'edit', {'file_path': str(ext), 'old_string': 'before', 'new_string': 'after'})
    batches = [[check, edit]] if same_batch else [[check], [edit]]
    done = ModelReply(text='Done.\nSTEWARD_STATUS: COMPLETE')
    store.append_user(branch, 'update external')
    model = Script(*(ModelReply(tool_calls=calls) for calls in batches), done)
    result = asyncio.run(loop.run_branch(store, branch, model, tools, BatchRunner(1), max_steps=len(batches)))
    assert ext.read_text() == 'after' and result.tree_id == base
    assert result.state == 'INCOMPLETE' and result.error is None
    assert 'has_changes=True; verified_on_current_tree=False' in model.requests[-1][0][-1]['content']
    assert [r['exit_code'] for r in store.receipts(branch)] == [0]
    # A fresh run on the pending branch cannot resurrect the old receipt.
    resume = Script(done, ModelReply(tool_calls=[check]), done)
    result = asyncio.run(loop.run_branch(store, branch, resume, tools, BatchRunner(1)))
    assert len(resume.requests) == 3 and result.state == 'COMPLETE'
    assert 'external_write_after' not in str(resume.requests)


def test_check_after_last_external_write_in_batch_is_fresh(repo, tmp_path):
    store, ws = repo
    branch = store.create_root(ws)
    store.append_user(branch, 'write and check')
    tools = Tools(db=store.db, workspace=ws, verification_commands=('true',), permissions='full-access')
    calls = [ToolCall('before', 'bash', {'command': 'true'}),
             ToolCall('write', 'write', {'file_path': str(tmp_path / 'external'), 'content': 'new'}),
             ToolCall('after', 'bash', {'command': 'true'})]
    model = Script(ModelReply(tool_calls=calls), ModelReply(text='Done.\nSTEWARD_STATUS: COMPLETE'))
    result = asyncio.run(loop.run_branch(store, branch, model, tools, BatchRunner(1), max_steps=1))
    assert result.state == 'COMPLETE' and result.error is None
    assert 'has_changes=True; verified_on_current_tree=True' in model.requests[-1][0][-1]['content']


def test_partial_external_patch_failure_invalidates_check(repo, tmp_path, monkeypatch):
    store, ws = repo
    branch = store.create_root(ws)
    ext1, ext2 = tmp_path / 'ext1', tmp_path / 'ext2'
    ext1.write_text('old1\n')
    ext2.write_text('old2\n')
    tools = Tools(db=store.db, workspace=ws, verification_commands=('true',), permissions='full-access')
    real_replace = os.replace

    def fail_second(src, dst, **kwargs):
        if dst == ext2.name:
            raise PermissionError('read-only second target')
        return real_replace(src, dst, **kwargs)

    monkeypatch.setattr(os, 'replace', fail_second)
    check = ToolCall('check', 'bash', {'command': 'true'})
    multi = ToolCall('patch', 'edit', {'patch': (
        f'*** Begin Patch\n*** Update File: {ext1}\n@@\n-old1\n+new1\n'
        f'*** Update File: {ext2}\n@@\n-old2\n+new2\n*** End Patch')})
    done = ModelReply(text='Done.\nSTEWARD_STATUS: COMPLETE')
    store.append_user(branch, 'patch two external files')
    model = Script(ModelReply(tool_calls=[check]), ModelReply(tool_calls=[multi]), done)
    result = asyncio.run(loop.run_branch(store, branch, model, tools, BatchRunner(1), max_steps=2))
    assert ext1.read_text() == 'new1\n' and ext2.read_text() == 'old2\n'
    assert result.state == 'INCOMPLETE'
    assert 'has_changes=True; verified_on_current_tree=False' in model.requests[-1][0][-1]['content']


def test_acp_read_only_turn_uses_initial_snapshot(repo, tmp_path, monkeypatch):
    store, ws = repo
    branch = store.branch(store.create_root(ws))
    server = acp._Server(SimpleNamespace(max_steps=4), lambda _: None)
    audit = SimpleNamespace(store=store, branch_id=branch.branch_id, mode='read-only', cwd=ws, sid='audit',
                            spill=tmp_path / 'spill', dsbot=None,
                            resolved={'permissions': 'read-only', 'verification_commands': ()})
    capture = snapshots.capture
    captures = []

    def capture_then_change(*args, **kwargs):
        tree = capture(*args, **kwargs)
        captures.append(tree)
        (ws / 'file').write_text('changed since capture')
        return tree

    monkeypatch.setattr(snapshots, 'capture', capture_then_change)
    model = Script(ModelReply(tool_calls=[ToolCall('g', 'grep', {'pattern': 'original'})]), ModelReply(text='done'))
    result = asyncio.run(server.run_turn(audit, 'inspect', [], branch, model, BatchRunner(1)))
    assert result.state == 'COMPLETE' and captures == [branch.tree_id]
    assert model.requests[-1][0][-1]['content'] == 'file:1: original'


def test_missing_conclusion_preserves_responses_items(repo, monkeypatch):
    store, ws = repo
    branch = store.create_root(ws)
    store.append_user(branch, 'review')
    client = OpenAIStreamClient('http://offline', 'test', api='responses')
    item = {'type': 'reasoning', 'id': 'rs_abc', 'encrypted_content': 'opaque', 'summary': []}
    payloads = []
    replies = iter([ModelReply(text=' No verdict yet. ', response_items=[item], model='test'),
                    ModelReply(text='VERDICT: APPROVED')])

    def respond(payload):
        payloads.append(payload)
        return next(replies)

    monkeypatch.setattr(client, '_stream_once', respond)
    result = asyncio.run(loop.run_branch(store, branch, client, Tools(db=store.db, tree_id=store.tree_id(branch)),
                                         BatchRunner(1), closing_spec=workflows.REVIEW_CLOSING))
    assert result.state == 'COMPLETE'
    assert payloads[-1]['tool_choice'] == 'none' and payloads[-1]['input'][-2] == item
    continuing = store.projection(branch)[-2]
    assert continuing['content'] == ' No verdict yet. ' and continuing['response_items'] == [item]


@pytest.mark.parametrize('review_replies,verdict,state', [
    ([FAIL], 'ERROR', 'FAILED'), ([ModelReply(text='unsure'), FAIL], 'ERROR', 'FAILED'),
     ([ModelReply(text='unsure'), ModelReply(text='no conclusion')], 'ERROR', 'INCOMPLETE'),
])
def test_no_review_evidence_never_triggers_repair(repo, review_replies, verdict, state, capsys):
    store, ws = repo
    branch = store.create_root(ws)
    model = Script(WRITE, ModelReply(text='authored'), *review_replies)
    result = asyncio.run(workflows.run_turn_inplace(store, branch, 'change file', model, BatchRunner(2), review=True))
    review = result.review
    assert (review.verdict, review.state) == (verdict, state)
    assert store.branch(review.branch_id).state == state
    expected_error = ('reviewer did not return a valid verdict' if state == 'INCOMPLETE' else
                      'ModelHTTPError: model HTTP 503: busy' if verdict == 'ERROR' else None)
    assert session.review_payload(review)['error'] == expected_error
    assert result.state == store.branch(branch).state == 'COMPLETE'
    projection = store.projection(branch)
    assert [m['content'] for m in projection if m['role'] == 'user'] == ['change file']
    assert projection[-1]['content'] == 'authored'
    assert len([m for m in store.projection(review.branch_id) if m['role'] == 'user']) == 1
    assert len(model.requests) == 2 + len(review_replies)
    cli._review_notice(review)
    err = capsys.readouterr().err
    assert 'no repair attempted' in err and 'steward review' in err
    cli._review_notice(review, standalone=True)
    notice = capsys.readouterr().err
    assert verdict in notice and 'repair' not in notice


def test_cli_run_review_error_exits_nonzero_with_clean_author_branch(repo, monkeypatch, capsys):
    _, ws = repo
    model = Script(WRITE, ModelReply(text='authored'), FAIL)
    monkeypatch.setattr(cli, '_make_model', lambda resolved, telemetry: model)
    code = cli.main(['run', 'change file', '--review', '--cwd', str(ws),
                     '--base-url', 'http://offline', '--model', 'test', '--output', 'json'])
    captured = capsys.readouterr()
    payload = json.loads(captured.out)
    assert code == 1
    assert payload['state'] == 'COMPLETE'
    assert payload['review']['verdict'] == 'ERROR'
    assert payload['review']['state'] == 'FAILED'
    assert '503' in payload['review']['error']
    assert 'steward review' in captured.err
    assert (ws / 'file').read_text() == 'updated'
    with session.open_existing(cwd=ws) as handle:
        assert handle.store.branch(handle.branch_id).state == 'COMPLETE'
        assert [m['content'] for m in handle.store.projection(handle.branch_id) if m['role'] == 'user'] == ['change file']


def test_failed_author_and_probe(repo, tmp_path):
    store, ws = repo
    branch = store.create_root(ws)
    model = Script(ModelReply(text='partial probe', tool_calls=READ.tool_calls), FAIL, WRITE, FAIL)
    result = asyncio.run(workflows.solve_with_review(store, store.branch(branch).head_id, 'inspect', model,
                                                    BatchRunner(2), workspace=tmp_path / 'author', probe_goal='look'))
    assert result.author_state == 'FAILED'
    assert result.review is None
    assert '503' in result.author_error and len(model.requests) == 4
    assert 'partial probe' not in str(store.projection(result.author_branch))


@pytest.mark.parametrize('budget', [1, 2])
def test_fault_during_closing_or_checkpoint(repo, monkeypatch, budget):
    store, ws = repo
    branch = store.create_root(ws)
    store.append_user(branch, 'inspect')
    monkeypatch.setattr(loop, 'EXPLORE_LEASE_STEPS', 1)
    model = Script(READ, FAIL)
    result = asyncio.run(loop.run_branch(store, branch, model, Tools(db=store.db, workspace=ws), BatchRunner(2),
                                         max_steps=budget))
    assert result.steps == 1 and result.state == store.branch(branch).state == 'FAILED' and '503' in result.error
    assert model.requests[-1][1] is None
    assert ('lease checkpoint' if budget == 2 else 'closing turn') in model.requests[-1][0][-1]['content']
    assert store.projection(branch)[-1]['tool_call_id'] == 'r'


@pytest.mark.parametrize('role', ['review', 'probe'])
@pytest.mark.parametrize('api', ['responses', 'chat'])
def test_role_specific_closing(repo, role, api, monkeypatch):
    store, ws = repo
    branch = store.create_root(ws)
    base = store.tree_id(branch)
    (ws / 'file').write_text('changed')
    head = store.append_user(branch, 'inspect', tree_id=snapshots.capture(store.db, ws))
    client = OpenAIStreamClient('http://offline', 'model', api=api)
    monkeypatch.setattr(loop, 'EXPLORE_LEASE_STEPS', 1)
    payloads = []
    ending = ('I considered `VERDICT: NEEDS_FIX` but the test passes.\n**VERDICT:** `APPROVED`\nTest passes.\nSTEWARD_STATUS: COMPLETE'
              if role == 'review' else 'The test passes.')
    replies = iter([READ, ModelReply(tool_calls=[ToolCall('g', 'glob', {})]), ModelReply(text=ending)])

    def respond(payload):
        payloads.append(payload)
        return next(replies)

    monkeypatch.setattr(client, '_stream_once', respond)
    if role == 'review':
        result = asyncio.run(workflows.blind_review(store, head, 'inspect', client, BatchRunner(1), baseline_tree=base, max_steps=2))
        assert result.verdict == 'APPROVED' and result.reason == 'Test passes.'
        prompt = context.review_closing_prompt('step_limit_reached')
    else:
        result = asyncio.run(workflows.run_probe(store, head, 'inspect', client, BatchRunner(1), max_steps=2))
        assert result.text == ending
        prompt = context.probe_closing_prompt('step_limit_reached')
    assert 'STEWARD_STATUS' not in prompt and prompt in str(payloads[-1])
    assert result.state == store.branch(result.branch_id).state == 'COMPLETE'
    assert [p['tool_choice'] for p in payloads] == ['auto', 'auto', 'none']
    assert payloads[0]['tools'] == payloads[-1]['tools']
    assert all(r.append_only for r in client.telemetry.records[1:])
    history = str(store.projection(result.branch_id))
    assert prompt not in history and 'STEWARD_STATUS' not in history


def test_review_contract():
    for func, arg in [(workflows.run_turn_inplace, 'review_max_steps'), (workflows.solve_with_review, 'review_max_steps'),
                      (workflows.blind_review, 'max_steps'), (session.review_in_store, 'max_steps')]:
        assert inspect.signature(func).parameters[arg].default == workflows.DEFAULT_REVIEW_MAX_STEPS == 4
    assert workflows._parse_verdict('VERDICT: NEEDS_FIX\nChanged my mind.\n**`VERDICT: APPROVED`**\nAll good.') == ('APPROVED', 'All good.')
    assert workflows._parse_verdict('I cannot say `VERDICT: NEEDS_FIX` yet.')[0] == 'NO_VERDICT'
    assert workflows._parse_verdict('__VERDICT: NEEDS_FIX__\nBug.') == ('NEEDS_FIX', 'Bug.')


def test_review_options_on_run_and_standalone(repo, monkeypatch, capsys):
    _, ws = repo
    approved = ModelReply(text='VERDICT: APPROVED\nChecked.')
    model = Script(WRITE, ModelReply(text='done'), READ, approved, READ, approved)
    efforts = []
    model.with_effort = lambda effort: efforts.append(effort) or model
    monkeypatch.setattr(cli, '_make_model', lambda resolved, telemetry: model)
    base = ['--base-url', 'http://offline', '--model', 'test', '--cwd', str(ws), '--output', 'json']
    assert cli.main(base + ['--review-effort', 'low', 'run', 'change file', '--review', '--review-max-steps', '1']) == 0
    result = json.loads(capsys.readouterr().out)
    assert result['review']['steps'] == 1 and model.requests[-1][1] is None
    assert cli.main(base + ['review', '--review-effort', 'high', '--review-max-steps', '1']) == 0
    review = json.loads(capsys.readouterr().out)
    assert review['steps'] == 1 and model.requests[-1][1] is None
    assert efforts == ['low', 'high']
    assert review['reviewed_tree_id'] == review['final_tree_id'] == result['tree_id']
    assert not review['repaired']
    for args in (['run', '--review-max-steps', '0'], ['review', '--review-effort', 'invalid']):
        with pytest.raises(SystemExit):
            cli._parser().parse_args(args)


@pytest.mark.parametrize('changed', [False, True])
def test_repair_continues_active_turn(repo, changed, capsys):
    store, ws = repo
    branch = store.create_root(ws)
    edit = ModelReply(tool_calls=[ToolCall('fix', 'write', {'file_path': 'file', 'content': 'fixed'})])
    model = Script(READ, WRITE, ModelReply(text='done'), ModelReply(text='VERDICT: NEEDS_FIX\nWrong output.'),
                   *([edit] if changed else []), ModelReply(text='finished'))
    policies = []

    def factory(**options):
        policies.append(options['policy'])
        return Tools(**options)

    result = asyncio.run(workflows.run_turn_inplace(store, branch, 'change file', model, BatchRunner(1),
                                                   review=True, tools_factory=factory))
    assert result.state == 'COMPLETE' and result.text == 'finished'
    messages = model.requests[4][0]
    assert [m['content'] for m in messages if m['role'] == 'user'] == ['change file']
    note = messages[-1]
    assert note['role'] == 'context' and 'Wrong output.' in note['content'] and 'Original task:' not in note['content']
    assert any(m.get('reasoning_content') == 'inspect' for m in llm._clean_messages(messages))
    author, reviewer, repair = policies
    assert not author.context_notes and not reviewer.context_notes
    assert note['content'] in repair.context_notes
    review = session.review_payload(result.review)
    assert review['verdict'] == 'NEEDS_FIX' and review['repaired'] is changed
    assert review['final_tree_id'] == result.tree_id
    assert (review['reviewed_tree_id'] != result.tree_id) is changed
    cli._review_notice(result.review)
    assert capsys.readouterr().err.strip() == ('[review: NEEDS_FIX -> REPAIRED]' if changed else '[review: NEEDS_FIX]')


@pytest.mark.parametrize('flags, offered', [([], False), (['--split'], True),
                                           (['--split', '--permissions', 'read-only'], False)])
def test_cli_split_requires_writable_opt_in(repo, monkeypatch, flags, offered):
    _, ws = repo
    calls = []
    for i in range(5):
        (ws / str(i)).write_text(str(i))
        calls.append(ToolCall(str(i), 'read', {'file_path': str(i)}))
    model = Script(ModelReply(tool_calls=calls), ModelReply(text='done'))
    monkeypatch.setattr(cli, '_make_model', lambda resolved, telemetry: model)
    assert cli.main(['-p', 'inspect', '--cwd', str(ws), '--base-url', 'http://offline', '--model', 'test', *flags]) == 0
    assert ('STEWARD_SPLIT:' in str(model.requests[-1][0])) is offered


def test_cli_profile_repl_and_session_tool_permissions(repo, tmp_path, monkeypatch, capsys):
    _, ws = repo
    external = tmp_path / 'outside'
    assert cli.main(['config', '--permissions', 'read-only', '--model', 'test', '--base-url', 'http://offline']) == 0
    assert cli.main(['config', '--show']) == 0
    assert 'permissions: read-only' in capsys.readouterr().out
    attempts = []
    write_outside = ModelReply(tool_calls=[ToolCall('w', 'write', {'file_path': str(external), 'content': 'allowed'})])
    replies = iter([write_outside, ModelReply(text='audit'), write_outside, ModelReply(text='scoped'),
                    write_outside, ModelReply(text='delivered')])

    def stream(client, payload):
        attempts.append(payload)
        return next(replies)

    monkeypatch.setattr(OpenAIStreamClient, '_stream_once', stream)
    assert cli.main(['run', 'audit', '--cwd', str(ws), '--check', 'false', '--output', 'json']) == 0
    assert 'not available' in attempts[-1]['messages'][-1]['content'] and not external.exists()
    assert {t['function']['name'] for t in attempts[0]['tools']} == {'read', 'glob', 'grep'}
    args = cli._parser().parse_args(['-c', '--cwd', str(ws), '--permissions', 'workspace-write'])
    commands = iter(['try write', '/permissions full-access', 'write', '/exit'])
    monkeypatch.setattr('builtins.input', lambda _: next(commands))
    assert cli._cmd_repl(args) == 0
    assert 'outside workspace' in attempts[3]['messages'][-1]['content']
    assert external.read_text() == 'allowed'
    assert cli.main(['config', '--permissions', 'none']) == 0
    assert 'permissions' not in config.load_config()['profiles']['default']


@pytest.mark.parametrize('mode', VALID_PERMISSIONS)
def test_session_race_caps_candidate_writes(repo, tmp_path, mode):
    _, ws = repo
    external = tmp_path / 'shared'
    observations = []

    class Candidate:
        async def complete(self, messages, tools, *, branch_id):
            if messages[-1]['role'] == 'tool':
                observations.append(messages[-1]['content'])
                return ModelReply(text='done')
            return ModelReply(tool_calls=[ToolCall('candidate', 'write', {'file_path': str(external), 'content': branch_id})])

    with session.open_session(cwd=ws) as handle:
        if is_read_only_permission(mode):
            handle.store.require_verification(handle.branch_id, handle.entry['base_tree'], ())
        result = asyncio.run(session.run_race(handle, 'inspect', {'permissions': mode}, strategies=['a', 'b'],
                                              model_factory=lambda *_: Candidate()))
    assert result.winner_branch is None and not external.exists()
    reason = 'not available' if is_read_only_permission(mode) else 'outside workspace'
    assert len(observations) == 2 and all(reason in text for text in observations)
