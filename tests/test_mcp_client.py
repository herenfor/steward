"""Loopback-only fixtures for the peripheral MCP bus."""
from __future__ import annotations

import asyncio
import json
import os
import select
import signal
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager, suppress
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import parse_qs

import pytest
from agent_runtime.batch import BatchRunner

from steward import Write, acp, auth, cli, config, loop, mcp, reap, session, workflows
from steward.dag import Store
from steward.llm import ModelReply, OpenAIStreamClient, ToolCall, Usage
from steward.paths import make_execution_policy
from steward.tools import DEFAULT_SYSTEM_PROMPT, SENSITIVE_ENV_KEYS, TOOL_NAMES, Tools
from test_acp import blocks, install_replies, server, workspace  # noqa: F401 - shared ACP fixtures
from test_preemption_reap import LINUX, alive


STDIO = '''
import json, os, subprocess, sys
assert sys.argv[1] == '--flag'
initialized = False
for line in sys.stdin:
    msg = json.loads(line)
    method, params = msg['method'], msg['params']
    if method == 'initialize':
        assert params['protocolVersion'] == '2025-06-18'
        os.write(2, b'!' * 100000)
        result = {'protocolVersion': '2025-06-18'}
    elif method == 'notifications/initialized':
        initialized = True
        continue
    elif method == 'tools/list':
        assert initialized
        if params.get('cursor') == 'second':
            result = {'tools': [{'name': 'change', 'inputSchema': {'type': 'object'}}]}
        else:
            result = {'tools': [{'name': 'observe', 'description': 'Read status',
                                 'inputSchema': {'type': 'object', 'properties': {'detail': {'type': 'boolean'}}},
                                 'annotations': {'readOnlyHint': True}}], 'nextCursor': 'second'}
    elif method == 'tools/call':
        if params['arguments'].get('escape'):
            child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'], start_new_session=True)
            with open(os.environ['ESCAPEE_FILE'], 'w') as marker:
                marker.write(str(child.pid))
        if params['arguments'].get('hang'):
            import time
            time.sleep(60)
        result = {'content': [{'type': 'text', 'text': json.dumps({
            'pid': os.getpid(), 'argv': sys.argv[1:], 'env': sorted(os.environ), 'custom': os.environ['CUSTOM']})},
            {'type': 'image', 'mimeType': 'image/png', 'data': 'RAW_BYTES'}]}
    elif method == 'resources/list':
        result = {'resources': [{'uri': 'mock://hello', 'name': 'Greeting'}]}
    elif method == 'resources/read':
        result = {'contents': [{'uri': params['uri'], 'text': 'hello resource'}]}
    print(json.dumps({'jsonrpc': '2.0', 'method': 'notifications/message'}), flush=True)
    print(json.dumps({'jsonrpc': '2.0', 'id': -1, 'result': {}}), flush=True)
    print(json.dumps({'jsonrpc': '2.0', 'id': msg['id'], 'result': result}), flush=True)
'''


@pytest.fixture
def stdio(tmp_path, workspace):
    script = tmp_path / 'mock_mcp.py'
    script.write_text(STDIO)
    marker = tmp_path / 'escapee'
    yield dict(transport='stdio', command=sys.executable, args=[str(script), '--flag'],
               env={'CUSTOM': 'explicit', 'ESCAPEE_FILE': str(marker)})
    if marker.exists() and alive(pid := int(marker.read_text())):
        with suppress(ProcessLookupError):
            os.kill(pid, signal.SIGKILL)


@pytest.mark.parametrize('cleanup', ['close', 'sweep', 'cli'])
@LINUX
def test_stdio_transport_and_fencing(workspace, monkeypatch, stdio, cleanup, capsys):
    for key in SENSITIVE_ENV_KEYS:
        monkeypatch.setenv(key, 'parent key')
    with session.open_session(cwd=workspace) as handle, mcp.McpBus({'local': stdio}, session_id=handle.session_id) as bus:
        assert 'observe: Read status' in bus.list_entries(query='sTATus')
        assert 'change' in bus.list_entries('local') and not bus.is_read_only_tool('local', 'change')
        assert bus.is_read_only_tool('local', 'observe')
        assert '"detail": {"type": "boolean"}' in bus.list_entries('local', tool='observe')
        text = bus.call('local', tool='observe', arguments={'escape': True}).splitlines()
        child = json.loads(text[0])
        assert text[1:] == ['[image: image/png]']
        assert child['custom'] == 'explicit' and child['argv'] == ['--flag']
        assert not SENSITIVE_ENV_KEYS.intersection(child['env'])
        assert 'AGENT_RUNTIME_TOKEN' in child['env']
        pid = child['pid']
        escapee = int(Path(stdio['env']['ESCAPEE_FILE']).read_text())
        assert os.getpgid(pid) == pid and os.getpgid(escapee) == escapee
        assert not any('storage.lock' in os.readlink(fd) for fd in Path(f'/proc/{pid}/fd').iterdir())
        [group] = config.read_live_state(handle.session_id)['process_groups']
        assert group['pgid'] == pid and group['id'] == 'mcp:local'
        assert group['env_token'].startswith(handle.session_id + ':')
        assert 'mock://hello' in bus.list_entries('local', query='greeting', kind='resources')
        assert bus.call('local', uri='mock://hello') == 'hello resource'
        if cleanup == 'close':
            bus.close()
        elif cleanup == 'sweep':
            result = reap.sweep_session_children(handle.session_id)
            assert result['fenced'] and escapee in result['killed_escaped_pids']
        else:
            handle.close()  # Offline reap deliberately skips a live store owner.
            assert cli.main(['reap', '--session', handle.session_id, '--grace', '0.05', '--output', 'json']) == 0
            assert json.loads(capsys.readouterr().out)['fenced']
        assert not alive(pid) and not alive(escapee)
        assert not config.read_live_state(handle.session_id)['process_groups']
        if cleanup != 'close':
            assert bus.call('local', uri='mock://hello') == 'hello resource'  # fresh process/handshake


@contextmanager
def http_mock(*, require_auth=False, expired_session=False, barrier=None, stall=None):
    calls = []
    refreshes = []
    deletes = []
    expired = False
    sessions = 0

    class Handler(BaseHTTPRequestHandler):
        protocol_version = 'HTTP/1.1'

        def log_message(self, *args):
            pass

        def send(self, status, body=b'', *, ctype='application/json', sid=None):
            self.send_response(status)
            self.send_header('Content-Length', str(len(body)))
            self.send_header('Content-Type', ctype)
            if sid:
                self.send_header('Mcp-Session-Id', sid)
            self.end_headers()
            self.wfile.write(body)

        def do_DELETE(self):
            deletes.append(self.headers)
            self.send(204)

        def do_POST(self):
            nonlocal expired, sessions
            body = self.rfile.read(int(self.headers['Content-Length']))
            if self.path == '/token':
                refreshes.append(parse_qs(body.decode()))
                self.send(200, b'{"access_token":"new","refresh_token":"rotated","expires_in":3600}')
                return
            body = json.loads(body)
            method = body['method']
            calls.append((method, self.headers))
            if self.path.startswith('/redirect'):
                self.send_response(307)
                self.send_header('Content-Length', '0')
                self.send_header('Location', url)
                self.end_headers()
                return
            authorization = self.headers.get('Authorization')
            if require_auth and authorization not in ('Bearer new', 'Static test'):
                if authorization == 'Bearer old' and barrier:
                    barrier.wait(timeout=2)
                self.send(401, b'body with secret data')
                return
            if method == 'initialize':
                sessions += 1
                result, sid = {'protocolVersion': '2025-03-26'}, str(sessions)
            elif method == 'notifications/initialized':
                self.send(202)
                return
            elif self.path.startswith('/dsbot'):
                result, sid = {'tools': [{'name': 'team_status'}]}, None
            elif method == 'tools/list':
                if expired_session and not expired:
                    expired = True
                    self.send(404)
                    return
                result, sid = {'tools': [{'name': 'query', 'inputSchema': {'type': 'object'},
                                          'annotations': {'readOnlyHint': True}}, {'name': 'change'}]}, None
            elif method == 'resources/list':
                self.send(200, json.dumps(dict(jsonrpc='2.0', id=body['id'], error={'code': -32601})).encode())
                return
            elif stall:
                self.send_response(200)
                self.send_header('Content-Type', 'text/event-stream')
                self.end_headers()
                started, disconnected = stall
                started.set()
                if select.select([self.connection], [], [], 2)[0] and self.connection.recv(1) == b'':
                    disconnected.set()
                self.close_connection = True
                return
            else:
                frame = json.dumps(dict(jsonrpc='2.0', id=body['id'], result={'content': [{'type': 'text', 'text': 'SSE result'}]}))
                split = frame.index('"result"')
                self.send(200, (': ping\n\ndata: {"id": 0}\n\n'
                               + f'data: {frame[:split]}\ndata: {frame[split:]}\n\n').encode(), ctype='text/event-stream')
                return
            self.send(200, json.dumps(dict(jsonrpc='2.0', id=body['id'], result=result)).encode(), sid=sid)

    with ThreadingHTTPServer(('127.0.0.1', 0), Handler) as endpoint:
        url = f'http://127.0.0.1:{endpoint.server_port}/mcp'
        thread = threading.Thread(target=endpoint.serve_forever, args=(0.01,))
        thread.start()
        try:
            yield url, calls, deletes, refreshes
        finally:
            endpoint.shutdown()
            thread.join()


def http_spec(url, **kwargs):
    return dict(transport='http', url=url, **kwargs)


def test_http_session_sse_static_headers_and_redirect(workspace, monkeypatch):
    monkeypatch.setenv('http_proxy', 'http://127.0.0.1:1')
    monkeypatch.setenv('no_proxy', '')
    with http_mock(expired_session=True, require_auth=True) as (url, calls, deletes, _):
        with mcp.McpBus({'remote': http_spec(url, headers={'X-Test': 'flag', 'authorization': 'Static test'})}) as bus:
            assert 'query' in bus.list_entries('remote')
            assert bus.call('remote', tool='query') == 'SSE result'
            assert 'No resources available' in bus.list_entries('remote', kind='resources')
        assert [method for method, _ in calls][:6] == ['initialize', 'notifications/initialized', 'tools/list'] * 2
        assert [headers.get('Mcp-Session-Id') for _, headers in calls][:7] == [None, '1', '1', None, '2', '2', '2']
        assert calls[0][1]['MCP-Protocol-Version'] == '2025-06-18'
        assert calls[1][1]['MCP-Protocol-Version'] == '2025-03-26'
        assert all(h['X-Test'] == 'flag' and h['Authorization'] == 'Static test' for _, h in calls)
        [delete] = deletes
        assert delete['Mcp-Session-Id'] == '2'
        with mcp.McpBus({'remote': http_spec(url.replace('/mcp', '/redirect'))}) as bus:
            with pytest.raises(mcp.McpError, match='redirect refused'):
                bus.list_entries('remote')
        assert calls[-1][0] == 'initialize' and len(calls) == 9


def test_http_vault_resource_binding_and_single_flight(workspace):
    key = auth.mcp_key('remote')
    with http_mock(require_auth=True, barrier=threading.Barrier(2)) as (url, calls, _, refreshes):
        entry = dict(resource=url + '/different', access_token='old', refresh_token='refresh', client_id='public',
                     expires_at=time.time() + 3600, token_endpoint=url.replace('/mcp', '/token'))
        auth.set_entry(key, entry)
        with mcp.McpBus({'remote': http_spec(url)}) as bus:
            with pytest.raises(mcp.McpError, match='steward mcp login remote') as exc:
                bus.list_entries('remote')
        assert 'secret data' not in str(exc.value) and calls[-1][1].get('Authorization') is None
        auth.set_entry(key, dict(entry, resource=url))

        def request(_):
            with mcp.McpBus({'remote': http_spec(url)}) as bus:
                return bus.call('remote', tool='query')

        with ThreadPoolExecutor(2) as pool:
            assert list(pool.map(request, range(2))) == ['SSE result'] * 2
        assert len(refreshes) == 1 and refreshes[0]['resource'] == [url]
        assert auth.get_entry(key)['refresh_token'] == 'rotated'
        assert [h['Authorization'] for _, h in calls[1:]].count('Bearer old') == 2


def test_http_cancel_aborts_stream(workspace):
    started, disconnected = threading.Event(), threading.Event()

    async def exercise(bus):
        task = asyncio.create_task(mcp._blocking(bus.call, 'remote', tool='stall'))
        assert await asyncio.to_thread(started.wait, 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert await asyncio.to_thread(disconnected.wait, 1)

    with http_mock(stall=(started, disconnected)) as (url, _, _, _):
        with mcp.McpBus({'remote': http_spec(url)}) as bus:
            asyncio.run(exercise(bus))


def test_cli_mcp_config_selection_and_redaction(workspace, monkeypatch, capsys):
    url = 'https://mcp.example/endpoint?token=query-secret'
    assert cli.main(['mcp', 'add', 'web', '--url', url, '--header', 'Authorization: static-secret',
                     '--client-id', 'public', '--scope', 'read', 'write', '--issuer', 'https://auth.example']) == 0
    assert cli.main(['mcp', 'add', 'local', '--env', 'KEY=env-secret', '--disabled', '--',
                     'python3', '-m', 'server', '--secret', 'arg-secret']) == 0
    cfg = config.load_config()
    specs = cfg['mcp_servers']
    assert specs['local']['args'] == ['-m', 'server', '--secret', 'arg-secret']
    assert specs['web']['oauth']['scopes'] == ['read', 'write']
    assert list(mcp.select_cli_servers(cfg)) == ['web']
    with pytest.raises(ValueError, match='unknown MCP server'):
        mcp.select_cli_servers(cfg, include=['missing'])
    args = cli._parser().parse_args(['--mcp', 'local', 'run', '-p', 'x', '--mcp', 'web'])
    assert list(cli._resolved_for_run(args)['mcp_servers']) == ['local', 'web']
    args = cli._parser().parse_args(['--no-mcp', 'race', '-p', 'x'])
    assert not cli._resolved_for_run(args)['mcp_servers']
    for argv in (['--no-mcp', 'run', '--mcp', 'web'], ['--mcp', 'web', 'race', '--no-mcp'],
                 ['mcp', 'add', 'bad'], ['mcp', 'add', 'bad', '--url', url, '--', 'python3']):
        with pytest.raises(SystemExit) as exc:
            cli.main(argv)
        assert exc.value.code == 2
    capsys.readouterr()
    assert cli.main(['mcp', 'enable', 'local']) == 0
    assert cli.main(['mcp', 'disable', 'web']) == 0
    assert list(mcp.select_cli_servers(config.load_config())) == ['local']

    def login(key, resource, **kwargs):
        assert (key, resource) == (auth.mcp_key('web'), url)
        assert kwargs['client_id'] == 'override' and kwargs['scopes'] == ['foo', 'bar']
        assert kwargs['no_browser'] and kwargs['device_code']
        auth.set_entry(key, {'access_token': 'vault-secret', 'resource': resource})

    monkeypatch.setattr(auth, 'login_oauth', login)
    assert cli.main(['mcp', 'login', 'web', '--no-browser', '--device', '--client-id', 'override',
                     '--scope', 'foo', '--scope', 'bar']) == 0
    capsys.readouterr()
    cfg = config.load_config()
    cfg['profiles']['primary'].update(base_url='https://model.example/v1', oauth={})
    config.save_config(cfg)
    auth.set_entry(auth.profile_key('primary'), {'access_token': 'profile-secret', 'resource': 'https://model.example/v1'})
    for cmd in (['mcp', 'list', '--output', 'json'], ['config', '--show'], ['doctor', '--output', 'json']):
        assert cli.main(cmd) == 0
        out = capsys.readouterr().out
        assert all(secret not in out for secret in ('query-secret', 'static-secret', 'env-secret', 'arg-secret',
                                                      'vault-secret', 'profile-secret'))
        assert 'authenticated' in out and 'Authorization' in out and 'KEY' in out
        if cmd[0] == 'mcp':
            data = json.loads(out)
            assert data['schema'] == 'steward.mcp.v1'
            assert data['servers'][0]['target'] == 'https://mcp.example/endpoint'
        if cmd[0] == 'doctor':
            assert json.loads(out)['config']['ready']
    assert cli.main(['mcp', 'logout', 'web']) == 0
    assert auth.get_entry(auth.mcp_key('web')) is None
    auth.set_entry(auth.mcp_key('web'), {'access_token': 'vault-secret'})
    assert cli.main(['mcp', 'remove', 'web']) == 0
    assert 'web' not in config.load_config()['mcp_servers'] and auth.get_entry(auth.mcp_key('web')) is None


def test_validation():
    for spec in (http_spec('http://example.invalid'), http_spec('https://example.invalid', headers={'a': '1\r\n2'}),
                 http_spec('https://example.invalid', oauth={'resource': 'https://other.invalid'}),
                 {'transport': 'stdio', 'command': 'python3', 'args': '--flag'},
                 {'transport': 'stdio', 'command': 'python3', 'enabled': 1}):
        with pytest.raises(ValueError):
            mcp.validate_server('bad', spec)
    with pytest.raises(ValueError, match='invalid MCP server name'):
        mcp.validate_server('bad name', http_spec('https://example.invalid'))
    with pytest.raises(ValueError, match='unsupported MCP transport: sse'):
        mcp.parse_acp_servers([{'type': 'sse', 'name': 'sse'}])
    specs = mcp.parse_acp_servers([{'name': 's', 'command': 'cmd', 'env': [{'name': 'K', 'value': 'V'}]},
                                  {'name': 'h', 'type': 'http', 'url': 'https://example.invalid', 'headers': {'K': 'V'}}])
    assert specs['s']['env'] == {'K': 'V'} and specs['h']['headers'] == {'K': 'V'}


@pytest.mark.parametrize('reserved', ['mcp_list', 'mcp_call'])
def test_overlay_rejects_reserved_names_but_accepts_frozen_probe(workspace, reserved):
    class Custom(Tools):
        def definitions(self):
            if self._wire_definitions is not None:
                return super().definitions()
            return [*super().definitions(), {'type': 'function', 'function': {'name': reserved}}]

    with session.open_session(cwd=workspace) as handle, mcp.McpBus({'s': http_spec('http://localhost')}) as bus:
        options = dict(db=handle.store.db, workspace=workspace, spill_dir=config.session_spill_dir(handle.session_id))
        factory = mcp.bind_tools(Custom, bus)
        with pytest.raises(ValueError, match='reserved MCP names'):
            factory(**options)
        frozen = list(mcp.MCP_DEFINITIONS)
        # Probe receives the trunk's already-frozen tool surface.
        probe = factory(**options, read_only_probe=True, wire_definitions=frozen)
        assert probe.definitions() == frozen
        invocation = probe.invocation('mcp_call', {}, 'probe')
        assert 'read-only probe' in asyncio.run(invocation.spec.tool())


def test_overlay_copies_cached_definitions_and_owns_mcp_predicates(workspace):
    class Custom(Tools):
        def definitions(self):
            if not hasattr(self, '_cached_definitions'):
                self._cached_definitions = super().definitions()
            return self._cached_definitions

        def extract_receipt(self, call, text):
            assert not call.name.startswith('mcp_')
            return ('custom', 0)

        def mutates_state(self, name):
            assert not name.startswith('mcp_')
            return True

        def is_exclusive(self, name):
            assert not name.startswith('mcp_')
            return True

    with session.open_session(cwd=workspace) as handle, mcp.McpBus({'s': http_spec('http://localhost')}) as bus:
        view = mcp.bind_tools(Custom, bus)(db=handle.store.db, workspace=workspace,
                                          spill_dir=config.session_spill_dir(handle.session_id))
        original = list(view._base.definitions())
        for _ in range(2):
            assert len(view.definitions()) == len(original) + 2
        assert view._base.definitions() == original
        for name in ('mcp_list', 'mcp_call'):
            assert view.extract_receipt(ToolCall('r', name, {}), '[exit code: 0]') is None
            assert view.mutates_state(name) is False
            assert view.is_exclusive(name) is False
        assert view.extract_receipt(ToolCall('r', 'bash', {}), '') == ('custom', 0)
        assert view.mutates_state('read') and view.is_exclusive('read')


def test_stderr_drain_blocks_without_select_and_shutdown_is_bounded(monkeypatch):
    client = mcp.StdioMcpClient('local', {})
    read_fd, write_fd = os.pipe()
    stream = os.fdopen(read_fd, 'rb', buffering=0)
    started = threading.Event()

    class BlockingReader:
        def read(self, size):
            started.set()
            return stream.read(size)

        def close(self):
            stream.close()

    monkeypatch.setattr(select, 'select', lambda *a: pytest.fail('stderr drain polled select'))
    client._drain = threading.Thread(target=client._drain_stderr, args=(BlockingReader(), client._stderr), daemon=True)
    client._drain.start()
    assert started.wait(1)
    order = []
    client._env_token = ''
    client._proc = SimpleNamespace(stdin=SimpleNamespace(close=lambda: order.append('stdin')),
                                   stdout=SimpleNamespace(close=lambda: order.append('stdout')),
                                   wait=lambda **kw: order.append('reaped'), stderr=stream)
    try:
        os.write(write_fd, b'diagnostic\n')
        before = time.monotonic()
        client._stop()
        assert time.monotonic() - before < 1
        assert order == ['stdin', 'reaped', 'stdout']
        assert client._drain.is_alive()  # Simulate a descendant retaining stderr.
        assert stream.closed
    finally:
        os.close(write_fd)
        client._drain.join(timeout=1)
    assert not client._drain.is_alive() and stream.closed
    assert b''.join(client._stderr) == b'diagnostic\n'


def test_local_exchange_failure_has_short_sanitized_stderr_hint():
    script = "import os; os.write(2, b'\\x1b[31mfailed password=hidden api_key=secret token=abc\\n'); print('bad json', flush=True)"
    with closing(mcp.StdioMcpClient('local', {'command': sys.executable, 'args': ['-c', script]})) as client:
        with pytest.raises(mcp.McpError) as error:
            client.request('tools/list', {})
        message = str(error.value)
        assert 'server stderr' in message and 'failed' in message
        assert not any(value in message for value in ('hidden', 'secret', 'abc', '\x1b', '\n'))
        assert len(message) < 350


def test_each_stdio_spawn_has_an_independent_stderr_tail():
    spec = {'command': sys.executable, 'args': ['-c', 'import sys; sys.stdin.read()']}
    with closing(mcp.StdioMcpClient('local', spec)) as client:
        client._spawn()
        first = client._stderr
        client._stop()
        client._spawn()
        assert client._stderr is not first
        first.append(b'old subprocess')
        assert not client._stderr


def test_tool_views_and_custom_factory(workspace, stdio):
    with session.open_session(cwd=workspace) as handle, mcp.McpBus({'s': stdio, 'second': stdio}) as bus:
        options = dict(db=handle.store.db, workspace=workspace, spill_dir=config.session_spill_dir(handle.session_id))

        class Custom(Tools):
            def invocation(self, name, args, task):
                if name == 'read':
                    return self._error_invocation(task, 'custom read')
                return super().invocation(name, args, task)

        names = lambda view: tuple(row['function']['name'] for row in view.definitions())
        assert names(mcp.McpTools(**options)) == TOOL_NAMES
        read_only = mcp.McpTools(**options, permissions='read-only', mcp_bus=bus)
        assert names(read_only) == ('read', 'glob', 'grep', 'mcp_list', 'mcp_call')
        assert names(mcp.McpTools(**options, permissions='read-only')) == ('read', 'glob', 'grep')
        trunk = mcp.bind_tools(Custom, bus)(**options)
        assert names(trunk) == (*TOOL_NAMES, 'mcp_list', 'mcp_call')
        frozen = json.dumps(trunk.definitions())
        slice_view = mcp.McpTools(**options, mcp_bus=bus, writable=Write.TREE)
        probe = mcp.McpTools(**options, mcp_bus=bus, read_only_probe=True, wire_definitions=trunk.definitions())
        assert json.dumps(slice_view.definitions()) == json.dumps(probe.definitions()) == frozen

        async def invoke(view, name, **arguments):
            call = ToolCall('call', name, arguments)
            result = await loop._execute_segments(handle.store, handle.branch_id, handle.store.tree_id(handle.branch_id),
                                                  view, BatchRunner(1), [call], handle.branch_id, None)
            return result.messages[0]['content']

        async def exercise():
            assert await invoke(trunk, 'read') == 'custom read'
            assert 'observe' in await invoke(read_only, 'mcp_list', server='s')
            assert await invoke(read_only, 'mcp_call', server='s', uri='mock://hello') == 'hello resource'
            assert '[image:' in await invoke(read_only, 'mcp_call', server='s', tool='observe')
            assert 'read-only mode forbids' in await invoke(read_only, 'mcp_call', server='s', tool='change')
            assert '[image:' in await invoke(slice_view, 'mcp_call', server='s', tool='observe')
            assert 'trunk-only' in await invoke(slice_view, 'mcp_call', server='s', tool='change')
            for name in ('mcp_list', 'mcp_call'):
                assert 'read-only probe' in await invoke(probe, name)

        asyncio.run(exercise())
        assert json.dumps(trunk.definitions()) == frozen and 'observe' not in frozen


def test_mcp_domain_env_is_private_and_model_results_spill(workspace, stdio, monkeypatch):
    monkeypatch.delenv('STEWARD_DOMAIN_ONLY', raising=False)
    policy = make_execution_policy(env={'STEWARD_DOMAIN_ONLY': 'private'})
    with session.open_session(cwd=workspace, policy=policy) as handle, mcp.McpBus({'local': stdio}) as bus:
        options = dict(db=handle.store.db, policy=policy, spill_dir=config.session_spill_dir(handle.session_id))
        trunk = mcp.McpTools(**options, workspace=workspace, mcp_bus=bus)
        probe = Tools(**options, workspace=None, read_only_probe=True)

        def invoke(name):
            inv = trunk.invocation(name, {'server': 'local', 'tool': 'observe'}, 'call')
            return asyncio.run(inv.spec.tool())

        assert 'STEWARD_DOMAIN_ONLY' not in json.loads(invoke('mcp_call').splitlines()[0])['env']
        text = 'start\n' + 'x' * (2 * 1024 * 1024) + '\nneedle\nend'
        result = {'content': [{'type': 'text', 'text': text}], 'structuredContent': {'checked': True}}
        row = {'name': 'observe', 'description': text, 'annotations': {'readOnlyHint': True}}
        monkeypatch.setattr(bus.clients['local'], 'request',
                            lambda method, _: result if method == 'tools/call' else {'tools': [row]})
        assert bus.call_raw('local', tool='observe') is result
        for name in ('mcp_call', 'mcp_list'):
            summary = invoke(name)
            assert len(summary.encode()) <= 8192 and 'full output at ' in summary
            path = Path(summary.split('full output at ')[1].split(']')[0])
            assert path.read_text() == (text if name == 'mcp_call' else 'local:\n' + json.dumps(row))
            if name == 'mcp_call':
                for view in (trunk, probe):
                    assert view.read_cache_key(str(path)) is None
                    assert '3: needle' in view._read({'file_path': str(path), 'offset': 3})
                    assert view._grep({'path': str(path), 'pattern': 'needle'}) == f'{path}:3: needle'
        assert bus.is_read_only_tool('local', 'observe') and bus.call('local', tool='observe') == text


def test_cli_continue_and_handoff_keep_initial_prompt(workspace, stdio, monkeypatch):
    requests = install_replies(monkeypatch, ModelReply(text='First'),
        ModelReply(text='Past detail. ' * 900, tool_calls=[ToolCall('r', 'read', {'file_path': 'note.txt'})],
                   usage=Usage(prompt_tokens=300_000)), ModelReply(text='SUMMARY: retained'),
        ModelReply(text='Second', usage=Usage(prompt_tokens=200, completion_tokens=9000)))
    args = ['--cwd', str(workspace), '--no-guide']
    assert cli.main([*args, '-p', 'One']) == 0
    cfg = config.load_config()
    cfg['mcp_servers'] = {'one': stdio, 'two': stdio}
    config.save_config(cfg)
    assert cli.main([*args, '-c', '-p', 'Two']) == 0
    first, second, handoff, after = [p for _, p in requests]
    assert all(p['messages'][0]['content'] == DEFAULT_SYSTEM_PROMPT for p in (first, second, handoff, after))
    assert len(first['tools']) == 6 and len(second['tools']) == 8
    assert json.dumps(second['tools']) == json.dumps(handoff['tools']) == json.dumps(after['tools'])
    assert handoff['tool_choice'] == 'none'
    with session.open_existing(cwd=workspace) as handle:
        notes = [n['messages'] for n in handle.store.raw_chain(handle.branch_id) if
                 any(msg.get('content') == mcp.MCP_NOTE for msg in n['messages'])]
        assert notes == [[{'role': 'context', 'content': mcp.MCP_NOTE}, {'role': 'user', 'content': 'Two'}]]


@pytest.mark.parametrize('domain', ['split', 'probe'])
def test_cli_worldline_mcp_wire_and_execution(workspace, stdio, monkeypatch, domain):
    requests = []
    errors = []

    def respond(client, payload, on_delta=None):
        requests.append(payload)
        last = payload['messages'][-1]
        if last['role'] == 'tool':
            errors.append(last['content'])
            return ModelReply(text='Child done.')
        if last['content'].startswith(('[W', '[P')):
            return ModelReply(tool_calls=[ToolCall('call', 'mcp_call', {'server': 's', 'tool': 'change'})])
        if len(requests) == 1:
            return ModelReply(text='STEWARD_SPLIT: ["First", "Second"]' if domain == 'split'
                              else 'STEWARD_PROBE: ["Research"]')
        return ModelReply(text='Trunk done.')

    monkeypatch.setattr(OpenAIStreamClient, '_stream_once', respond)
    cfg = config.load_config()
    cfg['mcp_servers'] = {'s': stdio}
    config.save_config(cfg)
    assert cli.main(['--cwd', str(workspace), '--no-guide', '--' + domain, '-p', 'Go']) == 0
    assert len(errors) == (2 if domain == 'split' else 1)
    assert all(('trunk-only' if domain == 'split' else 'read-only probe') in error for error in errors)
    assert len(requests[0]['tools']) == 8
    assert all(json.dumps(p['tools']) == json.dumps(requests[0]['tools']) for p in requests)
    assert all(p['messages'][0] == requests[0]['messages'][0] for p in requests)
    assert mcp.MCP_NOTE in requests[0]['messages'][0]['content']


def test_cli_review_does_not_inherit_mcp(workspace, stdio, monkeypatch):
    requests = install_replies(monkeypatch,
        ModelReply(tool_calls=[ToolCall('write', 'write', {'file_path': 'new.txt', 'content': 'written'})]),
        ModelReply(text='Done'), ModelReply(text='VERDICT: APPROVED\nWorks.'))
    cfg = config.load_config()
    cfg['mcp_servers'] = {'s': stdio}
    config.save_config(cfg)
    assert cli.main(['--cwd', str(workspace), '--no-guide', '--review', '-p', 'Write a file']) == 0
    assert [len(p['tools']) for _, p in requests] == [8, 8, 3]
    review = requests[-1][1]
    assert review['messages'][0]['content'] == workflows.REVIEW_SYSTEM_PROMPT
    assert mcp.MCP_NOTE not in json.dumps(review)


def test_cli_race_allows_only_read_only_mcp_calls(workspace, stdio, monkeypatch):
    seen = []

    def respond(client, payload, on_delta=None):
        messages = payload['messages']
        assert 'mcp_call' in {tool['function']['name'] for tool in payload['tools']}
        if messages[-1]['role'] != 'tool':
            return ModelReply(tool_calls=[
                ToolCall('list', 'mcp_list', {'server': 's'}),
                ToolCall('read', 'mcp_call', {'server': 's', 'tool': 'observe'}),
                ToolCall('mutate', 'mcp_call', {'server': 's', 'tool': 'change'}),
                ToolCall('file', 'write', {'file_path': 'winner.txt', 'content': 'local write'}),
            ])
        seen.append({msg['tool_call_id']: msg['content'] for msg in messages if msg['role'] == 'tool'})
        return ModelReply(text='Done')

    monkeypatch.setattr(OpenAIStreamClient, '_stream_once', respond)
    cfg = config.load_config()
    cfg['mcp_servers'] = {'s': stdio}
    config.save_config(cfg)
    assert cli.main(['race', '--cwd', str(workspace), '--no-guide', '-n', '2', '-p', 'Race']) == 0
    assert seen and all('observe' in row['list'] and '[image:' in row['read'] and
                        'read-only mode forbids' in row['mutate'] for row in seen)
    assert (workspace / 'winner.txt').read_text() == 'local write'


@pytest.mark.parametrize('method', ['load', 'resume', 'fork'])
def test_acp_mount_on_existing_session(workspace, stdio, monkeypatch, tmp_path, method):
    requests = install_replies(monkeypatch, ModelReply(tool_calls=[ToolCall('list', 'mcp_list', {'server': 'local'})]),
                               ModelReply(text='ready'))
    with session.open_session(cwd=workspace) as handle:
        original = handle.session_id
        handle.store.append_user(handle.branch_id, 'Past prompt')
    spec = dict(stdio, name='local')

    async def exercise():
        async with server('--no-guide') as wire:
            opts = {'cwd': str(tmp_path / 'fork')} if method == 'fork' else {}
            opened = await wire.call(f'session/{method}', sessionId=original, mcpServers=[spec], **opts)
            sid = opened['sessionId']
            assert (sid != original) == (method == 'fork')
            await wire.prompt(sid, 'New prompt')
            [group] = config.read_live_state(original)['process_groups']
            scope = original if sid == original else f'{original}:{sid}'
            assert group['env_token'].rpartition(':')[0] == scope
            if method == 'fork':
                assert reap.sweep_session_children(original)['fenced'] and alive(group['pgid'])
            entry = session.find_session_entry(sid)[1]
            with Store(config.session_db_path(original)) as store:
                chain = store.raw_chain(entry['branch_id'])
                assert store.branch(entry['branch_id']).system_prompt == DEFAULT_SYSTEM_PROMPT
                assert [n['messages'] for n in chain if any(msg.get('content') == mcp.MCP_NOTE for msg in n['messages'])] == [
                    [{'role': 'context', 'content': mcp.MCP_NOTE}, {'role': 'user', 'content': 'New prompt'}]]
            assert requests[0][1]['messages'][0]['content'] == DEFAULT_SYSTEM_PROMPT
            await wire.call('session/close', sessionId=sid)
            assert not alive(group['pgid'])

    asyncio.run(exercise())


def test_acp_mixed_mounts_and_server_scoped_approval(workspace, stdio, monkeypatch):
    requests = install_replies(monkeypatch,
        ModelReply(tool_calls=[ToolCall('discover', 'mcp_list', {}),
                               ToolCall('team', 'dsbot_list_tools', {}),
                               ToolCall('read', 'mcp_call', {'server': 'remote', 'tool': 'query'})]),
        ModelReply(tool_calls=[ToolCall('write', 'mcp_call', {'server': 'local', 'tool': 'change',
                                                          'arguments': {'escape': True}})]),
        ModelReply(tool_calls=[ToolCall('write2', 'mcp_call', {'server': 'local', 'tool': 'change'})]),
        ModelReply(tool_calls=[ToolCall('remote', 'mcp_call', {'server': 'remote', 'tool': 'change'})]),
        ModelReply(text='Done'),
        ModelReply(tool_calls=[ToolCall('again', 'mcp_call', {'server': 'local', 'tool': 'change'})]),
        ModelReply(text='Done'),
        ModelReply(tool_calls=[ToolCall('restart', 'mcp_call', {'server': 'local', 'uri': 'mock://hello'})]),
        ModelReply(text='Done'))

    async def exercise(url):
        async with server('--no-guide') as wire:
            assert (await wire.call('initialize'))['agentCapabilities']['mcpCapabilities'] == {'http': True, 'sse': False}
            sid = await wire.new(workspace, mcpServers=[
                dict(stdio, name='local'), {'name': 'remote', 'type': 'http', 'url': url},
                {'name': 'dsbot', 'type': 'http', 'url': url.replace('/mcp', '/dsbot')}])
            request = wire.send('session/prompt', {'sessionId': sid, 'prompt': blocks('Mixed')})
            for call_id, name, option in [('write', 'local', 'allow_always'), ('remote', 'remote', 'reject_once')]:
                permission = await wire.permission()
                tool = permission['params']['toolCall']
                assert (tool['toolCallId'], tool['kind'], tool['title'], tool['_meta']) == (
                    call_id, 'fetch', f'mcp:{name}/change', {'mcpServer': name})
                wire.select(permission, option)
            assert (await wire.reply(request))['result']['stopReason'] == 'end_turn'
            payload = requests[0][1]
            assert len(payload['tools']) == 10 and 'team_status' not in json.dumps(payload['tools'])
            assert mcp.MCP_NOTE in payload['messages'][0]['content'] and acp._DSBOT_NOTE in payload['messages'][0]['content']
            started = {u['toolCallId']: u for u in wire.updates if u.get('sessionUpdate') == 'tool_call'}
            for call_id, name in [('discover', '*'), ('team', 'dsbot'), ('read', 'remote')]:
                assert started[call_id]['kind'] == 'fetch' and started[call_id]['_meta'] == {'mcpServer': name}
            assert 'team_status' in json.dumps(requests[1][1]['messages'])
            for mode in ('bypass', 'accept-edits'):
                await wire.call('session/set_mode', sessionId=sid, modeId=mode)
            request = wire.send('session/prompt', {'sessionId': sid, 'prompt': blocks('A new approval')})
            permission = await wire.permission()
            assert permission['params']['toolCall']['toolCallId'] == 'again'
            wire.select(permission, 'allow_once')
            await wire.reply(request)
            [group] = config.read_live_state(sid)['process_groups']
            escapee = int(Path(stdio['env']['ESCAPEE_FILE']).read_text())
            assert (await wire.call('_steward/reap', sessionId=sid, graceMs=50))['fenced']
            assert not alive(group['pgid']) and not alive(escapee)
            await wire.prompt(sid, 'Restart')
            [replacement] = config.read_live_state(sid)['process_groups']
            assert replacement['pgid'] != group['pgid']
            await wire.call('session/close', sessionId=sid)
            assert not alive(replacement['pgid'])

    with http_mock() as (url, calls, _, _):
        asyncio.run(exercise(url))
    assert [method for method, _ in calls].count('tools/call') == 1


@pytest.mark.parametrize('method', ['session/cancel', '_steward/reap'])
@LINUX
def test_acp_fences_active_stdio_call(workspace, stdio, monkeypatch, method):
    install_replies(monkeypatch, ModelReply(tool_calls=[ToolCall('hang', 'mcp_call', {
        'server': 'local', 'tool': 'change', 'arguments': {'escape': True, 'hang': True}})]))

    async def exercise():
        async with server('--no-guide', '--permissions', 'full-access') as wire:
            sid = await wire.new(workspace, mcpServers=[dict(stdio, name='local')])
            turn = wire.send('session/prompt', {'sessionId': sid, 'prompt': blocks('Start')})
            marker = Path(stdio['env']['ESCAPEE_FILE'])
            async with asyncio.timeout(1):
                while not marker.exists() or not marker.read_text():
                    await asyncio.sleep(0.01)
            [group] = config.read_live_state(sid)['process_groups']
            escapee = int(marker.read_text())
            request = wire.send(method, {'sessionId': sid})
            assert (await wire.reply(turn))['result']['stopReason'] == 'cancelled'
            result = (await wire.reply(request, timeout=2))['result']
            if method == '_steward/reap':
                assert result['fenced']
            assert not alive(group['pgid']) and not alive(escapee)
            await wire.call('session/close', sessionId=sid)

    asyncio.run(exercise())
