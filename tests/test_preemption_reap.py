"""Process-boundary tests: the supervisor owns neither the command nor its pipes."""
import asyncio
import errno
import json
import os
import select
import shlex
import signal
import subprocess
import sys
import threading
import time
from contextlib import contextmanager, suppress
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace

import pytest

from agent_runtime.batch import CommandSpec
from agent_runtime.task_state import Cleanup, TaskState
from steward import acp, config, context, llm, reap
from steward.dag import Store
from steward.llm import ToolCall
from steward.tools import Tools

CLI = [sys.executable, '-m', 'steward.cli']
LINUX = pytest.mark.skipif(not Path('/proc/self/environ').exists(), reason='requires Linux procfs')


def alive(pid):
    if Path('/proc/self/stat').is_file():
        try:
            return Path(f'/proc/{pid}/stat').read_bytes().rsplit(b')', 1)[1].split()[0] not in (b'Z', b'X')
        except FileNotFoundError:
            return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


def until(predicate, timeout=5):
    deadline = time.monotonic() + timeout
    while not (result := predicate()):
        assert time.monotonic() < deadline, 'timed out waiting for process boundary'
        time.sleep(.005)
    return result


@pytest.fixture
def ws(tmp_path, monkeypatch):
    monkeypatch.setenv('STEWARD_HOME', str(tmp_path / 'state'))
    monkeypatch.setenv('STEWARD_BASH_LOGIN', '0')
    path = tmp_path / 'workspace'
    path.mkdir()
    (path / 'note').write_text('before')
    (path / 'other').write_text('original')
    yield path
    # Independent of the reaper under test; never leave test writers running on failure.
    for marker in ('leader', 'escaped', 'child'):
        if (path / marker).exists():
            pid = int((path / marker).read_text())
            if alive(pid):
                with suppress(ProcessLookupError):
                    os.kill(pid, signal.SIGKILL)


@contextmanager
def endpoint(respond):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            self.rfile.read(int(self.headers['Content-Length']))
            respond(self)

    with ThreadingHTTPServer(('127.0.0.1', 0), Handler) as server:
        thread = threading.Thread(target=server.serve_forever, args=(.01,))
        thread.start()
        try:
            yield f'http://127.0.0.1:{server.server_port}/v1'
        finally:
            server.shutdown()
            thread.join()


@contextmanager
def steward(ws, *, rpc=False, escape=False, edit=False, wedge=False):
    command = "trap '' TERM; echo $$ > leader; sleep 60 & echo $! > child; "
    if escape:
        script = "import os,time;os.setsid();open('escaped','w').write(str(os.getpid()));time.sleep(60)"
        command += shlex.join([sys.executable, '-c', script]) + ' & '
    command += 'wait'
    calls = ([('write', {'file_path': 'note', 'content': 'authored'})] if edit else []) + [('bash', {'command': command})]
    requests = []

    def respond(handler):
        requests.append(handler.headers)
        name, args = calls.pop(0)
        call = dict(id='tool', type='function', function=dict(name=name, arguments=json.dumps(args)))
        handler.send_response(200)
        handler.send_header('Content-Type', 'application/json')
        handler.end_headers()
        handler.wfile.write(json.dumps({'choices': [{'message': {'tool_calls': [call]}}]}).encode())

    with endpoint(respond) as url:
        opts = ['--base-url', url, '--model', 'offline', '--api', 'chat', '--permissions', 'full-access', '--no-guide']
        sid = config.new_session_id()
        args = ['acp'] if rpc else ['run', 'Run command', '--session', sid, '--cwd', str(ws)]
        cli = CLI if not wedge else [sys.executable, '-c', '''
import time
from steward import acp, cli
arm_watchdog = acp._arm_eof_watchdog
acp._arm_eof_watchdog = lambda server: arm_watchdog(server, deadline=0.1)
async def wedged_close(server, session):
    server.sessions.pop(session.sid)
    time.sleep(30)
acp._Server.close = wedged_close
raise SystemExit(cli.main())
''']
        proc = subprocess.Popen([*cli, *args, *opts], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                stderr=subprocess.PIPE, bufsize=0)
        try:
            if rpc:
                send(proc, 1, 'session/new', cwd=str(ws))
                sid = reply(proc, 1)['sessionId']
                send(proc, 2, 'session/prompt', sessionId=sid, prompt=[{'type': 'text', 'text': 'Run command'}])
            def ready():
                assert proc.poll() is None, proc.stderr.read().decode()
                return all((ws / k).is_file() and (ws / k).read_text().strip()
                           for k in (['child', 'escaped'] if escape else ['child']))
            until(ready)
            live = until(lambda: config.read_live_state(sid).get('process_groups'))
            pgid = live[0]['pgid']
            assert pgid == os.getpgid(int((ws / 'child').read_text()))
            assert all(h['X-Steward-Session'] == sid and h['X-Steward-Role'] == 'trunk' and
                       h['X-Steward-Branch'] and not h['X-Steward-Parent-Branch'] for h in requests)
            yield proc, sid, pgid
        finally:
            proc.kill()
            proc.wait(timeout=3)
            for stream in (proc.stdin, proc.stdout, proc.stderr):
                stream.close()


def send(proc, req, method, **params):
    proc.stdin.write((json.dumps(dict(jsonrpc='2.0', id=req, method=method, params=params)) + '\n').encode())


def reply(proc, req):
    deadline = time.monotonic() + 5
    while True:
        assert select.select([proc.stdout], [], [], max(0, deadline - time.monotonic()))[0], 'missing RPC reply'
        msg = json.loads(proc.stdout.readline())
        if msg.get('id') == req:
            assert 'error' not in msg, msg
            return msg['result']


def cli_reap(*args, code=0):
    result = subprocess.run([*CLI, 'reap', *args, '--output', 'json'], capture_output=True, timeout=10)
    assert result.returncode == code, (result.stdout, result.stderr)
    if result.stdout:
        data = json.loads(result.stdout)
        assert data['schema'] == 'steward.reap.v1'
        return data


@LINUX
def test_sigkill_leaves_group_and_setsid_escapee_until_out_of_band_reap(ws):
    with steward(ws, escape=True) as (owner, sid, pg):
        child, escaped = [int((ws / k).read_text()) for k in ('child', 'escaped')]
        assert os.getsid(escaped) == escaped != pg
        owner.kill()
        assert owner.wait(timeout=1) == -signal.SIGKILL
        assert all(map(alive, (pg, child, escaped)))
        branch = config.lookup_session(ws)['branch_id']
        result = cli_reap('--session', sid, '--undo')
        assert result['fenced'] and result['recovered_branches'] == [branch]
        assert result['uncommitted_workspace_changes'] and not result['fully_undone']
        assert (ws / 'child').read_text().strip() == str(child)
        assert pg in result['killed_pgids'] and escaped in result['killed_escaped_pids']
        assert not any(map(alive, (pg, child, escaped)))
        with Store(config.session_db_path(sid)) as store:
            assert store.branch(branch).state == 'INCOMPLETE'


def test_force_undo_preserves_concurrent_save(ws):
    with steward(ws, edit=True) as (owner, sid, pg):
        bridge = config.read_live_state(sid)['bridges'][0]['pid']
        child = int((ws / 'child').read_text())
        assert (ws / 'note').read_text() == 'authored'
        (ws / 'other').write_text('concurrent save')
        result = cli_reap('--session', sid, '--force', '--undo', '--grace', '0.1')
        assert result['fenced'] and result['undone'] and result['changed'] and result['undone_to_node_id']
        assert result['uncommitted_workspace_changes'] and not result['fully_undone']
        assert owner.poll() is not None and not any(map(alive, (pg, child, bridge)))
        assert (ws / 'note').read_text() == 'before'
        assert (ws / 'other').read_text() == 'concurrent save'


def test_single_refuses_live_all_reaps_only_dead(ws):
    with Store(config.session_db_path('orphan')) as store:
        bid = store.create_root(ws)
        store.set_state(bid, 'RUNNING')
    with steward(ws) as (owner, sid, pg):
        assert cli_reap('--session', sid, code=1)['skipped_alive']
        for forbidden in ('--force', '--undo'):
            cli_reap('--all', forbidden, code=2)
        results = {r['session_id']: r for r in cli_reap('--all')['sessions']}
        assert results[sid]['skipped_alive'] and owner.poll() is None and alive(pg)
        assert results['orphan']['fenced'] and results['orphan']['recovered_branches'] == [bid]
        owner.kill()
        owner.wait(timeout=1)
        cli_reap('--session', sid)


@LINUX
@pytest.mark.parametrize('guard', ['boot', 'start'])
def test_stale_identity_recovers_without_signalling(ws, guard):
    sid = 'old'
    with Store(config.session_db_path(sid)) as store:
        bid = store.create_root(ws)
        store.set_state(bid, 'RUNNING')
    with subprocess.Popen(['sleep', '30'], start_new_session=True) as decoy:
        try:
            token = config.proc_start_token(decoy.pid) if guard == 'boot' else 'stale'
            config.write_live_state(sid, dict(boot_id='old' if guard == 'boot' else config.boot_id(),
                                              owner_pid=decoy.pid, owner_token=token, bridges=[], process_groups=[
                                                  dict(pgid=decoy.pid, start_token=token, escaped=False)]))
            data = cli_reap('--session', sid, '--force', '--grace', '0')
            assert data['fenced'] and data['recovered_branches'] == [bid] and not data['killed_pgids']
            assert data['boot_mismatch'] if guard == 'boot' else decoy.pid in data['skipped_reused_pgids']
            assert decoy.poll() is None
        finally:
            decoy.kill()


@LINUX
def test_incomplete_cleanup_retains_escape_token(ws):
    sid = 'escaped'
    marker = ws / 'escaped'
    script = 'import os,pathlib,time,sys;os.setsid();pathlib.Path(sys.argv[1]).write_text(str(os.getpid()));time.sleep(30)'
    command = (shlex.join([sys.executable, '-c', script, str(marker)]) +
               f' & while ! test -s {shlex.quote(str(marker))}; do sleep .01; done')
    report = asyncio.run(reap.TrackedBatchRunner(1, session_id=sid).run([CommandSpec('same', ['bash', '-c', command], 5)]))
    assert report.records[0].cleanup is Cleanup.INCOMPLETE
    group, = config.read_live_state(sid)['process_groups']
    assert group['escaped'] and group['env_token'].startswith(sid + ':')
    pid = int(marker.read_text())
    assert alive(pid)
    assert pid in cli_reap('--session', sid)['killed_escaped_pids']
    assert not alive(pid) and not config.read_live_state(sid)['process_groups']


def test_in_band_sweep_isolates_concurrent_fork(ws):
    root = 'shared'
    with Store(config.session_db_path(root)) as store:
        fork = root + '.' + store.create_root(ws)

    async def exercise():
        spec = CommandSpec('same-call-id', ['sleep', '30'], 30)
        jobs = [asyncio.create_task(reap.TrackedBatchRunner(1, session_id=sid).run([spec])) for sid in (root, fork)]
        try:
            async with asyncio.timeout(2):
                while len(groups := config.read_live_state(root)['process_groups']) != 2:
                    await asyncio.sleep(.005)
            assert len({g['env_token'] for g in groups}) == 2
            data = await asyncio.to_thread(reap.sweep_session_children, root)
            await asyncio.wait_for(jobs[0], 2)
            assert data['fenced'] and not jobs[1].done()
            sibling, = config.read_live_state(root)['process_groups']
            assert fork in sibling['env_token'] and alive(sibling['pgid'])
        finally:
            for job in jobs:
                job.cancel()
            await asyncio.gather(*jobs, return_exceptions=True)
    asyncio.run(exercise())


def test_no_proc_known_escape_is_not_a_fence(ws, monkeypatch):
    sid = 'no-proc'
    with Store(config.session_db_path(sid)) as store:
        bid = store.create_root(ws)
        store.set_state(bid, 'RUNNING')
    monkeypatch.setattr(reap, '_PROC', ws / 'absent')
    monkeypatch.setattr(config, 'boot_id', lambda: None)
    with subprocess.Popen(['sleep', '30'], start_new_session=True) as child:
        try:
            config.write_live_state(sid, dict(process_groups=[dict(pgid=child.pid, start_token=None, escaped=True)]))
            result = reap.reap_session(sid, grace=0, undo=True)
            assert child.wait(timeout=1) < 0 and not result['fenced'] and not result['undone']
            assert config.read_live_state(sid)['process_groups'][0]['escaped']
        finally:
            child.kill()
    with Store(config.session_db_path(sid)) as store:
        assert store.branch(bid).state == 'RUNNING'


def test_socket_abort_and_causal_header_boundary(monkeypatch):
    started, closed = threading.Event(), threading.Event()
    headers = {}

    def stall(handler):
        headers.update({k.lower(): v for k, v in handler.headers.items() if k.lower().startswith('x-steward-')})
        handler.send_response(200)
        handler.send_header('Content-Type', 'text/event-stream')
        handler.end_headers()
        handler.wfile.write(b': waiting\n\n')
        started.set()
        handler.connection.settimeout(5)
        if not handler.connection.recv(1):
            closed.set()

    async def exercise(url):
        model = llm.OpenAIStreamClient(url, 'offline')
        with llm.causal_scope(session='session', parent_branch='parent', role='slice'):
            task = asyncio.create_task(model.complete([dict(role='user', content='wait')], branch_id='child'))
            assert await asyncio.to_thread(started.wait, 2)
            await asyncio.sleep(.05)
            start = time.monotonic()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert await asyncio.to_thread(closed.wait, .3)
            assert time.monotonic() - start < .3
            assert headers == {'x-steward-session': 'session', 'x-steward-branch': 'child',
                               'x-steward-parent-branch': 'parent', 'x-steward-role': 'slice'}
            model = llm.OpenAIStreamClient('https://localhost.example', 'offline')
            assert not any(k.startswith('X-Steward-') for k in model._headers())
            monkeypatch.setenv('STEWARD_CAUSAL_HEADERS', '1')
            assert model._headers()['X-Steward-Session'] == 'session'

    monkeypatch.delenv('STEWARD_CAUSAL_HEADERS', raising=False)
    with endpoint(stall) as url:
        asyncio.run(exercise(url))


@pytest.mark.parametrize('eof', [False, True], ids=['rpc-undo', 'stdin-eof'])
def test_acp_stubborn_process_group(ws, eof):
    with steward(ws, rpc=True, edit=not eof) as (owner, sid, pg):
        child = int((ws / 'child').read_text())
        if eof:
            start = time.monotonic()
            owner.stdin.close()
            until(lambda: not alive(pg) and not alive(child), 4)
            assert time.monotonic() - start < 4
            assert owner.wait(timeout=2) == 0
        else:
            (ws / 'other').write_text('my save')
            send(owner, 3, '_steward/reap', sessionId=sid, graceMs=50, undo=True)
            data = reply(owner, 3)
            assert data['cancelled'] and data['fenced'] and pg in data['killedPgids']
            assert data['undone'] and data['changed']
            assert data['uncommittedWorkspaceChanges'] and not data['fullyUndone']
            assert not alive(pg) and not alive(child)
            assert (ws / 'note').read_text() == 'before' and (ws / 'other').read_text() == 'my save'
            send(owner, 4, '_steward/status', sessionId=sid)
            assert reply(owner, 4)['sessionId'] == sid
            owner.stdin.close()
            assert owner.wait(timeout=2) == 0


def test_eof_watchdog_kills_writers_even_if_close_pops_session_then_wedges(ws):
    with steward(ws, rpc=True, wedge=True) as (owner, sid, pg):
        bridge = config.read_live_state(sid)['bridges'][0]['pid']
        child = int((ws / 'child').read_text())
        owner.stdin.close()
        until(lambda: not any(map(alive, (pg, child, bridge))), 4)
        assert owner.poll() is None  # Not normal interpreter/pipe cleanup.


def test_watchdog_retains_popped_sessions_and_includes_new_ones(monkeypatch, tmp_path):
    server = SimpleNamespace(sessions={}, store_root=tmp_path)
    def add(sid):
        server.sessions[sid] = SimpleNamespace(sid=sid, store=SimpleNamespace(db=None))
    seen = set()
    monkeypatch.setattr(reap, 'emergency_kill_session', lambda sid, **kw: seen.add(sid))
    add('popped')
    watchdog = acp._arm_eof_watchdog(server, deadline=.05)
    try:
        server.sessions.clear()
        add('new')
        until(lambda: seen == {'popped', 'new'})
    finally:
        watchdog()


@pytest.mark.parametrize('error', [errno.ENOSYS, errno.EPERM, errno.EINVAL])
@pytest.mark.parametrize('matches', [True, False])
def test_pidfd_open_fallback_verifies_identity(monkeypatch, error, matches):
    events = []

    def unavailable(pid):
        raise OSError(error, 'pidfd unavailable')

    def verify(pid, token):
        events.append(('alive', pid, token))
        return matches

    monkeypatch.setattr(os, 'pidfd_open', unavailable, raising=False)
    monkeypatch.setattr(signal, 'pidfd_send_signal', lambda *a: pytest.fail('pidfd signal after failed open'), raising=False)
    monkeypatch.setattr(reap, '_alive', verify)
    monkeypatch.setattr(os, 'kill', lambda pid, sig: events.append(('kill', pid, sig)))
    assert reap._signal_pid(12345, 'identity', signal.SIGTERM) is matches
    assert events == [('alive', 12345, 'identity')] + ([('kill', 12345, signal.SIGTERM)] if matches else [])


def test_pidfd_send_permission_error_is_not_swallowed(monkeypatch):
    closed = []
    monkeypatch.setattr(os, 'pidfd_open', lambda pid: 42, raising=False)
    monkeypatch.setattr(os, 'close', closed.append)
    monkeypatch.setattr(reap, '_alive', lambda *a: True)

    def denied(*args):
        raise PermissionError(errno.EPERM, 'signal denied')

    monkeypatch.setattr(signal, 'pidfd_send_signal', denied, raising=False)
    with pytest.raises(PermissionError):
        reap._signal_pid(12345, 'identity', signal.SIGTERM)
    assert closed == [42]


def test_foreign_host_ledger_is_preserved_and_never_fenced(ws, monkeypatch):
    sid = 'remote'
    monkeypatch.setattr(config, 'host_id', lambda: 'node-a')
    config.write_live_state(sid, dict(boot_id='remote-boot', owner_pid=12345,
                                    bridges=[], process_groups=[dict(pgid=23456, env_token='remote:task')]))
    path = config.session_live_path(sid)
    original = path.read_bytes()
    assert config.read_live_state(sid)['host_id'] == 'node-a'
    monkeypatch.setattr(config, 'host_id', lambda: 'node-b')
    monkeypatch.setattr(reap, '_alive', lambda *a: pytest.fail('foreign process identity probed'))
    monkeypatch.setattr(reap._Targets, 'visit', lambda *a: pytest.fail('foreign ledger signalled'))
    assert not reap._different_boot(config.read_live_state(sid))
    assert not reap.session_is_quiet(sid)
    for operation in (lambda: reap.update_live_state(sid, lambda live: live.clear()),
                      lambda: reap.reap_session(sid, force=True, undo=True),
                      lambda: reap.sweep_session_children(sid),
                      lambda: reap.emergency_kill_session(sid)):
        with pytest.raises(ValueError, match='foreign-host'):
            operation()
        assert path.read_bytes() == original
    # Once the originating host exits cleanly and clears active records, another host may resume safely.
    monkeypatch.setattr(config, 'host_id', lambda: 'node-a')
    config.write_live_state(sid, dict(boot_id='remote-boot', owner_pid=None, bridges=[], process_groups=[]))
    monkeypatch.setattr(config, 'host_id', lambda: 'node-b')
    assert reap.session_is_quiet(sid)
    reap.update_live_state(sid, lambda live: live.update(owner_pid=os.getpid()))
    assert config.read_live_state(sid)['host_id'] == 'node-b'


def test_host_identity_machine_id_and_hostname_fallback(monkeypatch):
    monkeypatch.setattr(Path, 'read_text', lambda *a, **k: ' machine-id \n')
    assert config.host_id() == 'machine-id'
    monkeypatch.setattr(Path, 'read_text', lambda *a, **k: ' \n')
    monkeypatch.setattr(config.socket, 'gethostname', lambda: 'node-name')
    assert config.host_id() == 'node-name'

    def unreadable(*args, **kwargs):
        raise PermissionError('unreadable')

    monkeypatch.setattr(Path, 'read_text', unreadable)
    assert config.host_id() == 'node-name'


def test_incomplete_cleanup_zero_exit_invalidates_previous_pass(ws):
    with Store(ws.parent / 'receipts.db') as store:
        branch = store.create_root(ws)
        tree = store.tree_id(branch)
        tools = Tools(db=store.db, workspace=ws, spill_dir=ws.parent / 'spill', verification_commands=('true',))
        node = store.branch(branch).head_id
        store.record_receipt(branch, node, 'true', 0, tree)
        assert context.check_status(context.tree_checks(store.receipts(branch), tree, ('true',))) == ('passed', 0)
        record = SimpleNamespace(result=SimpleNamespace(returncode=0), state=TaskState.SUCCEEDED,
                                 cleanup=Cleanup.INCOMPLETE)
        text = tools._finish_bash(record, 'direct child exited successfully')
        assert text.endswith('[exit code: -1]')
        command, rc = tools.extract_receipt(ToolCall('check', 'bash', {'command': 'true'}), text)
        store.record_receipt(branch, node, command, rc, tree, text)
        assert context.check_status(context.tree_checks(store.receipts(branch), tree, ('true',))) == ('failed', -1)
