"""Managed storage, publication, and crash boundaries against the installed kernel."""
import asyncio
import fcntl
import json
import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from agent_runtime.batch import BatchRunner
from steward import Store, acp, cli, config, loop, reap, session, snapshots, workflows
from steward.llm import ModelReply, OpenAIStreamClient, ToolCall, Usage
from steward.paths import ExecutionPolicy
from steward.tools import Tools


@pytest.fixture
def ws(tmp_path, monkeypatch):
    monkeypatch.setenv('STEWARD_HOME', str(tmp_path / 'home'))
    monkeypatch.setenv('STEWARD_BASH_LOGIN', '0')
    monkeypatch.delenv('STEWARD_STORE_DIR', raising=False)
    monkeypatch.delenv('STEWARD_BLOB_STORAGE', raising=False)
    workspace = tmp_path / 'repo'
    workspace.mkdir()
    (workspace / 'note').write_text('before')
    return workspace


def server():
    return acp._Server(cli._parser().parse_args(['acp', '--model', 'offline']), lambda _: None)


def test_config_write_holds_independent_lock_and_hides_staging(ws, monkeypatch):
    monkeypatch.setenv('STEWARD_HOME', str(ws))
    write = config._atomic_write

    def check(path, data, *, temp_dir):
        with (ws / 'config.lock').open('r+') as lock, pytest.raises(BlockingIOError):
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        assert temp_dir in config.sensitive_paths()
        write(path, data, temp_dir=temp_dir)

    monkeypatch.setattr(config, '_atomic_write', check)
    config.save_config({'profiles': {}})
    with (ws / 'config.lock').open('r+') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)


def test_identity_and_active_store_are_isolated_and_pinned(ws, monkeypatch):
    home, hot = ws / 'identity', ws / 'hot'
    monkeypatch.setenv('STEWARD_HOME', str(home))
    monkeypatch.setenv('STEWARD_STORE_DIR', str(hot))
    monkeypatch.setenv('STEWARD_BLOB_STORAGE', 'PoOl')
    config.save_config({'profiles': {}})
    auth = config.auth_path()
    auth.write_text('secret')
    assert auth == home / 'state/auth.json' and config.config_path() == home / 'config.json'
    assert (home / 'config.lock').exists() and (home / 'config.tmp').is_dir()
    (home / 'config.tmp/.config.json.pending').write_text('secret')
    assert not (auth.parent / 'sessions').exists()
    replies = iter([ModelReply(tool_calls=[ToolCall('c', 'bash', {'command': 'true'})]),
                    ModelReply(text='done', usage=Usage(prompt_tokens=4))])
    monkeypatch.setattr(OpenAIStreamClient, '_stream_once', lambda *args: next(replies))
    with session.open_session(cwd=ws) as h:
        assert h.store_root == h.store.store_root == hot
        assert snapshots.list_files(h.store.db, h.entry['base_tree']) == ['note']
        sid = h.session_id
        assert Path(h.store.path) == hot / 'sessions' / f'{sid}.db'
        assert h.store.blob_pool == hot / 'blobs/blobs.db'
        # Any mid-turn attempt to resolve the root again would switch domains.
        fallback = ws.parent / 'fallback'
        monkeypatch.setattr(config, 'store_dir', lambda: fallback)
        h.store.db.close()
        h.store.reconnect()
        result = asyncio.run(session.run_turn(h, 'check', {'model': 'fake', 'base_url': 'http://offline'}))
        assert result.result.state == 'COMPLETE'
        assert h.store.tree_id(h.branch_id) == h.entry['base_tree']
    assert not fallback.exists()
    assert (hot / 'spill' / f's-{sid}').is_dir()
    assert (hot / 'blobs/blobs.db').is_file() and (hot / 'storage.lock').exists()
    assert (hot / 'sessions/index.json').is_file() and config.read_live_state(sid, hot)['bridges'] == []
    assert not (hot / 'telemetry').exists() and not (hot / 'usage').exists() and not (hot / 'runs.jsonl').exists()
    assert len((home / f'state/telemetry/usage/{sid}.jsonl').read_text().splitlines()) == 2
    assert not (home / 'state/sessions').exists()
    assert json.loads((home / 'state/telemetry/runs.jsonl').read_text())['telemetry']['prompt_tokens'] == 4
    assert auth.read_text() == 'secret' and not (hot / 'auth.json').exists()


def test_store_override_respects_xdg_and_never_falls_back(ws, monkeypatch):
    monkeypatch.delenv('STEWARD_HOME')
    monkeypatch.setenv('XDG_CONFIG_HOME', str(ws / 'cfg'))
    monkeypatch.setenv('XDG_STATE_HOME', str(ws / 'state'))
    monkeypatch.setenv('STEWARD_STORE_DIR', str(ws / 'note'))
    assert config.config_path() == ws / 'cfg/steward/config.json'
    assert config.auth_path() == ws / 'state/steward/auth.json'
    with pytest.raises(PermissionError, match='STEWARD_STORE_DIR'):
        config.store_dir()


@pytest.mark.parametrize('mode,kind,pooled', [('InLiNe', 'ext4', False), ('auto', 'nfs4', False),
                                             ('auto', None, False), ('auto', 'xfs', True), ('POOL', 'nfs', True)])
def test_blob_storage_mode_and_existing_session(ws, monkeypatch, mode, kind, pooled):
    monkeypatch.setenv('STEWARD_BLOB_STORAGE', mode)
    monkeypatch.setattr(config, 'filesystem_type', lambda p: kind)
    with session.open_session(cwd=ws) as h:
        assert (h.store.blob_pool is not None) == pooled
    assert config.blob_pool_path().exists() == pooled
    monkeypatch.setenv('STEWARD_BLOB_STORAGE', 'inline' if pooled else 'pool')
    for read_only in (True, False):
        with session.open_existing(cwd=ws, read_only=read_only) as h:
            assert snapshots.read_text(h.store.db, h.entry['base_tree'], 'note') == 'before'
    assert config.blob_pool_path().exists() == pooled


def test_invalid_blob_setting_and_wal_doctor(ws, monkeypatch, capsys):
    monkeypatch.setenv('STEWARD_BLOB_STORAGE', 'remote')
    with pytest.raises(ValueError, match='STEWARD_BLOB_STORAGE'):
        session.open_session(cwd=ws)
    monkeypatch.delenv('STEWARD_BLOB_STORAGE')
    monkeypatch.setenv('STEWARD_SQLITE_JOURNAL', 'WAL')
    monkeypatch.setenv('STEWARD_STORE_DIR', str(ws.parent / 'fast'))
    assert cli.main(['doctor', '--output', 'json']) == 0
    report = json.loads(capsys.readouterr().out)
    assert report['kernel_bridge']['ok'] and report['store']['flock']
    for key, path in [('auth', config.auth_path()), ('config_file', config.config_path()), ('cwd', Path.cwd()),
                      ('store', config.store_dir()), ('blob_pool', config.blob_pool_path())]:
        assert report[key]['path'] == str(path)
        assert report[key]['filesystem'] == config.filesystem_type(path)


def test_concurrent_index_writers_preserve_durable_entries(ws):
    script = '''
import sys
from steward import config
for i in range(10):
    sid = f'{sys.argv[1]}-{i}'
    config.update_session_index('/' + sid, dict(session_id=sid, branch_id='b', title='ok',
        workspace_exclusions=['skip'], host_id='h', boot_id='boot', owner_pid=99, owner_token='t',
        owner_ns=7, live_steps=9, live_telemetry={}, process_groups=[], bridges=[], live_unrecorded=True,
        undo_tree='old', future_transient=True))
'''
    def write_entries(worker):
        subprocess.run([sys.executable, '-c', script, str(worker)], check=True, timeout=5)

    with ThreadPoolExecutor(4) as workers:
        list(workers.map(write_entries, range(4)))
    assert config.load_index() == {f'/{i}-{j}': {'session_id': f'{i}-{j}', 'branch_id': 'b', 'title': 'ok',
                                                'workspace_exclusions': ['skip']}
                                   for i in range(4) for j in range(10)}
    assert (config.sessions_dir() / 'index.lock').exists()


@pytest.mark.parametrize('data', ['{', '[]', 'null', '{"bad": 1}'])
def test_corrupt_index_fails_closed(ws, data, capsys):
    path = config.index_path()
    path.write_text(data)
    with pytest.raises(ValueError, match='index'):
        config.update_session_index(ws, {'session_id': 'new'})
    for command in (['sessions'], ['reap', '--cwd', str(ws)]):
        assert cli.main(command) == 1 and 'invalid session index' in capsys.readouterr().err
    assert path.read_text() == data


def test_foreign_observers_and_missing_databases(ws, monkeypatch, capsys):
    monkeypatch.setattr(config, 'host_id', lambda: 'node-a')
    with session.open_session(cwd=ws) as h:
        branch, sid = h.branch_id, h.session_id
        h.store.start_running(branch)
        reap.update_live_state(sid, lambda live: live.update(owner_pid=os.getpid()))
        paths = [config.session_live_path(sid), config.session_db_path(sid), config.index_path()]
        def contents():
            return [(p.stat().st_mtime_ns, p.read_bytes()) for p in paths]
        before = contents()
        with monkeypatch.context() as other:
            other.setattr(config, 'host_id', lambda: 'node-b')
            with session.open_existing(cwd=ws, read_only=True) as obs:
                assert obs.store.read_only and obs.store.branch(branch).state == 'RUNNING'
                with pytest.raises(ValueError, match='read-only'):
                    obs.store.append_user(branch, 'forbidden')
                with pytest.raises(ValueError, match='read-only'):
                    obs.store.start_running(branch)
                assert not obs.store.running_here
            for command in ('status', 'trace', 'diff'):
                assert cli.main([command, '--session', sid]) == 0
            assert server().list_sessions({})['sessions'][0]['_meta']['steward']['state'] == 'RUNNING'
            assert contents() == before and h.store.branch(branch).state == 'RUNNING'
    paths[1].unlink()
    capsys.readouterr()
    for command in ('status', 'diff', 'trace'):
        assert cli.main([command, '--cwd', str(ws)]) == 1
        assert 'missing' in capsys.readouterr().err
    assert server().list_sessions({})['sessions'] == [] and not paths[1].exists()


def test_root_writer_lock_survives_acp_parent_close(ws):
    srv = server()
    parent, _ = srv.open_session({'cwd': str(ws)}, 'session/new')
    child, _ = srv.open_session({'sessionId': parent.sid, 'cwd': str(ws.parent / 'fork')}, 'session/fork')
    asyncio.run(srv.close(parent))
    args = [sys.executable, '-c', '''
import sys
from pathlib import Path
from steward.session import open_existing
with open_existing(cwd=Path.cwd(), session_id=sys.argv[1]) as handle:
    print(handle.branch_id)
''']
    try:
        with session.open_existing(cwd=ws, session_id=child.sid, read_only=True) as observer:
            assert observer.branch_id == child.branch_id and observer.cwd == child.cwd
        for sid in (parent.sid, child.sid):
            other = subprocess.run([*args, sid], capture_output=True, timeout=3)
            assert other.returncode and b'writer in another process' in other.stderr
        assert not config.session_db_path(child.sid).exists()
    finally:
        asyncio.run(srv.close(child))
    assert subprocess.check_output([*args, child.sid], text=True, timeout=3).strip() == child.branch_id


def test_only_bridge_keeps_storage_fence(ws):
    with session.open_session(cwd=ws) as h:
        h.store.db.ping()
        # Drop the parent's copy to test the child's actual lock, independent of Python.
        h.store._storage_lock.close()
        with pytest.raises(BlockingIOError):
            config.storage_lock(h.store_root, exclusive=True)
    with config.storage_lock(exclusive=True):
        pass


def test_atomic_boundary_rollback_and_retry(ws, monkeypatch):
    with session.open_session(cwd=ws) as h:
        store, bid = h.store, h.branch_id
        claim = store.record_claim(bid, 'note was original', ['note'])
        (ws / 'note').write_text('after')
        node = store.append_user(bid, 'inspect', tree_id=snapshots.capture(store.db, ws))
        inbox = store.enqueue_inbox(bid, 'steer')
        append = store.append_node
        def fail_after_claims(*args, **kwargs):
            assert kwargs['report_claim_ids'] == [claim] and kwargs['consume_inbox_ids'] == [inbox]
            kwargs['report_claim_ids'].append('missing')
            return append(*args, **kwargs)
        with monkeypatch.context() as fault:
            fault.setattr(store, 'append_node', fail_after_claims)
            with pytest.raises(ValueError, match='not pending'):
                loop._absorb_boundary(store, bid)
        assert store.branch(bid).head_id == node
        assert store.pending_inbox(bid)[0]['id'] == inbox
        assert store.stale_claims(bid, mark_reported=False)[0]['id'] == claim
        loop._absorb_boundary(store, bid)
        assert not store.pending_inbox(bid) and not store.stale_claims(bid, mark_reported=False)
        assert store.projection(bid)[-1]['content'].startswith('steer\n\nStale claim: note was original')


def test_step_commits_all_receipts_with_one_node(ws, monkeypatch):
    class Model:
        async def complete(self, *args, **kwargs):
            return ModelReply(tool_calls=[ToolCall('a', 'bash', {'command': 'true'}),
                                          ToolCall('b', 'bash', {'command': 'false'})])

    with session.open_session(cwd=ws) as h:
        store, bid = h.store, h.branch_id
        head = store.append_user(bid, 'check')
        tools = Tools(db=store.db, workspace=ws, spill_dir=config.session_spill_dir(h.session_id))
        request = store.db.request
        def fail_append(op, **kwargs):
            if op == 'append':
                assert [r['exit_code'] for r in kwargs['receipts']] == [0, 1]
                kwargs['consume_inbox_ids'] = [-1]  # Fails after both inserts.
            return request(op, **kwargs)
        with monkeypatch.context() as fault:
            fault.setattr(store.db, 'request', fail_append)
            with pytest.raises(ValueError, match='not pending'):
                asyncio.run(loop.step(store, bid, Model(), tools, BatchRunner(1)))
        assert store.branch(bid).head_id == head and store.receipts(bid) == []
        result = asyncio.run(loop.step(store, bid, Model(), tools, BatchRunner(1)))
        assert [(r['node_id'], r['exit_code']) for r in store.receipts(bid)] == [(result.head_id, 0), (result.head_id, 1)]


@pytest.mark.parametrize('dirty', [False, True])
def test_race_rejects_missing_external_source(ws, dirty):
    large = ws / 'external'
    large.write_bytes(b'x' * (2 * 1024 * 1024 + 1))
    with session.open_session(cwd=ws) as h:
        if dirty:
            (ws / 'note').write_text('dirty')
        tree = snapshots.capture(h.store.db, ws)
        large.unlink()
        with pytest.raises(ValueError, match='cannot materialize external file'):
            asyncio.run(workflows.speculative_race(h.store, h.entry['base_node'], 'edit', None, BatchRunner(1),
                base_tree=tree, workspaces=[ws.parent / 'first', ws.parent / 'second']))


@pytest.mark.parametrize('interface', ['repl', 'acp', 'reap'])
def test_race_publication_survives_reopen_and_a_second_undo(ws, monkeypatch, interface):
    class Candidate:
        async def complete(self, messages, **kwargs):
            if messages[-1]['role'] == 'tool':
                (ws / 'editor').write_text('during')
                return ModelReply(text='done')
            return ModelReply(tool_calls=[ToolCall('w', 'write', {'file_path': 'note', 'content': 'winner'})])

    with session.open_session(cwd=ws) as h:
        sid = h.session_id
        h.store.append_user(h.branch_id, 'earlier task')
        (ws / 'earlier').write_text('first')
        anchor = h.store.append_node(h.branch_id, [{'role': 'assistant', 'content': 'done'}],
                                     tree_id=snapshots.capture(h.store.db, ws))
        (ws / 'note').write_text('dirty before')
        base = snapshots.capture(h.store.db, ws)
        race = asyncio.run(session.run_race(h, 'race', {}, strategies=['a', 'b'], model_factory=lambda *_: Candidate()))
        publication = h.store.raw_chain(h.branch_id)[-1]
        delta = publication['messages'][0]
        assert delta['collapse_parent'] == anchor and delta['collapse_base'] == base
        assert delta['collapse_merged'] == h.store.tree_id(race.winner_branch) != publication['tree_id']
        assert (ws / 'note').read_text() == 'winner'

    if interface == 'repl':
        commands = iter(['/undo', '/exit'])
        monkeypatch.setattr('builtins.input', lambda _: next(commands))
        assert cli._cmd_repl(cli._parser().parse_args(['--session', sid, '--model', 'test'])) == 0
    elif interface == 'acp':
        srv = server()
        active, _ = srv.open_session({'sessionId': sid}, 'session/resume')
        try:
            assert srv.undo(active, {})['undoneToNodeId'] == anchor
        finally:
            asyncio.run(srv.close(active))
    else:
        config.save_index({})  # Simulate another session taking the workspace's slot.
        result = reap.reap_session(sid, undo=True)
        assert result['undone_to_node_id'] == anchor and result['uncommitted_workspace_changes']
        assert not result['fully_undone']
    assert (ws / 'earlier').read_text() == 'first'
    assert (ws / 'note').read_text() == 'dirty before' and (ws / 'editor').read_text() == 'during'
    assert cli.main(['undo', '--session', sid]) == 0
    assert not (ws / 'earlier').exists()
    assert (ws / 'note').read_text() == 'dirty before' and (ws / 'editor').read_text() == 'during'


def test_reap_probes_even_on_undo_conflict(ws):
    with session.open_session(cwd=ws) as h:
        h.store.append_user(h.branch_id, 'modify')
        (ws / 'note').write_text('authored')
        h.store.append_node(h.branch_id, [{'role': 'assistant', 'content': 'done'}],
                            tree_id=snapshots.capture(h.store.db, ws))
    (ws / 'note').write_text('overlapping edit')
    result = reap.reap_session(h.session_id, undo=True)
    assert 'workspace conflict' in result['error'] and result['fenced']
    assert result['uncommitted_workspace_changes'] and not result['fully_undone']
    assert 'uncommitted workspace changes' in cli._format_reap_line(result)
    assert (ws / 'note').read_text() == 'overlapping edit'


def test_reap_probes_head_without_reverting_unowned_changes(ws):
    with session.open_session(cwd=ws, policy=ExecutionPolicy(workspace_exclusions=('ignored',))) as h:
        sid = h.session_id
        (ws / 'ignored').write_text('skip')
    assert reap.reap_session(sid, undo=True)['fully_undone']
    (ws / 'unowned').write_text('keep')
    report = reap.reap_session(sid, undo=True)
    assert report['uncommitted_workspace_changes'] and not report['fully_undone']
    assert 'uncommitted workspace changes' in cli._format_reap_line(report)
    assert (ws / 'unowned').read_text() == 'keep'


def test_lease_coalesces_progress_but_preserves_ownership(ws, monkeypatch):
    with session.open_session(cwd=ws) as h:
        writes = []
        write = config.write_live_state
        def count(sid, state, root):
            writes.append(state['owner_pid'])
            write(sid, state, root)
        monkeypatch.setattr(config, 'write_live_state', count)
        lease = session.SessionLease(h, None)
        lease.start()
        try:
            for i in range(50):
                lease.telemetry.begin_attempt(str(i), h.branch_id, 1)
                lease.telemetry.finish_attempt(str(i))
                lease.emit({'type': 'step.committed'})
        finally:
            lease.flush(clear_owner=True)
        assert writes == [os.getpid(), os.getpid(), None]
        assert config.read_live_state(h.session_id)['live_steps'] == 50


@pytest.mark.parametrize('race', [False, True])
def test_run_ledger_failure_is_nonfatal(ws, monkeypatch, capsys, race):
    def fail(*args):
        raise OSError('ledger full')
    monkeypatch.setattr(config, 'append_run', fail)
    with session.open_session(cwd=ws) as h:
        class Model:
            async def complete(self, messages, **kwargs):
                if not any(m['role'] == 'tool' for m in messages):
                    return ModelReply(tool_calls=[ToolCall('w', 'write', {'file_path': 'note', 'content': 'new'})])
                return ModelReply(text='done')
        run = session.run_race if race else session.run_turn
        kwargs = {'strategies': ['a', 'b']} if race else {}
        outcome = asyncio.run(run(h, 'update', {}, model_factory=lambda *_: Model(), **kwargs))
        assert outcome.payload['state'] == 'COMPLETE'
        assert snapshots.read_text(h.store.db, h.store.tree_id(h.branch_id), 'note') == 'new'
        assert config.read_live_state(h.session_id)['live_unrecorded']
    assert 'warning' in (err := capsys.readouterr().err) and 'runs.jsonl' in err and 'ledger full' in err
