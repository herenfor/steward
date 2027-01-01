"""Session spill publication and storage maintenance, against real child processes."""
import asyncio
import json
import os
import re
import sqlite3
import stat
import tracemalloc
from contextlib import closing
from io import BytesIO
from pathlib import Path

import pytest

from agent_runtime.batch import BatchRunner
from agent_runtime.task_state import Cleanup, TaskRecord, TaskState
from steward import Store, cli, config, snapshots
from steward.paths import ExecutionPolicy
from steward.tools import MAX_BASH_BYTES, Tools, _bash_preview, _SPILL_GREP_TIP


@pytest.fixture
def workspace(tmp_path, monkeypatch):
    monkeypatch.setenv('STEWARD_HOME', str(tmp_path / 'home'))
    ws = tmp_path / 'repo'
    ws.mkdir()
    (ws / 'note').write_text('shared content')
    return ws


def call(tools, name, **args):
    inv = tools.invocation(name, args, 'call')
    return inv.finish(asyncio.run(BatchRunner(1).run([inv.spec])).records[0])


def gc(capsys, *args, code=0):
    assert cli.main(['gc', '--output', 'json', *map(str, args)]) == code
    report = json.loads(capsys.readouterr().out)
    assert report['schema'] == 'steward.gc.v1'
    return report


def files(root):
    return {p.relative_to(root): p.read_bytes() for p in root.rglob('*') if p.is_file()}


def test_spill_publication_and_session_isolation(workspace):
    ns = config.session_spill_dir('alpha')
    with Store(config.session_db_path('alpha')) as store:
        tree = snapshots.capture(store.db, workspace)
        tools = Tools(db=store.db, workspace=workspace, spill_dir=ns, permissions='full-access')
        assert call(tools, 'bash', command='echo inline; exit 7') == 'inline\n[exit code: 7]'
        assert not files(ns) and not list((ns / 'work').iterdir())
        text = call(tools, 'bash', command='seq 1 6000')
        log = Path(re.search(r'full output at (.*?)\]', text)[1])
        assert set(files(ns)) == {log.relative_to(ns)} and log.parent == ns / 'logs'
        assert re.fullmatch(r'bash-[0-9a-f]{32}\.log', log.name)
        assert stat.S_IMODE(log.stat().st_mode) == 0o600
        assert all(stat.S_IMODE(p.stat().st_mode) == 0o700 for p in (ns, ns / 'logs', ns / 'work'))
        review = Tools(db=store.db, tree_id=tree, permissions='read-only', spill_dir=ns)
        other = config.session_spill_dir('beta') / 'logs' / log.name
        other.parent.mkdir(parents=True)
        other.write_text('another session')
        alias = ns / 'logs' / ('bash-' + '0' * 32 + '.log')
        alias.symlink_to(other)
        private = ns / 'work' / 'private'
        private.touch()
        for view in (tools, review):
            assert '1: 1' in call(view, 'read', file_path=str(log), limit=1)
            assert '6000: 6000' in call(view, 'grep', path=str(log), pattern='^6000$')
            for target in (other, alias, private, ns.parent, log.parent):
                assert call(view, 'read', file_path=str(target)).startswith('Error:')
                assert call(view, 'grep', path=str(target), pattern='.').startswith('Error:')
            assert call(view, 'glob', path=str(log)).startswith('Error:')
        with pytest.raises(ValueError, match='protected spill'):
            Tools(db=store.db, tree_id=tree, spill_dir=ns.parent)
    for bad in ('a/b', '../other', '..', 'a..b'):
        with pytest.raises(ValueError):
            config.session_spill_dir(bad)


def test_cancel_removes_scratch_even_without_finish(workspace):
    ns = config.session_spill_dir('cancel')
    with Store(':memory:') as store:
        tools = Tools(db=store.db, workspace=workspace, spill_dir=ns)
        async def cancel():
            runner = BatchRunner(1)
            inv = tools.invocation('bash', {'command': 'touch started; sleep 30'}, 'slow')
            future = asyncio.create_task(runner.run([inv.spec]))
            async with asyncio.timeout(5):
                while not (workspace / 'started').exists():
                    await asyncio.sleep(.01)
            script, = ns.glob('work/*/cmd-*.sh')
            assert stat.S_IMODE(script.stat().st_mode) == 0o600
            future.cancel()
            with pytest.raises(asyncio.CancelledError):
                await future
        asyncio.run(cancel())
    assert not files(ns) and not list((ns / 'work').iterdir())


def test_bash_preview_spills_when_only_footer_exceeds_budget(workspace):
    ns = config.session_spill_dir('boundary')
    footer = '\n[exit code: 123]'
    width = MAX_BASH_BYTES - len(footer.encode())
    with Store(':memory:') as store:
        tools = Tools(db=store.db, workspace=workspace, spill_dir=ns)
        inline = call(tools, 'bash', command=f"printf '%0{width}d' 0; exit 123")
        assert inline == '0' * width + footer and not files(ns)
        spilled = call(tools, 'bash', command=f"printf '%0{width + 1}d' 0; exit 123")
        assert len(spilled.encode()) <= MAX_BASH_BYTES and spilled.endswith(footer)
        assert 'truncated lines 1-1 of 1; read offset=1;' in spilled
        log = Path(re.search(r'full output at (.*?)\]', spilled)[1])
        assert f'full output at {log}]...{_SPILL_GREP_TIP}\n' in spilled
        assert log.read_bytes() == b'0' * (width + 1)

        # The displayed replacement characters also count against the budget.
        raw = b'\xff' * 3000 + b'\n'
        (workspace / 'bad').write_bytes(raw)
        invalid = call(tools, 'bash', command='cat bad')
        assert len(invalid.encode()) <= MAX_BASH_BYTES and invalid.endswith('[exit code: 0]')
        assert Path(re.search(r'full output at (.*?)\]', invalid)[1]).read_bytes() == raw


@pytest.mark.parametrize(('state', 'note'), [
    (TaskState.TIMEOUT, '[command timed out after 1.5s]'),
    (TaskState.CANCELLED, '[command cancelled]'),
    (TaskState.FAILED, '[command failed: 失败]'),
])
def test_bash_preview_reserves_status_note_and_preserves_raw_bytes(workspace, state, note):
    ns = config.session_spill_dir('status')
    raw = ('previous\r\x1b[31m始' + '猫' * 2720 + '終\x1b[0m\r\n').encode()
    with Store(':memory:') as store:
        tools = Tools(db=store.db, workspace=workspace, spill_dir=ns)
        invocation = tools.invocation('bash', {'command': 'true'}, 'status')
        record = TaskRecord('status', 1.5, state=state, cleanup=Cleanup.DONE, error=ValueError('失败'))
        with invocation.spec.resources(record):
            part, = ns.glob('work/*/*.part')
            part.write_bytes(raw)
        text = invocation.finish(record)
        assert text.startswith(note + '\n始') and text.endswith('終\n[exit code: -1]')
        assert len(text.encode()) <= MAX_BASH_BYTES and '�' not in text
        assert Path(re.search(r'full output at (.*?)\]', text)[1]).read_bytes() == raw


def test_bash_incomplete_cleanup_never_publishes(workspace):
    ns = config.session_spill_dir('unfenced')
    with Store(':memory:') as store:
        tools = Tools(db=store.db, workspace=workspace, spill_dir=ns)
        invocation = tools.invocation('bash', {'command': 'true'}, 'unsafe')
        record = TaskRecord('unsafe', 1, state=TaskState.SUCCEEDED, cleanup=Cleanup.INCOMPLETE)
        with invocation.spec.resources(record):
            part, = ns.glob('work/*/*.part')
            part.write_bytes(b'x' * MAX_BASH_BYTES)
        assert invocation.finish(record) == '[command children not fenced; output not published]\n[exit code: -1]'
        assert not files(ns / 'logs') and part.exists()


def test_large_custom_spill_budget_keeps_locator_near_start(workspace):
    ns = config.session_spill_dir('large')
    with Store(':memory:') as store:
        tools = Tools(db=store.db, workspace=workspace, spill_dir=ns)
        raw = 'A' * 20000 + '猫' * 5000 + 'last'
        text = tools.spill_output(raw, max_bytes=16384)
        assert text.index('\n...[truncated; full output at ') == 4096
        assert f']...{_SPILL_GREP_TIP}\n' in text
        assert len(text.encode()) <= 16384 and text.endswith('last') and '�' not in text
        assert Path(re.search(r'full output at (.*?)\]', text)[1]).read_text() == raw


def test_spill_grep_tip_respects_utf8_and_tiny_marker_budgets(workspace):
    ns = config.session_spill_dir('tip')
    raw = '猫🚀' * 2000
    with Store(':memory:') as store:
        tools = Tools(db=store.db, workspace=workspace, spill_dir=ns)
        text = tools.spill_output(raw)
        log = Path(re.search(r'full output at (.*?)\]', text)[1])
        marker = f'\n...[truncated; full output at {log}]...{_SPILL_GREP_TIP}\n'
        assert marker in text and len(text.encode()) <= MAX_BASH_BYTES
        assert log.read_text() == raw
        minimum = len(marker.encode()) + 8
        for budget in (minimum - 1, minimum):
            preview = tools.spill_output(raw, max_bytes=budget)
            assert (_SPILL_GREP_TIP in preview) == (budget == minimum)
            assert len(preview.encode()) <= budget and '�' not in preview
        preview, truncated = _bash_preview(BytesIO(raw.encode()), log, max_bytes=8)
        assert truncated and preview == f'...[truncated lines 1-1 of 1; read offset=1; full output at {log}]...\n'


def test_spill_output_atomic_utf8_and_diskless_budget(workspace, monkeypatch):
    ns = config.session_spill_dir('generic')
    with Store(':memory:') as store:
        tools = Tools(db=store.db, workspace=workspace, spill_dir=ns)
        diskless = Tools(db=store.db, spill_dir=None)
        assert tools.spill_output('猫' * 4, max_bytes=12) == '猫' * 4
        raw = ('START' + '猫🚀' * 100 + 'TAIL').encode()
        output = diskless.spill_output(raw, max_bytes=51)
        assert output.startswith('START') and output.endswith('TAIL') and '�' not in output
        assert len(output.encode()) <= 51 and 'full output' not in output and not files(ns)
        opened, renamed = [], []
        real_open, real_replace = os.open, os.replace

        def watch_open(path, flags, *args, **kwargs):
            if flags & os.O_CREAT:
                opened.append(flags)
            return real_open(path, flags, *args, **kwargs)

        def watch_rename(src, dst, **kwargs):
            assert src.endswith('.part') and not (ns / 'logs' / dst).exists()
            assert (ns / 'work' / src).read_bytes() == raw
            renamed.append(dst)
            return real_replace(src, dst, **kwargs)

        with monkeypatch.context() as m:
            m.setattr(os, 'open', watch_open)
            m.setattr(os, 'replace', watch_rename)
            output = tools.spill_output(raw, max_bytes=512, source='../evidence')
        assert output.startswith('START') and output.endswith('TAIL') and '�' not in output
        assert len(output.encode()) <= 512
        path = Path(re.search(r'full output at (.*?)\]', output)[1])
        assert path.parent == ns / 'logs' and path.read_bytes() == raw
        assert renamed == [path.name] and len(opened) == 1 and opened[0] & os.O_NOFOLLOW
        assert not list((ns / 'work').iterdir()) and tools.read_cache_key(str(path)) is None
        assert stat.S_IMODE(path.stat().st_mode) == 0o600
        (ns / 'work').rmdir()
        (ns / 'work').symlink_to(workspace)
        with pytest.raises(OSError):
            tools.spill_output(raw, max_bytes=512)
        assert not list(workspace.glob('*.part'))


def test_published_evidence_scoped_and_streamed(workspace, tmp_path):
    published = workspace / 'tmp_steward/published'
    published.mkdir(parents=True)
    ns = config.session_spill_dir('evidence')
    log = published / ('evidence-' + 'a' * 32 + '.log')
    log.write_bytes((b'.' * 1023 + b'\n') * 3000 + b'before\n\x1b[32mhit\x1b[0m\nmiddle\nhit\nafter\n')
    policy = ExecutionPolicy(workspace_exclusions=('tmp_steward',), published_log_roots=(published,))
    with Store(tmp_path / 'store.db') as store:
        tree = store.tree_id(store.create_root(workspace, protected=policy.protected_for(workspace)))
        assert snapshots.list_files(store.db, tree) == ['note']
        options = dict(db=store.db, tree_id=tree, policy=policy, spill_dir=ns)
        trunk = Tools(**options, workspace=workspace, permissions='full-access')
        probe = Tools(**options, snapshot_root=workspace, read_only_probe=True)
        (ns / 'work').mkdir()
        (ns / 'work/output.part').write_text('hit')
        (published / 'unpublished.log').write_text('hit')
        alias = published / ('evidence-' + 'b' * 32 + '.log')
        alias.symlink_to(ns / 'work/output.part')
        for view in (trunk, probe):
            assert view.read_cache_key(str(log)) is None
            assert view.read_cache_key('tmp_steward/published/' + log.name) is None
            assert '3002: hit' in view._read({'file_path': str(log), 'offset': 3002})
            with view.open_readable(str(log)) as stream:
                assert stream.read(1) == b'.'
            with pytest.raises(ValueError), view.open_readable(str(log), mounts_only=True):
                pytest.fail('published log is not a mount')
            for bad in (alias, ns / 'work/output.part', published / 'unpublished.log', store.path, config.auth_path()):
                assert call(view, 'read', file_path=str(bad)).startswith('Error:')
                assert call(view, 'grep', path=str(bad), pattern='hit').startswith('Error:')
        assert call(trunk, 'write', file_path=str(log), content='overwritten').startswith('Error:')
        args = {'path': str(log), 'pattern': '^hit$'}
        expected = [f'{log}-3001- before', f'{log}:3002: hit', f'{log}-3003- middle',
                    f'{log}:3004: hit', f'{log}-3005- after']
        tracemalloc.start()
        try:
            assert probe._grep({**args, '-C': 1}).splitlines() == expected
            assert tracemalloc.get_traced_memory()[1] < 512 * 1024
        finally:
            tracemalloc.stop()
        assert trunk._grep({**args, '-B': 1}).splitlines() == expected[:-1]
        assert trunk._grep({**args, '-A': 1}).splitlines() == expected[1:]
        linked_root = tmp_path / 'linked-root'
        linked_root.symlink_to(published)
        for bad in ('relative', linked_root, log, tmp_path / 'missing'):
            with pytest.raises(ValueError):
                ExecutionPolicy(published_log_roots=(bad,))
        with pytest.raises(ValueError, match='protected'):
            Tools(db=store.db, policy=ExecutionPolicy(published_log_roots=(ns / 'work',)))


def test_storage_flock_and_cloexec(workspace, capsys):
    root = config.state_dir()
    with Store(config.session_db_path('first')) as first:
        with Store(config.session_db_path('second'), track=False):
            tools = Tools(db=first.db, workspace=workspace, spill_dir=config.session_spill_dir('first'))
            fd_targets = call(tools, 'bash', command='ls -l /proc/$$/fd')
            assert 'storage.lock' not in fd_targets and '[exit code: 0]' in fd_targets
            before = files(root)
            assert gc(capsys, '--apply', '--migrate', code=1)['error'] == 'storage in use'
            assert files(root) == before
        assert gc(capsys, code=1)['error'] == 'storage in use'
    assert gc(capsys)['dry_run']


def test_gc_migrate_rebuild_sweep_export(workspace, tmp_path, capsys):
    legacy = tmp_path / 'legacy.db'
    ns = config.session_spill_dir('legacy')
    ns.mkdir(parents=True)
    spill = ns.parent
    keep, unused, script = [spill / name for name in ('bash-keep.log', 'bash-unused.log', 'cmd-old.sh')]
    for p in (keep, unused, script):
        p.write_text('old')
    with Store(legacy) as store:
        branch = store.create_root(workspace)
        tree = store.tree_id(branch)
        store.append_user(branch, f'full output at {keep}')
    db = legacy.rename(config.session_db_path('legacy'))
    with Store(config.session_db_path('new'), track=False):
        pass
    pool = config.blob_pool_path()
    with closing(sqlite3.connect(pool)) as conn, conn:
        conn.execute("INSERT INTO artifact_blobs VALUES('orphan',1,0,x'61')")
    inode = spill.stat().st_ino
    before = files(config.state_dir())
    preview = gc(capsys, '--migrate')
    assert preview['dry_run'] and preview['bytes_before'] == preview['bytes_after']
    assert preview['migratable_sessions'] == 1 and preview['inline_blob_bytes'] == len('shared content')
    assert preview['sweep']['removed_blobs'] == 1 and preview['legacy_spill_orphans'] == 2
    assert files(config.state_dir()) == before and spill.stat().st_ino == inode
    actual = gc(capsys, '--apply', '--migrate')
    assert actual['migrated_sessions'] == 1
    assert actual['sweep']['removed_blobs'] == 1 and actual['sweep']['kept_blobs'] == 1
    assert spill.stat().st_ino != inode and set(spill.iterdir()) == {ns, keep}
    with Store(db, track=False) as store:
        assert snapshots.read_text(store.db, tree, 'note') == 'shared content'
    out = tmp_path / 'export.db'
    gc(capsys, '--export-inline', 'legacy', '--out', out)
    pool.unlink()
    with Store(out) as store:
        assert snapshots.read_text(store.db, tree, 'note') == 'shared content'


def test_gc_prunes_scratch_and_exports_index_metadata_atomically(workspace, tmp_path, capsys, monkeypatch):
    monkeypatch.setenv('STEWARD_STAT_CACHE', 'on')
    monkeypatch.setenv('STEWARD_BLOB_STORAGE', 'pool')
    db = config.session_db_path('root')
    scratch = tmp_path / 'steward-race-old'
    scratch.mkdir()
    with Store(db) as store:
        parent = store.create_root(workspace)
        active = store.fork(store.branch(parent).head_id, workspace=scratch)
        snapshots.capture(store.db, scratch)
        store.create_root(None)  # The last-created branch is not the active one.
    (scratch / 'note').unlink()
    scratch.rmdir()
    sid = f'root.{active}'
    config.update_session_index(workspace, {'session_id': sid, 'branch_id': active, 'workspace_exclusions': ['private']})
    assert gc(capsys, '--apply', '--prune-older-than', '0')['pruned_stat_cache_rows'] == 1
    assert gc(capsys, '--apply')['pruned_stat_cache_rows'] == 0
    out = tmp_path / 'copy.db'
    gc(capsys, '--export-inline', sid, '--out', out)
    assert not list(tmp_path.glob('.steward-export-*'))
    assert not list(tmp_path.glob('copy.db-*'))
    original = out.read_bytes()
    gc(capsys, '--export-inline', sid, '--out', out, code=1)
    assert out.read_bytes() == original and not list(tmp_path.glob('.steward-export-*'))
    with closing(sqlite3.connect(out)) as conn:
        meta = dict(conn.execute('SELECT key,value FROM store_meta'))
        assert meta['blob_storage'] == 'inline' and meta['exported_active_branch'] == active
        assert json.loads(meta['workspace_exclusions']) == ['private']


def test_gc_prunes_only_expired_fenced_unindexed_sessions(workspace, capsys, monkeypatch):
    monkeypatch.setattr(config, 'boot_time_ms', lambda: 120_000)
    for sid in ('indexed', 'prune', 'owner', 'recent'):
        path = config.session_db_path(sid)
        with Store(path, track=False) as store:
            store.create_root(workspace)
        if sid != 'recent':
            os.utime(path, (1, 1))
    ns = config.session_spill_dir('prune')
    ns.mkdir(parents=True)
    config.save_index({str(workspace): {'session_id': 'indexed'}, '/stale': {'session_id': 'missing'}})
    config.write_live_state('owner', {'owner_pid': os.getpid()})
    config.write_live_state('prune', {'owner_pid': 999999, 'owner_ns': -1, 'updated_ms': 1000})
    plan = gc(capsys, '--dry-run', '--prune-older-than', '5d')
    assert plan['pruned_sessions'] == ['prune'] and plan['unfenced'] == ['owner']
    assert ns.exists() and config.session_db_path('prune').exists()
    actual = gc(capsys, '--apply', '--prune-older-than', '5')
    assert actual['pruned_sessions'] == ['prune']
    assert not ns.exists() and not config.session_db_path('prune').exists()
    assert {p.stem for p in config.sessions_dir().glob('*.db')} == {'owner', 'recent', 'indexed'}
    assert list(config.load_index()) == [str(workspace)]


def test_streaming_large_logs_delayed_cr_sgr_utf8_and_bounded_memory(workspace, tmp_path, monkeypatch):
    from steward import logstream, paths, tools

    spill_root = tmp_path / 'spill'
    logs_dir = spill_root / 'logs'
    logs_dir.mkdir(parents=True)

    # 1. Delayed CR ('old\rnew\r\r\n' -> 'new') + UTF-8 split across SGR ('\xc3\x1b[31m\xa9' -> 'é')
    tricky = logs_dir / 'bash-00000000000000000000000000000001.log'
    tricky.write_bytes(b'old\rnew\r\r\n\xc3\x1b[31m\xa9-ok\r\n' + (b'progress\r' * 80_000) + b'DONE\n')
    mount_dir = tmp_path / 'eda-mount'
    mount_dir.mkdir()
    big_rpt = mount_dir / 'timing.rpt'
    big_ws_log = workspace / 'sim.log'
    # > 2 MiB (3.2 MiB) logs in both workspace and --read-dir mount, plus 8 MiB single-line JSON
    block = b'[INFO] synth step ok slack=+0.120\n' * 95_000
    payload = block + b'ERROR: setup slack=-0.241ns (VIOLATED)\n' + b'[INFO] done\n'
    big_rpt.write_bytes(payload)
    big_ws_log.write_bytes(payload)
    mega_json = workspace / 'netlist.json'
    mega_json.write_bytes(b'{"cells":[' + (b'"u_gate",' * 600_000) + b'"NEEDLE_CELL"]}\n')

    policy = paths.make_execution_policy(read_roots=[mount_dir])
    with Store(config.session_db_path('stream-test')) as store:
        view = tools.Tools(db=store.db, workspace=workspace, spill_dir=spill_root, policy=policy)
        out_tricky = view._read({'file_path': str(tricky), 'offset': 1, 'limit': 10})
        assert '1: new\n2: é-ok\n3: DONE' in out_tricky

        # > 2 MiB workspace + --read-dir grep (both explicit file and directory scan)
        assert 'VIOLATED' in view._grep({'pattern': 'VIOLATED', 'path': 'sim.log'})
        assert 'VIOLATED' in view._grep({'pattern': 'VIOLATED', 'include': '*.log'})
        assert 'VIOLATED' in asyncio.run(view._search('grep', {'pattern': 'VIOLATED', 'path': str(big_rpt)}))
        assert 'VIOLATED' in asyncio.run(view._search('grep', {'pattern': 'VIOLATED', 'path': str(mount_dir)}))

        # Bounded heap (< 512 KiB) on 8 MiB single-line JSON read + grep + CR progress preview
        tracemalloc.start()
        try:
            tracemalloc.reset_peak()
            with tricky.open('rb') as fh:
                prev, _ = tools._bash_preview(fh, tricky)
            assert 'DONE' in prev
            assert tracemalloc.get_traced_memory()[1] < 512 * 1024

            tracemalloc.reset_peak()
            rd_mega = view._read({'file_path': 'netlist.json', 'offset': 1, 'limit': 5})
            assert '[line truncated from ' in rd_mega
            assert tracemalloc.get_traced_memory()[1] < 512 * 1024

            tracemalloc.reset_peak()
            gr_mega = view._grep({'pattern': 'NEEDLE_CELL', 'path': 'netlist.json'})
            assert 'netlist.json:1: {"cells":[' in gr_mega and '[line truncated]' in gr_mega
            assert tracemalloc.get_traced_memory()[1] < 512 * 1024
        finally:
            tracemalloc.stop()

    # Dynamic stride doubling (> 2,048 checkpoints) + strict 16-file LRU + zero .idx files on disk
    builder = logstream._IndexBuilder()
    for _ in range(5000):
        builder.feed_chunk(b'line\n' * 600)
    idx = builder.finish()
    assert idx.total_lines == 3_000_000
    assert len(idx.offsets) <= logstream.MAX_CHECKPOINTS
    assert idx.stride == 2048
    assert len(logstream._INDEX_CACHE) <= logstream.MAX_CACHED_FILES
    assert not list(tmp_path.rglob('*.idx')) and not list(workspace.rglob('*.idx'))
