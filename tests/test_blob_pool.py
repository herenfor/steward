"""Managed session routing and the offline blob maintenance CLI."""
import hashlib
import json
import os
import random
import sqlite3
import subprocess
import threading
import zlib
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace

import pytest

from steward import Store, bridge, cli, config, snapshots
from steward.bridge import KernelBridge, resolve_binary
from steward.trace import build_session_trace


def maintenance(*args):
    return json.loads(subprocess.check_output([resolve_binary(), *args]))


def test_managed_pool_protected_and_track_independent(tmp_path, monkeypatch):
    ws = tmp_path / 'ws'
    ws.mkdir()
    monkeypatch.setenv('STEWARD_HOME', str(ws / 'nested' / 'home'))
    state = config.state_dir()
    (state / 'spill').mkdir()
    (state / 'spill' / 'log').write_text('secret')
    (state / 'blobs' / 'private').write_text('secret')
    (state / 'storage.lock').touch()
    raw = random.Random(14).randbytes(8192)
    (ws / 'binary').write_bytes(raw)
    for sid in ('first', 'second'):
        path = config.session_db_path(sid)
        with Store(path, track=False) as store:
            tree = store.tree_id(store.create_root(ws))
            assert snapshots.list_files(store.db, tree) == ['binary']
            assert snapshots.capture(store.db, ws, base_tree_id=tree) == tree
        with closing(sqlite3.connect(path)) as db:
            assert db.execute("SELECT value FROM store_meta WHERE key='blob_storage'").fetchone() == ('pool.v1',)
            assert db.execute('SELECT count(*) FROM artifact_blobs').fetchone() == (0,)
    monkeypatch.chdir(config.sessions_dir())
    with Store('first.db', track=False) as store:
        assert snapshots.list_files(store.db, tree) == ['binary']
    with closing(sqlite3.connect(config.blob_pool_path())) as db:
        assert db.execute('SELECT compressed,content FROM artifact_blobs').fetchall() == [(0, raw)]


def test_migrate_sweep_export(tmp_path, monkeypatch):
    monkeypatch.setenv('STEWARD_HOME', str(tmp_path / 'home'))
    monkeypatch.setenv('STEWARD_SQLITE_JOURNAL', 'DELETE')
    path = tmp_path / 'legacy.db'
    pool = config.blob_pool_path()
    ws = tmp_path / 'work'
    ws.mkdir()
    raw = random.Random(123).randbytes(128 * 1024)
    (ws / 'binary').write_bytes(raw)
    note = ws / 'note'
    note.write_text('before\n')
    with Store(path) as store:
        branch = store.create_root(ws)
        base = store.tree_id(branch)
        note.write_text('after\n')
        head = snapshots.capture(store.db, ws, base_tree_id=base)
        store.append_user(branch, 'changed note', tree_id=head)
        trace = build_session_trace(store, branch, entry={'base_tree': base})
    # Reproduce the older codec's oversized compressed row and a legacy DB
    # predating store_meta. An unreferenced inline row must migrate too.
    orphan = b'orphan'
    with closing(sqlite3.connect(path)) as db, db:
        db.execute('DROP TABLE store_meta')
        db.execute('UPDATE artifact_blobs SET compressed=1,content=? WHERE size=?', (zlib.compress(raw), len(raw)))
        db.execute('INSERT INTO artifact_blobs VALUES (?,?,0,?)',
                   (hashlib.sha256(orphan).hexdigest(), len(orphan), orphan))
    path = path.rename(config.session_db_path('legacy'))
    with Store(path, track=False) as store:
        dest = tmp_path / 'restored'
        snapshots.materialize(store.db, base, dest, paths=['binary'])
        assert (dest / 'binary').read_bytes() == raw
        assert not pool.exists()  # supplying a pool alone never migrates legacy DBs
    migrate = ('--migrate-session', path, '--blob-pool', pool)
    stats = maintenance(*migrate)
    assert stats['migrated'] and stats['blobs_copied'] == 4
    assert stats['bytes_after'] < stats['bytes_before']
    assert maintenance(*migrate)['skipped']
    with closing(sqlite3.connect(pool)) as db:
        assert db.execute('SELECT compressed FROM artifact_blobs WHERE size=?', (len(raw),)).fetchone() == (0,)
    sweep = ('--sweep-pool', pool, '--sessions-dir', path.parent)
    for args in [('--dry-run',), ()]:
        stats = maintenance(*sweep, *args)
        assert (stats['kept_blobs'], stats['removed_blobs']) == (3, 1)
    assert maintenance(*sweep, '--dry-run')['removed_blobs'] == 0
    out = tmp_path / 'standalone.db'
    assert maintenance('--export-inline', path, '--blob-pool', pool, '--out', out)['blobs_copied'] == 3
    for session in (path, out):
        if session == out:
            pool.unlink()  # the copy must no longer depend on the shared DB
        with Store(session, track=False) as store:
            assert snapshots.read_text(store.db, base, 'note') == 'before\n'
            assert snapshots.read_text(store.db, head, 'note') == 'after\n'
            assert '+after' in snapshots.file_diff(store.db, base, head, 'note')
            blobs, files = snapshots.grep_candidates(store.db, head, literals=['after'])
            assert [(p, blobs[h]) for p, h in files] == [('note', 'after\n')]
            actual = build_session_trace(store, branch, entry={'base_tree': base})
            for key in ('session', 'nodes', 'session_diff', 'summary', 'tree_stats'):
                assert actual[key] == trace[key]
        with closing(sqlite3.connect(session)) as db:
            assert db.execute('SELECT count(*) FROM artifact_blobs').fetchone() == ((0,) if session == path else (3,))
            assert db.execute("SELECT value FROM store_meta WHERE key='blob_storage'").fetchone() == (
                'pool.v1' if session == path else 'inline',)


def test_migration_missing_reference_preserves_inline(tmp_path):
    path, pool = tmp_path / 'session.db', tmp_path / 'pool.db'
    ws = tmp_path / 'work'
    ws.mkdir()
    (ws / 'a').write_text('live')
    with Store(path) as store:
        store.create_root(ws)
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("UPDATE artifact_trees SET entries=json_set(entries,'$[0].sha256','missing')")
    with pytest.raises(subprocess.CalledProcessError):
        maintenance('--migrate-session', path, '--blob-pool', pool)
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("SELECT value FROM store_meta WHERE key='blob_storage'").fetchone() is None
        assert db.execute('SELECT count(*) FROM artifact_blobs').fetchone() == (1,)


@pytest.mark.parametrize('mode', ['WAL', 'DELETE', 'TRUNCATE', 'MEMORY'])
def test_pool_and_session_share_explicit_journal_policy(tmp_path, monkeypatch, mode):
    monkeypatch.setenv('STEWARD_SQLITE_JOURNAL', mode.lower())
    path, pool = tmp_path / 'session.db', tmp_path / 'pool.db'
    with Store(path, blob_pool=pool) as store:
        store.create_root(None)
    # MEMORY and TRUNCATE are per-connection. WAL is persisted in the file.
    expected = 'wal' if mode == 'WAL' else 'delete'
    for file in (path, pool):
        with closing(sqlite3.connect(file)) as db:
            assert db.execute('PRAGMA journal_mode').fetchone() == (expected,)


def test_stat_cache_off_rehashes_even_with_stale_remote_attributes(tmp_path, monkeypatch):
    db, ws = tmp_path / 'session.db', tmp_path / 'repo'
    ws.mkdir()
    note = ws / 'note'
    note.write_text('old')
    os.utime(note, (100, 100))
    monkeypatch.setenv('STEWARD_STAT_CACHE', 'on')
    with Store(db) as store:
        before = snapshots.capture(store.db, ws)
    note.write_text('new')
    os.utime(note, (100, 100))
    # Simulate an NFS attribute cache reporting indistinguishable timestamps.
    with closing(sqlite3.connect(db)) as conn, conn:
        conn.execute('UPDATE workspace_stat_cache SET ctime_ns=?', (note.stat().st_ctime_ns,))
    monkeypatch.setenv('STEWARD_STAT_CACHE', 'off')
    with Store(db) as store:
        after = snapshots.capture(store.db, ws, base_tree_id=before)
        assert snapshots.read_text(store.db, after, 'note') == 'new'


def test_invalid_journal_override_is_a_clear_error(tmp_path, monkeypatch):
    monkeypatch.setenv('STEWARD_SQLITE_JOURNAL', 'invalid-value')
    with Store(tmp_path / 'session.db') as store:
        with pytest.raises(RuntimeError, match='invalid STEWARD_SQLITE_JOURNAL'):
            store.create_root(None)


@pytest.mark.parametrize('escaped,decoded', [(rb'space\040dir', 'space dir'), (rb'tab\011dir', 'tab\tdir'),
                                           (rb'line\012dir', 'line\ndir'), (rb'slash\134dir', 'slash\\dir')])
def test_doctor_mount_parser_escapes_nested_mounts_and_components(escaped, decoded):
    raw = (b'1 0 0:1 / / rw - ext4 /dev/root rw\n2 1 0:2 / /mnt/' + escaped +
           b' rw shared:1 - nfs4 server:/ rw\n3 2 0:3 / /mnt/' + escaped + b'/local rw - xfs /dev/local rw\n')
    mounts = b'/dev/root / ext4 rw 0 0\nserver:/ /mnt/' + escaped + b' nfs4 rw 0 0\n'
    path = Path('/mnt') / decoded
    assert cli._mount_filesystem(raw, path / 'db') == 'nfs4'
    assert cli._mount_filesystem(raw, path / 'local/db') == 'xfs'
    assert cli._mount_filesystem(raw, Path(str(path) + 'suffix/db')) == 'ext4'
    assert cli._mount_filesystem(mounts, path / 'db', mountinfo=False) == 'nfs4'


def test_doctor_network_filesystem_hint_and_proc_fallback(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv('STEWARD_HOME', str(tmp_path))
    read_bytes = Path.read_bytes

    def mount_tables(path):
        if str(path) == '/proc/self/mountinfo':
            raise FileNotFoundError('no mountinfo')
        if str(path) == '/proc/self/mounts':
            return b'server:/ / nfs4 rw 0 0\n'
        return read_bytes(path)

    monkeypatch.setattr(Path, 'read_bytes', mount_tables)
    assert cli._state_filesystem(tmp_path) == 'nfs4'
    for output in ('json', 'text'):
        assert cli.main(['doctor', '--output', output]) == 0
        text = capsys.readouterr().out
        assert 'STEWARD_STORE_DIR' in text and 'node-local storage' in text and 'WAL concurrency' in text
        if output == 'json':
            assert json.loads(text)['state_dir']['filesystem'] == 'nfs4'


def test_filesystem_detection_resolves_symlinks_and_new_paths(tmp_path, monkeypatch):
    real = tmp_path / 'real'
    real.mkdir()
    link = tmp_path / 'link'
    link.symlink_to(real, target_is_directory=True)
    monkeypatch.setattr(Path, 'read_bytes', lambda path: (
        b'1 0 0:1 / / rw - ext4 /dev/root rw\n2 1 0:2 / ' + os.fsencode(real) + b' rw - nfs4 server:/ rw\n'))
    assert cli._state_filesystem(link) == 'nfs4'
    assert cli._state_filesystem(link / 'new.db') == 'nfs4'
    monkeypatch.setattr(cli.sys, 'platform', 'darwin')
    assert cli._state_filesystem(link) is None


def test_bridge_initialization_and_heavy_rpc_timeout_budgets(monkeypatch):
    waits = []

    class Selector:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

        def register(self, *args):
            pass

        def select(self, timeout):
            waits.append(timeout)
            return [True]

    client = KernelBridge.__new__(KernelBridge)
    client.timeout = 30.0
    client._lock = threading.Lock()
    client._closed = False
    client._initializing = True
    client._process = SimpleNamespace(stdin=SimpleNamespace(write=lambda data: None, flush=lambda: None),
                                     stdout=SimpleNamespace(readline=lambda: '{"ok":true,"result":{}}\n'))
    monkeypatch.setattr(bridge.selectors, 'DefaultSelector', Selector)
    client.request('ping')
    client.request('ping')
    for op in ('create_root', 'capture', 'fork', 'fork_in_place', 'materialize', 'merge_trees'):
        client.request(op)
    client.request('capture', timeout=90)
    assert waits == [60.0, 30.0, *([60.0] * 6), 90.0]
