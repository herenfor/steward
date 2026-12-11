"""Managed session routing and the offline blob maintenance CLI."""
import hashlib
import json
import random
import sqlite3
import subprocess
import zlib
from contextlib import closing

import pytest

from steward import Store, config, snapshots
from steward.bridge import resolve_binary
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
