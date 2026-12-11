"""Offline storage maintenance. Never open a managed Store under the exclusive flock."""
import argparse
import json
import os
import re
import shutil
import sqlite3
import subprocess
import tempfile
import time
from contextlib import closing
from pathlib import Path

from . import config, reap
from .bridge import resolve_binary

SCHEMA = 'steward.gc.v1'


def days(value):
    if not re.fullmatch(r'[0-9]+d?', value):
        raise argparse.ArgumentTypeError('expected integer days or Nd')
    return int(value.removesuffix('d'))


def _bridge(lock, *args):
    # If the GC parent dies, a still-running migration/sweep must retain the fence.
    run = subprocess.run([resolve_binary(), *args], capture_output=True, text=True, pass_fds=(lock.fileno(),))
    if run.returncode:
        raise ValueError(run.stderr.strip() or 'bridge maintenance failed')
    return json.loads(run.stdout)


def _disk_bytes(path):
    if not path.exists():
        return 0
    return 512 * (path.lstat().st_blocks + sum(p.lstat().st_blocks for p in path.rglob('*')))


def _inspect(uri, legacy_logs):
    with closing(sqlite3.connect(uri, uri=True)) as db:
        tables = {r[0] for r in db.execute("SELECT name FROM sqlite_schema WHERE type='table'")}
        mode = (db.execute("SELECT value FROM store_meta WHERE key='blob_storage'").fetchone()
                if 'store_meta' in tables else None)
        inline = None
        if mode in (None, ('inline',)):
            inline, = db.execute('SELECT coalesce(sum(length(content)),0) FROM artifact_blobs').fetchone()
        elif mode != ('pool.v1',):
            raise ValueError(f'unknown blob storage mode: {mode[0]}')
        # A later message, receipt command, fold or other text field may cite a log.
        # Query the session's text, not SQLite pages (which include deleted records).
        if legacy_logs:
            columns = db.execute('''SELECT printf('"%w"', t.name), printf('"%w"', c.name)
                FROM sqlite_schema t, pragma_table_info(t.name) c
                WHERE t.type='table' AND upper(c.type)='TEXT' ''')
            for table, column in columns:
                for text, in db.execute(f"SELECT {column} FROM {table} WHERE instr({column},'bash-')"):
                    legacy_logs.difference_update(re.findall(r'bash-[\w.-]+\.log', text))
        return inline


def _preview_uri(path, stage):
    # A plain read-only WAL connection may still create sidecars. With writers
    # fenced, checkpointed files are immutable. Never ignore a pending WAL.
    sidecars = [p for ext in ('-wal', '-journal') if (p := Path(str(path) + ext)).exists() and p.stat().st_size]
    if not sidecars:
        return path.as_uri() + '?immutable=1'
    private = Path(tempfile.mkdtemp(dir=stage))
    for file in (path, *sidecars):
        shutil.copyfile(file, private / file.name)
    return (private / path.name).as_uri()


def _preview_sweep(lock, pool, views, stage):
    # Give the bridge precisely the surviving trees, without copying large
    # inline blobs or touching source files. Rust still interprets all entries.
    sessions = stage / 'sessions'
    sessions.mkdir()
    with closing(sqlite3.connect(sessions / 'roots.db')) as roots, roots:
        roots.execute('CREATE TABLE artifact_trees(entries TEXT NOT NULL)')
        for uri in views.values():
            with closing(sqlite3.connect(uri, uri=True)) as db:
                roots.executemany('INSERT INTO artifact_trees VALUES (?)', db.execute('SELECT entries FROM artifact_trees'))
    return _bridge(lock, '--sweep-pool', _preview_uri(pool, stage), '--sessions-dir', sessions, '--dry-run')


def _rebuild_spill(spill, garbage):
    # Keep unknown files and referenced legacy logs, not just s-* directories.
    fresh = Path(tempfile.mkdtemp(dir=spill.parent, prefix='.spill-'))
    try:
        for item in spill.iterdir():
            if item.name in garbage:
                item.unlink()
            else:
                item.rename(fresh / item.name)
        fresh.replace(spill)  # old, now empty, directory inode is released
    finally:
        if fresh.exists():
            for item in fresh.iterdir():
                item.rename(spill / item.name)
            fresh.rmdir()


def collect(args):
    try:
        lock = config.storage_lock(exclusive=True)
    except BlockingIOError:
        raise ValueError('storage in use') from None
    with lock:
        sessions = config.sessions_dir().absolute()
        root = sessions.parent
        pool, spill = config.blob_pool_path(root), root / 'spill'
        if spill.is_symlink():
            raise ValueError('unsafe spill directory')

        def sizes():
            return {k: _disk_bytes(root / k) for k in ('sessions', 'blobs', 'spill')}

        report = {'schema': SCHEMA, 'dry_run': not args.apply, 'bytes_before': sizes()}
        if args.export_inline is not None or args.out is not None:
            if not (args.export_inline and args.out) or args.migrate or args.prune_older_than is not None:
                raise ValueError('use --export-inline SESSION --out PATH separately from pruning or migration')
            db = config.session_db_path(args.export_inline)
            if not db.is_file():
                raise ValueError(f'unknown session: {args.export_inline}')
            report['dry_run'] = args.dry_run
            if not args.dry_run:
                report['export'] = _bridge(lock, '--export-inline', db, '--blob-pool', pool, '--out', args.out)
            return {**report, 'bytes_after': sizes()}

        dbs = {config.validate_session_id(p.stem): p for p in sorted(sessions.glob('*.db'))}
        if any(p.is_symlink() for p in dbs.values()) or pool.is_symlink():
            raise ValueError('unsafe database symlink')
        # Read strictly: a corrupt index must not turn all active roots into prune candidates.
        index_path = sessions / 'index.json'
        index = json.loads(index_path.read_bytes()) if index_path.exists() else {}
        if not isinstance(index, dict) or not all(isinstance(entry, dict) for entry in index.values()):
            raise ValueError('invalid session index')

        def root_id(sid):
            return sid if sid in dbs else sid.partition('.')[0]

        indexed = {key: root_id(config.validate_session_id(entry['session_id'])) for key, entry in index.items()}
        stale = {key for key, sid in indexed.items() if sid not in dbs}
        namespaces = {p: root_id(config.validate_session_id(p.name[2:])) for p in spill.glob('s-*')
                      if not p.is_symlink() and p.is_dir()}
        roots = set(dbs) | set(reap.discover_reap_sessions()) | set(namespaces.values())
        unsafe = {sid for sid in roots if not reap.session_is_quiet(sid)}
        report['unfenced'] = sorted(unsafe)
        prune = set()
        if args.prune_older_than is not None:
            cutoff = time.time() - args.prune_older_than * 86400
            for sid in dbs.keys() - set(indexed.values()) - unsafe:
                db = dbs[sid]
                wal = Path(str(db) + '-wal')
                if max(db.stat().st_mtime, wal.stat().st_mtime if wal.exists() else 0) <= cutoff:
                    prune.add(sid)
        report['pruned_sessions'] = sorted(prune)
        kept = {sid: db for sid, db in dbs.items() if sid not in prune}
        # Preview the post-prune live set, even though no sessions are actually removed.
        with tempfile.TemporaryDirectory(prefix='steward-gc-') as temp:
            stage = Path(temp)
            views = {sid: (db.as_uri() + '?mode=ro' if args.apply else _preview_uri(db, stage))
                     for sid, db in kept.items() if sid not in unsafe}
            legacy = {p.name for p in spill.glob('bash-*.log') if not p.is_dir()} if args.migrate else set()
            inline = {}
            if args.migrate:
                for sid, view in views.items():
                    size = _inspect(view, legacy)
                    if size is not None:
                        inline[sid] = size
            garbage = legacy | {p.name for p in spill.glob('cmd-*.sh') if not p.is_dir()} if args.migrate else set()
            report.update(migratable_sessions=len(inline), inline_blob_bytes=sum(inline.values()),
                          legacy_spill_orphans=len(garbage), migrated_sessions=0)
            if args.apply:
                for sid in prune:
                    for suffix in ('.db', '.db-wal', '.db-shm', '.db-journal', '.live.json', '.live.lock'):
                        (sessions / (sid + suffix)).unlink(missing_ok=True)
                if args.prune_older_than is not None and stale:
                    config.save_index({k: v for k, v in index.items() if k not in stale})
                for namespace, owner in namespaces.items():
                    if owner in prune:
                        shutil.rmtree(namespace)
                    elif owner not in unsafe and (work := namespace / 'work').is_dir() and not work.is_symlink():
                        shutil.rmtree(work)
                for sid in inline:
                    result = _bridge(lock, '--migrate-session', kept[sid], '--blob-pool', pool)
                    report['migrated_sessions'] += int(result['migrated'])
                if args.migrate and spill.exists() and not unsafe:
                    _rebuild_spill(spill, garbage)
            if pool.exists() and not unsafe:
                report['sweep'] = (_bridge(lock, '--sweep-pool', pool, '--sessions-dir', sessions) if args.apply else
                                   _preview_sweep(lock, pool, views, stage))
        return {**report, 'bytes_after': sizes()}


def command(args):
    try:
        report = collect(args)
    except (OSError, ValueError, RuntimeError, sqlite3.Error, KeyError) as exc:
        report = {'schema': SCHEMA, 'error': str(exc)}
    if args.output == 'json':
        print(json.dumps(report))
    elif 'error' in report:
        print(f"gc: {report['error']}")
    else:
        print('gc preview:' if report['dry_run'] else 'gc:')
        for key in ('pruned_sessions', 'unfenced', 'migratable_sessions', 'inline_blob_bytes', 'migrated_sessions', 'legacy_spill_orphans', 'sweep', 'export'):
            if key in report:
                print(f'  {key}: {report[key]}')
        for key, before in report['bytes_before'].items():
            print(f"  {key}: {before} -> {report['bytes_after'][key]} bytes")
    return int('error' in report)
