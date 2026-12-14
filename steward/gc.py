"""Offline storage maintenance. Never open a managed Store under the exclusive flock."""
import argparse
import json
import re
import shutil
import subprocess
import tempfile
import time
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


def _preview_sweep(lock, pool, kept):
    # Only expose post-prune roots. The bridge replays pending journals privately.
    with tempfile.TemporaryDirectory(prefix='steward-gc-') as stage:
        sessions = Path(stage) / 'sessions'
        sessions.mkdir()
        for db in kept.values():
            (sessions / db.name).symlink_to(db)
        return _bridge(lock, '--sweep-pool', pool, '--sessions-dir', sessions, '--dry-run')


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
        root = Path(lock.name).resolve().parent
        sessions = config.sessions_dir(root)
        pool, spill = config.blob_pool_path(root), root / 'spill'
        if spill.is_symlink():
            raise ValueError('unsafe spill directory')

        def sizes():
            return {k: _disk_bytes(root / k) for k in ('sessions', 'blobs', 'spill')}

        report = {'schema': SCHEMA, 'dry_run': not args.apply, 'bytes_before': sizes()}
        index = config.load_index(root)
        if args.export_inline is not None or args.out is not None:
            if not (args.export_inline and args.out) or args.migrate or args.prune_older_than is not None:
                raise ValueError('use --export-inline SESSION --out PATH separately from pruning or migration')
            db, explicit = config.resolve_session(args.export_inline, root)
            entry = max((e for e in index.values() if e.get('session_id') == args.export_inline),
                        key=lambda e: e.get('updated_ms', 0), default={})
            options = []
            if branch := entry.get('branch_id', explicit):
                options.extend(('--active-branch', branch))
            if 'workspace_exclusions' in entry:
                options.extend(('--workspace-exclusions', json.dumps(entry['workspace_exclusions'])))
            report['dry_run'] = args.dry_run
            if not args.dry_run:
                report['export'] = _bridge(lock, '--export-inline', db, '--blob-pool', pool, '--out', args.out, *options)
            return {**report, 'bytes_after': sizes()}

        dbs = {config.validate_session_id(p.stem): p for p in sorted(sessions.glob('*.db'))}
        if any(p.is_symlink() for p in dbs.values()) or pool.is_symlink():
            raise ValueError('unsafe database symlink')
        def root_id(sid):
            return reap.root_session_id(sid, root)

        indexed = {key: root_id(config.validate_session_id(entry['session_id'])) for key, entry in index.items()}
        stale = {key for key, sid in indexed.items() if sid not in dbs}
        namespaces = {p: root_id(config.validate_session_id(p.name[2:])) for p in spill.glob('s-*')
                      if not p.is_symlink() and p.is_dir()}
        roots = set(dbs) | set(reap.discover_reap_sessions(root)) | set(namespaces.values())
        unsafe = {sid for sid in roots if not reap.session_is_quiet(sid, root)}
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
        safe = {sid: db for sid, db in kept.items() if sid not in unsafe}
        inline, garbage = {}, set()
        if args.migrate:
            garbage = {p.name for pattern in ('bash-*.log', 'cmd-*.sh') for p in spill.glob(pattern) if not p.is_dir()}
            for sid, db in safe.items():
                info = _bridge(lock, '--inspect-session', db)
                garbage.difference_update(info['legacy_logs'])
                if info['blob_storage'] == 'inline':
                    inline[sid] = info['inline_bytes']
        report.update(migratable_sessions=len(inline), inline_blob_bytes=sum(inline.values()),
                      legacy_spill_orphans=len(garbage), migrated_sessions=0)
        if args.apply:
            for sid in prune:
                for suffix in ('.db', '.db-wal', '.db-shm', '.db-journal', '.live.json', '.live.lock', '.writer.lock'):
                    (sessions / (sid + suffix)).unlink(missing_ok=True)
            if args.prune_older_than is not None and stale:
                with config.edit_index(root) as current:
                    for key in stale:
                        if current.get(key) == index[key]:
                            del current[key]
            for namespace, owner in namespaces.items():
                if owner in prune:
                    shutil.rmtree(namespace)
                elif owner not in unsafe and (work := namespace / 'work').is_dir() and not work.is_symlink():
                    shutil.rmtree(work)
            report['pruned_stat_cache_rows'] = sum(_bridge(lock, '--prune-stat-cache', db)['removed_rows']
                                                   for db in safe.values())
            for sid in inline:
                result = _bridge(lock, '--migrate-session', kept[sid], '--blob-pool', pool)
                report['migrated_sessions'] += int(result['migrated'])
            if args.migrate and spill.exists() and not unsafe:
                _rebuild_spill(spill, garbage)
        if pool.exists() and not unsafe:
            report['sweep'] = (_bridge(lock, '--sweep-pool', pool, '--sessions-dir', sessions) if args.apply else
                               _preview_sweep(lock, pool, kept))
        return {**report, 'bytes_after': sizes()}


def command(args):
    try:
        report = collect(args)
    except (OSError, ValueError, RuntimeError, KeyError) as exc:
        report = {'schema': SCHEMA, 'error': str(exc)}
    if args.output == 'json':
        print(json.dumps(report))
    elif 'error' in report:
        print(f"gc: {report['error']}")
    else:
        print('gc preview:' if report['dry_run'] else 'gc:')
        for key in ('pruned_sessions', 'unfenced', 'migratable_sessions', 'inline_blob_bytes', 'migrated_sessions', 'legacy_spill_orphans', 'pruned_stat_cache_rows', 'sweep', 'export'):
            if key in report:
                print(f'  {key}: {report[key]}')
        for key, before in report['bytes_before'].items():
            print(f"  {key}: {before} -> {report['bytes_after'][key]} bytes")
    return int('error' in report)
