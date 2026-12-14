"""Crash-surviving process ownership. The ledger lock is never the replaced JSON inode."""
from __future__ import annotations

import asyncio
import errno
import fcntl
import json
import math
import os
import signal
import time
import uuid
from contextlib import contextmanager
from pathlib import Path

from agent_runtime.batch import BatchRunner, CommandFailed, CommandSpec, RuntimeBug
from agent_runtime.process import DRAIN_GRACE, CommandRecord, run_command
from agent_runtime.task_state import Cleanup, TaskRecord, TaskState

from . import config

REAP_SCHEMA = "steward.reap.v1"
_PROC = Path('/proc')


def root_session_id(sid: str) -> str:
    path = config.session_db_path(sid)  # Validate before interpreting a composite ACP ID.
    root, dot, _ = sid.partition('.')
    return root if dot and root and not path.exists() and config.session_db_path(root).exists() else sid


def session_id_for_db(db_path: str | Path) -> str | None:
    path = Path(db_path)
    if path.suffix == '.db':
        parent = path.parent.resolve()
        if parent.name == 'sessions' and parent == config.sessions_dir().resolve():
            return path.stem
    return None


@contextmanager
def _locked(root):
    # Independent opens serialize threads, other CLI observers, and competing reapers.
    with config.session_live_path(root).with_suffix('.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def _read(root):
    # Status readers are best effort. A corrupt/unreadable process ledger is NOT empty.
    try:
        live = json.loads(config.session_live_path(root).read_bytes())
    except FileNotFoundError:
        live = {}
    if not isinstance(live, dict):
        raise ValueError('invalid session process ledger')
    for key in ('bridges', 'process_groups'):
        entries = live.setdefault(key, [])
        if not isinstance(entries, list) or not all(isinstance(e, dict) and type(e.get('pgid')) is int for e in entries):
            raise ValueError(f'invalid ledger {key}')
    return live


def _foreign_host(live):
    return live.get('host_id') not in (None, config.host_id())


def _has_live_processes(live):
    return live.get('owner_pid') is not None or bool(live.get('bridges') or live.get('process_groups'))


def _require_local_host(live):
    if _foreign_host(live) and _has_live_processes(live):
        raise ValueError('cannot reap or fence a foreign-host session ledger')


def _different_boot(live):
    if _foreign_host(live):
        return False
    current = config.boot_id()
    if current is not None and live.get('boot_id') not in (None, current):
        return True
    if live.get('boot_id') is None and type(updated := live.get('updated_ms')) is int:
        btime = config.boot_time_ms()
        return btime is not None and updated + 60_000 < btime
    return False


def update_live_state(sid, mutate):
    root = root_session_id(sid)
    with _locked(root):
        live = dict(owner_pid=None, owner_ns=None, owner_token=None, live_unrecorded=False) | _read(root)
        _require_local_host(live)
        if _different_boot(live):
            live.update(owner_pid=None, owner_ns=None, owner_token=None, bridges=[], process_groups=[])
        live['host_id'] = config.host_id()
        live['boot_id'] = config.boot_id()
        live.setdefault('updated_ms', int(time.time() * 1000))  # An observer is not a heartbeat.
        mutate(live)
        config.write_live_state(root, live)


def register_bridge(sid, pid):
    # Keep its creator identity even between turns, when the telemetry lease is idle.
    bridge = dict(pid=pid, pgid=pid, start_token=config.proc_start_token(pid), owner_pid=os.getpid(),
                  owner_token=config.proc_start_token(os.getpid()), owner_ns=config.pid_namespace_id())
    update_live_state(sid, lambda live: live['bridges'].append(bridge))
    return bridge


def unregister_bridge(sid, bridge):
    def remove(live):
        live['bridges'] = [b for b in live['bridges'] if b != bridge]
    update_live_state(sid, remove)


def new_runtime_token(sid: str) -> str:
    root = root_session_id(sid)
    # Forks share a crash domain, but in-band cancellation targets just one fork.
    scope = root if sid == root else f'{root}:{sid}'
    return f'{scope}:{uuid.uuid4().hex}'


def register_process_group(sid: str | None, task_id: str, pid: int, env_token: str) -> dict | None:
    if sid is None:
        return None
    group = dict(id=task_id, pgid=pid, start_token=config.proc_start_token(pid), env_token=env_token,
                 started_ms=int(time.time() * 1000), owner_ns=config.pid_namespace_id(), escaped=False)
    update_live_state(sid, lambda live: live['process_groups'].append(group))
    return group


def unregister_process_group(sid: str | None, env_token: str, *, escaped: bool = False) -> None:
    if sid is None:
        return

    def finish(live):
        for group in live['process_groups']:
            if group['env_token'] == env_token:
                if escaped:
                    group['escaped'] = True
                else:
                    live['process_groups'].remove(group)
                break

    update_live_state(sid, finish)


class TrackedBatchRunner(BatchRunner):
    def __init__(self, max_concurrency: int, *, session_id: str | None):
        super().__init__(max_concurrency, store=None)
        self.sid = session_id
        self.tokens: set[str] = set()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        if self.tokens and not sweep_session_children(self.sid, tokens=self.tokens)['fenced']:
            raise RuntimeError('could not fence command children')

    async def _run_command(self, spec: CommandSpec, rec: TaskRecord) -> None:
        if self.sid is None:
            return await super()._run_command(spec, rec)
        token = new_runtime_token(self.sid)
        self.tokens.add(token)
        env = dict(os.environ if spec.env is None else spec.env, AGENT_RUNTIME_TOKEN=token)
        command = CommandRecord()
        spawned = False

        def register(pid):
            nonlocal spawned
            register_process_group(self.sid, spec.task_id, pid, token)
            spawned = True

        try:
            async with self._sem:
                rec.transition(TaskState.RUNNING)
                try:
                    async with asyncio.timeout(spec.timeout + spec.grace + DRAIN_GRACE + 1):
                        r = await run_command(spec.argv, spec.timeout, env=env, grace=spec.grace,
                                              record=command, on_spawn=register)
                except TimeoutError:
                    raise RuntimeBug(f'{spec.task_id}: command exceeded cleanup backstop') from None
                if r.status == 'TIMEOUT':
                    rec.transition(TaskState.TIMEOUT, result=r, cleanup=r.cleanup)
                elif r.returncode == 0:
                    rec.transition(TaskState.SUCCEEDED, result=r, cleanup=r.cleanup)
                else:
                    rec.transition(TaskState.FAILED, result=r, cleanup=r.cleanup, error=CommandFailed(r))
        except asyncio.CancelledError:
            cleanup = (command.result.cleanup if command.result else
                       Cleanup.NOT_STARTED if rec.state is TaskState.PENDING else Cleanup.INCOMPLETE)
            rec.transition(TaskState.CANCELLED, result=command.result, cleanup=cleanup)
            raise
        finally:
            if spawned:
                unregister_process_group(self.sid, token, escaped=rec.cleanup is not Cleanup.DONE)


def _stat(pid):
    try:
        # comm can contain spaces, right parentheses and non-UTF8 bytes.
        return (_PROC / str(pid) / 'stat').read_bytes().rsplit(b')', 1)[1].split()
    except (FileNotFoundError, ProcessLookupError):
        return None


def _alive(pid, token):
    if pid is None:
        return False
    if type(pid) is not int or pid < 1:
        raise ValueError('invalid owner PID')
    if _PROC.is_dir():
        fields = _stat(pid)
        if fields is not None:
            return fields[0] not in (b'X', b'Z') and token in (None, fields[19].decode())
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        pass  # EPERM is proof of existence, not proof of death.
    if token is not None:
        raise PermissionError(f'cannot verify identity of PID {pid}')
    return True


def _signal_pid(pid, token, sig):
    if pid in (1, os.getpid()):
        return False
    fd = None
    try:
        if hasattr(os, 'pidfd_open') and hasattr(signal, 'pidfd_send_signal'):
            try:
                fd = os.pidfd_open(pid)
            except OSError as exc:
                if exc.errno not in (errno.ENOSYS, errno.EINVAL, errno.EPERM):
                    raise
        if fd is not None:
            try:
                if not _alive(pid, token):
                    return False
                signal.pidfd_send_signal(fd, sig)
            finally:
                os.close(fd)
        elif _alive(pid, token):
            os.kill(pid, sig)
        else:
            return False
    except ProcessLookupError:
        return False
    return True


def _wait(predicate, seconds):
    deadline = time.monotonic() + seconds
    while not predicate():
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False
        time.sleep(min(remaining, 0.01))
    return True


def _token_scope(token, root, sid):
    if sid is None:
        return token.startswith(root + ':')
    return token.rpartition(':')[0] == (root if sid == root else f'{root}:{sid}')


def session_groups(live, root, sid=None):
    return [g for g in live['process_groups'] if not sid or _token_scope(g['env_token'], root, sid)]


class _Targets:
    """Stable group identities plus token-bearing escapees, including later forks."""
    def __init__(self, root, groups, bridges, sid=None, tokens=None):
        self.root, self.sid = root, sid
        self.groups, self.bridges = groups, bridges
        self.tokens = tokens
        self.retired = set()
        self.seen = {}  # Retain identified PIDs even if a survivor later execs with a clean environment.
        self.killed = {key: set() for key in ('killed_pgids', 'killed_escaped_pids', 'killed_bridge_pids',
                                              'skipped_reused_pgids')}

    def visit(self, sig=None):
        active = set()
        observed = set()
        linux = _PROC.is_dir()
        uncertain = not linux and any(g.get('escaped') for g in self.groups)
        ns = config.pid_namespace_id()
        for entries, key in ((self.groups, 'killed_pgids'), (self.bridges, 'killed_bridge_pids')):
            for entry in entries:
                pg = entry['pgid']
                if (type(pg) is not int or pg <= 1 or pg == os.getpgrp() or entry.get('pid', pg) != pg
                        or entry.get('owner_ns') not in (None, ns)):
                    uncertain = True
                    continue
                identity = pg, entry.get('start_token')
                if identity in self.retired or pg in active:
                    continue
                if identity[1] is not None:
                    now = config.proc_start_token(pg)
                    if now is None and _alive(pg, None):
                        uncertain = True  # An unidentifiable leader is not a missing leader.
                        continue
                    if now not in (None, identity[1]):
                        self.retired.add(identity)
                        self.killed['skipped_reused_pgids'].add(pg)
                        continue
                try:
                    os.killpg(pg, sig or 0)
                except ProcessLookupError:
                    self.retired.add(identity)
                    continue
                except PermissionError:
                    uncertain = True
                else:
                    if sig:
                        self.killed[key].add(pg)
                active.add(pg)
        # On Linux killpg(0) counts zombies. Scan once across all groups; a zombie
        # cannot write or fork, and only its parent (not this reaper) can waitpid it.
        members = not linux and bool(active)
        if linux:
            prefix = f'AGENT_RUNTIME_TOKEN={self.root}:'.encode()
            # An inaccessible same-UID process cannot be a descendant if it predates
            # the command. Otherwise it can hide an escape, so keep the ledger.
            floor = min((int(g['start_token']) if str(g.get('start_token')).isdigit() else 0
                         for g in self.groups if g['pgid'] not in self.killed['skipped_reused_pgids']), default=None)
            for name in os.listdir(_PROC):
                if not name.isdecimal():
                    continue
                pid = int(name)
                fields = _stat(pid)
                if not fields:
                    continue
                if (pg := int(fields[2])) in active:
                    observed.add(pg)
                    members |= fields[0] not in (b'X', b'Z')
                    continue
                if fields[0] in (b'X', b'Z') or pid in (1, os.getpid()):
                    continue
                path = _PROC / name
                try:
                    if path.stat().st_uid != os.getuid():
                        continue
                    env = (path / 'environ').read_bytes()
                except (FileNotFoundError, ProcessLookupError):
                    continue
                except PermissionError:
                    uncertain |= floor is not None and int(fields[19]) >= floor
                    continue
                tokens = (os.fsdecode(e.partition(b'=')[2]) for e in env.split(b'\0') if e.startswith(prefix))
                if any((t in self.tokens if self.tokens is not None else _token_scope(t, self.root, self.sid))
                       for t in tokens):
                    self.seen[pid] = fields[19].decode()
            uncertain |= bool(active - observed)  # Recheck ESRCH rather than assuming a hidden group is empty.
        for pid, token in self.seen.items():
            if _alive(pid, token):
                members = True
                if sig:
                    try:
                        if _signal_pid(pid, token, sig):
                            self.killed['killed_escaped_pids'].add(pid)
                    except PermissionError:
                        uncertain = True
        return not (members or uncertain)

    def sweep(self, grace):
        self.visit(signal.SIGTERM)
        fenced = _wait(self.visit, grace)
        if not fenced:
            # Rescan on escalation: a TERM handler may have forked or called setsid.
            fenced = _wait(lambda: self.visit(signal.SIGKILL), 1.0)
        return {**{k: sorted(v) for k, v in self.killed.items()}, 'fenced': fenced}


def sweep_session_children(sid, *, grace=0.2, extra_groups=(), tokens=None, stopped=True):
    """In-band: target this session only. Never touch a sibling fork or store bridge."""
    root = root_session_id(sid)
    live = _read(root)
    _require_local_host(live)
    if _different_boot(live):
        raise ValueError('stale ledger for open session')
    groups = session_groups(live, root, sid) + list(extra_groups)
    if tokens is not None:
        groups = [g for g in groups if g['env_token'] in tokens]
    sweep = _Targets(root, groups, [], sid, tokens).sweep(grace)
    sweep['fenced'] &= stopped
    if sweep['fenced'] and groups:
        tokens = {g['env_token'] for g in groups}
        def remove(state):
            state['process_groups'] = [g for g in state['process_groups'] if g['env_token'] not in tokens]
        update_live_state(root, remove)
    return sweep


def emergency_kill_session(sid, *, bridges=()):
    """Watchdog: no registry, bridge or event-loop locks on the emergency path."""
    root = root_session_id(sid)
    live = _read(root)
    _require_local_host(live)
    if not _different_boot(live):
        _Targets(root, live['process_groups'], [*live['bridges'], *bridges]).visit(signal.SIGKILL)


def discover_reap_sessions():
    return sorted(p.name.removesuffix('.live.json') for p in config.sessions_dir().glob('*.live.json'))


def _owners(live):
    _require_local_host(live)
    ns = config.pid_namespace_id()
    for record in (live, *live['bridges']):
        if record.get('owner_ns') not in (None, ns):
            raise ValueError('cannot fence a foreign PID namespace')
        if record is not live and not _alive(record['pgid'], record.get('start_token')):
            continue
        pid, token = record.get('owner_pid'), record.get('owner_token')
        if _alive(pid, token):
            yield pid, token


def _recover(root, sid, result, undo):
    from . import session
    from .dag import Store

    db = config.session_db_path(root)
    if not db.is_file():
        if undo:
            raise FileNotFoundError(f'no workspace baseline for {sid}')
        return
    with Store(db, track=False) as store:  # The exclusive ledger lock covers this temporary bridge.
        branches = store.branches()
        for branch in branches:
            if branch.state == 'RUNNING':
                store.set_state(branch.branch_id, 'INCOMPLETE')
                result['recovered_branches'].append(branch.branch_id)
        if not branches and not undo:
            return
        try:
            entry = session.resume_entry(store, sid, sid[len(root) + 1:] or None)
        except ValueError:
            if undo:
                raise
            branch = branches[-1]
        else:
            branch = store.branch(entry['branch_id'])
        history = store.effects(branch.branch_id)
        result.update(external_effects=len(history.operations), pending_effects=len(history.pending))
        if undo:
            target = entry['base_node']
            if target != branch.head_id:
                # CLI turns carry their observed baseline on the user node. ACP saves
                # its last writable baseline separately, across read-only turns.
                _, target = session.undo_in_store(store, branch.branch_id, entry,
                                                  target if 'undo_tree' in entry else None, branch.workspace,
                                                  current_tree=entry.get('undo_tree'), target_tree=entry['base_tree'],
                                                  reset_base=True, workspace_only=True)
                result['changed'] = True
            result.update(undone=not history.operations, undone_to_node_id=target,
                          workspace_undone=True, fully_undone=not history.operations)


def session_is_quiet(root):
    """Observe the same fence as reap without signalling, opening a Store or writing a ledger."""
    try:
        live = _read(root)
        if _foreign_host(live):
            return not _has_live_processes(live)
        return _different_boot(live) or (not any(_owners(live)) and
                _Targets(root, live['process_groups'], live['bridges']).visit())
    except (ValueError, OSError):
        return False


def reap_session(session_id, *, force=False, grace=0.5, undo=False):
    with config.storage_lock():
        return _reap_session(session_id, force, grace, undo)


def _reap_session(session_id, force, grace, undo):
    from . import session

    if not math.isfinite(grace) or grace < 0:
        raise ValueError('grace must be finite and non-negative')
    root = root_session_id(session_id)
    db = config.session_db_path(root)
    if (not db.is_file() and not config.session_live_path(root).exists() or
            root != session_id and not session.find_session_entry(session_id)):
        raise FileNotFoundError(f'unknown session: {session_id}')
    before = _read(root)
    _require_local_host(before)
    mismatch = _different_boot(before)
    targets = _Targets(root, [], [])
    result = dict(schema=REAP_SCHEMA, session_id=root, skipped_alive=False, fenced=False, boot_mismatch=mismatch,
                  killed_owner_pid=None, recovered_branches=[], undone=False, changed=False, undone_to_node_id=None,
                  workspace_undone=False, fully_undone=False, external_effects=0, pending_effects=0,
                  **{k: [] for k in targets.killed})
    owners = set() if mismatch else set(_owners(before))
    if owners:
        if not force:
            return {**result, 'skipped_alive': True}
        # Never kill self, init, or several independent owners based on one --session argument.
        if len(owners) != 1:
            return result
        pid, token = owners.pop()
        if pid in (1, os.getpid()):
            return result
        if _signal_pid(pid, token, signal.SIGTERM):
            result['killed_owner_pid'] = pid
        if not _wait(lambda: not _alive(pid, token), grace):
            _signal_pid(pid, token, signal.SIGKILL)
            if not _wait(lambda: not _alive(pid, token), 1.0):
                return result

    with _locked(root):
        # No new owner may publish work between this observation and recovery.
        live = _read(root)
        _require_local_host(live)
        if not _different_boot(live):
            if any(_owners(live)):
                return {**result, 'skipped_alive': not force}
            snapshots = [live] if mismatch else [before, live]
            targets.groups = [g for s in snapshots for g in s['process_groups']]
            targets.bridges = [b for s in snapshots for b in s['bridges']]
            result.update(targets.sweep(grace))
        else:
            result['fenced'] = True
        if not result['fenced']:
            return result
        live.update(owner_pid=None, owner_token=None, owner_ns=None, process_groups=[], bridges=[],
                    host_id=config.host_id(), boot_id=config.boot_id(), updated_ms=int(time.time() * 1000),
                    live_unrecorded=False)
        if live.get('live_telemetry'):
            live['live_telemetry']['in_flight'] = None
        config.write_live_state(root, live)
        try:
            _recover(root, session_id, result, undo)
        except (KeyError, OSError, RuntimeError, ValueError) as exc:
            result['error'] = str(exc)  # An undo conflict does not undo the process fence.
    return result
