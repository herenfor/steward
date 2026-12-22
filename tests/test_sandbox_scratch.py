"""Exercise scratch staging, the real launcher and the pre-capture process fence."""
import asyncio
import json
import os
import shlex
import shutil
import subprocess
import venv
from contextlib import closing
from pathlib import Path

import pytest

from agent_runtime.batch import BatchRunner
from agent_runtime.store import open_store
from agent_runtime.task_state import Cleanup
from steward import config, reap, session, snapshots, tools
from steward.bridge import KernelBridge, resolve_binary
from steward.llm import ModelReply, ToolCall


@pytest.fixture(scope='session', autouse=True)
def checkout_bridge():
    # The installed v2.10 bridge on PATH may belong to a different worktree.
    binary = Path(__file__).resolve().parents[1] / 'target/release/steward-kernel-bridge'
    with pytest.MonkeyPatch.context() as patch:
        if binary.is_file() and not os.environ.get('STEWARD_KERNEL_BIN'):
            patch.setenv('STEWARD_KERNEL_BIN', str(binary))
        yield


@pytest.fixture
def workspace(tmp_path, monkeypatch):
    monkeypatch.setenv('STEWARD_HOME', str(tmp_path / 'state'))
    monkeypatch.delenv('STEWARD_STORE_DIR', raising=False)
    monkeypatch.delenv('STEWARD_SANDBOX', raising=False)
    monkeypatch.setenv('STEWARD_BASH_LOGIN', '0')
    root = tmp_path / 'working tree'
    root.mkdir()
    (root / 'note').write_text('live')
    return root


@pytest.mark.parametrize('pool', [False, True])
def test_scratch_fanout_roundtrip(workspace, tmp_path, pool):
    nested = workspace / 'dir'
    nested.mkdir()
    for name in ('duplicate', 'executable'):
        (nested / name).write_bytes(b'compressible' * 4096)
    (nested / 'executable').chmod(0o751)
    (nested / 'external').write_bytes(b'x' * (2 * 1024 * 1024 + 1))
    root = session.create_race_root(workspace)
    assert root.parent == config.store_dir() / 'race'
    assert not (workspace / '.steward').exists()
    targets = [root / f'c{i}' for i in range(4)]
    targets[0].mkdir()
    with KernelBridge(tmp_path / 'session.db', blob_pool=tmp_path / 'pool.db' if pool else None) as db:
        tree = snapshots.capture(db, workspace)
        assert snapshots.materialize_scratch(db, tree, targets, strict_external=True) == snapshots.list_files(db, tree)
        assert [snapshots.capture(db, path) for path in targets] == [tree] * len(targets)
        for name in snapshots.list_files(db, tree):
            stats = [(root / name).stat() for root in [workspace, *targets]]
            assert len({(s.st_dev, s.st_ino) for s in stats}) == len(stats)
        (targets[0] / 'dir/duplicate').write_text('private')
        assert snapshots.capture(db, targets[0]) != tree
        assert snapshots.capture(db, targets[1]) == snapshots.capture(db, workspace) == tree
        assert (targets[0] / 'dir/executable').read_bytes() == (nested / 'executable').read_bytes()


def test_scratch_validates_whole_batch_and_strict_external(workspace):
    root = session.create_race_root(workspace)
    first = root / 'first'
    (root / 'alias').symlink_to(workspace, target_is_directory=True)
    with KernelBridge(':memory:') as db:
        tree = snapshots.capture(db, workspace)
        for bad in (workspace, first, first / 'nested', root / 'alias/child', root / 'alias'):
            with pytest.raises(ValueError):
                snapshots.materialize_scratch(db, tree, [first, bad])
            assert not first.exists()
        assert not (workspace / 'child').exists()
        external = workspace / 'big'
        external.write_bytes(b'x' * (2 * 1024 * 1024 + 1))
        tree = snapshots.capture(db, workspace)
        external.unlink()
        with pytest.raises(ValueError, match='cannot materialize external'):
            snapshots.materialize_scratch(db, tree, [first, root / 'second'], strict_external=True)
        assert snapshots.materialize_scratch(db, tree, [root / 'optional']) == ['note']


def test_private_dependencies_and_budget(workspace, monkeypatch):
    root = session.create_race_root(workspace)
    env = workspace / '.venv'
    env.mkdir()
    marker = env / 'marker.txt'
    marker.write_text('original')
    (env / 'internal').symlink_to(marker)
    (env / 'external').symlink_to(workspace / 'note')
    a, b, small = [root / name for name in ('c0', 'c1', 'c2')]
    for path in (a, b, small):
        path.mkdir()
    for path in (a, b):
        session.clone_heavy_deps(workspace, path)
        assert not (path / '.venv').is_symlink()
        assert not (path / '.venv/external').is_symlink()
        assert not (path / '.venv/marker.txt').samefile(marker)
    (a / '.venv/internal').write_text('mutated')
    assert (a / '.venv/marker.txt').read_text() == 'mutated'
    assert marker.read_text() == (b / '.venv/marker.txt').read_text() == 'original'
    monkeypatch.setenv('STEWARD_MAX_DEP_FILES', '1')
    session.clone_heavy_deps(workspace, small)
    assert not (small / '.venv').exists()


def probe(**env):
    return json.loads(subprocess.check_output([resolve_binary(), '--sandbox-probe'],
                                              env=dict(os.environ, **env), timeout=5))


def execute(workspace, scratch, *command, flags=(), stdin=None, **env):
    return subprocess.run([resolve_binary(), '--sandbox-exec', '--physical-root', scratch,
                           '--logical-cwd', workspace, *flags, '--', *command],
                          env=dict(os.environ, **env), input=stdin, capture_output=True, text=True, timeout=5)


def test_probe_exec_and_fallback(workspace):
    report = probe()
    assert report['backend'] == ('linux-userns-bind' if report['supported'] else 'none')
    assert report['supported'] or report['reason']
    scratch = session.create_race_root(workspace)
    cmd = ('bash', '-c', 'pwd -P; echo "$STEWARD_SANDBOX_BACKEND"; echo scratch >note; exit 17')
    result = execute(workspace, scratch, *cmd)
    assert result.returncode == 17, result.stderr
    cwd = workspace if report['supported'] else scratch
    assert result.stdout.splitlines() == [str(cwd), report['backend']]
    assert (scratch / 'note').read_text() == 'scratch\n'
    assert (workspace / 'note').read_text() == 'live'
    assert probe(STEWARD_SANDBOX='off')['supported'] is False
    result = execute(workspace, scratch, *cmd, STEWARD_SANDBOX='off')
    assert result.returncode == 17 and result.stdout.splitlines() == [str(scratch), 'none']
    result = execute(workspace, workspace, 'true', STEWARD_SANDBOX='require')
    assert result.returncode != 0


def bash(view, command, runner=None, **options):
    invocation = view.invocation('bash', {'command': command, **options}, 'bash-test')
    report = asyncio.run((runner or BatchRunner(1)).run([invocation.spec]))
    return invocation.finish(report.records[0])


@pytest.mark.parametrize('permissions', ['workspace-write', 'full-access'])
def test_logical_absolute_paths_are_candidate_paths(workspace, permissions):
    scratch = session.create_race_root(workspace) / 'c0'
    scratch.mkdir()
    (scratch / 'note').write_text('candidate')
    (scratch / 'only-here').write_text('private')
    (scratch / 'link').symlink_to(workspace / 'note')
    with KernelBridge(':memory:') as db:
        view = tools.Tools(db=db, workspace=scratch, logical_workspace=workspace, permissions=permissions,
                           protected=(workspace / 'blocked',), spill_dir=config.session_spill_dir('alias'))

        def call(name, **arguments):
            invocation = view.invocation(name, arguments, name)
            return invocation.finish(asyncio.run(BatchRunner(1).run([invocation.spec])).records[0])

        logical = str(workspace / 'note')
        if probe()['supported']:
            assert bash(view, 'realpath note') == f'{logical}\n[exit code: 0]'
        assert call('read', file_path=logical).startswith('1: candidate')
        assert view.resolve_read_path(logical) == scratch / 'note'
        assert view.read_cache_key(logical) == view.write_cache_key(logical) == 'note'
        assert view._media_bytes(logical) == b'candidate'
        assert call('glob', pattern=str(workspace / 'only-*')) == 'only-here'
        assert call('grep', path=str(workspace), pattern='candidate') == 'note:1: candidate'
        assert 'Error:' not in call('edit', file_path=logical, old_string='candidate', new_string='edited')
        assert 'Error:' not in call('write', file_path=str(workspace / 'new'), content='new')
        assert (scratch / 'note').read_text() == 'edited'
        assert (scratch / 'new').read_text() == 'new'
        assert (workspace / 'note').read_text() == 'live' and not (workspace / 'new').exists()
        for name in ('link', 'blocked', '../c1/file'):
            assert call('write', file_path=str(workspace / name), content='unsafe').startswith('Error:')


@pytest.mark.parametrize('trampoline', [False, True])
def test_fallback_venv_console_script_uses_private_interpreter(workspace, tmp_path, monkeypatch, trampoline):
    if not trampoline:
        workspace = tmp_path / 'repo'
        workspace.mkdir()
    src = workspace / '.venv'
    venv.EnvBuilder(symlinks=True, with_pip=False).create(src)
    python = src / 'bin/python'
    header = (f"""#!/bin/sh
'''exec' "{python}" "$0" "$@"
' '''
""" if trampoline else f'#!{python} -B\n')
    body = ('import sys, pathlib\n'
            'pathlib.Path(sys.prefix, "installed").write_text(sys.argv[1])\n'
            'print(sys.prefix)\n')
    pip = src / 'bin/pip'
    pip.write_text(header + body)
    pip.chmod(0o755)
    scratch = session.create_race_root(workspace) / 'candidate with spaces'
    scratch.mkdir()
    monkeypatch.setattr(tools, '_sandbox_supported', lambda binary: False)
    session.clone_heavy_deps(workspace, scratch)
    with KernelBridge(':memory:') as db:
        view = tools.Tools(db=db, workspace=scratch, logical_workspace=workspace,
                           spill_dir=config.session_spill_dir('venv'))
        result = bash(view, '.venv/bin/pip "candidate only"')
        assert result == f'{scratch / ".venv"}\n[exit code: 0]'
    assert (scratch / '.venv/installed').read_text() == 'candidate only'
    assert not (src / 'installed').exists()
    assert pip.read_text() == header + body


def test_tools_fallback_and_required(workspace, monkeypatch):
    scratch = session.create_race_root(workspace)
    monkeypatch.setattr(tools, '_sandbox_supported', lambda binary: False)
    with KernelBridge(':memory:') as db:
        view = tools.Tools(db=db, workspace=scratch, logical_workspace=workspace,
                           spill_dir=config.session_spill_dir('fallback'))
        assert bash(view, 'pwd -P; exit 9') == f'{scratch}\n[exit code: 9]'
        monkeypatch.setenv('STEWARD_SANDBOX', 'require')
        assert 'unavailable' in bash(view, 'touch ran')
        assert not (scratch / 'ran').exists()


def test_canonical_editable_import_private_tmp_masks_network_and_spill(workspace, tmp_path, monkeypatch):
    if not probe()['supported']:
        pytest.skip('no userns bind mounts on this host')
    home = tmp_path / 'home'
    (home / '.ssh').mkdir(parents=True)
    (home / '.ssh/key').write_text('host only')
    monkeypatch.setenv('HOME', str(home))
    monkeypatch.setenv('STEWARD_SANDBOX', 'require')
    (workspace / 'pkg').mkdir()
    (workspace / 'pkg/app.py').write_text('VALUE = "host"')
    scratch = session.create_race_root(workspace) / 'c0'
    spill = config.session_spill_dir('sandbox')
    with KernelBridge(':memory:') as db:
        tree = snapshots.capture(db, workspace)
        snapshots.materialize_scratch(db, tree, [scratch])
        (scratch / 'pkg/app.py').write_text('VALUE = "candidate"')
        (scratch / '.venv').mkdir()
        (scratch / '.venv/editable.pth').write_text(str(workspace / 'pkg') + '\n')
        view = tools.Tools(db=db, workspace=scratch, logical_workspace=workspace, spill_dir=spill)
        net = os.readlink('/proc/self/ns/net')
        check = f'''set -e
pwd -P
[ "$PWD" = "$STEWARD_WORKSPACE" ]
[ "$STEWARD_SANDBOX_BACKEND" = linux-userns-bind ]
[ "$(readlink /proc/self/ns/net)" = {shlex.quote(net)} ]
[ ! -e "$HOME/.ssh/key" ]
[ ! -e "$STEWARD_HOME/state/spill" ]
[ ! -e /tmp/steward-sandbox-sentinel ]
touch /tmp/steward-sandbox-sentinel
python3 -IB -c 'import site; site.addsitedir(".venv"); import app; print(app.VALUE, app.__file__)'
echo written > "$PWD/note"
python3 -c 'print("X"*20000)'
echo last >&2
exit 23'''
        for _ in range(2):
            with reap.TrackedBatchRunner(1, session_id='sandbox') as runner:
                text = bash(view, check, reap.ScratchRunner(runner))
            assert text.startswith(f'{workspace}\ncandidate {workspace}/pkg/app.py\n'), text[:500]
            assert text.endswith('last\n[exit code: 23]')
            assert 'full output at ' in text
        logs = list((spill / 'logs').glob('bash-*.log'))
        assert len(logs) == 2 and all('X' * 20000 in log.read_text() for log in logs)
        assert (workspace / 'note').read_text() == 'live'
        assert (scratch / 'note').read_text() == 'written\n'
        candidate = snapshots.capture(db, scratch)
        assert candidate != tree
        assert snapshots.capture(db, workspace) == tree
        # Run the same scanner on the logical view, using its own in-memory DB.
        shutil.copy(resolve_binary(), scratch / '.venv/bridge')
        request = json.dumps({'op': 'capture', 'workspace_dir': str(workspace)})
        inside = execute(workspace, scratch, '.venv/bridge', ':memory:', stdin=request + '\n')
        assert inside.returncode == 0, inside.stderr
        assert json.loads(inside.stdout)['result']['tree_id'] == candidate
    # A real mask outside /tmp, not just an incidental consequence of hiding /tmp.
    mask = Path(__file__).resolve().parent
    if not mask.is_relative_to('/tmp'):
        result = execute(workspace, scratch, 'bash', '-c', 'test ! -e "$1/test_cli.py" && test ! -w "$1"',
                         'test', mask, flags=('--mask', mask))
        assert result.returncode == 0, result.stderr


def test_opt_in_network(workspace):
    if not probe()['supported']:
        pytest.skip('no userns bind mounts on this host')
    scratch = session.create_race_root(workspace)
    result = execute(workspace, scratch, 'python3', '-c',
                     'import socket,os; print(os.readlink("/proc/self/ns/net")); '
                     's=socket.socket(); s.bind(("127.0.0.1",0))', flags=('--isolate-net',))
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() != os.readlink('/proc/self/ns/net')


@pytest.mark.skipif(not Path('/proc/self/environ').exists(), reason='requires procfs')
def test_fence_reaps_setsid_before_return_and_timeout(workspace):
    scratch = session.create_race_root(workspace)
    with KernelBridge(':memory:') as db, reap.TrackedBatchRunner(1, session_id='escape') as runner:
        view = tools.Tools(db=db, workspace=scratch, logical_workspace=workspace,
                           spill_dir=config.session_spill_dir('escape'))
        fence = reap.ScratchRunner(runner)
        command = '''python3 -c 'import os,time; os.setsid(); open("pid","w").write(str(os.getpid())); time.sleep(5)' &
while ! test -s pid; do sleep .01; done'''
        assert bash(view, command, fence).endswith('[exit code: 0]')
        pid = int((scratch / 'pid').read_text())
        assert not reap._alive(pid, None)
        assert not config.read_live_state('escape')['process_groups']
        assert 'timed out' in bash(view, 'exec sleep 5', fence, timeout_ms=100)
        fence.require_fenced()


@pytest.mark.skipif(not Path('/proc/self/environ').exists(), reason='requires procfs')
def test_persistent_runner_fences_detached_writer_with_runtime_token_replaced(workspace, tmp_path):
    scratch = session.create_race_root(workspace)
    with KernelBridge(':memory:') as db, closing(open_store(tmp_path / 'tasks.db')) as tasks:
        view = tools.Tools(db=db, workspace=scratch, logical_workspace=workspace,
                           spill_dir=config.session_spill_dir('persistent'))
        fence = reap.ScratchRunner(BatchRunner(1, store=tasks))
        command = '''echo "$AGENT_RUNTIME_TOKEN"
python3 -c 'import os,time; os.setsid(); open("pid","w").write(str(os.getpid())); time.sleep(5)' >/dev/null 2>&1 &
while ! test -s pid; do sleep .01; done'''
        result = bash(view, command, fence)
        token, = tasks.execute('SELECT token FROM tasks WHERE task_id=?', ('bash-test',)).fetchone()
        assert result == f'{token}\n[exit code: 0]'
        assert not reap._alive(int((scratch / 'pid').read_text()), None)
        fence.require_fenced()


def test_race_fanout_cancels_and_fences_loser_before_removal(workspace, monkeypatch):
    (workspace / '.venv').mkdir()
    marker = workspace / '.venv/marker.txt'
    marker.write_text('host')
    check = 'test "$(cat .venv/marker.txt)" = host && echo private >.venv/marker.txt'
    seen = []
    calls = []

    class Model:
        async def complete(self, messages, *, branch_id, **kwargs):
            if any(m['role'] == 'tool' for m in messages):
                return ModelReply(text='Done.')
            if any('Strategy: loser' in m['content'] for m in messages if m['role'] == 'user'):
                return ModelReply(tool_calls=[ToolCall('busy', 'bash', {
                    'command': 'echo $$ > running; exec sleep 15'})])
            async with asyncio.timeout(3):
                while not list((config.store_dir() / 'race').glob('*/c1/running')):
                    await asyncio.sleep(.01)
            return ModelReply(tool_calls=[ToolCall('w', 'write', {'file_path': 'note', 'content': 'won'}),
                                          ToolCall('verify', 'bash', {'command': check})])

    remove = shutil.rmtree

    def observe(path, *args, **kwargs):
        if Path(path).name == 'c1':
            pid = int((Path(path) / 'running').read_text())
            seen.append(pid)
            assert not reap._alive(pid, None)
        return remove(path, *args, **kwargs)

    with session.open_session(cwd=workspace) as handle:
        request = handle.store.db.request

        def record(op, **payload):
            if op in ('materialize_scratch', 'fork', 'fork_in_place', 'materialize'):
                calls.append(op)
            return request(op, **payload)

        monkeypatch.setattr(handle.store.db, 'request', record)
        monkeypatch.setattr(shutil, 'rmtree', observe)
        outcome = asyncio.run(session.run_race(handle, 'change', {'verification_commands': (check,)},
                                              strategies=['winner', 'loser'], model_factory=lambda *_: Model()))
        assert calls == ['materialize_scratch', 'fork_in_place', 'fork_in_place', 'materialize', 'fork_in_place']
        assert outcome.verification == 'passed' and outcome.materialized
        assert seen and not config.read_live_state(handle.session_id)['process_groups']
        assert marker.read_text() == 'host' and (workspace / 'note').read_text() == 'won'
        assert not list((config.store_dir() / 'race').iterdir())


@pytest.mark.parametrize('failure', ['runtime', 'sweep'])
def test_incomplete_fence_blocks_capture_publication_and_release(workspace, monkeypatch, failure):
    captures = []
    capture = snapshots.capture

    def record(db, root, **kwargs):
        captures.append(root)
        return capture(db, root, **kwargs)

    class Model:
        async def complete(self, messages, **kwargs):
            if messages[-1]['role'] == 'tool':
                return ModelReply(text='Done.')
            return ModelReply(tool_calls=[ToolCall('cmd', 'bash', {'command': 'echo unsafe > note'})])

    if failure == 'runtime':
        original = reap.TrackedBatchRunner._run_command

        async def incomplete(self, spec, rec):
            await original(self, spec, rec)
            rec.cleanup = Cleanup.INCOMPLETE

        monkeypatch.setattr(reap.TrackedBatchRunner, '_run_command', incomplete)
    else:
        monkeypatch.setattr(reap, 'sweep_session_children', lambda *args, **kwargs: {'fenced': False})
    with session.open_session(cwd=workspace) as handle:
        monkeypatch.setattr(snapshots, 'capture', record)
        with pytest.raises(RuntimeError, match='fence'):
            asyncio.run(session.run_race(handle, 'change note', {}, strategies=['one', 'two'],
                                         model_factory=lambda *_: Model()))
        assert captures == [workspace]
        assert (workspace / 'note').read_text() == 'live'
        retained = list((config.store_dir() / 'race').glob('steward-race-*/c*/note'))
        assert len(retained) == 2 and all(p.read_text() == 'unsafe\n' for p in retained)
