"""Read mounts are explicit views of disk, never part of a branch's artifact tree."""
import asyncio
import inspect
import json
import os
import sqlite3
import threading
from contextlib import closing
from pathlib import Path

import pytest

from agent_runtime.batch import BatchRunner
from steward import Store, Tools, acp, cli, context, loop, session, snapshots, tools as mod, workflows, worldline
from steward.llm import ModelReply, ToolCall
from steward.paths import (ExecutionPolicy, ReadMount, file_parent, make_execution_policy, mount_read_roots,
                           validate_relative_parts)


@pytest.fixture
def repo(tmp_path, monkeypatch):
    monkeypatch.setenv('HOME', str(tmp_path))
    monkeypatch.setenv('STEWARD_HOME', str(tmp_path / 'state'))
    ws = tmp_path / 'ws'
    ws.mkdir()
    (ws / 'local').write_text('workspace\n')
    canon = tmp_path / 'pack' / 'v1'
    (canon / 'guide').mkdir(parents=True)
    (canon / 'guide/page.md').write_text('before\nreference\nafter\n')
    alias = tmp_path / 'current'
    alias.symlink_to(canon, target_is_directory=True)
    with Store(tmp_path / 'store.db') as store:
        yield store, ws, alias, canon


def call(tools, name, **arguments):
    inv = tools.invocation(name, arguments, 'test')
    return inv.finish(asyncio.run(BatchRunner(1).run([inv.spec])).records[0])


@pytest.mark.parametrize('bad', ['', '/file', 'file/', 'dir//file', '.', '..', './file', 'a/../b', 'x\0y'])
def test_file_parent_requires_valid_parts(tmp_path, bad):
    assert validate_relative_parts('a/b') == ('a', 'b')
    with pytest.raises(ValueError), file_parent(tmp_path, bad, create=True):
        pytest.fail('invalid path reached a pinned directory')
    assert not list(tmp_path.iterdir())


def test_mount_layout_and_index(repo, tmp_path, monkeypatch):
    store, ws, alias, canon = repo
    for mount, workspace in ((canon, canon.parent), (canon.parent, canon), (alias, canon)):
        with pytest.raises(ValueError, match='workspace'):
            mount_read_roots([mount], workspace=workspace)
        assert mount_read_roots([mount], workspace=workspace, skip_overlapping_workspace=True) == ()
    for other in (canon.parent, canon / 'guide'):
        for option in ({'spill_dir': other}, {'protected': [other]}):
            with pytest.raises(ValueError, match='overlap'):
                mount_read_roots([alias], **option)
        with pytest.raises(ValueError, match='overlap'):
            mount_read_roots([alias, other])
    with pytest.raises(ValueError):
        mount_read_roots([ws / 'local'])

    def no_walk(*_):
        pytest.fail('mount setup traversed the pack')

    monkeypatch.setattr(os, 'scandir', no_walk)
    monkeypatch.setattr(os, 'listdir', no_walk)
    (canon / 'INDEX.md').touch()
    (canon / 'llms.txt').symlink_to(ws / 'local')
    assert mount_read_roots([alias, canon]) == (ReadMount(alias, canon, 'INDEX.md'),)
    (canon / 'llms.txt').unlink()
    os.mkfifo(canon / 'llms.txt')
    assert mount_read_roots([alias])[0].index == 'INDEX.md'
    (canon / 'llms.txt').unlink()
    (canon / 'llms.txt').touch()
    mounts = mount_read_roots([alias])
    assert mounts == (ReadMount(alias, canon, 'llms.txt'),)
    alias.unlink()
    alias.symlink_to(ws)
    (canon / 'llms.txt').unlink()
    frozen = Tools(db=store.db, workspace=ws, read_roots=mounts)
    assert frozen.read_roots[0] is mounts[0]
    assert 'reference' in call(frozen, 'read', file_path=str(alias / 'guide/page.md'))
    with pytest.raises(ValueError, match='overlap'):
        Tools(db=store.db, workspace=ws, read_roots=mounts, protected=[canon / 'guide'])


@pytest.mark.parametrize('mode', ['workspace-write', 'read-only', 'full-access', 'diskless', 'split'])
def test_all_views_read_canonical_paths_without_sweeping(repo, tmp_path, mode):
    store, ws, alias, canon = repo
    branch = store.create_root(ws)
    tree = store.tree_id(branch)
    permissions = mode if mode not in ('diskless', 'split') else 'workspace-write'
    if mode == 'split':
        ws = tmp_path / 'steward-split-child'
        ws.mkdir()
        snapshots.materialize(store.db, tree, ws)
    tools = Tools(db=store.db, workspace=None if mode == 'diskless' else ws, tree_id=tree,
                  read_roots=[alias], permissions=permissions)
    page = str(canon / 'guide/page.md')
    assert tools.read_cache_key('local') == 'local'
    with pytest.raises(ValueError, match='protected spill'):
        tools.read_cache_key(str(tools.spill_dir / 'x'))
    for root in ('~/current', str(canon), str(alias)):
        file = root + '/guide/page.md'
        assert tools.read_cache_key(file) == page
        assert '2: reference' in call(tools, 'read', file_path=file)
        assert call(tools, 'glob', pattern=root + '/**/*.md') == page
        assert call(tools, 'glob', path=root, pattern='guide/*.{md,txt}') == page
        for base in (file, root + '/guide'):
            assert call(tools, 'grep', pattern='ref.*nce', include='*.md', path=base, context=1) == (
                f'{page}-1- before\n{page}:2: reference\n{page}-3- after')
    for args in ({}, {'path': '.'}):
        assert call(tools, 'glob', **args) == 'local'
        assert call(tools, 'grep', pattern='reference', **args) == '(no matches)'
    assert 'not a file' in call(tools, 'read', file_path=str(alias))
    if mode == 'diskless':
        assert not tuple(worldline.read_paths([ToolCall('r', 'read', {'file_path': 'local'})], tools))


@pytest.mark.parametrize('mode', ['workspace-write', 'full-access'])
def test_denial_never_falls_back_to_host(repo, mode):
    store, ws, alias, canon = repo
    (canon / 'linked').symlink_to(ws, target_is_directory=True)
    (canon / 'file').symlink_to(ws / 'local')
    tools = Tools(db=store.db, workspace=ws, read_roots=[alias], permissions=mode)
    for raw, reason in ((alias / 'linked/local', 'symlink'), (alias / 'file', 'symlink'),
                        (alias / '../ws/local', 'escapes read-only mount'),
                        (alias / 'linked/../guide/page.md', 'symlink')):
        for name, args in [('read', {'file_path': str(raw)}), ('glob', {'path': str(raw)}),
                           ('glob', {'pattern': str(raw)}), ('grep', {'path': str(raw), 'pattern': '.'})]:
            assert reason in call(tools, name, **args)
        with pytest.raises(ValueError, match=reason):
            tools.read_cache_key(str(raw))
    # An ancestor's unbudgeted host walk must not enter the canonical mount.
    assert call(tools, 'glob', path=str(canon.parent)) == '(no matches)'
    assert call(tools, 'grep', path=str(canon.parent), pattern='reference') == '(no matches)'
    (ws / 'indirect').symlink_to(canon / 'guide')
    page = alias / 'guide/page.md'
    patches = [f'*** Delete File: {page}', f'*** Add File: {alias}/extra\n+hello',
               f'*** Update File: local\n*** Move to: {alias}/moved\n@@\n-workspace\n+updated']
    for patch in patches:
        assert 'cannot modify read-only mount' in call(tools, 'edit', patch=f'*** Begin Patch\n{patch}\n*** End Patch')
    assert 'cannot modify read-only mount' in call(tools, 'edit', file_path=str(page), old_string='before', new_string='x')
    assert 'cannot modify read-only mount' in call(tools, 'write', file_path=str(page), content='x')
    if mode == 'full-access':
        assert 'cannot modify read-only mount' in call(tools, 'write', file_path='indirect/page.md', content='x')
    assert page.read_text().startswith('before') and (ws / 'local').read_text() == 'workspace\n'


def test_off_bonsai(repo):
    store, ws, alias, canon = repo
    (ws / 'ref').symlink_to(canon)
    tree = snapshots.capture(store.db, ws)
    with closing(sqlite3.connect(store.path)) as db:
        before = db.execute('SELECT * FROM artifact_trees').fetchall()
        tools = Tools(db=store.db, workspace=ws, read_roots=[alias])
        assert call(tools, 'glob', path=str(alias)) == str(canon / 'guide/page.md')
        assert snapshots.capture(store.db, ws, base_tree_id=tree, protected=tools.protected) == tree
        assert snapshots.list_files(store.db, tree) == ['local']
        assert db.execute('SELECT * FROM artifact_trees').fetchall() == before


@pytest.mark.parametrize(('limit', 'reason'), [('MAX_MOUNT_ENTRIES', 'entry'), ('MAX_MOUNT_DEPTH', 'depth'),
                                               ('MAX_MOUNT_GREP_FILES', 'file'), ('MAX_MOUNT_GREP_BYTES', 'byte'),
                                               ('SOFT_SCAN_DEADLINE_S', 'deadline')])
def test_soft_scan_budgets_report_partial_without_fd_leaks(repo, monkeypatch, limit, reason):
    store, ws, alias, _ = repo
    tools = Tools(db=store.db, workspace=ws, read_roots=[alias])
    monkeypatch.setattr(mod, limit, 0)
    proc = Path('/proc/self/fd')
    before = len(list(proc.iterdir())) if proc.exists() else None
    for name in (('grep',) if 'GREP' in limit else ('glob', 'grep')):
        result = call(tools, name, path=str(alias), pattern='absent')
        assert result.startswith(f'(no matches; partial scan: {reason}') and 'narrow path or include' in result
    if before is not None:
        assert len(list(proc.iterdir())) == before


def test_scan_skips_non_text_and_links_and_reports_partial_hits(repo, monkeypatch):
    store, ws, alias, canon = repo
    tools = Tools(db=store.db, workspace=ws, read_roots=[alias])
    for name, data in [('bad', b'reference\xff'), ('binary', b'reference\0')]:
        (canon / name).write_bytes(data)
    (canon / 'link').symlink_to(ws / 'local')
    (canon / '.git').mkdir()
    (canon / '.git/no').write_text('reference')
    os.mkfifo(canon / 'fifo')
    page = str(canon / 'guide/page.md')
    assert set(call(tools, 'glob', path=str(alias)).splitlines()) == {str(canon / 'bad'), str(canon / 'binary'), page}
    assert call(tools, 'grep', path=str(alias), pattern='(?i)REFERENCE') == f'{page}:2: reference'
    monkeypatch.setattr(mod, 'MAX_MOUNT_GREP_FILES', 1)
    (canon / 'a').write_text('reference')
    result = call(tools, 'grep', path=str(alias), pattern='reference')
    assert result.startswith(f'{canon}/a:1: reference\n') and 'truncated; partial scan: file' in result


@pytest.mark.parametrize('name', ['glob', 'grep'])
def test_mount_scans_run_off_loop(repo, monkeypatch, name):
    store, ws, alias, _ = repo
    tools = Tools(db=store.db, workspace=ws, read_roots=[alias])
    fn = getattr(mod, '_scan_mount_' + name)
    assert 'db' not in inspect.signature(fn).parameters
    event_thread = threading.get_ident()
    release = threading.Event()

    async def exercise():
        started = asyncio.Event()
        event_loop = asyncio.get_running_loop()

        def slow(*args):
            assert threading.get_ident() != event_thread
            event_loop.call_soon_threadsafe(started.set)
            assert release.wait(2)
            return fn(*args)

        monkeypatch.setattr(mod, '_scan_mount_' + name, slow)
        inv = tools.invocation(name, {'path': str(alias), 'pattern': 'reference' if name == 'grep' else '*'}, 'scan')
        scan = asyncio.create_task(BatchRunner(1).run([inv.spec]))
        try:
            await asyncio.wait_for(started.wait(), 1)
            assert not scan.done()
        finally:
            release.set()
        assert 'guide/page.md' in inv.finish((await scan).records[0])

    asyncio.run(exercise())


def test_execution_policy_and_bash_wrapper(repo, monkeypatch):
    store, ws, alias, canon = repo
    bin_dir = canon / 'bin'
    bin_dir.mkdir()
    for name, output in [('bash', 'HIJACK'), ('probe', 'pack-bin')]:
        script = bin_dir / name
        script.write_text(f'#!/bin/sh\necho {output}\n')
        script.chmod(0o755)
    for bad in (alias, 'relative', ws / 'missing', ws / 'local', *(str(ws) + c for c in ':\r\n\0')):
        with pytest.raises(ValueError, match='path_prepend'):
            make_execution_policy(path_prepend=[bad])
    env = {'STEWARD_BASH_LOGIN': '0'}
    policy = make_execution_policy(read_roots=[alias], path_prepend=[bin_dir], env=env, context_notes=['a note'])
    env.clear()
    assert policy.env_dict() == {'STEWARD_BASH_LOGIN': '0'} and policy.context_notes == ('a note',)
    monkeypatch.setenv('STEWARD_READ_ROOTS_JSON', 'forged')
    monkeypatch.setenv('STEWARD_BASH_LOGIN', '1')
    tools = Tools(db=store.db, workspace=ws, **policy.tool_options())
    command = 'probe; printf "%s\\n" "$STEWARD_READ_ROOTS_JSON"'
    argv = tools.invocation('bash', {'command': command}, 'inspect').spec.argv
    assert argv[4:6] == ['bash', '-c'] and argv[6].startswith('exec </dev/null >"$1" 2>&1;') and argv[-1] == str(bin_dir)
    assert call(tools, 'bash', command=command) == f'pack-bin\n{json.dumps([str(canon)])}\n[exit code: 0]'
    empty = Tools(db=store.db, workspace=ws, env={'STEWARD_READ_ROOTS_JSON': 'also forged'})
    inv = empty.invocation('bash', {'command': 'true'}, 'empty')
    assert inv.spec.argv[5] == '-lc' and 'STEWARD_READ_ROOTS_JSON' not in inv.spec.env


def test_policy_overrides_login_path_and_scoped_reads(repo, monkeypatch):
    store, ws, alias, canon = repo
    monkeypatch.delenv('PACK', raising=False)
    monkeypatch.setenv('OPENAI_API_KEY', 'parent-only')
    monkeypatch.setenv('STEWARD_BASH_LOGIN', '1')
    script = canon / 'pack-check'
    script.write_text('#!/bin/sh\necho "$PACK"\n')
    script.chmod(0o755)
    policy = make_execution_policy(read_roots=[alias], path_prepend=[canon], env={'PACK': 'base', 'KEEP': 'yes'})
    tools = Tools(db=store.db, workspace=ws, policy=policy, env={'PACK': 'merged'}, context_notes=('note',))
    assert tools.policy.env_dict() == tools.env == {'PACK': 'merged', 'KEEP': 'yes'}
    assert tools.policy.context_notes == tools.context_notes == ('note',)
    env = tools.subprocess_env(overrides={'PACK': 'child', 'PATH': '/usr/bin'})
    assert (env['PACK'], env['PATH']) == ('child', f'{canon}:/usr/bin')
    assert 'OPENAI_API_KEY' not in env and 'PACK' not in os.environ
    assert tools.subprocess_env(prepend_path=False)['PATH'] == os.environ['PATH']
    assert call(tools, 'bash', command='pack-check') == 'merged\n[exit code: 0]'

    page = str(alias / 'guide/page.md')
    assert tools.resolve_read_path(page, mounts_only=True) == canon / 'guide/page.md'
    with tools.open_readable(page, mounts_only=True) as stream:
        assert stream.readline() == b'before\n'
    with tools.open_readable('local') as stream:
        assert stream.read() == b'workspace\n'
    with pytest.raises(ValueError), tools.open_readable('local', mounts_only=True):
        pytest.fail('workspace is not a mount')
    (ws / 'link').symlink_to(script)
    (canon / 'link').symlink_to(ws / 'local')
    for raw in ('link', str(alias / 'link'), str(store.path), '../unmounted'):
        with pytest.raises(ValueError):
            tools.resolve_read_path(raw)
    os.mkfifo(canon / 'fifo')
    with pytest.raises(ValueError, match='regular file'), tools.open_readable(str(alias / 'fifo')):
        pytest.fail('not a regular file')

    # Swap the leaf *after* resolution: only the descriptor open can reject this.
    target = canon / 'guide/page.md'
    target.unlink()
    target.symlink_to(ws / 'local')
    monkeypatch.setattr(tools, 'resolve_read_path', lambda *a, **kw: target)
    with pytest.raises(OSError), tools.open_readable(page, mounts_only=True):
        pytest.fail('followed symlink')


def test_exclusions_follow_root_turn_split_race_and_offline_undo(repo):
    _, ws, alias, _ = repo
    for bad in ('', '.', '..', 'x/../y', '/absolute', 'a\0b', r'..\bad'):
        with pytest.raises(ValueError):
            ExecutionPolicy(workspace_exclusions=(bad,))
    policy = make_execution_policy(read_roots=[alias], workspace_exclusions=['./tmp_steward/', 'work/queue'])
    assert policy.workspace_exclusions == ('tmp_steward', 'work/queue')
    views = []

    def scratch(root):
        for directory in policy.protected_for(root):
            directory.mkdir(parents=True, exist_ok=True)
            (directory / 'private').write_text('not an artifact')

    def factory(**kwargs):
        assert kwargs['policy'] is policy and 'protected' not in kwargs
        tools = Tools(**kwargs)
        assert policy.protected_for(tools.workspace) <= tools.protected
        if tools.workspace != ws:
            assert policy.protected_for(ws).isdisjoint(tools.protected)
            assert not (tools.workspace / 'tmp_steward').exists()
            scratch(tools.workspace)
        views.append(tools.workspace)
        return tools

    class Model:
        turns = 0

        async def complete(self, messages, tools, branch_id):
            if branch_id == trunk:
                self.turns += 1
                if self.turns == 2:
                    return ModelReply(text='STEWARD_SPLIT: ["first", "second"]')
                if self.turns > 2:
                    return ModelReply(text='done')
            elif messages[-1]['role'] == 'tool':
                return ModelReply(text='done')
            return ModelReply(tool_calls=[ToolCall('w', 'write', {'file_path': branch_id, 'content': 'ok'})])

    scratch(ws)
    with session.open_session(cwd=ws, policy=policy) as handle:
        store, trunk = handle.store, handle.branch_id
        assert snapshots.list_files(store.db, handle.entry['base_tree']) == ['local']
        options = dict(tools_factory=factory, model_factory=lambda *_: Model())
        result = asyncio.run(session.execute_turn(handle, 'split', {'explicit_split': True}, None, **options))
        assert result.state == 'COMPLETE' and len(result.files_changed) == 3
        race = asyncio.run(session.run_race(handle, 'race', {}, strategies=['a', 'b'], **options))
        assert race.materialized and len(views) == 5
        assert len(set(views)) == 5
        # Include intermediate user/step trees, not just the final merged head.
        trees = {n['tree_id'] for b in store.branches() for n in store.raw_chain(b.branch_id)}
        for tree in trees:
            assert not any('private' in name for name in snapshots.list_files(store.db, tree))

    with session.open_existing(cwd=ws) as handle:
        store = handle.store
        assert handle.policy.workspace_exclusions == policy.workspace_exclusions and not handle.policy.read_roots
        for _ in range(2):
            branch, _ = session.undo_in_store(store, handle.branch_id, handle.entry, None, ws)
            handle.branch_id = branch
            assert not any('private' in name for name in snapshots.list_files(store.db, store.tree_id(branch)))
        assert snapshots.list_files(store.db, store.tree_id(branch)) == ['local']
        assert (ws / 'tmp_steward/private').read_text() == 'not an artifact'


def test_acp_policy_survives_pack_resolution_and_no_delta_undo(repo):
    _, ws, _, _ = repo
    (ws / 'scratch').write_text('excluded')
    policy = ExecutionPolicy(workspace_exclusions=('scratch',))
    server = acp._Server(cli._parser().parse_args(['acp', '--model', 'test']), lambda _: None, policy=policy)
    live, _ = server.open_session({'cwd': str(ws)}, 'session/new')

    class Model:
        async def complete(self, messages, tools, branch_id):
            return ModelReply(text='done')

    try:
        branch = live.store.branch(live.branch_id)
        assert live.policy == policy and snapshots.list_files(live.store.db, branch.tree_id) == ['local']
        result = asyncio.run(server.run_turn(live, 'inspect', [], branch, Model(), BatchRunner(1)))
        assert result.tree_id == branch.tree_id
        assert server.undo(live, {})['treeId'] == branch.tree_id
    finally:
        asyncio.run(server.close(live))


def test_read_only_probe_precedes_acp_dispatch(repo):
    store, ws, _, _ = repo
    tools = acp.AcpTools(db=store.db, workspace=ws, dsbot=object(), read_only_probe=True,
                         authorizer=lambda *_: pytest.fail('requested approval'))
    for name in ('dsbot_list_tools', 'dsbot_call_tool', 'bash', 'edit', 'write', 'custom'):
        assert call(tools, name) == 'Error: read-only probe worldline; only read, glob, and grep are allowed.'
    assert not tools.has_verifier() and not tools.mutates_state('write')
    assert tools.extract_receipt(ToolCall('b', 'bash', {'command': 'true'}), '[exit code: 0]') is None


class ChipTools(Tools):
    def has_verifier(self):
        return True  # No bash in allowed.

    def is_exclusive(self, name):
        return name in ('check', 'program')

    def mutates_state(self, name):
        return name == 'program'

    def extract_receipt(self, call, text):
        rc = context.exit_code(text)
        if call.name == 'check' and rc is not None:
            return call.arguments['target'], rc
        return None

    def _dispatch(self, name, arguments):
        if name == 'program':
            return self._write({'file_path': 'local', 'content': 'new state'})
        if name == 'check' and arguments['target'] == 'chip':
            return '[exit code: 0]'
        return 'Error: denied'


def test_downstream_verification_on_either_side_of_mutation(repo):
    store, ws, _, _ = repo
    wire = [mod._definition(name, name, {'target': {'type': 'string'}}, ['target']) for name in ('check', 'program')]
    tools = ChipTools(db=store.db, workspace=ws, allowed=['check', 'program'], verification_commands=['chip'], wire_definitions=wire)
    branch = store.create_root(ws)
    initial = store.tree_id(branch)
    store.append_user(branch, 'Program the chip.')
    replies = iter([ModelReply(tool_calls=[ToolCall('no', 'check', {'target': 'denied'}),
                                           ToolCall('before', 'check', {'target': 'chip'}),
                                           ToolCall('edit', 'program', {'target': 'chip'})]),
                    ModelReply(text='Done.'), ModelReply(tool_calls=[ToolCall('after', 'check', {'target': 'chip'})]),
                    ModelReply(text='Verified.')])
    requests = []

    class Model:
        async def complete(self, messages, tools=None, **kwargs):
            assert tools == wire
            requests.append(messages)
            return next(replies)

    result = asyncio.run(loop.run_branch(store, branch, Model(), tools, BatchRunner(1), max_steps=6))
    assert result.state == 'COMPLETE' and result.text == 'Verified.' and result.error is None
    assert 'chip' in requests[2][-1]['content']  # Earlier receipt didn't satisfy the changed tree.
    assert initial != result.tree_id
    assert [(r['command'], r['exit_code'], r['tree_id']) for r in store.receipts(branch)] == [
        ('chip', 0, initial), ('chip', 0, result.tree_id)]


def test_policy_and_factory_follow_forks(repo, tmp_path):
    store, ws, alias, canon = repo
    branch = store.create_root(ws)
    head = store.branch(branch).head_id
    policy = make_execution_policy(read_roots=[alias], path_prepend=[canon], env={'PACK': 'yes'})
    checks = ('true',)
    views = []

    def factory(**kwargs):
        tools = Tools(**kwargs)
        assert tools.read_roots == policy.read_roots and tools.path_prepend == (canon,) and tools.env == {'PACK': 'yes'}
        views.append(tools)
        return tools

    class Model:
        split = False

        async def complete(self, messages, tools, branch_id):
            if branch_id == branch and not self.split:
                self.split = True
                return ModelReply(text='STEWARD_SPLIT: ["map source", "inspect tests"]')
            return ModelReply(text='VERDICT: APPROVED')

    options = dict(policy=policy, tools_factory=factory)
    handle = session.SessionHandle(store, branch, {}, ws)
    model = Model()
    result = asyncio.run(session.execute_turn(handle, 'Investigate.', {'explicit_split': True, 'verification_commands': checks},
                                              None, model_factory=lambda *_: model, **options))
    assert result.state == 'COMPLETE'
    trunk, *children = views
    assert trunk.workspace == ws and trunk.verification_commands == checks
    assert len(children) == 2 and all(t.workspace != ws and t.verification_commands == () for t in children)
    views.clear()
    runner = BatchRunner(2)
    asyncio.run(workflows.speculative_race(store, head, 'Compare.', model, runner, recon_steps=1,
                                           workspaces=[tmp_path / 'a', tmp_path / 'b'], verification_commands=checks, **options))
    recon, *candidates = views
    assert recon.workspace is None and recon.read_only_probe
    assert len(candidates) == 2 and all(t.workspace and not t.read_only_probe and t.verification_commands == checks for t in candidates)
    views.clear()
    asyncio.run(workflows.run_probe(store, head, 'Inspect.', model, runner, **options))
    baseline = store.tree_id(branch)
    (ws / 'local').write_text('revision')
    candidate = store.append_user(branch, 'Review.', tree_id=snapshots.capture(store.db, ws))
    asyncio.run(workflows.blind_review(store, candidate, 'Inspect.', model, runner, baseline_tree=baseline, **options))
    assert len(views) == 2 and all(t.workspace is None and t.read_only_probe for t in views)


@pytest.mark.parametrize('use_live_tree', [False, True], ids=['fork', 'materialize'])
def test_race_preflights_all_candidates(repo, tmp_path, use_live_tree):
    store, ws, alias, canon = repo
    branch = store.create_root(ws)
    head = store.branch(branch).head_id
    (ws / 'local').write_text('live revision')
    base = snapshots.capture(store.db, ws) if use_live_tree else None
    paths = [tmp_path / 'valid', canon / 'candidate']
    with pytest.raises(ValueError, match='read-only mount overlaps workspace'):
        asyncio.run(workflows.speculative_race(store, head, 'Compare.', None, BatchRunner(2),
                                               workspaces=paths, base_tree=base,
                                               policy=make_execution_policy(read_roots=[alias])))
    assert not any(path.exists() for path in paths)
    assert len(store.branches()) == 1


@pytest.mark.parametrize('via_acp', [False, True], ids=['session', 'acp'])
def test_race_rejects_trunk_overlap_before_capture(repo, monkeypatch, via_acp):
    _, ws, _, _ = repo
    with session.open_session(cwd=ws) as handle:
        pack = ws / 'pack'
        pack.mkdir()
        policy = make_execution_policy(read_roots=[pack])
        monkeypatch.setattr(snapshots, 'capture', lambda *_a, **_kw: pytest.fail('captured overlapping trunk'))
        if via_acp:
            server = acp._Server(None, None, policy=policy)
            live = acp._Session(handle.store, ws, handle.entry, None, {'permissions': 'workspace-write'}, '', (), None)
            race = server.race(live, {'prompt': 'Compare.'})
        else:
            race = session.run_race(handle, 'Compare.', {}, strategies=['a', 'b'], policy=policy)
        with pytest.raises(ValueError, match='read-only mount overlaps workspace'):
            asyncio.run(race)


def test_physical_read_only_probe_cannot_split(repo):
    store, ws, _, _ = repo
    branch = store.create_root(ws)
    store.append_user(branch, 'Investigate.')
    tools = Tools(db=store.db, workspace=ws, read_only_probe=True)
    turn = worldline.SplitTurn(branch, explicit_split=True)

    class Model:
        async def complete(self, messages, tools, branch_id):
            return ModelReply(text='STEWARD_SPLIT: ["map source", "inspect tests"]')

    result = asyncio.run(loop.run_branch(store, branch, Model(), tools, BatchRunner(2), turn=turn))
    assert result.state == 'COMPLETE'
    assert not turn.offered and len(store.branches()) == 1
