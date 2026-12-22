"""Bounded snapshot inspection and ACP polling costs at the bridge boundary."""
import asyncio
import threading
import time
from collections import defaultdict

import pytest

from agent_runtime.batch import BatchRunner
from steward import config, context, snapshots, workflows
from steward.bridge import KernelBridge
from steward.dag import Store
from steward.llm import ModelReply
from test_acp import server, workspace  # noqa: F401
from test_v2_kernel import ScriptedModel


@pytest.fixture
def calls(monkeypatch):
    operations = defaultdict(list)
    request = KernelBridge.request

    def record(db, op, **params):
        operations[op].append((db, threading.get_ident(), params))
        return request(db, op, **params)

    monkeypatch.setattr(KernelBridge, 'request', record)
    return operations


def test_lightweight_status_skips_all_patches_for_1000_files(workspace, calls):
    async def exercise():
        async with server() as wire:
            sid = await wire.new(workspace)
            root = await wire.call('_steward/status', sessionId=sid)
            files = [f'file-{i:04}.txt' for i in range(1000)]
            for path in files:
                (workspace / path).write_text('new\n')
            with Store(config.session_db_path(sid)) as store:
                tree = snapshots.capture(store.db, workspace, base_tree_id=root['treeId'])
                store.append_user(root['branchId'], 'added files', tree_id=tree)
                calls.clear()
                start = time.perf_counter()
                status = await wire.call('_steward/status', sessionId=sid, includeDiff=False)
                assert time.perf_counter() - start < 0.5
                assert status['filesChanged'] == files and 'diff' not in status
                assert status['blastRadius'] == 'changed_files=1000: ' + ', '.join(files[:24]) + ', ... (+976 more)'
                for op in ('changed_files', 'raw_chain', 'receipts'):
                    assert len(calls[op]) == 1
                assert context.tree_blast_radius(store, root['treeId'], tree) == status['blastRadius']
                assert not calls['file_diff'] and not calls['tree_diff'] and not calls['diff_batch']

    asyncio.run(exercise())


def test_status_bounded_selected_and_exact_diffs_use_independent_readers(workspace, calls):
    async def exercise():
        async with server() as wire:
            sid = await wire.new(workspace)
            root = await wire.call('_steward/status', sessionId=sid)
            base = root['treeId']
            (workspace / 'note.txt').write_text('changed\n')
            (workspace / 'other.txt').write_text('猫' * 5000 + '\n')
            with Store(config.session_db_path(sid)) as store:
                tree = snapshots.capture(store.db, workspace, base_tree_id=base)
                store.append_user(root['branchId'], 'changed files', tree_id=tree)
                full = snapshots.tree_diff(store.db, base, tree)
                single = snapshots.file_diff(store.db, base, tree, 'note.txt')

            calls.clear()
            summary = await wire.call('_steward/status', sessionId=sid)
            assert summary['blastRadius'] == 'changed_files=2 (+2/-1): note.txt (+1/-1), other.txt (+1/-0)'
            (_, _, limits), = calls['diff_batch']
            assert limits['max_files'] == 32 and limits['max_file_bytes'] == 65536
            calls.clear()
            params = dict(sessionId=sid, includeDiff=True)
            bounded = await wire.call('_steward/status', **params, maxDiffBytes=8192)
            assert bounded['diffTruncated'] is True
            assert bounded['diff'] == full.encode()[:8192].decode(errors='ignore')
            selected = await wire.call('_session/status', **params, diffPaths=['./note.txt'])
            assert selected['filesChanged'] == ['note.txt', 'other.txt']
            assert selected['diff'] == single and selected['diffTruncated'] is False
            assert len(calls['diff_batch']) == 2 and not calls['changed_files']
            both = await wire.call('_steward/status', **params, diffPaths=['other.txt'], maxDiffBytes=8192)
            assert both['diffTruncated'] is True and 'note.txt' not in both['diff']
            assert len(both['diff'].encode()) <= 8192
            exact = await wire.call('_steward/status', **params)
            assert exact['diff'] == full and exact['diffTruncated'] is False
            assert len(calls['tree_diff']) == 1 and not calls['file_diff']
            session_db = calls['raw_chain'][0][0]
            for db, thread, _ in calls['diff_batch'] + calls['tree_diff'] + calls['changed_files']:
                assert thread != threading.get_ident()
                assert db is not session_db and '--read-only' in db._process.args

            for value in (0, -1, True, 1.5, '8192', None):
                await wire.invalid('_steward/status', **params, maxDiffBytes=value)
            for paths in ('note.txt', [1], [''], ['/note.txt'], ['../note.txt'], None):
                await wire.invalid('_session/status', **params, diffPaths=paths)

    asyncio.run(exercise())


def test_diff_batch_targets_zero_limits_and_utf8_boundaries(workspace, tmp_path, calls):
    with Store(tmp_path / 'diff.db') as store:
        base = snapshots.capture(store.db, workspace)
        (workspace / 'a').write_text('猫\n')
        (workspace / 'b').write_text('second\n')
        head = snapshots.capture(store.db, workspace, base_tree_id=base)
        args = (store.db, base, head)
        paths = ['./b', 'note.txt', 'missing', 'a']
        batch = snapshots.diff_batch(*args, paths=paths)
        assert batch['changed_files'] == ['a', 'b'] and not batch['truncated']
        assert [e['path'] for e in batch['entries']] == ['b', 'a']
        one = snapshots.diff_batch(*args, paths=paths, max_files=1)
        assert one['entries'] == batch['entries'][:1] and one['truncated']
        for limit in ({'max_bytes': 0}, {'max_files': 0}):
            assert snapshots.diff_batch(*args, **limit) == {'changed_files': ['a', 'b'], 'entries': [], 'truncated': True}
            assert not snapshots.diff_batch(*args, paths=['note.txt'], **limit)['truncated']
        patch = batch['entries'][1]['diff']
        prefix = patch.partition('猫')[0]
        clipped = snapshots.diff_batch(*args, max_file_bytes=len(prefix.encode()) + 1)
        assert clipped['entries'][0] == {'path': 'a', 'diff': prefix, 'truncated': True}
        assert not clipped['truncated']
        total = snapshots.diff_batch(*args, max_bytes=len(prefix.encode()) + 1)
        assert total['truncated'] and [e['diff'] for e in total['entries']] == [prefix]
        exact = snapshots.diff_batch(*args, paths=['a'], max_files=1, max_bytes=len(patch.encode()))
        assert not exact['truncated'] and exact['entries'] == batch['entries'][1:]
        calls.clear()
        assert context._diffs(store, base, head) == {e['path']: e['diff'] for e in batch['entries']}
        assert len(calls['diff_batch']) == 1 and not calls['file_diff'] and not calls['changed_files']


def test_diff_batch_giant_lockfile_stub(workspace, tmp_path):
    lock = workspace / 'deps.lock'
    with Store(tmp_path / 'lock.db') as store:
        lock.write_bytes(b'old dependency\n' * 45000)
        before = lock.stat().st_size
        base = snapshots.capture(store.db, workspace)
        lock.write_bytes(b'new dependency\n' * 46000)
        after = lock.stat().st_size
        head = snapshots.capture(store.db, workspace, base_tree_id=base)
        start = time.perf_counter()
        batch = snapshots.diff_batch(store.db, base, head, max_file_bytes=65536)
        assert time.perf_counter() - start < 0.5
        stub = (f'--- base/deps.lock\n+++ head/deps.lock\n... [large file diff omitted '
                f'({before} -> {after} bytes); read file directly if needed]\n')
        assert batch['entries'] == [{'path': 'deps.lock', 'diff': stub, 'truncated': True}]
        assert not batch['truncated']
        lock.write_bytes(b'x' * (2 * 1024 * 1024 + 1))
        external = snapshots.capture(store.db, workspace, base_tree_id=head)
        batch = snapshots.diff_batch(store.db, head, external, max_file_bytes=65536)
        entry, = batch['entries']
        assert entry['diff'].startswith('External file head/deps.lock changed') and not entry['truncated']


@pytest.mark.parametrize('count, char', [(8, 'x'), (6, 'x'), (6, '猫')])
def test_blind_review_batches_and_preserves_truncation_notices(workspace, tmp_path, calls, count, char):
    with Store(tmp_path / 'review.db') as store:
        branch = store.create_root(workspace)
        base = store.tree_id(branch)
        # Six capped patches fill the batch before any file notices are added.
        content = char * (21_000 // len(char.encode()))
        for i in range(count):
            (workspace / f'{i}.txt').write_text(content, encoding='utf-8')
        tree = snapshots.capture(store.db, workspace, base_tree_id=base)
        head = store.append_user(branch, 'change files', tree_id=tree)
        model = ScriptedModel([ModelReply(text='VERDICT: APPROVED\nChecked.')])
        calls.clear()
        review = asyncio.run(workflows.blind_review(store, head, 'review files', model, BatchRunner(1),
                                                    baseline_tree=base, spill_dir=tmp_path / 'spill'))
        assert review.verdict == 'APPROVED'
        (_, _, limits), = calls['diff_batch']
        assert limits['max_bytes'] == workflows.MAX_REVIEW_DIFF_BYTES
        assert limits['max_file_bytes'] == workflows.MAX_REVIEW_FILE_DIFF_BYTES
        assert not calls['file_diff'] and not calls['changed_files']
        prompt = next(m['content'] for m in model.calls[0] if m['role'] == 'user')
        assert f'Changed files ({count})' in prompt and f'{count - 1}.txt' in prompt
        assert 'Diff complete: no; truncated: ' + ', '.join(f'{i}.txt' for i in range(count)) in prompt
        diff = prompt.split('Candidate unified diff:\n', 1)[1].rsplit('\n\n', 1)[0]
        assert '... [file diff truncated; use read on 0.txt if needed]' in diff
        assert diff.endswith('\n... [diff truncated at 120 KB]\n')
        assert len(diff.encode('utf-8')) <= workflows.MAX_REVIEW_DIFF_BYTES
        assert '\ufffd' not in diff
