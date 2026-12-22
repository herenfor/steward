"""Phase 25 snapshot preflight and blind-review evidence coverage regressions."""
import asyncio
import time

import pytest

from agent_runtime.batch import BatchRunner
from steward import config, snapshots, workflows
from steward.dag import Store
from steward.llm import ModelReply, ToolCall
from steward.paths import make_execution_policy
from steward.tools import Write
from test_acp import blocks, install_replies, server, workspace  # noqa: F401


def test_workspace_snapshot_budget_aborts_before_storing_and_ignores_toolchains(tmp_path, monkeypatch):
    monkeypatch.setenv('STEWARD_HOME', str(tmp_path / 'state'))
    monkeypatch.setenv('STEWARD_MAX_WORKSPACE_FILES', '25')
    monkeypatch.delenv('STEWARD_MAX_WORKSPACE_INLINE_BYTES', raising=False)
    root = tmp_path / 'large-workspace'
    root.mkdir()
    for index in range(40):
        (root / f'{index:02}.txt').write_text(f'file {index}\n')

    with Store(tmp_path / 'budget.db') as store:
        before = snapshots.tree_stats(store.db)
        started = time.perf_counter()
        with pytest.raises(ValueError, match='^workspace snapshot budget exceeded:') as error:
            snapshots.capture(store.db, root)
        elapsed = time.perf_counter() - started
        assert elapsed < 2.0
        assert 'directory' in str(error.value) and '26 non-ignored files' in str(error.value)
        after = snapshots.tree_stats(store.db)
        assert after['trees'] == before['trees']
        assert after['blobs'] == before['blobs']
        assert after['stat_cache_rows'] == before['stat_cache_rows']

        for path in root.glob('*.txt'):
            path.unlink()
        (root / '.pnpm-store' / 'package').mkdir(parents=True)
        (root / '.pnpm-store' / 'package' / 'cache').write_text('ignored')
        (root / '.android-toolchain' / 'sdk').mkdir(parents=True)
        (root / '.android-toolchain' / 'sdk' / 'image').write_text('ignored')
        (root / 'kept.txt').write_text('included')
        tree = snapshots.capture(store.db, root)
        assert snapshots.list_files(store.db, tree) == ['kept.txt']


@pytest.mark.parametrize('path', [
    '.cargo/config.toml', 'pkg/.pnpm-store/index', '.android-toolchain/sdk/version',
    '.npm-cache/index', 'pkg/.rustup/settings.toml',
])
def test_recapture_preserves_tracked_files_under_default_exclusions(tmp_path, workspace, path):
    tracked = workspace / path
    tracked.parent.mkdir(parents=True)
    tracked.write_text('original')
    rules = workspace / '.stewardignore'
    rules.write_text(f'!{path}\n')
    with Store(tmp_path / 'recapture.db') as store:
        base = snapshots.capture(store.db, workspace)
        assert path in snapshots.list_files(store.db, base)

        rules.unlink()
        tracked.with_name('untracked').write_text('ignored')
        current = snapshots.capture(store.db, workspace, base_tree_id=base)
        assert snapshots.changed_files(store.db, base, current) == ['.stewardignore']

        tracked.write_text('updated')
        updated = snapshots.capture(store.db, workspace, base_tree_id=current)
        assert snapshots.read_text(store.db, updated, path) == 'updated'


def test_acp_status_keeps_exploratory_failure_as_receipt_not_verification(workspace, monkeypatch):
    command = 'exit 128'
    install_replies(monkeypatch,
                    ModelReply(tool_calls=[ToolCall('explore', 'bash', {'command': command})]),
                    ModelReply(text='Exploration finished.'))

    async def exercise():
        async with server() as wire:
            sid = await wire.new(workspace)
            await wire.call('session/set_mode', sessionId=sid, modeId='bypass')
            await wire.prompt(sid, 'Explore without configured verification checks.')
            status = await wire.call('_steward/status', sessionId=sid)
            assert status['verification'] == {
                'commands': [], 'status': 'not_configured', 'locked': False, 'exitCode': None,
            }
            receipt, = status['receipts']
            assert receipt['command'] == command and receipt['exit_code'] == 128

    asyncio.run(exercise())


def test_required_checks_survive_recent_receipt_limit_and_respect_write_barrier(tmp_path, workspace):
    with Store(tmp_path / 'checks.db') as store:
        branch = store.create_root(workspace)
        tree = store.tree_id(branch)
        node = store.append_user(branch, 'check')
        store.require_verification(branch, tree, ('test A', 'test B', 'test C'))
        store.record_receipt(branch, node, 'test A', 0, tree, 'ok')
        store.record_receipt(branch, node, 'test B', 1, tree, 'failed')
        for i in range(12):
            store.record_receipt(branch, node, f'incidental {i}', 1, tree, '')
        summary = workflows._review_receipt_summary(store, branch, store.raw_chain(branch), tree)
        required, recent = summary.split('Current-tree command receipts')
        assert '"test A": "PASSED"' in required and '"test B": "FAILED"' in required
        assert '"test C": "MISSING"' in required and 'latest 12 of 14' in recent and 'test A' not in recent
        store.append_node(branch, [{'role': 'context', 'content': 'external write', 'external_write_after': 0}])
        summary = workflows._review_receipt_summary(store, branch, store.raw_chain(branch), tree)
        assert 'Required checks on current tree: MISSING' in summary and '"test A": "MISSING"' in summary


def test_blind_review_bundle_exposes_snapshot_mounts_receipts_and_effects(tmp_path, workspace):
    readonly = tmp_path / 'reference'
    writable = tmp_path / 'mounted-worktree'
    readonly.mkdir()
    writable.mkdir()
    mounted_file = writable / 'migration.py'
    mounted_file.write_text('MIGRATION = "ready"\n')
    policy = make_execution_policy(read_roots=[readonly], write_roots=[writable])

    class Reviewer:
        def __init__(self):
            self.first_messages = None
            self.mounted_content = None
            self.calls = 0

        async def complete(self, messages, tools, branch_id):
            self.calls += 1
            if self.calls == 1:
                self.first_messages = messages
                initial = messages[-1]['content']
                assert f'Snapshot workspace root: {workspace}' in initial
                assert f'read-only: {readonly}' in initial
                assert f'writable: {writable}' in initial
                assert 'Verification contract:' in initial and '"pytest -q"' in initial
                assert 'Required checks on current tree: PASSED' in initial
                assert 'Diff complete: yes' in initial and 'No tool call is required' in initial
                assert 'pytest -q | 0 | yes' in initial
                assert 'external_files_changed' in initial
                assert str(mounted_file) in initial and 'write migrated worktree' in initial
                assert len([message for message in messages if message['role'] == 'user']) == 1
                assert 'author-only reasoning' not in str(messages)
                return ModelReply(tool_calls=[ToolCall(
                    'inspect-mounted', 'read', {'file_path': str(mounted_file)})])
            self.mounted_content = messages[-1]['content']
            return ModelReply(text='VERDICT: APPROVED\nThe mounted migration is present and consistent.')

    with Store(tmp_path / 'review.db') as store:
        branch = store.create_root(workspace)
        base_tree = store.tree_id(branch)
        store.require_verification(branch, base_tree, ('pytest -q',))
        store.append_user(branch, 'Move the migration into the mounted worktree.')
        (workspace / 'note.txt').write_text('primary workspace changed\n')
        candidate_tree = snapshots.capture(store.db, workspace, base_tree_id=base_tree)
        author_node = store.append_node(
            branch, [{'role': 'assistant', 'content': 'author-only reasoning'}], tree_id=candidate_tree)
        store.record_receipt(branch, author_node, 'pytest -q', 0, candidate_tree, 'ok')
        operation = {
            'operation_id': 'mounted-write-1', 'effect_id': 'mounted-write-1', 'tool': 'write',
            'title': 'write migrated worktree', 'writes': int(Write.EXTERNAL),
            'edited_paths': [str(mounted_file)],
        }
        candidate_head = store.append_node(
            branch, [{'role': 'tool', 'content': 'mounted write completed', '_steward_effect': operation}],
            tree_id=candidate_tree)
        model = Reviewer()
        result = asyncio.run(workflows.blind_review(
            store, candidate_head, 'Move the migration into the mounted worktree.', model,
            BatchRunner(1), baseline_tree=base_tree, policy=policy, snapshot_root=workspace,
            spill_dir=tmp_path / 'spill'))

    assert result.verdict == 'APPROVED' and result.coverage_complete is False
    assert model.calls == 2 and 'MIGRATION = "ready"' in model.mounted_content


def test_blind_review_off_bonsai_only_effect_is_incomplete_coverage(tmp_path, workspace):
    writable = tmp_path / 'mounted-worktree'
    writable.mkdir()
    mounted_file = writable / 'migration.py'
    mounted_file.write_text('MIGRATION = "ready"\n')
    policy = make_execution_policy(write_roots=[writable])

    with Store(tmp_path / 'incomplete.db') as store:
        branch = store.create_root(workspace)
        base_tree = store.tree_id(branch)
        operation = {
            'operation_id': 'mounted-write-2', 'effect_id': 'mounted-write-2', 'tool': 'write',
            'title': 'write migrated worktree', 'writes': int(Write.EXTERNAL),
            'edited_paths': [str(mounted_file)],
        }
        head = store.append_node(
            branch, [{'role': 'tool', 'content': 'mounted write completed', '_steward_effect': operation}],
            tree_id=base_tree)
        result = asyncio.run(workflows.blind_review(
            store, head, 'Inspect the migration.', None, BatchRunner(1), baseline_tree=base_tree,
            policy=policy, snapshot_root=workspace))

    assert result.verdict == 'INCOMPLETE_COVERAGE'
    assert result.coverage_complete is False and result.skipped
    assert 'outside that root' in result.reason and 'human/host verification' in result.reason


def test_acp_review_returns_incomplete_coverage_for_off_bonsai_only_changes(tmp_path, workspace):
    async def exercise():
        async with server() as wire:
            sid = await wire.new(workspace)
            with Store(config.session_db_path(sid)) as store:
                branch = store.branch(config.lookup_session(workspace)['branch_id']).branch_id
                store.append_user(branch, 'Inspect the mounted migration.')
                operation = {
                    'operation_id': 'mounted-write-api', 'effect_id': 'mounted-write-api', 'tool': 'write',
                    'title': 'write mounted migration', 'writes': int(Write.EXTERNAL),
                    'edited_paths': [str(tmp_path / 'external' / 'migration.py')],
                }
                store.append_node(
                    branch, [{'role': 'tool', 'content': 'mounted write completed', '_steward_effect': operation}],
                    tree_id=store.tree_id(branch))
            review = await wire.call('_steward/review', sessionId=sid)
            assert review['verdict'] == 'INCOMPLETE_COVERAGE'
            assert review['coverageComplete'] is False and review['steps'] == 0

    asyncio.run(exercise())
