"""Snapshot-only lexical evidence and the blind review projection."""
import asyncio
import base64
import hashlib
import shutil
from pathlib import Path
from unittest.mock import Mock

import pytest

from agent_runtime.batch import BatchRunner
from steward import Store, context, snapshots
from steward.bridge import KernelBridge
from steward.llm import ModelReply, ToolCall
from steward.workflows import blind_review


@pytest.fixture(autouse=True)
def release_bridge(monkeypatch):
    # As in test_merge_trees, exercise this worktree, not an older installed kernel.
    binary = Path(__file__).resolve().parents[1] / 'target/release/steward-kernel-bridge'
    monkeypatch.setenv('STEWARD_KERNEL_BIN', str(binary))


@pytest.mark.parametrize('pooled', [False, True])
def test_missing_blobs(tmp_path, pooled):
    path = tmp_path / 'session.db'
    pool = tmp_path / 'pool.db' if pooled else None
    data = b'stored' * 2000
    sha = hashlib.sha256(data).hexdigest()
    missing = ['f' * 64, 'a' * 64]
    with KernelBridge(path, blob_pool=pool) as db:
        assert db.request('missing_blobs', sha256=[]) == {'missing': []}
        assert db.request('missing_blobs', sha256=[sha, sha])['missing'] == [sha]
        assert db.request('put_blob', data_b64=base64.b64encode(data).decode())['sha256'] == sha
        for bad in ['!', 'x' * 64, '0' * 63, 'a' * 65, '0' * 63 + '\0']:
            with pytest.raises(ValueError, match='SHA-256'):
                db.request('missing_blobs', sha256=[sha, bad])
        with pytest.raises(ValueError, match='65536'):
            db.request('missing_blobs', sha256=[sha] * 65537)
    with KernelBridge(path, blob_pool=pool, read_only=True) as db:
        batch = [sha, missing[0], sha.upper(), *missing, missing[1].upper()]
        assert db.request('missing_blobs', sha256=batch)['missing'] == missing
        assert db.request('missing_blobs', sha256=[sha] * 1200)['missing'] == []


def test_tree_symbols_cas_language_and_unsupported(tmp_path):
    ws = tmp_path / 'files'
    ws.mkdir()
    text = b'# Title\ndef f(): pass\n'
    for name in ['a.md', 'a.py', 'copy.py', 'unknown.txt']:
        (ws / name).write_bytes(text)
    (ws / 'binary.rs').write_bytes(b'fn fake() {}\0')
    (ws / 'bad.py').write_bytes(b'\xff\xfe')
    (ws / 'external.py').write_bytes(b'x' * (2 * 1024 * 1024 + 1))
    (ws / 'partial.rs').write_bytes(b'fn unfinished() {\n')
    path = tmp_path / 's.db'
    pool = tmp_path / 'pool.db'
    with KernelBridge(path, blob_pool=pool) as db:
        tree = snapshots.capture(db, ws)
        (ws / 'extra.py').write_bytes(text)
        other = snapshots.capture(db, ws, base_tree_id=tree)
    shutil.rmtree(ws)
    with KernelBridge(path, blob_pool=pool, read_only=True) as db:
        paths = ['a.py', 'a.md', 'copy.py', 'unknown.txt', 'binary.rs', 'bad.py', 'external.py', 'partial.rs']
        result = db.request('tree_symbols', tree_id=tree, paths=paths)
        assert result['cache_hits'] == 1
        files = result['files']
        assert [f['path'] for f in files] == paths
        assert len({f['sha256'] for f in files[:4]}) == 1
        assert files[0]['symbols'] == files[2]['symbols'] == [dict(
            kind='function', name='f', signature='def f()', start_line=2, end_line=2, parent=None)]
        assert files[1]['symbols'] == [dict(
            kind='heading', name='Title', signature='# Title', start_line=1, end_line=2, parent=None)]
        assert all(f['confidence'] == 'Complete' for f in files[:3])
        assert all(f['confidence'] == 'Unsupported' and not f['symbols'] for f in files[3:7])
        assert files[-1]['confidence'] == 'Partial'
        assert db.request('tree_symbols', tree_id=other, paths=['extra.py', 'a.md'])['cache_hits'] == 2
        with pytest.raises(FileNotFoundError):
            db.request('tree_symbols', tree_id=tree, paths=['extra.py'])


def test_typescript_arrow_impact_after_callback_type(tmp_path):
    lib = tmp_path / 'lib.ts'
    lib.write_text('const f = (cb: () => number) => cb();\n')
    (tmp_path / 'app.ts').write_text('f(() => 1);\n')
    with KernelBridge(':memory:') as db:
        base = snapshots.capture(db, tmp_path)
        lib.write_text('const f = (cb: () => number, n: number) => cb() + n;\n')
        target = snapshots.capture(db, tmp_path)
        change, = db.request('tree_symbol_impact', base_tree_id=base, target_tree_id=target)['changes']
        assert change['change'] == 'modified'
        assert change['before'] == 'const f=(cb: () => number) =>'
        assert change['after'] == 'const f=(cb: () => number, n: number) =>'
        assert change['references'] == [{'path': 'app.ts', 'line': 1}]
        lib.write_text('const f = (cb: () => number, n: number) => [n].map(x => cb() + x);\n')
        body_only = snapshots.capture(db, tmp_path)
        assert not db.request('tree_symbol_impact', base_tree_id=target, target_tree_id=body_only)['changes']


def test_impact_and_zero_history_blind_review(tmp_path):
    ws = tmp_path / 'ws'
    ws.mkdir()
    (ws / 'lib.py').write_text('def compute(a): return a\n')
    (ws / 'app.py').write_text('# compute(1)\ns = "compute()"\n"""\ncompute()\n"""\n'
                               'recompute()\n' + '\n' * 5 + 'compute(1, 2); compute(3, 4)\n')
    (ws / 'fake.ts').write_text('/* compute() */ const s = `compute()`; // compute()\n')
    (ws / 'changed.py').write_text('compute(1)\n')

    class Reviewer:
        def __init__(self):
            self.calls = []

        async def complete(self, messages, tools=None, *, branch_id=None):
            self.calls.append(messages)
            if len(self.calls) == 1:
                return ModelReply(tool_calls=[ToolCall('check', 'read', {'file_path': 'app.py'})])
            return ModelReply(text='VERDICT: NEEDS_FIX\nMissing scale at app.py:12.')

    with Store(tmp_path / 's.db') as store:
        branch = store.create_root(ws)
        root = store.tree_id(branch)
        # The actual review baseline need not be the root or the detached fork's tree.
        (ws / 'lib.py').write_text('def compute(a, b): return a + b\n')
        base = snapshots.capture(store.db, ws, base_tree_id=root)
        store.append_user(branch, 'author-only history', tree_id=base)
        (ws / 'lib.py').write_text('def compute(a, b, *, scale):\n    return (a + b) * scale\n')
        (ws / 'changed.py').write_text('compute(1, 2)\n')
        (ws / 'new.py').write_text('compute(3, 4)\n')
        target = snapshots.capture(store.db, ws, base_tree_id=base)
        head = store.append_node(branch, [{'role': 'assistant', 'content': 'private author reasoning'}],
                                 tree_id=target)
        shutil.rmtree(ws)
        args = dict(base_tree_id=base, target_tree_id=target)
        result = store.db.request('tree_symbol_impact', **args)
        assert not result['truncated']
        assert result['changes'] == [dict(
            path='lib.py', change='modified', kind='function', parent=None, name='compute',
            before='def compute(a, b)', after='def compute(a, b, *, scale)',
            references=[dict(path='app.py', line=12)])]
        assert store.db.request('tree_symbol_impact', **args) == result
        footer = context.format_symbol_impact(store.db, base, target)
        assert footer == ('[Kernel Symbol Delta]\nModified signature: lib.py:def compute(a, b, *, scale) '
                          '(was def compute(a, b)) -> untouched references: app.py:12')
        assert not context.format_symbol_impact(store.db, base, target, max_bytes=40)
        model = Reviewer()
        review = asyncio.run(blind_review(store, head, 'Change compute', model, BatchRunner(1),
                                          baseline_tree=base, spill_dir=tmp_path / 'spill'))
        assert review.verdict == 'NEEDS_FIX'
        assert len(model.calls) == 2
        for messages in model.calls:
            packet = '\n'.join(m.get('content') or '' for m in messages)
            assert packet.count(footer) == 1
            assert 'private author reasoning' not in packet and 'author-only history' not in packet
        assert not context._review_symbol_note(store.db, target, target,
                                              '\nCandidate unified diff:\nwrong\n\nInspect the snapshot')


def test_removed_symbols_normalization_and_silent_cases(tmp_path):
    lib = tmp_path / 'lib.py'
    lib.write_text('class A:\n    def compute(self, n): return n\n')
    user = tmp_path / 'caller.py'
    user.write_text('A().compute(2)\n')
    with KernelBridge(':memory:') as db:
        base = snapshots.capture(db, tmp_path)
        lib.write_text('class A:\n    def compute( self, # comment\n                 n ) : return 42\n')
        same = snapshots.capture(db, tmp_path)
        assert not context.format_symbol_impact(db, base, same)
        for data in (b'def broken(', b'\xff', b'\0', b'x' * (2 * 1024 * 1024 + 1)):
            lib.write_bytes(data)
            assert not context.format_symbol_impact(db, base, snapshots.capture(db, tmp_path))
        lib.write_text('class A: pass\n')
        removed = snapshots.capture(db, tmp_path)
        change, = db.request('tree_symbol_impact', base_tree_id=base, target_tree_id=removed)['changes']
        assert change['change'] == 'removed' and change['after'] is None
        assert change['parent'] == 'A' and change['name'] == 'compute'
        assert 'Removed symbol: lib.py:def compute(self, n)' in context.format_symbol_impact(db, base, removed)
        lib.unlink()
        deleted = snapshots.capture(db, tmp_path)
        assert 'caller.py:1' in context.format_symbol_impact(db, base, deleted)
        user.write_text('"A().compute(2)"\n# compute()\n')
        assert not context.format_symbol_impact(db, base, snapshots.capture(db, tmp_path))
        lib.write_text('def compute(x): return x\n')
        only_fake = snapshots.capture(db, tmp_path)
        lib.write_text('def compute(): pass\n')
        assert not context.format_symbol_impact(db, only_fake, snapshots.capture(db, tmp_path))
        assert not context.format_symbol_impact(db, base, base)
        assert not context.format_symbol_impact(None, base, deleted)
        assert not context.format_symbol_impact(Mock(), base, deleted)
        assert not context.format_symbol_impact(db, None, deleted)


def test_impact_budgets_and_utf8_footer(tmp_path):
    path = tmp_path / 'définitions.py'
    names = ['é' * 50 + str(n) for n in range(20)]
    path.write_text(''.join(f'def {name}(): pass\n' for name in names), encoding='utf-8')
    (tmp_path / 'use.py').write_text(''.join(f'{name}()\n' for name in names), encoding='utf-8')
    with KernelBridge(':memory:') as db:
        base = snapshots.capture(db, tmp_path)
        path.write_text(''.join(f'def {name}(n): pass\n' for name in names), encoding='utf-8')
        target = snapshots.capture(db, tmp_path)
        args = dict(base_tree_id=base, target_tree_id=target)
        result = db.request('tree_symbol_impact', **args, max_references=1000)
        assert result['truncated'] and sum(len(c['references']) for c in result['changes']) == 16
        for limit in ['max_files', 'max_items', 'max_bytes']:
            limited = db.request('tree_symbol_impact', **args, **{limit: 0})
            assert limited == {'changes': [], 'truncated': True}
        assert len(db.request('tree_symbol_impact', **args, max_items=2)['changes']) == 2
        for n in [0, 80, 600, 1499, 1500, 99_999]:
            footer = context.format_symbol_impact(db, base, target, n)
            assert len(footer.encode()) <= min(1500, n)
            assert footer == context.format_symbol_impact(db, base, target, n)
            if n >= 600:
                assert 'use.py:1' in footer and '�' not in footer


def test_blind_review_retains_symbol_delta_when_unrelated_patch_is_truncated(tmp_path):
    import asyncio
    from agent_runtime.batch import BatchRunner
    from steward.dag import Store
    from steward.llm import ModelReply
    from steward import workflows

    ws = tmp_path / "ws"
    ws.mkdir()
    (ws / "lib.py").write_text("def compute(a, b):\n    return a + b\n", encoding="utf-8")
    (ws / "caller.py").write_text("from lib import compute\nprint(compute(1, 2))\n", encoding="utf-8")
    (ws / "big.txt").write_text("old\n", encoding="utf-8")

    seen_prompts: list[list[dict]] = []

    class FakeModel:
        async def complete(self, messages, tools, **kwargs):
            seen_prompts.append(list(messages))
            return ModelReply(text="VERDICT: NEEDS_FIX\ncaller.py:2 was not updated.")

    runner = BatchRunner(2)
    with Store(":memory:") as store:
        bid = store.create_root(ws, "sys")
        base_tree = store.tree_id(bid)
        (ws / "lib.py").write_text("def compute(a, b, *, scale):\n    return (a + b) * scale\n", encoding="utf-8")
        (ws / "big.txt").write_text("line-0123456789\n" * 3000, encoding="utf-8")
        cand_tree = snapshots.capture(store.db, ws, base_tree_id=base_tree)
        head = store.append_node(bid, [{"role": "assistant", "content": "done"}], tree_id=cand_tree)

        res = asyncio.run(workflows.blind_review(
            store, head, "add scale arg", FakeModel(), runner, baseline_tree=base_tree
        ))
        assert res.verdict == "NEEDS_FIX"
        flattened = "\n".join(str(m.get("content", "")) for m in seen_prompts[0])
        assert "[file diff truncated" in flattened
        assert "[Kernel Symbol Delta]" in flattened
        assert "caller.py:2" in flattened
