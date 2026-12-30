"""Phase-aware cuts, measured against immutable checkpoints and the actual wire."""
import asyncio
import json
import re
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from agent_runtime.batch import BatchRunner
from steward import cli, context, loop, session, snapshots
from steward.dag import Store, VerificationContract
from steward.llm import ModelReply, OpenAIStreamClient, ToolCall, Usage, _serialized_bytes
from steward.tools import DEFAULT_SYSTEM_PROMPT, TOOL_NAMES, Tools


@pytest.fixture
def repo(tmp_path):
    ws = tmp_path / 'ws'
    ws.mkdir()
    (ws / 'code').write_text('old\n')
    with Store(tmp_path / 's.db') as store:
        yield store, store.create_root(ws), ws


def note(store, branch, text, tree=None):
    return store.append_node(branch, [{'role': 'assistant', 'content': text}], tree_id=tree)


def cut(store, branch, **kwargs):
    b = store.branch(branch)
    return context.maybe_fold(store, branch, b.head_id, b.tree_id, None, **kwargs)


def test_live_diff_shares_budget_at_checkpoint_not_head(repo):
    store, branch, ws = repo
    # The contract starts after the root. An old file must not enter the blast radius.
    (ws / 'previous').write_text('past turn')
    base = snapshots.capture(store.db, ws)
    store.append_user(branch, 'modify both', tree_id=base)
    for path in ('a', 'b'):
        (ws / path).write_text(''.join(f'{path}-{n}: 猫猫猫\n' for n in range(3000)))
    (ws / 'small').write_text('keep every line\n')
    tree = snapshots.capture(store.db, ws)
    checkpoint = note(store, branch, 'observed ' * 10000, tree)
    store.record_receipt(branch, checkpoint, 'check', 2, tree, 'early log' + '猫' * 1500 + '\nerror\ncontext')
    for i in range(6):
        store.record_receipt(branch, checkpoint, f'inspect-{i}', 0, tree)
    (ws / 'future').write_text('hot tail')
    head = note(store, branch, 'recent', snapshots.capture(store.db, ws))
    store.record_receipt(branch, head, 'future command', 7, store.tree_id(branch), 'FUTURE ERROR')
    store.record_receipt(branch, head, 'check', 0, tree)  # Same tree is not sufficient.
    assert cut(store, branch, contract=VerificationContract(base, ('check',)), min_reclaim=1, low_water_bytes=80_000)
    fold, = store.folds(branch)
    assert fold['checkpoint_node_id'] == checkpoint
    receipt = fold['receipt']
    assert 'verification=failed(2); changed_files=3 (+6001/-0)' in receipt
    assert all(s not in receipt for s in ('future', 'FUTURE', 'previous', 'early log', 'check -> 2'))
    assert all(f'inspect-{n} -> 0' in receipt for n in range(6))
    assert '猫' * 100 + '\nerror\ncontext\n' in receipt and '+keep every line' in receipt
    diff = receipt.split('## Live Workspace Diff (baseline -> checkpoint)\n')[1]
    chunks = re.findall(r'\.\.\. \[excerpt: omitted (\d+) lines / 0 hunks of (\w+); use read on \2\]', diff)
    assert [path for _, path in chunks] == ['a', 'b']
    shown = []
    for omitted, path in chunks:
        lines = [s for s in diff.splitlines() if s.startswith(f'+{path}-')]
        assert lines == [f'+{path}-{n}: 猫猫猫' for n in range(len(lines))]
        assert int(omitted) == 3000 - len(lines)
        shown.append(len(lines))
    assert min(shown) > 100 and abs(shown[0] - shown[1]) <= 1
    assert sum(map(_serialized_bytes, store.projection(branch))) <= 40_000


def test_failure_tail_fits_remaining_serialized_budget(repo):
    store, branch, _ = repo
    head = store.append_user(branch, 'check')
    final_lines = 'error: "猫"\ncontext\\end'
    store.record_receipt(branch, head, 'check', 2, store.tree_id(branch), 'x' * 4000 + '\n' + final_lines)

    def receipt(available=None):
        return context.fold_receipt(store, branch, head, store.young_messages(branch), None,
                                    include_live_diff=False, available=available)

    prefix, separator, _ = receipt().partition('\ncheck -> 2\n')
    assert separator
    expected = prefix + separator + final_lines
    assert receipt(_serialized_bytes({'role': 'user', 'content': expected})) == expected


def test_recon_index_uses_actual_reads_and_snapshot_symbols(repo):
    store, branch, ws = repo
    paths = ('top.py', 'other.py', 'claim.py', 'error.py')
    for path in paths:
        (ws / path).write_text(''.join(f'def target_{n}(): pass\n' for n in range(1, 151)))
    tree = snapshots.capture(store.db, ws)
    store.append_user(branch, 'inspect', tree_id=tree)
    tools = Tools(db=store.db, tree_id=tree)
    for i, (path, offset, limit) in enumerate([(paths[0], 90, 4), (paths[0], 93, 3), (paths[0], 101, 1),
                                               (paths[1], 2, 1), (paths[3], 987, 100)]):
        args = {'file_path': path, 'offset': offset, 'limit': limit}
        result = tools._read(args) if offset < 987 else 'Error: beyond end of file'
        store.append_node(branch, [{'role': 'assistant', 'tool_calls': [{'id': str(i), 'function': {
            'name': 'read', 'arguments': args}}]}, {'role': 'tool', 'tool_call_id': str(i), 'content': result}])
    for path in ws.iterdir():
        path.unlink()
    ws.rmdir()
    head = store.branch(branch).head_id
    receipt = context.fold_receipt(store, branch, head, store.young_messages(branch), None,
                                   contract=VerificationContract(tree, ()), claim_paths=('claim.py', 'top.py'))
    index = receipt.split('## Recon Evidence Index (checkpoint snapshot)\n')[1]
    assert index.startswith('top.py | inspected: 90-95, 101-101 | claim\n90: def target_90')
    assert index.index('other.py | inspected: 2-2') < index.index('claim.py | claim')
    assert 'error.py' not in index and 'Live Workspace Diff' not in receipt


@pytest.mark.parametrize('has_tail', [False, True])
def test_verbatim_multiturn_markov_and_new_turn(tmp_path, monkeypatch, has_tail):
    ws = tmp_path / 'ws'
    ws.mkdir()
    monkeypatch.setenv('STEWARD_HOME', str(tmp_path / 'home'))
    client = OpenAIStreamClient('http://offline', 'test', fold_tokens=30_000)
    client._stream_once = Mock(return_value=ModelReply(text='done'))
    monkeypatch.setattr(cli, '_make_model', lambda *_: client)

    def run(*args):
        assert cli.main(['run', *args, '--cwd', str(ws), '--base-url', 'http://offline', '--model', 'test',
                         '--fold-tokens', '30k', '--no-guide']) == 0

    active = '  Second task\n\n  keep these constraints.  '
    run('original')
    run('-c', active)
    with session.open_existing(cwd=ws) as handle:
        store, branch = handle.store, handle.branch_id
        (ws / 'epoch1').write_text('change from first epoch\n' * 600)
        note(store, branch, 'x' * 25_000, snapshots.capture(store.db, ws))
        low = 4 * client.soft_fold_low_tokens
        handoff = 'SUMMARY: observed\nRULED_OUT: ' + '猫' * 510 + '\nNEXT: test'
        assert cut(store, branch, handoff=handoff, low_water_bytes=low, min_reclaim=1, keep_tail=False)
        first, = store.folds(branch)
        assert 'epoch #1]' in first['receipt'] and handoff in first['receipt']
        # Tiny new history cannot pay M by itself; replacing epoch 1 pays the balance.
        for text in (context.RECON_READ_PROMPT, '[Race candidate 2]', 'Stale claim: old\n\nStale claim: other'):
            store.append_user(branch, text)
        (ws / 'new').write_text('epoch two\n')
        note(store, branch, 'small', snapshots.capture(store.db, ws))
        assert sum(_serialized_bytes(m) for _, m in store.young_messages(branch)) < 1500
        assert cut(store, branch, low_water_bytes=low, min_reclaim=1500, keep_tail=False)
        assert session.last_user_task(store, branch) == active
        old, new = store.folds(branch)
        assert old == first
        receipt = new['receipt']
        assert 'epoch #2]' in receipt and f'\nActive task:\n{active}\n' in receipt
        assert 'epoch1 (+600/-0)' in receipt and '+epoch two' in receipt
        cognitive = receipt.split('## Cognitive Handoff\n')[1].split('\n## Command Receipts')[0]
        assert cognitive == handoff.encode()[:1500].decode(errors='ignore')
        projection = store.projection(branch)
        assert [m['content'] for m in projection if m['role'] == 'user'] == ['original', receipt]
        assert sum(map(_serialized_bytes, projection)) <= low // 2
        if has_tail:
            note(store, branch, 'Finished.')
        checkpoint = store.branch(branch).head_id
    run('-c', '--new-turn', 'fresh')
    wire = client._stream_once.call_args.args[0]['messages']
    assert 'fresh' in [m['content'] for m in wire]
    boundary, = [m['content'] for m in wire if 'epoch #3]' in m['content']]
    assert '\n## Live Workspace Diff' not in boundary and '+change from first epoch' not in boundary
    with session.open_existing(cwd=ws) as handle:
        first, second, third = handle.store.folds(branch)
        assert first == old and second == new
        assert (third['checkpoint_node_id'], third['receipt']) == (checkpoint, boundary)


@pytest.mark.parametrize('window,override,high,low', [
    (None, None, 250000, 180000), (800000, None, 250000, 180000), (475000, None, 250000, 180000),
    (800000, 620800, 620800, 446976), (475000, 360800, 360800, 259776),
    (30000, None, 4800, 3456), (8000, None, 4800, 3456)])
def test_dual_watermarks(window, override, high, low):
    client = OpenAIStreamClient('http://offline', 'test', fold_tokens=window, soft_fold_tokens=override)
    for model in (client, client.with_effort('high')):
        assert (model.soft_fold_tokens, model.soft_fold_low_tokens) == (high, low)


def test_contraction_tail_cap_and_oversize_pinned_prefix(repo):
    store, branch, _ = repo
    store.append_user(branch, 'task')
    note(store, branch, 'a' * 600_000)
    note(store, branch, 'b' * 776_000)
    for i in range(4):
        note(store, branch, str(i) * 7000)
    assert cut(store, branch, min_reclaim=1, low_water_bytes=446976 * 4)
    assert [m['content'][0] for _, m in store.young_messages(branch)] == ['1', '2', '3']
    branch = store.create_root(None, 'p' * 12_000)
    store.append_user(branch, 'task')
    note(store, branch, 'a' * 12_000)
    assert cut(store, branch, min_reclaim=1000, low_water_bytes=3456 * 4)
    receipt = store.folds(branch)[0]['receipt']
    assert 'SUMMARY:' not in receipt and 'verification=not_configured' in receipt
    assert not store.young_messages(branch)


def test_preflight_does_not_spend_bytes_needed_to_reproject_check(repo):
    store, branch, ws = repo
    model = OpenAIStreamClient('http://offline', 'test', fold_tokens=30_000)
    tools = Tools(db=store.db, workspace=ws)
    contract = VerificationContract(store.tree_id(branch), ('test ' + 'a' * 5000,))
    store.append_user(branch, 'p' * 19_000)
    check = context.pending_context_note([], tools, contract)
    store.append_node(branch, [check, {'role': 'assistant', 'content': 'done'}])
    with pytest.raises(ValueError, match='hard guard'):
        context.preflight_fold(store, store.branch(branch), model, None, store.projection(branch),
                               contract=contract, tools=tools)
    assert not store.folds(branch)


def test_causal_phase_gate(repo, monkeypatch):
    store, branch, ws = repo
    base = store.tree_id(branch)
    store.append_user(branch, 'task', tree_id=base)
    note(store, branch, 'x' * 500, base)
    contract = VerificationContract(base, ('one', 'two'))
    model = SimpleNamespace(soft_fold_tokens=100, hard_context_tokens=101)
    monkeypatch.setattr(store, 'record_fold', lambda *a, **kw: 'f')

    def gate(tokens=72, steps=11, wrap_up=False):
        monkeypatch.setattr(context, 'estimated_tokens', lambda *a: tokens)
        b = store.branch(branch)
        return asyncio.run(context.post_step_fold(store, branch, b.head_id, b.tree_id, model, None,
                                                  contract=contract, remaining_steps=steps, wrap_up_warned=wrap_up,
                                                  sent_messages=[], result_count=1))

    assert not gate(71) and gate() and not gate(99, 10) and gate(100, 0)
    assert not gate(99, wrap_up=True) and gate(100, wrap_up=True)
    (ws / 'code').write_text('edit\n')
    tree = snapshots.capture(store.db, ws)
    n1 = note(store, branch, 'first edit', tree)
    assert not gate(99) and gate(100)
    store.record_receipt(branch, n1, 'one', 0, tree)
    assert not gate()  # Partial configured checks are still an open cycle.
    fail = store.record_receipt(branch, n1, 'two', 7, tree)
    note(store, branch, 'read another file')
    assert gate() and not gate(99, 10)
    contract.min_receipt_id = fail
    assert not gate()  # A stale off-tree receipt cannot close the epoch.
    contract.min_receipt_id = None
    note(store, branch, 'second edit', base)
    n2 = note(store, branch, 'restore first edit', tree)
    assert not gate()
    store.record_receipt(branch, n2, 'one', 9, base)
    assert not gate()
    store.record_receipt(branch, n2, 'two', 1, tree)
    assert gate(99, None)
    store.record_receipt(branch, n2, 'two', 0, tree)
    assert not gate(99) and gate(100, 1)
    note(store, branch, 'external write', base)
    contract.min_receipt_id = 99
    assert not gate()  # Same tree, but not read-only recon.
    contract.commands = ()
    assert gate()  # Completed external-only work without a verification contract.
    contract.pending = True
    assert not gate()


def test_objective_radius_in_closing_and_lease(repo):
    store, branch, ws = repo
    base = store.tree_id(branch)
    (ws / 'code').chmod(0o755)
    (ws / 'binary').write_bytes(b'\x00')
    (ws / 'external').write_bytes(b'x' * (2 * 1024**2 + 1))
    for i in range(24):
        (ws / f'row{i:02}').write_text('one\ntwo\n')
    tree = snapshots.capture(store.db, ws)
    tools = Tools(db=store.db, workspace=ws)
    ledger = loop._closing_ledger(store, branch, tools, True, VerificationContract(base, ()), tree)
    expected = 'changed_files=27 (+48/-0): binary [binary], code [mode], external [external], row00 (+2/-0)'
    for prompt in (loop.AUTHOR_CLOSING.prompt('step_limit_reached', ledger), context.lease_checkpoint_prompt(
            1, 2, True, ledger.has_changes, ledger.verified, blast_radius=ledger.blast_radius)):
        assert 'has_changes=True; verified_on_current_tree=False; ' + expected in prompt
        assert 'row20 (+2/-0), ... (+3 more)' in prompt and 'row21' not in prompt


@pytest.mark.parametrize('api', ['chat', 'responses'])
def test_failed_cycle_handoff_wire_prefix(repo, api):
    store, branch, ws = repo
    store.append_user(branch, 'modify then check')
    tools = Tools(db=store.db, workspace=ws, verification_commands=('false',))
    model = OpenAIStreamClient('http://offline', 'test', api=api, reasoning_mode='active_turn')
    handoff = 'SUMMARY: new content\nRULED_OUT: empty file\nNEXT: inspect check'
    model._stream_once = Mock(side_effect=[
        ModelReply(text='work ' * 500, reasoning='modify code',
                   tool_calls=[ToolCall('w', 'write', {'file_path': 'code', 'content': 'new'})]),
        ModelReply(reasoning='verify', tool_calls=[ToolCall('b', 'bash', {'command': 'false'})], usage=Usage(prompt_tokens=180_001)),
        ModelReply(text=handoff)])
    runner = BatchRunner(1)
    assert not asyncio.run(loop.step(store, branch, model, tools, runner)).folded
    assert asyncio.run(loop.step(store, branch, model, tools, runner, step_index=2, max_steps=13)).folded
    assert not store.young_messages(branch)
    p, q, h = [call.args[0] for call in model._stream_once.call_args_list]
    key = 'messages' if api == 'chat' else 'input'
    assert p[key] == q[key][:len(p[key])] and q[key] == h[key][:len(q[key])]
    assert p['tools'] == q['tools'] == h['tools'] and h['tool_choice'] == 'none'
    assert [t.get('function', t)['name'] for t in h['tools']] == sorted(TOOL_NAMES)
    if api == 'chat':
        assert h[key][0]['content'] == DEFAULT_SYSTEM_PROMPT
        assert [m['reasoning_content'] for m in h[key] if 'tool_calls' in m] == ['modify code', 'verify']
    else:
        assert p['instructions'] == h['instructions'] == DEFAULT_SYSTEM_PROMPT
    receipt = store.folds(branch)[0]['receipt']
    assert 'verification=failed(1)' in receipt and handoff in receipt and 'false -> 1' in receipt


@pytest.mark.parametrize('api', ['chat', 'responses'])
def test_online_post_step_fold_hot_tail_cache_prefix_and_claims(repo, api):
    store, branch, ws = repo
    (ws / 'big.txt').write_text(''.join(f'line {n}: ' + 'x' * 75 + '\n' for n in range(220)))
    (ws / 'keep.py').write_text('def stable():\n    return 1\n')
    (ws / 'tail_edit.py').write_text('version = 1\n')
    branch = store.create_root(ws, DEFAULT_SYSTEM_PROMPT)
    store.append_user(branch, 'inspect then fix')
    tools = Tools(db=store.db, workspace=ws, verification_commands=('true',))
    model = OpenAIStreamClient('http://offline', 'test', api=api, reasoning_mode='active_turn')
    handoff = ('SUMMARY: Checkpoint read complete.\n'
               'CLAIM: keep.py | stable returns 1\n'
               'CLAIM: tail_edit.py | version is 1')
    model._stream_once = Mock(side_effect=[
        ModelReply(reasoning='plan 1', tool_calls=[ToolCall('r1', 'read', {'file_path': 'big.txt'})]),
        ModelReply(reasoning='plan 2', tool_calls=[
            ToolCall('r2a', 'read', {'file_path': 'keep.py'}),
            ToolCall('r2b', 'read', {'file_path': 'tail_edit.py'}),
        ]),
        ModelReply(reasoning='plan 3', tool_calls=[ToolCall('r3', 'read', {'file_path': 'keep.py', 'outline': True})]),
        ModelReply(reasoning='plan 4', tool_calls=[ToolCall('e4', 'edit', {
            'file_path': 'tail_edit.py', 'old_string': 'version = 1', 'new_string': 'version = 2'})]),
        ModelReply(reasoning='plan 5', tool_calls=[ToolCall('b5', 'bash', {'command': 'true'})],
                   usage=Usage(prompt_tokens=250_001)),
        ModelReply(text=handoff),
        ModelReply(reasoning='plan 6', tool_calls=[ToolCall('r6', 'read', {'file_path': 'keep.py'})]),
    ])
    runner = BatchRunner(1)
    steps = [asyncio.run(loop.step(store, branch, model, tools, runner, step_index=i, max_steps=20))
             for i in range(1, 6)]
    assert not any(r.folded for r in steps[:4]) and steps[4].folded
    fold, = store.folds(branch)
    assert fold['checkpoint_node_id'] == steps[1].head_id
    tail_nodes = list(dict.fromkeys(nid for nid, _ in store.young_messages(branch)))
    assert tail_nodes == [steps[2].head_id, steps[3].head_id, steps[4].head_id]

    step6 = asyncio.run(loop.step(store, branch, model, tools, runner, step_index=6, max_steps=20))
    assert step6.state == 'RUNNING'
    calls = [call.args[0] for call in model._stream_once.call_args_list]
    step5_req, handoff_req, step6_req = calls[4], calls[5], calls[6]
    key = 'messages' if api == 'chat' else 'input'
    wire = lambda v: json.dumps(v, ensure_ascii=False, separators=(',', ':')).encode()
    prefix = handoff_req[key][:-1]
    assert len(prefix) < len(step5_req[key])
    assert wire(prefix) == wire(step5_req[key][:len(prefix)])
    assert handoff_req['tools'] == step5_req['tools'] and handoff_req['tool_choice'] == 'none'
    assert handoff_req.get('prompt_cache_key') == step5_req.get('prompt_cache_key')
    if api == 'chat':
        assert [m['reasoning_content'] for m in handoff_req[key] if 'tool_calls' in m] == ['plan 1', 'plan 2']
        assert [m['reasoning_content'] for m in step6_req[key] if 'tool_calls' in m] == ['plan 3', 'plan 4', 'plan 5']

    receipt = fold['receipt']
    assert 'keep.py | inspected: 1-2 | claim' in receipt and 'tail_edit.py | inspected: 1-1 | claim' in receipt
    assert 'true -> 0' not in receipt  # Lives verbatim in hot tail; zero duplication.
    (ws / 'keep.py').write_text('def stable():\n    return 2\n')
    (ws / 'tail_edit.py').write_text('version = 3\n')
    store.append_user(branch, 'recheck', tree_id=snapshots.capture(store.db, ws))
    stale = store.stale_claims(branch)
    assert [(c['text'], c['paths']) for c in stale] == [('stable returns 1', ['keep.py'])]


def test_post_step_fold_narrows_tail_at_user_message_for_chat_cache(repo):
    store, _, ws = repo
    (ws / 'big.txt').write_text('z' * 16_000 + '\n')
    branch = store.create_root(ws, DEFAULT_SYSTEM_PROMPT)
    store.append_user(branch, 'initial')
    tools = Tools(db=store.db, workspace=ws)
    model = OpenAIStreamClient('http://offline', 'test', api='chat', reasoning_mode='active_turn')
    model._stream_once = Mock(side_effect=[
        ModelReply(reasoning='r1', tool_calls=[ToolCall('1', 'read', {'file_path': 'big.txt'})]),
        ModelReply(reasoning='r2', tool_calls=[ToolCall('2', 'read', {'file_path': 'code'})]),
        ModelReply(reasoning='r3', tool_calls=[ToolCall('3', 'read', {'file_path': 'code', 'outline': True})],
                   usage=Usage(prompt_tokens=180_001)),
        ModelReply(text='SUMMARY: narrowed cleanly'),
    ])
    runner = BatchRunner(1)
    asyncio.run(loop.step(store, branch, model, tools, runner))
    asyncio.run(loop.step(store, branch, model, tools, runner))
    user_node = store.append_user(branch, 'follow-up constraint')
    step3 = asyncio.run(loop.step(store, branch, model, tools, runner, step_index=3, max_steps=20))
    assert step3.folded
    # Tail cannot cross user_node without moving last_user_idx and flipping r1/r2 reasoning_content.
    assert store.folds(branch)[0]['checkpoint_node_id'] == user_node
    assert all(m['role'] != 'user' for _, m in store.young_messages(branch))
    step3_req, handoff_req = [call.args[0] for call in model._stream_once.call_args_list[-2:]]
    wire = lambda v: json.dumps(v, ensure_ascii=False, separators=(',', ':')).encode()
    assert wire(handoff_req['messages'][:-1]) == wire(step3_req['messages'])
    assert [m for m in handoff_req['messages'] if 'reasoning_content' in m] == []


def test_diff_excerpt_hunk_counts_and_narrow_quota_slack():
    three_hunk = '\n'.join([
        '--- base/a.py', '+++ head/a.py',
        '@@ -1,2 +1,2 @@', '-old1', '+new1',
        '@@ -20,2 +20,2 @@', '-old2', '+new2',
        '@@ -40,2 +40,2 @@', '-old3', '+new3',
    ])
    # Fit hunk 1 cleanly -> omits hunks 2 & 3 (2 hunks, 6 lines); fit hunks 1+2 -> omits hunk 3 (1 hunk, 3 lines).
    h1 = context._diff_excerpt('a.py', three_hunk, 135)
    assert '+new1' in h1 and '-old2' not in h1 and 'omitted 6 lines / 2 hunks of a.py' in h1
    h12 = context._diff_excerpt('a.py', three_hunk, 170)
    assert '+new2' in h12 and '-old3' not in h12 and 'omitted 3 lines / 1 hunks of a.py' in h12
    # Cut mid-hunk inside a single-hunk diff -> 0 remaining hunks.
    one_hunk = '\n'.join(['--- base/s.py', '+++ head/s.py', '@@ -1,1 +1,10 @@', *(f'+line{i}' for i in range(10))])
    mid = context._diff_excerpt('s.py', one_hunk, 145)
    assert '+line0' in mid and '/ 0 hunks of s.py' in mid
    # Narrow quota (<4 lines) emits empty string instead of an orphan header, recycling slack to next file.
    assert context._diff_excerpt('s.py', one_hunk, 95) == ''
    small = '--- base/b.py\n+++ head/b.py\n@@ -1,1 +1,1 @@\n-x\n+y'
    live = context._live_diff({'big.py': one_hunk, 'b.py': small}, 180)
    assert 'big.py' not in live and '--- base/b.py\n+++ head/b.py\n@@ -1,1 +1,1 @@\n-x\n+y' in live


def test_new_turn_strips_recon_index_and_skips_empty_header(repo):
    store, _, ws = repo
    (ws / 'top.py').write_text(''.join(f'def fn_{n}(): pass\n' for n in range(1, 30)))
    branch = store.create_root(ws)
    tree = store.tree_id(branch)
    store.append_user(branch, 'read only recon')
    tools = Tools(db=store.db, tree_id=tree)
    for cid, raw in (('1', './sub/../top.py'), ('2', f'{ws}/sub/../code'),
                     ('3', '../outside.py'), ('4', f'{ws}2/top.py')):
        args = {'file_path': raw, 'offset': 1, 'limit': 2}
        content = tools._read({'file_path': 'top.py', 'offset': 1, 'limit': 2}) if 'top.py' in raw else '1: old\n\n(total 1 lines)'
        store.append_node(branch, [{'role': 'assistant', 'tool_calls': [{'id': cid, 'function': {
            'name': 'read', 'arguments': args}}]}, {'role': 'tool', 'tool_call_id': cid, 'content': content}])
    for path in ws.iterdir():
        path.unlink()
    ws.rmdir()  # Pure lexical diskless normalization must still resolve '..' and workspace prefix.
    model = OpenAIStreamClient('http://offline', 'test', fold_tokens=30_000)
    assert cut(store, branch, low_water_bytes=4 * model.soft_fold_low_tokens, min_reclaim=1, keep_tail=False)
    first_receipt = store.folds(branch)[-1]['receipt']
    assert '## Recon Evidence Index (checkpoint snapshot)\n' in first_receipt
    assert 'top.py | inspected: 1-2' in first_receipt and 'code | inspected: 1-1' in first_receipt
    assert 'outside.py' not in first_receipt and not store.young_messages(branch)

    # New turn must strip the populated Recon Evidence Index even with empty young_messages.
    assert context.fold_before_new_turn(store, store.branch(branch), model, None)
    second_receipt = store.folds(branch)[-1]['receipt']
    assert '## Recon Evidence Index' not in second_receipt and 'top.py | inspected:' not in second_receipt
    # Calling again with no working-set body and no young messages must not spin-fold.
    assert not context.fold_before_new_turn(store, store.branch(branch), model, None)
    assert len(store.folds(branch)) == 2

    # An empty Recon Evidence Index header (no body lines) with no young messages also avoids spin-folding.
    b2 = store.create_root(None)
    store.append_user(b2, 'empty recon')
    note(store, b2, 'x' * 500)
    assert cut(store, b2, low_water_bytes=4 * model.soft_fold_low_tokens, min_reclaim=1, keep_tail=False)
    assert store.folds(b2)[-1]['receipt'].endswith('## Recon Evidence Index (checkpoint snapshot)')
    assert not context.fold_before_new_turn(store, store.branch(b2), model, None)
    assert len(store.folds(b2)) == 1


def test_readonly_waits_for_soft_ceiling_and_preserves_parallel_batch_hot_tail(repo):
    store, _, ws = repo
    for idx in range(4):
        (ws / f'early_{idx}.ts').write_text(''.join(f'export const e{idx}_{n} = "{ "a" * 90 }";\n' for n in range(500)))
    for idx in range(6):
        (ws / f'hot_{idx}.ts').write_text(''.join(f'export const h{idx}_{n} = "{ "b" * 64 }";\n' for n in range(95)))
    branch = store.create_root(ws, DEFAULT_SYSTEM_PROMPT)
    store.append_user(branch, 'perform blind read-only audit')
    tools = Tools(db=store.db, workspace=ws, permissions='read-only')
    assert not tools.writable

    early_batch = [ToolCall(f'e{i}', 'read', {'file_path': f'early_{i}.ts'}) for i in range(4)]
    hot_batch = [ToolCall(f'h{i}', 'read', {'file_path': f'hot_{i}.ts'}) for i in range(6)]
    model = OpenAIStreamClient('http://offline', 'test', api='responses')
    model._stream_once = Mock(side_effect=[
        ModelReply(reasoning='early recon', tool_calls=early_batch, usage=Usage(prompt_tokens=195_000)),
        ModelReply(reasoning='hot parallel read', tool_calls=hot_batch, usage=Usage(prompt_tokens=250_500)),
        ModelReply(text='SUMMARY: Audited early_0..3; inspecting hot_0..5 in hot tail.'),
    ])
    runner = BatchRunner(4)

    # At 195K (>= 180K low, < 250K soft), a read-only session must NOT prematurely phase-cut.
    s1 = asyncio.run(loop.step(store, branch, model, tools, runner, step_index=1, max_steps=30))
    assert not s1.folded and not store.folds(branch)

    # At 250.5K (>= 250K soft), it folds AND retains the ~50KB parallel batch (> old 24KB cap) in hot tail.
    s2 = asyncio.run(loop.step(store, branch, model, tools, runner, step_index=2, max_steps=30))
    assert s2.folded and len(store.folds(branch)) == 1
    assert store.folds(branch)[0]['checkpoint_node_id'] == s1.head_id
    tail_nodes = list(dict.fromkeys(nid for nid, _ in store.young_messages(branch)))
    assert tail_nodes == [s2.head_id]
    tail_bytes = sum(context._serialized_bytes(m) for _, m in store.young_messages(branch))
    assert tail_bytes > 40_000
