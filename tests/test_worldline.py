"""Split/fold invariants at the two boundaries that matter: wire and live disk."""
import asyncio
import json
from collections import defaultdict
from types import SimpleNamespace

import pytest

from agent_runtime.batch import BatchRunner
from steward import cli, config, context, llm, loop, protocols, race_apply, session, snapshots, worldline
from steward.dag import Store, VerificationContract
from steward.llm import ModelReply, OpenAIStreamClient, ToolCall
from steward.tools import DEFAULT_SYSTEM_PROMPT, Tools
from steward.worldline import SPLIT_CONTEXT_NOTE, SplitTurn

SPLIT = 'STEWARD_SPLIT: ["first", "second"]'
LEASE = SPLIT + '\nSTEWARD_STATUS: SPLIT'
OVERLAP = 'STEWARD_SPLIT: ["first; own=code.py; check=unit", "second; own=./code.py; check=integration"]'


@pytest.fixture
def repo(tmp_path, monkeypatch):
    monkeypatch.setenv('STEWARD_HOME', str(tmp_path / 'state'))
    ws = tmp_path / 'ws'
    ws.mkdir()
    (ws / 'code.py').write_text('def initial(): pass\n')
    with Store(tmp_path / 'store') as store:
        trunk = store.create_root(ws, DEFAULT_SYSTEM_PROMPT)
        store.append_user(trunk, 'Implement the task')
        yield store, trunk, Tools(db=store.db, workspace=ws, spill_dir=tmp_path / 'spill')


def tool(name, **arguments):
    return ModelReply(tool_calls=[ToolCall('call', name, arguments)], reasoning='active reasoning')


def seed_files(repo, count):
    store, trunk, tools = repo
    names = [f'mod{i}.py' for i in range(count)]
    for name in names:
        (tools.workspace / name).write_text('line\n' * 20)
    store.append_user(trunk, 'Inspect', tree_id=snapshots.capture(store.db, tools.workspace))
    return names


def inspect_files(names):
    return ModelReply(tool_calls=[ToolCall(name, 'read', {'file_path': name, 'outline': True}) for name in names],
                      reasoning='active reasoning')


def run(repo, respond, *, turn=None, options=None, max_steps=40, **kwargs):
    store, trunk, tools = repo

    class Model:
        async def complete(self, messages, tools, branch_id):
            return respond(branch_id, messages, tools)

    turn = turn or SplitTurn(trunk, **({'explicit_split': True} | (options or {})))
    result = asyncio.run(loop.run_branch(store, trunk, Model(), tools, BatchRunner(4),
                                         max_steps=max_steps, turn=turn, **kwargs))
    return result


def clean(store, trunk):
    for b in store.branches():
        if b.workspace != store.branch(trunk).workspace:
            assert b.state not in ('READY', 'RUNNING')
            assert not b.workspace.parent.exists()
    assert not list((config.state_dir() / 'race').glob('steward-split-*'))


@pytest.mark.parametrize('api', ['chat', 'responses'])
@pytest.mark.parametrize('lease', [False, True])
def test_serialized_prefix_across_graph(repo, monkeypatch, api, lease):
    store, trunk, tools = repo
    if lease:
        monkeypatch.setattr(loop, 'EXPLORE_LEASE_STEPS', 1)
        names = seed_files(repo, 3)
    client = OpenAIStreamClient('http://example.invalid', 'test', api=api)
    client.bind_cache_group(trunk, 'root')
    requests = defaultdict(list)
    proposal = LEASE if lease else SPLIT
    encrypted = {'type': 'reasoning', 'id': 'rs_split', 'summary': [], 'encrypted_content': 'opaque'}
    output = [encrypted, {'type': 'message', 'role': 'assistant', 'status': 'completed', 'content': [
        {'type': 'output_text', 'text': proposal, 'annotations': []}]}]

    def stream(payload):
        bid = llm._ACTIVE_BRANCH.get()
        calls = requests[bid]
        calls.append(payload)
        if len(calls) == 1:
            if lease and bid == trunk:
                return inspect_files(names)  # Earn the offer at the checkpoint itself.
            return tool('read', file_path='code.py')
        if bid == trunk and len(calls) == 2:
            if lease:
                monkeypatch.setattr(loop, 'EXPLORE_LEASE_STEPS', 25)  # Only force the trunk checkpoint.
            if api == 'responses':
                return client._parse_responses_json(json.dumps({'model': 'test', 'output': output}).encode())
            return ModelReply(text=proposal, reasoning='split reasoning')
        return ModelReply(text='done')

    client._stream_once = stream
    result = asyncio.run(loop.run_branch(store, trunk, client, tools, BatchRunner(2),
                                         turn=SplitTurn(trunk, explicit_split=not lease)))
    assert (result.state, result.error) == ('COMPLETE', None)
    first, split, post = requests.pop(trunk)
    items = 'input' if api == 'responses' else 'messages'

    def wire(obj):
        return json.dumps(obj, ensure_ascii=False, separators=(',', ':')).encode()

    def prefix(a, b, *, same_key=True):
        n = len(a[items])
        assert wire(a[items]) == wire(b[items][:n])
        assert wire(a['tools']) == wire(b['tools'])
        assert a.get('instructions') == b.get('instructions')
        if same_key:
            assert a.get('prompt_cache_key') == b.get('prompt_cache_key')
        elif api == 'responses':
            assert a.get('prompt_cache_key') != b.get('prompt_cache_key')

    prefix(first, split)
    prefix(split, post)
    assert split['tool_choice'] == ('none' if lease else 'auto')
    assert len(requests) == 2
    child_keys = set()
    for bid, (child, second) in requests.items():
        assert bid not in client._cache_roots
        prefix(split, child, same_key=False)
        prefix(child, second)
        if api == 'responses':
            assert child['prompt_cache_key'] == llm._cache_session_id(bid)
            child_keys.add(child['prompt_cache_key'])
        assert wire(post[items][:-1]) == wire(child[items][:-1])
        if api == 'responses':
            assert child[items][-3:-1] == output
        else:
            assert 'active reasoning' in str(child[items][:-1])
    if api == 'responses':
        assert len(child_keys) == 2
    split_node, collapse = store.raw_chain(trunk)[-3:-1]
    assert split_node['messages'][-1].get('worldline_split') is True
    assert 'Worldline collapse' in collapse['messages'][0]['content']
    assert {'collapse_base', 'collapse_merged'} <= collapse['messages'][0].keys()
    assert not any(k in m for m in store.projection(trunk)
                   for k in ('worldline_split', 'collapse_base', 'collapse_merged'))
    if lease:
        assert split_node['messages'][-2]['role'] == 'context'
        assert 'lease checkpoint' in split_node['messages'][-2]['content']
    if api == 'responses':
        assert split_node['messages'][-1]['response_items'] == output
        assert split_node['messages'][-1]['response_model'] == 'test'
    assert client.telemetry.summary()['append_only_rate'] == 1.0
    clean(store, trunk)


@pytest.mark.parametrize('api', ['chat', 'responses', 'anthropic', 'gemini'])
@pytest.mark.parametrize('lease', [False, True])
def test_policy_decline_keeps_wire_prefix(repo, monkeypatch, api, lease):
    store, trunk, tools = repo
    names = seed_files(repo, 3)
    if lease:
        monkeypatch.setattr(loop, 'EXPLORE_LEASE_STEPS', 1)
    client = OpenAIStreamClient('http://example.invalid', 'test', api=api)
    requests = []
    turn = SplitTurn(trunk)
    directive = OVERLAP + ('\nSTEWARD_STATUS: SPLIT' if lease else '')
    reply = ModelReply(text=directive, reasoning='proposal reasoning')
    if api == 'responses':
        reply = client._parse_responses_json(llm._wire_json({'model': 'test', 'output': [
            {'type': 'reasoning', 'id': 'rs_decline', 'summary': [], 'encrypted_content': 'opaque'},
            {'type': 'message', 'role': 'assistant', 'status': 'completed', 'content': [
                {'type': 'output_text', 'text': directive, 'annotations': []}]}]}).encode())

    def stream(payload):
        requests.append(payload)
        if len(requests) == 1:
            return inspect_files(names)
        return reply if len(requests) == 2 else ModelReply(text='serial')

    client._stream_once = stream
    result = asyncio.run(loop.run_branch(store, trunk, client, tools, BatchRunner(3), turn=turn))
    assert (result.state, result.text, result.steps, result.error) == ('COMPLETE', 'serial', 3 - lease, None)
    assert turn.offered and turn.declined and not turn.eligible(100) and not turn.splits_used
    assert len(store.branches()) == 1
    *prefix, assistant, note = store.raw_chain(trunk)[-2]['messages']
    assert SPLIT_CONTEXT_NOTE in prefix[0]['content']
    assert ('STEWARD_STATUS: SPLIT' in prefix[-1]['content']) == lease
    assert assistant == loop._assistant_message(reply) and 'worldline_split' not in assistant
    assert note == {'role': 'context', 'content': 'STEWARD_SPLIT declined (overlapping slice file ownership; '
                    'batch coupled edits on trunk). Continue serially on trunk.'}
    _, proposal, serial = requests
    key = {'responses': 'input', 'gemini': 'contents'}.get(api, 'messages')
    before, after = proposal[key], serial[key]
    if api == 'anthropic':
        before, after = map(protocols.strip_rolling_cache_marks, (before, after))
    assert llm._wire_json(before) == llm._wire_json(after[:len(before)])
    for field in ('tools', 'instructions', 'system', 'systemInstruction', 'prompt_cache_key'):
        assert llm._wire_json(proposal.get(field)) == llm._wire_json(serial.get(field))
    assert client.telemetry.summary()['append_only_rate'] == 1.0


@pytest.mark.parametrize('lease', [False, True])
@pytest.mark.parametrize('encrypted_history', [False, True])
def test_split_uses_successful_responses_retry_prefix(repo, monkeypatch, lease, encrypted_history):
    store, trunk, tools = repo
    if lease:
        monkeypatch.setattr(loop, 'EXPLORE_LEASE_STEPS', 1)
    client = OpenAIStreamClient('http://example.invalid', 'test', api='responses')
    requests = []
    reasoning = {'type': 'reasoning', 'id': 'rs_history', 'encrypted_content': 'opaque', 'summary': []}

    def stream(payload):
        if llm._ACTIVE_BRANCH.get() != trunk:
            return ModelReply(text='child done')
        requests.append(payload)
        if len(requests) == 1:
            reply = tool('read', file_path='code.py')
            if encrypted_history:
                output = [reasoning, {'type': 'function_call', 'call_id': 'call', 'name': 'read',
                                      'arguments': json.dumps({'file_path': 'code.py'})}]
                reply = client._parse_responses_json(json.dumps({'output': output}).encode())
            return reply
        if len(requests) == 2:
            raise llm.ModelHTTPError('cannot decrypt reasoning item', status=400, retryable=False)
        if len(requests) == 3:
            return ModelReply(text=LEASE if lease else SPLIT)
        return ModelReply(text='trunk done')

    client._stream_once = stream
    result = asyncio.run(loop.run_branch(store, trunk, client, tools, BatchRunner(2),
                                         turn=SplitTurn(trunk, explicit_split=True)))
    assert (result.state, result.text, result.error) == ('COMPLETE', 'trunk done', None)
    _, rejected, successful, next_step = requests
    assert (reasoning in rejected['input']) == encrypted_history
    assert reasoning not in successful['input']
    if encrypted_history:
        assert len(store.branches()) == 1
        assert 'Split declined' in next_step['input'][-1]['content'][0]['text']
        assert reasoning not in next_step['input']  # Rejected items stay suppressed on the next step.
        assert not any(m['role'] == 'assistant' and m['content'] in (SPLIT, LEASE) for m in store.projection(trunk))
    else:
        assert rejected['input'] == successful['input'] and len(store.branches()) == 3


@pytest.mark.parametrize('lens', ['[W1/2] Focus', 'Worldline collapse'])
def test_hard_fold_retains_unanswered_directive(repo, lens):
    store, trunk, tools = repo
    store.append_node(trunk, [{'role': 'assistant', 'content': 'x' * 40000}])
    # More unanswered groups than the normal hot tail, and larger than its cap.
    for i in range(4):
        store.append_node(trunk, [{'role': 'context', 'content': lens + str(i)}])
    tail = store.projection(trunk)[-4:]
    assert context.preflight_fold(store, store.branch(trunk), SimpleNamespace(hard_context_tokens=8000),
                                  None, store.projection(trunk), tools=tools,
                                  contract=VerificationContract(store.tree_id(trunk), ()))
    assert store.projection(trunk)[-4:] == tail


@pytest.mark.parametrize('case,expected', [('explicit', 0), ('files', 1), ('steps', 8), ('small', None), ('off', None)])
def test_awakening_is_a_single_append(repo, case, expected):
    store, trunk, _ = repo
    names = seed_files(repo, 2 if case == 'steps' else 3)
    requests = []

    def respond(bid, messages, definitions):
        requests.append(messages)
        if len(requests) == 1 and case == 'files':
            return inspect_files(names)
        if len(requests) < (10 if case in ('steps', 'off') else 3):
            return tool('read', file_path=names[len(requests) % len(names)], offset=len(requests))
        return ModelReply(text='done')

    result = run(repo, respond, options={'explicit_split': case in ('explicit', 'off'),
                                        'max_worldlines': 0 if case == 'off' else 4})
    assert result.state == 'COMPLETE', result.error
    seen = [idx for idx, msgs in enumerate(requests) if any(SPLIT_CONTEXT_NOTE in (m['content'] or '') for m in msgs)]
    assert (seen[0] if seen else None) == expected
    assert sum(SPLIT_CONTEXT_NOTE in (m['content'] or '') for m in store.projection(trunk)) == (expected is not None)
    for a, b in zip(requests, requests[1:]):
        assert b[:len(a)] == a


@pytest.mark.parametrize('lease', [False, True])
def test_glob_cannot_offer_or_bypass_split(repo, monkeypatch, lease):
    store, trunk, _ = repo
    names = seed_files(repo, 20)
    if lease:
        monkeypatch.setattr(loop, 'EXPLORE_LEASE_STEPS', 1)
    turn = SplitTurn(trunk, allow_probe=True)

    def respond(bid, messages, definitions):
        assert bid == trunk and not turn.offered and SPLIT_CONTEXT_NOTE not in str(messages)
        if not turn.discovered:
            return tool('glob', pattern='mod*.py')
        if definitions is None:
            assert 'STEWARD_STATUS: SPLIT' not in messages[-1]['content']
            assert 'STEWARD_STATUS: PROBE' in messages[-1]['content']
            return ModelReply(text=LEASE)  # Even an unsolicited checkpoint split must not fork.
        if not turn.touched:
            assert turn.declined == lease
            return tool('write', file_path='code.py', content='fixed\n')
        return ModelReply(text='done')

    result = run(repo, respond, turn=turn)
    assert (result.state, result.text, result.steps) == ('COMPLETE', 'done', 3), result.error
    assert turn.discovered == set(names) and not turn.inspected and turn.touched == {'code.py'}
    assert not turn.offer_ready(8, 100) and turn.probe_eligible(100) and len(store.branches()) == 1


def test_workset_tracking_continues_after_offer(repo):
    _, trunk, _ = repo
    names = seed_files(repo, 2)
    turn = SplitTurn(trunk, explicit_split=True)
    script = iter([tool('read', file_path='code.py'), tool('grep', pattern='line', include=names[0]),
                   tool('bash', command=f'echo ./{names[1]}; echo not-in-snapshot'),
                   tool('write', file_path='new.py', content='new'), ModelReply(text='done')])
    result = run(repo, lambda *_: next(script), turn=turn)
    assert result.state == 'COMPLETE' and turn.offered, result.error
    assert turn.inspected == {'code.py'} and turn.touched == {'new.py'}
    assert turn.discovered == set(names) and turn.observed == {*names, 'code.py', 'new.py'}


@pytest.mark.parametrize('first,second', [
    ('own=code.py', 'own=./code.py'), ('own=pkg/mod', 'own=+pkg/mod/sub.py'),
    ('own=+pkg/mod/sub.py', 'own=pkg/mod'), ('pkg/a.py, pkg/b.py', 'pkg//b.py'),
    ('own=pkg/mod', r'pkg\mod\sub.py'), ('own=one; own=two', 'own=two'),
])
def test_overlapping_slice_plans(first, second):
    with pytest.raises(worldline.PolicyDeclined, match='overlapping slice file ownership'):
        worldline.parse_slice_plans([f'A; {first}; check=unit', f'B; {second}; acceptance'])


@pytest.mark.parametrize('bad', ['', '+', '../outside', 'pkg/../file', '/absolute', r'C:\file', '~/home',
                                 '.git/config', '.venv/bin/python', '+.steward-race-apply-x/payload'])
def test_invalid_slice_ownership(bad):
    with pytest.raises(worldline.PolicyDeclined):
        worldline.parse_slice_plans([f'A; own={bad}', 'B; own=b.py'])


def test_workspace_protection_and_repeated_policy_decline(repo, monkeypatch):
    store, trunk, tools = repo
    tools.protected.add(tools.workspace / 'excluded')
    monkeypatch.setattr(session, 'create_race_root', lambda *a, **kw: pytest.fail('staged rejected split'))
    directive = 'STEWARD_SPLIT: ["A; own=+excluded/private.py", "B; own=code.py"]'
    result = run(repo, lambda *_: ModelReply(text=directive))
    assert (result.state, result.steps, result.error) == ('INCOMPLETE', 2, None)
    assert sum('protected slice file ownership' in (m.get('content') or '') for m in store.projection(trunk)) == 1
    assert len(store.branches()) == 1


def test_disjoint_tagged_and_positional_slices_at_minimum_budget(repo):
    store, trunk, _ = repo
    tasks = ['A; own=code.py,+pkg/mod; check=pytest -q tests/test_a.py',
             'B; pkg/module/file.py, tests/test_a.py; acceptance']
    script = iter(['STEWARD_SPLIT: ' + json.dumps(tasks), 'done'])
    result = run(repo, lambda bid, *_: ModelReply(text=next(script) if bid == trunk else 'ok'), max_steps=19)
    assert (result.state, result.text, len(store.branches())) == ('COMPLETE', 'done', 3), result.error


@pytest.mark.parametrize('text', ['Prose: ' + SPLIT, '```\n' + SPLIT + '\n```', 'Example:\n```\n' + SPLIT + '\n```'])
def test_split_never_matches_a_substring(text):
    assert worldline.parse_split(text, 4) is None


def test_split_accepts_stage_preamble_and_multiline_json():
    preamble = 'core/model.py is ready. Splitting exporters:\n\nSTEWARD_SPLIT: [\n  "json slice",\n  "csv slice"\n]'
    assert worldline.parse_split(preamble, 4) == ['json slice', 'csv slice']
    assert worldline.parse_split(preamble + '\nSTEWARD_STATUS: SPLIT', 4, lease=True) == ['json slice', 'csv slice']


@pytest.mark.parametrize('text,lease', [(SPLIT + ' and more', False), (' ' + LEASE, True), (SPLIT, True),
    (LEASE.replace('\n', '\n '), True), ('STEWARD_STATUS: SPLIT', True), ('STEWARD_SPLIT: [1,2]', False),
    ('STEWARD_SPLIT: ["a"," a "]', False), ('STEWARD_SPLIT: ["a"," "]', False),
    ('STEWARD_SPLIT: ["a","' + 'x' * (worldline._MAX_SLICE_CHARS + 1) + '"]', False), ('STEWARD_SPLIT: ["a","b","c"]', False)])
def test_invalid_whole_reply(text, lease):
    with pytest.raises(worldline.Declined):
        worldline.parse_split(text, 2, lease=lease)
    assert worldline.parse_split('  STEWARD_SPLIT: [" a", "b "]  ', 2) == ['a', 'b']
    long_slice = 'x' * 1200
    assert worldline.parse_split(f'STEWARD_SPLIT: ["a", "{long_slice}"]', 2) == ['a', long_slice]


@pytest.mark.parametrize('cause', ['malformed', 'renewed', 'external', 'quota', 'correction', 'recovery'])
def test_declined_split_continues_serially(repo, monkeypatch, cause):
    store, trunk, tools = repo
    if cause == 'renewed':
        monkeypatch.setattr(loop, 'EXPLORE_LEASE_STEPS', 1)
    if cause == 'correction':
        tools.verification_commands = ('true',)
    if cause == 'external':
        big = tools.workspace / 'large'
        big.write_bytes(b'x' * (2**21 + 1))
        materialize_scratch = snapshots.materialize_scratch

        def missing(*args, **kwargs):
            big.unlink()  # Cached external source vanished *after* capturing B.
            return materialize_scratch(*args, **kwargs)

        monkeypatch.setattr(snapshots, 'materialize_scratch', missing)
    calls = []

    def respond(bid, messages, definitions):
        if bid != trunk:
            assert cause == 'quota'
            return ModelReply(text='no changes')
        calls.append(messages)
        if any('Split declined' in (m['content'] or '') for m in messages):
            assert definitions is not None
            if cause == 'correction' and messages[-1]['role'] != 'tool':
                return tool('bash', command='true')
            return ModelReply(text='serial conclusion')
        if cause == 'renewed':
            if len(calls) == 1:
                return tool('read', file_path='code.py')
            if definitions is None:
                return ModelReply(text='keep going\nSTEWARD_STATUS: RENEW')
            assert 'lease renewed' in messages[-1]['content']
        if cause == 'correction':
            if len(calls) == 1:
                return tool('write', file_path='a', content='new')
            if len(calls) == 2:
                return ModelReply(text='premature')
        if cause == 'recovery' and len(calls) == 1:
            raise llm.ModelResponseError.output_limit('reply')
        return ModelReply(text=SPLIT if cause != 'malformed' else 'STEWARD_SPLIT: {')

    result = run(repo, respond)
    assert (result.state, result.text, result.error) == ('COMPLETE', 'serial conclusion', None)
    assert sum('Split declined' in (m['content'] or '') for m in store.projection(trunk)) == 1
    assert len(store.branches()) == (3 if cause == 'quota' else 1)
    clean(store, trunk)


def test_repeated_decline_stops_without_false_completion(repo):
    result = run(repo, lambda *_: ModelReply(text='STEWARD_SPLIT: nope'))
    assert (result.state, result.steps) == ('INCOMPLETE', 2)


@pytest.mark.parametrize('conflict', [False, True])
def test_live_publication_verification_and_authored_undo(repo, conflict):
    store, trunk, tools = repo
    ws = tools.workspace
    tools.verification_commands = ('true',)
    entry = {'branch_id': trunk}
    config.update_session_index(ws, entry)
    events = []
    stages = defaultdict(int)

    def respond(bid, messages, definitions):
        stages[bid] += 1
        n = stages[bid]
        if bid == trunk:
            if n == 1:
                return tool('write', file_path='serial', content='before split')
            if n == 2:
                (ws / 'user-before-split').write_text('saved while deciding')
                return ModelReply(text=SPLIT)
            if n == 3:
                assert store.verification_contract(bid).commands == ('true',)
                assert not store.receipts(bid)
                return ModelReply(text='child checks passed')  # Must be rejected on P.
            if n == 4:
                assert 'Run these checks' in messages[-1]['content']
                return tool('bash', command='true')
            return ModelReply(text='Verified on the trunk.')
        if n == 1:
            if '[W2/' in messages[-1]['content']:
                (ws / ('code.py' if conflict else 'user')).write_text('editor save')
                return ModelReply(text='no changes')
            return tool('write', file_path='code.py', content='authored')
        return tool('bash', command='true') if n == 2 else ModelReply(text='slice complete')

    result = run(repo, respond, on_event=events.append)
    if conflict:
        assert result.state == 'INCOMPLETE' and 'workspace conflict' in result.error
        assert store.projection(trunk)[-1]['content'] == SPLIT
        assert store.raw_chain(trunk)[-1]['messages'][-1].get('worldline_split') is True
    else:
        assert result.state == 'COMPLETE', result.error
        split_node = next(n for n in store.raw_chain(trunk)
                          if any(m.get('worldline_split') for m in n['messages']))
        node, = [n['id'] for n in store.raw_chain(trunk) if n['parent'] == split_node['id']]
        collapse_msg = store.node(node)['messages'][0]
        assert 'undo_deltas' not in (config.lookup_session(ws) or {})
        assert collapse_msg['collapse_merged'] != store.node(node)['tree_id'] == result.tree_id
        assert [r['tree_id'] for r in store.receipts(trunk)] == [result.tree_id]
        assert snapshots.read_text(store.db, result.tree_id, 'user') == 'editor save'
        assert 'COMPLETE (no changes)' in collapse_msg['content']
    # Fresh entry without any index.json sidecar still undoes safely from SQLite alone.
    restored, _ = session.undo_in_store(store, trunk, {'branch_id': trunk}, None, ws)
    assert (ws / 'user-before-split').read_text() == 'saved while deciding'
    if conflict:
        assert (ws / 'code.py').read_text() == 'editor save'
    else:
        assert (ws / 'user').read_text() == 'editor save'
        assert (ws / 'code.py').read_text() == 'def initial(): pass\n'
    assert not (ws / 'serial').exists()
    assert store.tree_id(restored) == snapshots.capture(store.db, ws)
    clean(store, trunk)


def test_undo_after_cancellation_at_split_preserves_observed_save(repo):
    store, trunk, tools = repo
    ws = tools.workspace

    def respond(*_):
        (ws / 'code.py').write_text('editor save')
        return ModelReply(text=SPLIT)

    def cancel(event):
        if event['type'] == 'worldline.split':
            asyncio.current_task().cancel()

    with pytest.raises(asyncio.CancelledError):
        run(repo, respond, on_event=cancel)
    assert store.branch(trunk).state == 'INCOMPLETE' and len(store.branches()) == 1
    session.undo_in_store(store, trunk, {'branch_id': trunk}, None, ws)
    assert (ws / 'code.py').read_text() == 'editor save'


@pytest.mark.parametrize('admit', [True, False])
def test_partial_admission_and_local_failure_receipts(repo, admit):
    store, trunk, tools = repo
    calls = defaultdict(int)
    ledgers = []

    def respond(bid, messages, definitions):
        calls[bid] += 1
        if bid == trunk:
            if calls[bid] == 1:
                return ModelReply(text='STEWARD_SPLIT: ["edit", "fail", "inspect"]')
            ledgers.append(messages[-1]['content'])
            return ModelReply(text='serial verification')
        i = store.branch(bid).workspace.name
        if i == 'w2':
            if calls[bid] == 1:
                return tool('bash', command='touch withheld; exit 2')
            raise RuntimeError('local failure')
        if i == 'w1' and admit and calls[bid] == 1:
            return tool('write', file_path='keep', content='slice')
        return ModelReply(text='finished')

    result = run(repo, respond)
    assert result.text == 'serial verification', result.error
    ledger, = ledgers
    assert 'W2 WITHHELD (FAILED — slice changes were NOT applied to workspace)' in ledger and "files=['withheld']" in ledger
    assert 'branch=' not in ledger and 'tree=' not in ledger
    assert 'local failure' in ledger and 'exit=2' in ledger and 'W3 COMPLETE (no changes)' in ledger
    assert ('W1 Admitted' if admit else 'W1 COMPLETE (no changes)') in ledger
    assert not store.receipts(trunk)
    assert not (tools.workspace / 'withheld').exists() and (tools.workspace / 'keep').exists() == admit
    failed, = [b for b in store.branches() if b.state == 'FAILED']
    assert 'withheld' in snapshots.list_files(store.db, failed.tree_id)
    clean(store, trunk)


@pytest.mark.parametrize('stage', ['setup', 'mid-run', 'pre-publish', 'post-publish', 'timeout'])
def test_structured_lifetime(repo, stage, monkeypatch):
    store, trunk, tools = repo
    entered = set()
    settled = set()
    events = []

    class Model:
        async def complete(self, messages, tools, branch_id):
            if branch_id == trunk:
                return ModelReply(text='done' if events and 'worldline.collapse' in events else SPLIT)
            if stage in ('mid-run', 'timeout'):
                entered.add(branch_id)
                if len(entered) == 2 and stage == 'mid-run':
                    parent.cancel()
                try:
                    await asyncio.Future()
                finally:
                    assert store.branch(branch_id).workspace.exists()
                    settled.add(branch_id)
            if messages[-1]['role'] == 'context':
                return tool('write', file_path=store.branch(branch_id).workspace.name, content='ok')
            return ModelReply(text='done')

    def event(e):
        events.append(e['type'])
        if (stage, e['type']) in [('setup', 'worldline.split'), ('post-publish', 'worldline.collapse')]:
            parent.cancel()

    merge = snapshots.merge_trees

    def cancel_before(*args):
        result = merge(*args)
        parent.cancel()
        return result

    if stage == 'pre-publish':
        monkeypatch.setattr(snapshots, 'merge_trees', cancel_before)

    async def exercise():
        nonlocal parent
        turn = SplitTurn(trunk, explicit_split=True, timeout=0.05 if stage == 'timeout' else 30)
        parent = asyncio.create_task(loop.run_branch(store, trunk, Model(), tools, BatchRunner(2),
                                                     turn=turn, on_event=event))
        if stage == 'timeout':
            assert (await parent).state == 'COMPLETE'
            assert store.projection(trunk)[-2]['content'].count(
                'WITHHELD (INCOMPLETE — slice changes were NOT applied to workspace)') == 2
            assert 'timeout' in store.projection(trunk)[-2]['content']
        else:
            with pytest.raises(asyncio.CancelledError):
                await parent
            assert store.branch(trunk).state == 'INCOMPLETE'
            assert (tools.workspace / 'w1').exists() == (stage == 'post-publish')
            assert (store.projection(trunk)[-1]['role'] == 'assistant') == (stage != 'post-publish')

    parent = None
    asyncio.run(exercise())
    assert settled == entered
    clean(store, trunk)


def test_level_triggered_slots_and_budget(repo):
    store, trunk, tools = repo
    base = store.tree_id(trunk)
    bus = worldline._WorldlineBus(store.db, base)
    path = 'code.py'
    source = tools.workspace / path

    def update(i, tree, reads=()):
        text, commit = bus.prepare(i, tree, reads)
        commit()
        return text

    for n in range(3):
        source.write_text(f'def symbol_{n}(): pass\n')
        tree = snapshots.capture(store.db, tools.workspace)
        update(1, tree)
    update(1, base)  # Reverted before any delivery.
    assert not update(2, base, [path])
    update(1, tree)
    notice, discarded = bus.prepare(2, base, [])
    assert not bus.delivered and notice == update(2, base)
    assert 'modified' in notice and 'nearby symbols: 1: def symbol_2' in notice
    assert not update(2, base)
    assert 'modified' in update(3, base, [path])  # RAW, no further write required.
    update(1, base)
    assert 'reverted to base' in update(2, base) and not update(2, base)
    source.unlink()
    update(1, snapshots.capture(store.db, tools.workspace))
    assert 'deleted' in update(2, base) and not update(2, base)
    source.write_text('def initial(): pass\n')
    source.chmod(0o755)
    update(1, snapshots.capture(store.db, tools.workspace))
    assert 'mode changed' in update(2, base)
    source.chmod(0o644)
    names = []
    for n in range(40):
        name = '猫' * 65 + str(n)
        names.append(name)
        (tools.workspace / name).write_bytes(b'x\0')
    update(1, snapshots.capture(store.db, tools.workspace))
    emitted = []
    while chunk := update(4, base, names):
        assert len(chunk.encode()) <= 4000
        emitted.append(chunk)
    assert len(emitted) > 1 and all(len(line.encode()) <= 1500 for c in emitted for line in c.splitlines())
    assert all(sum(p + ':' in c for c in emitted) == 1 for p in names)
    assert 'changed hunks' not in ''.join(emitted)


def test_bus_tool_delivery_keeps_raw_receipt_and_no_user_node(repo):
    store, trunk, tools = repo
    base = store.tree_id(trunk)
    bus = worldline._WorldlineBus(store.db, base)
    (tools.workspace / 'missing').write_text('new')
    tree = snapshots.capture(store.db, tools.workspace)
    (tools.workspace / 'missing').unlink()
    bus.prepare(1, tree, ())[1]()

    class Reader:
        async def complete(self, *args, **kwargs):
            return ModelReply(tool_calls=[ToolCall('r', 'read', {'file_path': 'missing', 'outline': True}),
                                         ToolCall('b', 'bash', {'command': 'echo receipt'})])

    asyncio.run(loop.step(store, trunk, Reader(), tools, BatchRunner(2), channel=(bus, 2), step_index=1))
    messages = store.projection(trunk)
    assert messages[-1]['role'] == 'tool' and '[W1] missing: added' in messages[-1]['content']
    receipt, = store.receipts(trunk)
    assert '[W1]' not in receipt['output'] and context.exit_code(receipt['output']) == 0
    assert [m['content'] for m in messages if m['role'] == 'user'] == ['Implement the task']
    reads = [ToolCall('r', 'read', {'file_path': str(p)}) for p in
             [tools.spill_dir / 'log', tools.workspace.parent / 'external', tools.workspace / 'missing']]
    assert list(worldline.read_paths(reads, tools)) == ['missing']


def test_cli_options():
    for prefix in ([], ['run'], ['race'], ['acp']):
        args = cli._parser().parse_args([*prefix, '--split', '--max-worldlines', '0'])
        assert args.split and args.max_worldlines == 0
        assert cli._parser().parse_args(prefix).max_worldlines == 4
    with pytest.raises(SystemExit):
        cli.main(['run', '--max-worldlines', '-1', 'task'])


@pytest.mark.parametrize('reply', ['STEWARD_STATUS: SPLIT', '  ' + LEASE, LEASE + '\n\n'])
def test_declined_checkpoint_omits_transient_question(repo, monkeypatch, reply):
    store, trunk, _ = repo
    monkeypatch.setattr(loop, 'EXPLORE_LEASE_STEPS', 1)

    def respond(bid, messages, definitions):
        if definitions is None:
            assert messages[-1]['role'] == 'context' and 'STEWARD_STATUS: SPLIT' in messages[-1]['content']
            return ModelReply(text=reply)
        if 'Split declined' in messages[-1]['content']:
            return ModelReply(text='serial')
        return tool('read', file_path='code.py')

    result = run(repo, respond)  # Explicitly enable the checkpoint offer after one read.
    assert (result.state, result.text, result.error) == ('COMPLETE', 'serial', None)
    assert len(store.branches()) == 1 and 'lease checkpoint' not in str(store.projection(trunk))


@pytest.mark.parametrize('lease', [False, True])
@pytest.mark.parametrize('late', ['steps', 'context'])
def test_late_split_suppressed_and_replayably_declined(repo, monkeypatch, lease, late):
    store, trunk, tools = repo
    turn = SplitTurn(trunk, explicit_split=True, allow_probe=True)
    steps = worldline.MAX_SPLIT_TRUNK_STEPS + (late == 'steps')
    tokens = 9000 if late == 'context' else 1000
    monkeypatch.setattr(context, 'estimated_tokens', lambda *_: tokens)

    async def complete(messages, tools, branch_id):
        assert SPLIT_CONTEXT_NOTE not in str(messages) and worldline.PROBE_CONTEXT_NOTE in str(messages)
        if lease:
            assert 'STEWARD_STATUS: SPLIT' not in messages[-1]['content']
            assert 'STEWARD_STATUS: PROBE' in messages[-1]['content']
        return ModelReply(text=LEASE if lease else SPLIT)

    model = SimpleNamespace(complete=complete, soft_fold_tokens=15000, soft_fold_low_tokens=10000,
                            hard_context_tokens=20000)
    if lease:
        asyncio.run(loop._lease_checkpoint(store, trunk, model, tools, DEFAULT_SYSTEM_PROMPT, None,
                                           steps=steps, max_steps=100, wrote_workspace=False, turn=turn,
                                           trunk_steps=steps, contract=VerificationContract(store.tree_id(trunk), ())))
    else:
        asyncio.run(loop.step(store, trunk, model, tools, BatchRunner(2), step_index=steps + 1,
                              max_steps=100, _turn=turn, trunk_steps=steps))
    assert not turn.offered and turn.declined and len(store.branches()) == 1
    assistant, note = store.projection(trunk)[-2:]
    assert assistant['content'] == (LEASE if lease else SPLIT)
    assert 'STEWARD_SPLIT declined' in note['content']


def test_soft_fold_before_split_is_shared_by_all_children(repo):
    store, trunk, tools = repo
    store.append_node(trunk, [{'role': 'assistant', 'content': 'x' * 24000}])
    client = OpenAIStreamClient('http://example.invalid', 'test', fold_tokens=32000)
    # Between the headroom threshold and the hard guard; not a mandatory hard fold.
    store.append_node(trunk, [{'role': 'assistant', 'content': 'y' * 5000}])
    seen = {}

    def stream(payload):
        bid = llm._ACTIVE_BRANCH.get()
        seen.setdefault(bid, payload['messages'])
        return ModelReply(text=SPLIT if bid == trunk and len(seen) == 1 else 'done')

    client._stream_once = stream
    result = asyncio.run(loop.run_branch(store, trunk, client, tools, BatchRunner(2), turn=SplitTurn(trunk, True)))
    assert result.state == 'COMPLETE' and result.folded and len(seen) == 3, result.error
    checkpoint, = store.folds(trunk)
    for bid in seen:
        assert store.folds(bid)[0]['checkpoint_node_id'] == checkpoint['checkpoint_node_id']
        assert seen[bid][:len(seen[trunk])] == seen[trunk]


def test_filtered_child_base_and_empty_admission_observe_live_p(repo, monkeypatch, tmp_path):
    store, trunk, tools = repo
    base = store.tree_id(trunk)
    filtered = tmp_path / 'filtered'
    filtered.mkdir()
    child_base = snapshots.capture(store.db, filtered)
    monkeypatch.setattr(snapshots, 'race_base', lambda db, b: child_base if b == base else pytest.fail('wrong B'))
    merge = snapshots.merge_trees
    inputs = []

    def freeze(db, b, candidates):
        inputs.append((b, candidates))
        return merge(db, b, candidates)

    monkeypatch.setattr(snapshots, 'merge_trees', freeze)
    monkeypatch.setattr(race_apply, 'apply_tree_delta', lambda *_: pytest.fail('published an empty delta'))

    def respond(bid, messages, definitions):
        if bid == trunk:
            if 'Worldline collapse' in messages[-1]['content']:
                assert snapshots.read_text(store.db, store.tree_id(trunk), 'editor') == 'saved'
                return ModelReply(text='verified')
            return ModelReply(text=SPLIT)
        assert store.tree_id(bid) == child_base and not (store.branch(bid).workspace / 'code.py').exists()
        (tools.workspace / 'editor').write_text('saved')
        return ModelReply(text='no changes')

    assert run(repo, respond).text == 'verified'
    assert inputs == [(child_base, [])] and (tools.workspace / 'code.py').exists()


def test_failed_node_commit_does_not_ack_bus(repo, monkeypatch):
    store, trunk, tools = repo
    base = store.tree_id(trunk)
    path = tools.workspace / 'code.py'
    old = path.read_text()
    path.write_text('def different(): pass\n')
    writer = snapshots.capture(store.db, tools.workspace)
    path.write_text(old)
    bus = worldline._WorldlineBus(store.db, base)
    bus.prepare(2, writer, ())[1]()

    class Model:
        async def complete(self, *args, **kwargs):
            return tool('read', file_path='code.py')

    def fail(bid, messages, **kw):
        assert '[W2] code.py: modified' in messages[-1]['content']
        raise RuntimeError('commit failed')

    monkeypatch.setattr(store, 'append_step', fail)
    with pytest.raises(RuntimeError, match='commit failed'):
        asyncio.run(loop.step(store, trunk, Model(), tools, BatchRunner(1), channel=(bus, 1), step_index=1))
    assert not bus.delivered and 1 not in bus.views


def test_orphan_split_liveness(repo, tmp_path):
    store, trunk, _ = repo
    child = store.fork(store.branch(trunk).head_id, tmp_path / 'steward-split-test' / 'w1', source_branch=trunk)
    store.set_state(child, 'RUNNING')
    session.reconcile_session_liveness(store, {}, None, persist=False)
    assert store.branch(child).state == 'INCOMPLETE'


def test_cli_explicit_offer_bound_to_the_turn(tmp_path, monkeypatch):
    monkeypatch.setenv('STEWARD_HOME', str(tmp_path / 'state'))
    ws = tmp_path / 'ws'
    ws.mkdir()
    client = OpenAIStreamClient('http://example.invalid', 'test')
    requests = []

    def respond(payload):
        requests.append(payload)
        return ModelReply(text='done')

    client._stream_once = respond
    monkeypatch.setattr(cli, '_make_model', lambda *_: client)
    for options in (['--split'], ['--split', '--max-worldlines', '0']):
        assert cli.main(['run', '--cwd', str(ws), '--no-guide', '--model', 'test', '--base-url', client.base_url,
                         *options, 'inspect']) == 0
    assert SPLIT_CONTEXT_NOTE in requests[0]['messages'][-1]['content']
    assert SPLIT_CONTEXT_NOTE not in requests[1]['messages'][-1]['content']


def test_children_decoupled_from_global_check_until_trunk_verify(repo):
    store, trunk, tools = repo
    ws = tools.workspace
    global_check = 'test -f slice1.txt && test -f slice2.txt'
    tools.verification_commands = (global_check,)
    turns = defaultdict(int)

    def respond(bid, messages, definitions):
        turns[bid] += 1
        n = turns[bid]
        if bid == trunk:
            if n == 1:
                return ModelReply(text='STEWARD_SPLIT: ["create slice1", "create slice2"]')
            if n == 2:
                # Global check must still run on the merged live workspace P.
                return tool('bash', command=global_check)
            return ModelReply(text='Both slices merged and globally verified.')
        target = 'slice1.txt' if '[W1/' in messages[-1]['content'] else 'slice2.txt'
        return tool('write', file_path=target, content=target) if n == 1 else ModelReply(text=f'wrote {target}')

    result = run(repo, respond)
    assert result.state == 'COMPLETE', result.error
    assert (ws / 'slice1.txt').read_text() == 'slice1.txt'
    assert (ws / 'slice2.txt').read_text() == 'slice2.txt'
    assert any(r['command'] == global_check and r['exit_code'] == 0 for r in store.receipts(trunk))


def test_trunk_closing_reserve_bounds_child_budgets(repo):
    store, trunk, _ = repo
    child_steps = defaultdict(int)
    trunk_steps_after = 0

    def respond(bid, messages, definitions):
        nonlocal trunk_steps_after
        if bid == trunk:
            if not any('Worldline collapse' in (m.get('content') or '') for m in messages):
                return ModelReply(text='STEWARD_SPLIT: ["s1", "s2", "s3", "s4"]')
            trunk_steps_after += 1
            if trunk_steps_after < 5:
                return tool('write', file_path='trunk.txt', content=f't{trunk_steps_after}')
            return ModelReply(text='resolved and verified')
        if definitions is None:
            return ModelReply(text='keep going\nSTEWARD_STATUS: RENEW')
        child_steps[bid] += 1
        return tool('write', file_path=f'{bid}.txt', content=f's{child_steps[bid]}')

    # Step 1 leaves remaining=110; K=4 -> (110 - 6) // 4 = 26 steps each, leaving 6 steps for trunk.
    result = run(repo, respond, max_steps=111)
    assert result.state == 'COMPLETE' and result.text == 'resolved and verified'
    assert len(child_steps) == 4 and all(n == 26 for n in child_steps.values())
    assert trunk_steps_after == 5 and result.steps == 1 + 4 * 26 + 5 == 110


@pytest.mark.parametrize('max_steps,offered', [(9, False), (18, False), (24, True)])
def test_insufficient_headroom_declines_and_continues_serially(repo, max_steps, offered):
    store, trunk, _ = repo
    turn = SplitTurn(trunk, explicit_split=True)
    seen = []

    def respond(bid, messages, definitions):
        seen.append(messages[-1]['content'])
        if 'STEWARD_SPLIT declined' in seen[-1]:
            return ModelReply(text='serial fallback')
        return ModelReply(text='STEWARD_SPLIT: ["a", "b", "c"]')

    # At 24 steps the offer fits K=2 but K=3 gets only (23 - 6) // 3 = 5 steps each.
    result = run(repo, respond, turn=turn, max_steps=max_steps)
    assert (result.state, result.text, result.error) == ('COMPLETE', 'serial fallback', None)
    assert turn.offered == offered and turn.declined and not turn.splits_used
    assert any('insufficient verification headroom' in s for s in seen)
    assert len(store.branches()) == 1


@pytest.mark.parametrize('renewed', [False, True])
def test_explicit_split_checkpoint_once_after_first_mutation(repo, monkeypatch, renewed):
    store, trunk, _ = repo
    baseline = store.tree_id(trunk)
    if renewed:
        seed_files(repo, 1)  # Inherited changes are not a mutation this turn.
        monkeypatch.setattr(loop, 'EDIT_INITIAL_LEASE_STEPS', 1)
    checkpoints = []
    steps = 0
    start = iter([tool('read', file_path='code.py'), tool('bash', command='echo shell > shell.txt'),
                  tool('edit', file_path='code.py', old_string='missing', new_string='new'),
                  tool('write', file_path='code.py', content='def initial(): pass\n'),
                  tool('edit', file_path='code.py', old_string='initial', new_string='updated')])

    def respond(bid, messages, definitions):
        nonlocal steps
        if definitions is None:
            checkpoints.append(steps)
            assert SPLIT_CONTEXT_NOTE.splitlines()[-1] in messages[-1]['content']
            return ModelReply(text='more work\nSTEWARD_STATUS: RENEW')
        steps += 1
        if steps == 18:
            return ModelReply(text='done')
        return next(start, tool('write', file_path='next.txt', content=str(steps)))

    result = run(repo, respond, baseline_tree=baseline)
    assert result.state == 'COMPLETE', result.error
    assert checkpoints == ([1, 10] if renewed else [10])


@pytest.mark.parametrize('wrote_before', [True, False])
def test_active_split_extends_lease_limit_without_spurious_checkpoint(repo, monkeypatch, wrote_before):
    store, trunk, _ = repo
    monkeypatch.setattr(loop, 'EXPLORE_LEASE_STEPS', 5)
    monkeypatch.setattr(loop, 'EDIT_INITIAL_LEASE_STEPS', 10)
    turns = defaultdict(int)
    trunk_checkpoints = 0

    def respond(bid, messages, definitions):
        nonlocal trunk_checkpoints
        if definitions is None:
            if bid == trunk:
                trunk_checkpoints += 1
            return ModelReply(text='keep going\nSTEWARD_STATUS: RENEW')
        turns[bid] += 1
        n = turns[bid]
        if bid == trunk:
            if wrote_before and n == 1:
                return tool('write', file_path='base.txt', content='pre-split')
            if not any('Worldline collapse' in (m.get('content') or '') for m in messages):
                return ModelReply(text=SPLIT)
            # Run 3 post-collapse tool steps; total steps exceed EDIT_INITIAL_LEASE_STEPS (10)
            # because children spent 12 steps, yet lease_limit must stay extended across steps.
            if n <= (5 if wrote_before else 4):
                return tool('write', file_path='trunk.txt', content=f'after-{n}')
            return ModelReply(text='done without spurious checkpoint')
        if n <= 5:
            return tool('write', file_path=f'{bid}.txt', content=f'child-{n}')
        return ModelReply(text='slice done')

    result = run(repo, respond, max_steps=40)
    assert result.state == 'COMPLETE' and result.text == 'done without spurious checkpoint'
    assert trunk_checkpoints == 0 and result.steps > loop.EDIT_INITIAL_LEASE_STEPS


def test_parse_slice_checks():
    tasks = [
        'scope A; own=a.py,tests/test_a.py; check=pytest -q tests/test_a.py',
        'scope B; own=+pkg/b.py; check=PYTHONPATH=. pytest -q -k "a=b"',
        'scope C; CHECK = python -m unittest; own=c.py',
        'scope D; own=d.py',
        'scope E; own=e.py; check=   ',
    ]
    assert worldline.parse_slice_checks(tasks) == [
        'pytest -q tests/test_a.py',
        'PYTHONPATH=. pytest -q -k "a=b"',
        'python -m unittest',
        None,
        None,
    ]


def test_split_budget_note_and_single_injection_no_spam(repo, monkeypatch):
    budget_112 = worldline.split_budget_note(112, 4)
    assert '112 steps left' in budget_112 and '6 reserved' in budget_112
    assert 'K=2 -> 53 steps/slice, K=3 -> 35, K=4 -> 26' in budget_112
    assert 'WITHHELD' in budget_112

    budget_23 = worldline.split_budget_note(23, 4)
    assert 'K=2 -> 8 steps/slice' in budget_23 and 'K=3' not in budget_23 and 'K=4' not in budget_23
    assert worldline.split_budget_note(17, 4) == ''
    assert worldline.split_budget_note(None, 4) == ''
    assert worldline.split_budget_note(112, 1) == ''

    lease_with_split = context.lease_checkpoint_prompt(
        8, 120, False, False, False, blast_radius='changed_files=0 (+0/-0)', allow_split=True)
    assert '112 steps left' in lease_with_split and 'K=2 -> 53 steps/slice, K=3 -> 35, K=4 -> 26' in lease_with_split
    lease_without_split = context.lease_checkpoint_prompt(
        8, 120, False, False, False, blast_radius='changed_files=0 (+0/-0)', allow_split=False)
    assert 'Split step budget:' not in lease_without_split

    store, trunk, _ = repo
    monkeypatch.setattr(loop, 'EXPLORE_LEASE_STEPS', 3)
    requests = []
    checkpoint_prompts = []

    def respond(bid, messages, definitions):
        if definitions is None:
            checkpoint_prompts.append(messages[-1]['content'])
            return ModelReply(text='continuing serially\nSTEWARD_STATUS: RENEW')
        requests.append(messages)
        if len(requests) <= 4:
            return tool('read', file_path='code.py', offset=len(requests))
        return ModelReply(text='done')

    result = run(repo, respond, max_steps=120)
    assert result.state == 'COMPLETE' and len(checkpoint_prompts) == 1
    # Step 1 emits SPLIT_CONTEXT_NOTE + live budget (119 steps left); steps 2..4 do NOT re-inject.
    first_split_block = next(
        b for b in requests[0][-1]['content'].split('\n\n') if b.startswith(SPLIT_CONTEXT_NOTE)
    )
    assert '119 steps left' in first_split_block and 'K=2 -> 56 steps/slice, K=3 -> 37, K=4 -> 28' in first_split_block
    for a, b in zip(requests[:3], requests[1:3]):
        assert b[:len(a)] == a
    split_blocks = [
        b for m in store.projection(trunk) if m['role'] == 'context'
        for b in m['content'].split('\n\n') if b.startswith(SPLIT_CONTEXT_NOTE)
    ]
    assert len(split_blocks) == 1
    # Transient lease checkpoint shows live remaining steps (120 - 3 = 117) without spamming stored context.
    assert '117 steps left' in checkpoint_prompts[0]
    assert 'K=2 -> 55 steps/slice, K=3 -> 37, K=4 -> 27' in checkpoint_prompts[0]


def test_child_lens_budget_and_fold_preserves_active_slice(repo):
    store, trunk, tools = repo
    store.append_user(trunk, 'Solve the entire repository task')
    tasks = [
        'Refactor alpha; own=+alpha.py; check=test -s alpha.py',
        'Refactor beta; own=+beta.py; check=test -s beta.py',
    ]
    seen_lenses = {}
    folded_receipts = {}

    def respond(bid, messages, definitions):
        if bid == trunk:
            if any('Worldline collapse' in (m.get('content') or '') for m in messages):
                return ModelReply(text='trunk done')
            return ModelReply(text='STEWARD_SPLIT: ' + json.dumps(tasks))
        if bid not in seen_lenses:
            lens = next(m['content'] for m in reversed(messages) if m['role'] == 'context')
            seen_lenses[bid] = lens
            return tool('write', file_path='alpha.py' if '[W1/2]' in lens else 'beta.py', content='ok\n')
        if bid not in folded_receipts:
            # Force two fold epochs on the child branch so both initial and repeated folds are tested.
            store.append_node(bid, [{'role': 'assistant', 'content': 'log ' * 10_000}])
            assert context.maybe_fold(store, bid, store.branch(bid).head_id, store.tree_id(bid),
                                      DEFAULT_SYSTEM_PROMPT, high_water_bytes=2000, min_reclaim=1, keep_tail=False)
            store.append_node(bid, [{'role': 'assistant', 'content': 'more ' * 10_000}])
            assert context.maybe_fold(store, bid, store.branch(bid).head_id, store.tree_id(bid),
                                      DEFAULT_SYSTEM_PROMPT, high_water_bytes=2000, min_reclaim=1, keep_tail=False)
            folded_receipts[bid] = [f['receipt'] for f in store.folds(bid)]
        return ModelReply(text='slice done')

    # max_steps=59 -> step 1 leaves remaining=58 -> (58 - 6) // 2 = 26 tool steps per slice.
    result = run(repo, respond, max_steps=59)
    assert result.state == 'COMPLETE' and len(seen_lenses) == 2
    for bid, lens in seen_lenses.items():
        assert 'no .git; budget=26 tool steps; unverified INCOMPLETE slices are WITHHELD at collapse' in lens
        assert 'before step 26' in lens
        epoch1, epoch2 = folded_receipts[bid]
        for receipt in (epoch1, epoch2):
            assert f'\nActive task:\nSolve the entire repository task\nActive slice: {lens}\n' in receipt

    # Probe lens ([P1/1]) is also preserved across folds, while trunk folds omit Active slice.
    probe = store.fork(store.branch(trunk).head_id, workspace=None, source_branch=trunk, carry_history=True)
    probe_lens = '[P1/1] Read-only diskless probe: inspect parser contract'
    store.append_node(probe, [{'role': 'context', 'content': probe_lens}])
    store.append_node(probe, [{'role': 'assistant', 'content': 'z' * 20_000}])
    assert context.maybe_fold(store, probe, store.branch(probe).head_id, store.tree_id(probe),
                              DEFAULT_SYSTEM_PROMPT, high_water_bytes=2000, min_reclaim=1, keep_tail=False)
    assert f'\nActive slice: {probe_lens}\n' in store.folds(probe)[-1]['receipt']

    store.append_node(trunk, [{'role': 'assistant', 'content': 't' * 20_000}])
    assert context.maybe_fold(store, trunk, store.branch(trunk).head_id, store.tree_id(trunk),
                              DEFAULT_SYSTEM_PROMPT, high_water_bytes=2000, min_reclaim=1, keep_tail=False)
    assert '\nActive slice:' not in store.folds(trunk)[-1]['receipt']
