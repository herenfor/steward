"""Diskless probes share the trunk's wire prefix, never ownership of its disk."""
import asyncio
import json
from collections import Counter, defaultdict
from functools import partial

import pytest

from agent_runtime.batch import BatchRunner
from steward import acp, cli, config, llm, loop, session, snapshots, worldline
from steward.dag import Store
from steward.llm import ModelReply, OpenAIStreamClient, ToolCall
from steward.paths import make_execution_policy
from steward.worldline import PROBE_COLLAPSE_NOTE, PROBE_CONTEXT_NOTE, SPLIT_CONTEXT_NOTE, SplitTurn
from test_acp import Wire, workspace
from test_worldline import SPLIT, repo, run, tool

PROBE = 'STEWARD_PROBE: ["research"]'
PAIR = 'STEWARD_PROBE: ["inputs", "outputs"]'
LEASE = PROBE + '\nSTEWARD_STATUS: PROBE'


def wire(value):
    return json.dumps(value, ensure_ascii=False, separators=(',', ':')).encode()


@pytest.mark.parametrize('api', ['chat', 'responses', 'responses-retry'])
@pytest.mark.parametrize('size', [3, 5, 6, 8])
@pytest.mark.parametrize('lease', [False, True])
def test_probe_wire(repo, monkeypatch, api, size, lease):
    store, trunk, base = repo
    readonly = size in (3, 5)
    factory = partial(acp.AcpTools, dsbot=object() if size in (5, 8) else None)
    tools = factory(db=store.db, workspace=None if readonly else base.workspace, spill_dir=base.spill_dir,
                    permissions='read-only' if readonly else 'workspace-write')
    turn = SplitTurn(trunk, allow_probe=True, explicit_split=True, child_tools=factory)
    if lease:
        monkeypatch.setattr(loop, 'EXPLORE_LEASE_STEPS', 1)
    retry = api == 'responses-retry'
    client = OpenAIStreamClient('http://example.invalid', 'test', api=api.split('-')[0])
    client.bind_cache_group(trunk, 'root')
    requests = defaultdict(list)
    directive = LEASE if lease else PROBE
    output = [{'type': 'reasoning', 'id': 'rs_probe', 'summary': [], 'encrypted_content': 'opaque'},
              {'type': 'message', 'role': 'assistant', 'status': 'completed', 'content': [
                  {'type': 'output_text', 'text': directive, 'annotations': []}]}]

    def stream(payload):
        bid = llm._ACTIVE_BRANCH.get()
        calls = requests[bid]
        calls.append(payload)
        if len(calls) == 1:
            return tool('read', file_path='code.py')
        if bid == trunk:
            if retry and len(calls) == 2:
                raise llm.ModelHTTPError('cannot decrypt reasoning item', status=400, retryable=False)
            if len(calls) == 2 + retry:
                if api == 'chat':
                    return ModelReply(text=directive, reasoning='probe reasoning')
                return client._parse_responses_json(wire({'model': 'test', 'output': output}))
        return ModelReply(text='done')

    client._stream_once = stream
    result = asyncio.run(loop.run_branch(store, trunk, client, tools, BatchRunner(2), turn=turn))
    assert (result.state, result.error, turn.probes_used) == ('COMPLETE', None, 1)
    first, *proposals, post = requests.pop(trunk)
    proposal = proposals[-1]
    (bid, (child, second)), = requests.items()
    assert bid not in client._cache_roots
    items = 'messages' if api == 'chat' else 'input'
    if retry:
        assert wire(proposals[0][items]) == wire(proposal[items])
    for a, b, same_key in ((first, proposal, True), (proposal, child, False), (child, second, True), (proposal, post, True)):
        assert wire(a[items]) == wire(b[items][:len(a[items])])
        assert wire(a['tools']) == wire(b['tools']) and len(a['tools']) == size
        assert a.get('instructions') == b.get('instructions')
        if same_key:
            assert a.get('prompt_cache_key') == b.get('prompt_cache_key')
        elif api != 'chat':
            assert a.get('prompt_cache_key') != b.get('prompt_cache_key')
            assert b['prompt_cache_key'] == llm._cache_session_id(bid)
    assert proposal['tool_choice'] == ('none' if lease else 'auto')
    assert wire(child[items][:-1]) == wire(post[items][:-1])
    if api != 'chat':
        assert child[items][-3:-1] == output
    fork, collapse = store.raw_chain(trunk)[-3:-1]
    assert fork['messages'][-1]['content'] == directive and 'worldline_split' not in fork['messages'][-1]
    if lease:
        assert 'STEWARD_STATUS: PROBE' in fork['messages'][-2]['content']
    card, = collapse['messages']
    assert set(card) == {'role', 'content'} and card['role'] == 'context'
    assert card['content'] == f'{PROBE_COLLAPSE_NOTE}\n[P1] COMPLETE: research; done'
    assert 'branch=' not in card['content']
    assert collapse['tree_id'] == fork['tree_id'] == store.tree_id(bid)
    lens, = [m for m in store.projection(bid) if (m.get('content') or '').startswith('[P1/1]')]
    assert lens['role'] == 'context'
    assert client.telemetry.summary()['append_only_rate'] == 1.0


@pytest.mark.parametrize('lease', [False, True])
def test_changed_encrypted_retry_prefix_declines(repo, monkeypatch, lease):
    store, trunk, tools = repo
    if lease:
        monkeypatch.setattr(loop, 'EXPLORE_LEASE_STEPS', 1)
    client = OpenAIStreamClient('http://example.invalid', 'test', api='responses')
    reasoning = {'type': 'reasoning', 'id': 'rs_history', 'summary': [], 'encrypted_content': 'opaque'}
    requests = []

    def stream(payload):
        requests.append(payload['input'])
        if len(requests) == 1:
            return client._parse_responses_json(wire({'output': [reasoning, {'type': 'function_call', 'call_id': 'c',
                'name': 'read', 'arguments': json.dumps({'file_path': 'code.py'})}]}))
        if len(requests) == 2:
            raise llm.ModelHTTPError('cannot decrypt reasoning item', status=400, retryable=False)
        return ModelReply(text=(LEASE if lease else PROBE) if len(requests) == 3 else 'serial')

    client._stream_once = stream
    result = asyncio.run(loop.run_branch(store, trunk, client, tools, BatchRunner(1), turn=SplitTurn(trunk, allow_probe=True)))
    assert (result.state, result.text, len(store.branches())) == ('COMPLETE', 'serial', 1)
    _, rejected, successful, after = requests
    assert reasoning in rejected and reasoning not in successful and reasoning not in after
    assert 'Probe declined (transient request prefix)' in after[-1]['content'][0]['text']
    assert not any('lease checkpoint' in (m.get('content') or '') for m in store.projection(trunk))


def test_diskless_child_reads_snapshot_and_mount_without_observing_editor_save(repo, tmp_path, monkeypatch):
    store, trunk, base = repo
    ws = base.workspace
    pack = tmp_path / 'pack'
    pack.mkdir()
    doc = pack / 'contract'
    doc.write_text('positive integers only')
    policy = make_execution_policy(read_roots=[pack], path_prepend=[pack], env={'PACK': 'yes'})
    tools = acp.AcpTools(db=store.db, workspace=ws, dsbot=object(), spill_dir=base.spill_dir, **policy.tool_options())
    tree = store.tree_id(trunk)
    forbidden = ['edit', 'write', 'bash', 'dsbot_list_tools', 'dsbot_call_tool']
    events = []

    def unexpected(*args, **kwargs):
        pytest.fail('probe entered a live-disk, staging, or approval path')

    def factory(**kwargs):
        local = acp.AcpTools(**kwargs, dsbot=object(), authorizer=unexpected)
        assert local.workspace is None and local.tree_id == tree and local.read_only_probe
        assert local.permissions == tools.permissions and local.verification_commands == ()
        assert local.read_roots == policy.read_roots and local.path_prepend == (pack,) and local.env == {'PACK': 'yes'}
        return local

    def respond(bid, messages, definitions):
        if bid == trunk:
            if messages[-1]['content'].startswith(PROBE_COLLAPSE_NOTE):
                return ModelReply(text='done')
            (ws / 'code.py').write_text('first editor save')
            return ModelReply(text=PROBE)
        if messages[-1]['role'] == 'context':
            (ws / 'code.py').write_text('new editor save')
            return ModelReply(tool_calls=[ToolCall('src', 'read', {'file_path': 'code.py'}),
                                          ToolCall('pack', 'read', {'file_path': str(doc)}),
                                          *(ToolCall(n, n, {}) for n in forbidden)])
        outputs = {m['tool_call_id']: m['content'] for m in messages if m['role'] == 'tool'}
        assert 'initial()' in outputs['src'] and 'positive integers only' in outputs['pack']
        assert all(outputs[n].startswith('Error: read-only probe worldline;') for n in forbidden)
        return ModelReply(text=f'{doc}#L1-L1 requires a positive integer.')

    with monkeypatch.context() as m:
        m.setattr(session, 'create_race_root', unexpected)
        m.setattr(snapshots, 'capture', unexpected)
        result = run((store, trunk, tools), respond, options={'allow_probe': True, 'child_tools': factory}, on_event=events.append)
    assert (result.state, result.tree_id) == ('COMPLETE', tree)
    _, child = sorted(store.branches(), key=lambda b: b.branch_id != trunk)
    assert child.workspace is None and child.state == 'COMPLETE' and not store.receipts(child.branch_id)
    assert doc.read_text() == 'positive integers only' and not list((config.state_dir() / 'race').glob('*'))
    split, collapse = [e for e in events if e['type'].startswith('worldline.')]
    assert (split['type'], collapse['type']) == ('worldline.probe_split', 'worldline.probe_collapse')
    assert collapse['tree_id'] == tree and all(e['branch_id'] == trunk for e in (split, collapse))
    assert f'{doc}#L1-L1' in store.node(collapse['node_id'])['messages'][0]['content']
    session.undo_in_store(store, trunk, {'branch_id': trunk}, None, ws)
    assert (ws / 'code.py').read_text() == 'new editor save'


def test_child_steps_neither_awaken_split_nor_trigger_trunk_checkpoint(repo, monkeypatch):
    _, trunk, _ = repo
    monkeypatch.setattr(loop, 'EXPLORE_LEASE_STEPS', 4)
    calls = Counter()

    def respond(bid, messages, definitions):
        calls[bid] += 1
        assert definitions is not None
        if bid == trunk:
            assert not any(SPLIT_CONTEXT_NOTE in (m['content'] or '') for m in messages)
            if calls[bid] == 1:
                return ModelReply(text=PROBE)
            if calls[bid] == 3:
                return ModelReply(text='trunk done')
        elif calls[bid] == 7:
            return ModelReply(text='child done')
        return tool('read', file_path='code.py', limit=calls[bid])

    result = run(repo, respond, options={'allow_probe': True, 'explicit_split': False})
    assert (result.state, result.steps, result.text) == ('COMPLETE', 10, 'trunk done')


@pytest.mark.parametrize('first,expected_probes', [(['STEWARD_PROBE: {}'], 0), ([PROBE] * 3, 2)])
def test_probe_decline_does_not_consume_split(repo, first, expected_probes):
    store, trunk, _ = repo
    script = iter([*first, SPLIT, 'serial done'])
    result = run(repo, lambda bid, *_: ModelReply(text=next(script) if bid == trunk else 'done'), options={'allow_probe': True})
    assert (result.state, result.text) == ('COMPLETE', 'serial done')
    msgs = store.projection(trunk)
    assert sum('Probe declined' in (m['content'] or '') for m in msgs) == 1
    assert sum((m['content'] or '').startswith(PROBE_COLLAPSE_NOTE) for m in msgs) == expected_probes
    assert any((m['content'] or '').startswith(worldline.COLLAPSE_NOTE) for m in msgs)


def test_repeated_invalid_probe_and_unoffered_probe(repo):
    store, trunk, _ = repo
    result = run(repo, lambda *_: ModelReply(text=PROBE))
    assert (result.state, result.text, len(store.branches())) == ('COMPLETE', PROBE, 1)
    store.append_user(trunk, 'again')
    result = run(repo, lambda *_: ModelReply(text='STEWARD_PROBE: []'), options={'allow_probe': True})
    assert (result.state, result.steps) == ('INCOMPLETE', 2)


@pytest.mark.parametrize('text', ['```\n' + PROBE + '\n```', 'an example: ' + PROBE])
def test_probe_parser_ignores_non_directives(text):
    assert worldline.parse_probe(text, 1) is None


def test_probe_parser_trailing_directive():
    assert worldline.parse_probe('preamble\n' + LEASE, 1, lease=True) == ['research']
    for text, lease in [(' ' + LEASE, True), (PROBE, True), ('STEWARD_STATUS: PROBE', True),
                        ('STEWARD_PROBE: ["a", " a "]', False), ('STEWARD_PROBE: ["' + 'a' * 2401 + '"]', False)]:
        with pytest.raises(worldline.Declined):
            worldline.parse_probe(text, 2, lease=lease)


def test_static_notes_restore_together_after_fold(repo):
    store, trunk, _ = repo
    seen = []

    def respond(bid, messages, definitions):
        seen.append(messages)
        return tool('read', file_path='code.py') if len(seen) <= 2 else ModelReply(text='done')

    def fold(e):
        if e['type'] == 'step.committed' and len(seen) == 2:
            store.record_fold(trunk, e['node_id'], e['tree_id'], 'Earlier work folded.')

    result = run(repo, respond, options={'allow_probe': True}, on_event=fold)
    assert result.state == 'COMPLETE' and len(store.folds(trunk)) == 1
    for messages in seen:
        blocks = [b for m in messages if m['role'] == 'context' for b in m['content'].split('\n\n')]
        assert blocks.count(PROBE_CONTEXT_NOTE) == 1
        assert sum(b.startswith(SPLIT_CONTEXT_NOTE) for b in blocks) == 1
    assert seen[0][-1]['role'] == seen[2][-1]['role'] == 'context' and seen[1][-1]['role'] == 'tool'
    assert PROBE_CONTEXT_NOTE in seen[2][-1]['content'] and SPLIT_CONTEXT_NOTE in seen[2][-1]['content']
    assert '39 steps left' in seen[0][-1]['content'] and '37 steps left' in seen[2][-1]['content']


@pytest.mark.parametrize('mounted', [False, True])
def test_read_only_session_offers_probe_from_explicit_opt_in_or_policy(repo, tmp_path, mounted):
    store, trunk, tools = repo
    pack = tmp_path / 'pack'
    pack.mkdir()
    policy = make_execution_policy(read_roots=[pack] if mounted else [])
    flags = [] if mounted else ['--probe']
    args = cli._parser().parse_args(['run', '--permissions', 'read-only', '--split', *flags, 'inspect'])
    resolved = cli._resolved_for_run(args)
    assert resolved['explicit_probe'] == (not mounted)
    seen = []

    class Model:
        async def complete(self, messages, tools, branch_id):
            seen.append(messages[-1]['content'])
            return ModelReply(text=PROBE if len(seen) == 1 else 'done')

    handle = session.SessionHandle(store, trunk, {}, tools.workspace)
    result = asyncio.run(session.execute_turn(handle, args.prompt, resolved, None,
                                              policy=policy, model_factory=lambda *_: Model()))
    assert result.state == 'COMPLETE' and len(seen) == 3
    assert PROBE_CONTEXT_NOTE in seen[0] and SPLIT_CONTEXT_NOTE not in seen[0]
    assert seen[1].startswith('[P1/1]') and seen[2].startswith(PROBE_COLLAPSE_NOTE)


@pytest.mark.parametrize('limit,budget', [(8, 0), (11, 2), (40, 10)])
def test_probe_budgets(repo, limit, budget):
    store, trunk, _ = repo
    steps = Counter()

    def respond(bid, messages, definitions):
        if bid == trunk:
            if len(steps) or 'Probe declined' in messages[-1]['content']:
                return ModelReply(text='done')
            return ModelReply(text=PAIR)
        if definitions is None:
            return ModelReply(text='distilled findings')
        steps[bid] += 1
        return tool('read', file_path='code.py', limit=steps[bid])

    result = run(repo, respond, max_steps=limit, options={'allow_probe': True})
    assert (result.state, result.steps) == ('COMPLETE', 2 + 2 * budget)
    if budget:
        assert list(steps.values()) == [budget, budget]
        assert store.projection(trunk)[-2]['content'].count('distilled findings') == 2
    else:
        assert 'insufficient verification headroom' in store.projection(trunk)[-2]['content']


def test_card_byte_limits(repo):
    store, trunk, _ = repo
    script = iter(['STEWARD_PROBE: ["a","b","c","d"]', 'done'])
    result = run(repo, lambda bid, *_: ModelReply(text=next(script) if bid == trunk else '界x' * 4000), options={'allow_probe': True})
    assert result.state == 'COMPLETE'
    card = store.projection(trunk)[-2]['content']
    assert 11997 <= len(card.encode()) <= 12000
    assert card.startswith(PROBE_COLLAPSE_NOTE) and '[P4] COMPLETE' in card and '\ufffd' not in card
    for line in card.splitlines()[1:]:
        assert len(line.split('; ', 1)[1].encode()) <= 3000


@pytest.mark.parametrize('stage', ['setup', 'running', 'timeout', 'published'])
def test_cancellation_settles_children(repo, stage):
    store, trunk, tools = repo
    entered, settled = set(), set()

    class Model:
        async def complete(self, messages, tools, branch_id):
            if branch_id == trunk:
                return ModelReply(text='done' if messages[-1]['content'].startswith(PROBE_COLLAPSE_NOTE) else PAIR)
            if stage in ('running', 'timeout'):
                entered.add(branch_id)
                if stage == 'running' and len(entered) == 2:
                    parent.cancel()
                try:
                    await asyncio.Future()
                finally:
                    settled.add(branch_id)
            return ModelReply(text='child')

    def event(e):
        if (stage, e['type']) in [('setup', 'worldline.probe_split'), ('published', 'worldline.probe_collapse')]:
            parent.cancel()

    async def exercise():
        nonlocal parent
        turn = SplitTurn(trunk, allow_probe=True, timeout=0.05 if stage == 'timeout' else 30)
        parent = asyncio.create_task(loop.run_branch(store, trunk, Model(), tools, BatchRunner(2), turn=turn, on_event=event))
        if stage == 'timeout':
            assert (await parent).state == 'COMPLETE'
            card = store.projection(trunk)[-2]['content']
            assert card.count('INCOMPLETE') == card.count('timeout') == 2
        else:
            with pytest.raises(asyncio.CancelledError):
                await parent
            assert store.branch(trunk).state == 'INCOMPLETE'
            assert store.projection(trunk)[-1]['content'].startswith(PROBE_COLLAPSE_NOTE) == (stage == 'published')

    parent = None
    asyncio.run(exercise())
    assert entered == settled
    children = [b for b in store.branches() if b.branch_id != trunk]
    assert len(children) == (0 if stage == 'setup' else 2)
    assert all(b.workspace is None and b.state == ('COMPLETE' if stage == 'published' else 'INCOMPLETE') for b in children)


@pytest.mark.parametrize('mode', ['read-only', 'accept-edits'])
def test_acp_probe_ui(workspace, tmp_path, monkeypatch, mode):
    def stream(client, payload, on_delta):
        msgs = payload['messages']
        if msgs[-1]['content'].startswith(PROBE_COLLAPSE_NOTE):
            return ModelReply(text='Trunk complete')
        if any((m['content'] or '').startswith('[P1/1]') for m in msgs):
            on_delta('reasoning', 'PRIVATE reasoning')
            on_delta('text', 'PRIVATE text')
            if msgs[-1]['role'] == 'tool':
                assert 'read-only probe' in msgs[-1]['content']
                return ModelReply(text='no changes')
            return ModelReply(tool_calls=[ToolCall('same', 'bash', {'command': 'touch forbidden'})])
        assert PROBE_CONTEXT_NOTE in msgs[-1]['content']
        return ModelReply(text=PROBE)

    monkeypatch.setattr(OpenAIStreamClient, '_stream_once', stream)

    async def exercise():
        wire = Wire()
        mounted = mode == 'read-only'
        flags = [] if mounted else ['--probe']
        args = cli._parser().parse_args(['acp', '--max-worldlines', '1', *flags])
        pack = tmp_path / 'pack'
        pack.mkdir()
        policy = make_execution_policy(read_roots=[pack] if mounted else [])
        server = asyncio.create_task(acp.run_acp_stdio(args, read_line=wire.input.get, stdout=wire, policy=policy))
        try:
            sid = await wire.new(workspace)
            await wire.call('session/set_mode', sessionId=sid, modeId=mode)
            assert (await wire.prompt(sid, 'inspect'))['stopReason'] == 'end_turn'
            with Store(config.session_db_path(sid)) as store:
                child, = [b for b in store.branches() if b.workspace is None]
                assert child.state == 'COMPLETE'
            calls = [u for u in wire.updates if u.get('title') == '[P1] bash']
            assert [u['status'] for u in calls] == ['in_progress', 'failed']
            assert {u['toolCallId'] for u in calls} == {f'{child.branch_id}:1:same'}
            assert not any('PRIVATE' in str(u) for u in wire.updates)
            assert not (workspace / 'forbidden').exists()
        finally:
            wire.input.put_nowait(b'')
            assert await asyncio.wait_for(server, 1) == 0

    asyncio.run(exercise())
