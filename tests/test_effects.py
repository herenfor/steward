"""Causal effects across tool batches, interrupted sessions and restricted views."""
import asyncio
import http.client
import json
from contextlib import contextmanager
from types import SimpleNamespace
from urllib.request import Request

import pytest
from agent_runtime.batch import BatchRunner, TaskSpec

from steward import (ApprovalRequest, CausalState, Effect, Invocation, ModelReply, Store, ToolCall,
                     Tools, Write, acp, cli, context, llm, loop, mcp, reap, session, trace, workflows)
from steward.dag import EFFECT_INTENT, _AUDIT_KEYS
from steward.tools import _definition
from test_acp import workspace  # noqa: F401


class CustomTools(Tools):
    def definitions(self):
        items = super().definitions()
        if self._wire_definitions is None:
            items += [_definition(name, name, {}, []) for name in ('change', 'inspect', 'verify')]
        return items

    def effect(self, name, arguments):
        if name == 'change':
            return Effect(Write.EXTERNAL, approval=ApprovalRequest('Change', scope=arguments.get('scope')))
        if name == 'verify':
            return Effect(check='verify')
        if name == 'inspect':
            return Effect(approval=ApprovalRequest('Inspect', scope='shared'))
        return super().effect(name, arguments)

    def invocation(self, name, arguments, task_id):
        if name not in ('change', 'inspect', 'verify'):
            return super().invocation(name, arguments, task_id)

        async def run():
            if arguments.get('interrupt'):
                await asyncio.Future()
            if arguments.get('fail'):
                return 'Error: uncertain outcome'
            return '[exit code: 0]' if name == 'verify' else 'called'

        return Invocation(TaskSpec(task_id, run, 10), self._finish_task)


class Script:
    def __init__(self, *calls):
        self.replies = iter([ModelReply(tool_calls=list(calls)), ModelReply(text='Done.')])

    async def complete(self, messages, tools, branch_id):
        return next(self.replies)


def advance(handle, *calls, tools=None, runner=None):
    view = tools or CustomTools(db=handle.store.db, workspace=handle.cwd)
    return asyncio.run(loop.step(handle.store, handle.branch_id, Script(*calls), view, runner or BatchRunner(2)))


CHECK = ToolCall('v', 'verify', {})
CHANGE = ToolCall('c', 'change', {})
READ = ToolCall('r', 'read', {'file_path': 'note.txt'})
WRITE = ToolCall('w', 'write', {'file_path': 'new', 'content': 'local'})


def test_effect_barriers_schedule_projection_and_trace(workspace):
    segments = []

    class Runner(BatchRunner):
        async def run(self, specs):
            segments.append([s.task_id.split(':')[-1] for s in specs])
            return await super().run(specs)

    with session.open_session(cwd=workspace) as h:
        store, bid = h.store, h.branch_id
        store.append_user(bid, 'Change')
        initial = store.causal_state(bid)
        runner = Runner(2)
        advance(h, READ, ToolCall('g', 'glob', {'pattern': '*'}), CHANGE, ToolCall('i', 'inspect', {}), runner=runner)
        first = store.causal_state(bid)
        result = advance(h, ToolCall('fail', 'change', {'fail': True}), runner=runner)
        second = store.causal_state(bid)
        assert first.tree_id == second.tree_id == initial.tree_id
        assert len({first.effect_id, second.effect_id, initial.effect_id}) == 3 and not store.receipts(bid)
        assert store.node(result.head_id)['messages'][-1]['_steward_effect']['failed']
        advance(h, CHECK, READ, CHANGE, runner=runner)
        assert segments == [['r', 'g'], ['c'], ['i'], ['fail'], ['v'], ['r'], ['c']]
        assert loop._tree_verification_state(store, bid, first.tree_id, ('verify',)) == ('unknown', None)
        assert store.receipts(bid)[0]['exit_code'] == 0
        advance(h, CHANGE, CHECK)
        assert loop._tree_verification_state(store, bid, first.tree_id, ('verify',)) == ('passed', 0)
        history = store.effects(bid)
        assert len(history.operations) == 4 and not history.pending
        visible = [m for _, m in store.young_messages(bid)]
        assert store.projection(bid)[1:] == visible
        assert not any(set(m) & set(_AUDIT_KEYS) or m['role'] == EFFECT_INTENT for m in visible)
        payload = trace.build_session_trace(store, bid)
        assert EFFECT_INTENT in trace.render_trace_html(payload)
        assert trace.render_trace_text(payload)


def test_full_access_patch_move_and_bash(workspace, tmp_path):
    with session.open_session(cwd=workspace) as h:
        tools = Tools(db=h.store.db, workspace=workspace, permissions='full-access')
        dst = tmp_path / 'outside'
        patch = (f'*** Begin Patch\n*** Update File: note.txt\n*** Move to: {dst}\n@@\n-hello\n+new\n'
                 '*** Add File: local\n+text\n*** End Patch')
        assert tools.effect('edit', {'patch': patch}).writes == Write.TREE | Write.EXTERNAL
        assert tools.effect('write', {'file_path': str(dst)}).writes == Write.EXTERNAL
        assert tools.effect('edit', {'file_path': 'note.txt'}).writes == Write.TREE
        shell = ToolCall('b', 'bash', {'command': 'touch file'})
        assert tools.effect('bash', shell.arguments).check == 'touch file'
        new = advance(h, shell, tools=tools)
        assert not new.writes and new.tree_id != h.entry['base_tree']
        assert loop._tree_verification_state(h.store, h.branch_id, new.tree_id, ('touch file',)) == ('passed', 0)
        assert not h.store.effects(h.branch_id).operations


def test_race_rejects_inherited_pass(workspace, tmp_path):
    called = set()

    class Candidate:
        async def complete(self, messages, tools, branch_id):
            if branch_id not in called:
                called.add(branch_id)
                return ModelReply(tool_calls=[WRITE])
            return ModelReply(text='Done.')

    with session.open_session(cwd=workspace) as h:
        advance(h, WRITE, CHECK)
        (workspace / 'new').unlink()
        head = h.store.append_user(h.branch_id, 'New task', tree_id=h.entry['base_tree'])
        race = asyncio.run(workflows.speculative_race(h.store, head, 'Task', Candidate(), BatchRunner(1),
                                                     verification_commands=('verify',), tools_factory=CustomTools,
                                                     workspaces=[tmp_path / 'a', tmp_path / 'b']))
        assert not race.winner_branch and set(race.verification.values()) == {'unknown'}
        for bid, result in race.results.items():
            [receipt] = h.store.receipts(bid)
            assert receipt['tree_id'] == result.tree_id and receipt['execution_branch_id'] == h.branch_id


def test_fold_marks_other_tree_stale_and_survives_turn_boundary(workspace):
    with session.open_session(cwd=workspace) as h:
        store, bid = h.store, h.branch_id
        store.append_user(bid, 'Work')
        result = advance(h, CHANGE, CHECK, WRITE)
        receipt = context.fold_receipt(store, bid, result.head_id, store.young_messages(bid), None,
                                       include_live_diff=False)
        assert receipt.count('\n## ') == 3 and 'external_effects=1' in receipt
        assert 'verify -> 0 [stale]' in receipt and 'pending=' not in receipt


def test_progress_and_read_cache_follow_external_id(workspace):
    tracker = context.ProgressTracker()
    a, b = CausalState('t'), CausalState('t', 'changed')
    for prev, new, name in ((a, a, 'read'), (a, b, 'change'), (b, b, 'read')):
        tracker.observe(prev_state=prev, new_state=new, signatures=((name, '{}'),), tool_messages=[{'content': 'ok'}])
        assert not tracker.stall_warned
    tracker.observe(prev_state=b, new_state=b, signatures=(('read', '{}'),), tool_messages=[{'content': 'ok'}])
    assert tracker.stall_warned and tracker.seen_states == {a, b}
    (workspace / 'note.txt').write_text('abc' * 200)
    with session.open_session(cwd=workspace) as h:
        advance(h, READ, CHANGE)
        advance(h, READ)
        assert h.store.projection(h.branch_id)[-1]['content'].startswith('1: abc')
        advance(h, READ)
        assert h.store.projection(h.branch_id)[-1]['content'].startswith('[Unchanged in context:')


def test_authorization_precedes_construction_intent_and_batch(workspace):
    order = []

    class View(CustomTools):
        def invocation(self, name, arguments, task_id):
            order.append('build')
            return super().invocation(name, arguments, task_id)

    class Runner(BatchRunner):
        async def run(self, specs):
            order.append('run')
            assert len(specs) == 1 and len(h.store.effects(h.branch_id).pending) == 1
            return await super().run(specs)

    async def approve(task_id, call, request):
        order.append(call.name)
        assert not h.store.effects(h.branch_id).operations
        return call.name == 'change'

    with session.open_session(cwd=workspace) as h:
        view = View(db=h.store.db, workspace=workspace, authorizer=approve)
        advance(h, ToolCall('b', 'bash', {'command': 'false'}), CHANGE, tools=view, runner=Runner(2))
        assert order == ['bash', 'change', 'build', 'run']
        assert not h.store.receipts(h.branch_id) and not h.store.effects(h.branch_id).pending


def interrupt(h):
    started = asyncio.Event()

    class Runner(BatchRunner):
        async def run(self, specs):
            started.set()
            return await super().run(specs)

    async def run():
        call = ToolCall('halt', 'change', {'interrupt': True})
        view = CustomTools(db=h.store.db, workspace=h.cwd)
        task = asyncio.create_task(loop.step(h.store, h.branch_id, Script(call), view, Runner(1)))
        await asyncio.wait_for(started.wait(), 1)
        assert len(h.store.effects(h.branch_id).pending) == 1
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(run())


def test_interrupted_intent_persists_and_is_pinned_in_cwsp(workspace):
    with session.open_session(cwd=workspace) as h:
        store, bid = h.store, h.branch_id
        store.append_user(bid, 'Work')
        advance(h, CHECK)
        before = store.projection(bid), store.young_messages(bid)
        interrupt(h)
        db = store.path
    with Store(db) as store:
        assert (store.projection(bid), store.young_messages(bid)) == before
        head = store.branch(bid).head_id
        [intent] = store.node(head)['messages']
        assert intent['role'] == EFFECT_INTENT and intent['call_id'] == 'halt'
        assert store._kernel().request('node', node=head)['events'][0]['kind'] == EFFECT_INTENT
        [pending] = store.effects(bid).pending
        assert pending['operation_id'] == intent['operation_id']
        store.record_receipt(bid, head, 'again', 0, store.tree_id(bid))
        assert loop._tree_verification_state(store, bid, store.tree_id(bid), ('again',)) == ('unknown', None)
        receipt = context.fold_receipt(store, bid, head, store.young_messages(bid), None)
        assert receipt.count('\n## ') == 4
        assert 'external_effects=1; pending=1' in receipt.split('## Cognitive Handoff')[0]
        assert '## Command Receipts\n[pending] Change' in receipt and 'verify -> 0 [stale]' in receipt
        assert 'verification=passed' not in receipt
        review = asyncio.run(workflows.blind_review(store, head, 'Work', None, BatchRunner(1)))
        assert review.verdict == 'INCOMPLETE_COVERAGE' and not review.coverage_complete
        assert 'external effects' in review.reason and 'pending=1' in review.reason
        with pytest.raises(ValueError, match='pending=1'):
            session.undo_in_store(store, bid, h.entry, None, workspace)
    data = reap.reap_session(h.session_id, undo=True)
    assert data['fenced'] and data['workspace_undone'] and not data['fully_undone']
    assert data['external_effects'] == data['pending_effects'] == 1
    with session.open_existing(cwd=workspace) as h:
        assert h.store.effects(h.branch_id).pending == (pending,)


@pytest.mark.parametrize('mixed', [False, True])
def test_workspace_only_undo_keeps_receipts_stale(workspace, mixed, capsys):
    with session.open_session(cwd=workspace) as h:
        advance(h, CHECK)
        h.store.append_user(h.branch_id, 'Change')
        if mixed:
            advance(h, WRITE)
        advance(h, CHANGE)
        old = h.branch_id
        if not mixed:
            head = h.store.branch(old).head_id
            review = asyncio.run(workflows.blind_review(h.store, head, 'Task', None, BatchRunner(1)))
            assert 'not represented by the snapshot diff' in review.reason
    args = ['undo', '--cwd', str(workspace)]
    assert cli.main(args) == 1
    assert '--workspace-only' in capsys.readouterr().err
    assert (workspace / 'new').exists() == mixed
    assert cli.main([*args, '--workspace-only']) == 0
    assert not (workspace / 'new').exists()
    with session.open_existing(cwd=workspace) as h:
        bid = h.branch_id
        assert bid != old and len(h.store.receipts(bid)) == 1
        barrier = h.store.raw_chain(bid)[-1]['messages'][0]
        assert barrier['external_write_after'] == 0 and barrier['_steward_effect']['residual']
        assert loop._tree_verification_state(h.store, bid, h.store.tree_id(bid), ('verify',)) == ('unknown', None)
        assert len(h.store.effects(bid).operations) == 1
        advance(h, CHECK)
        assert loop._tree_verification_state(h.store, bid, h.store.tree_id(bid), ('verify',)) == ('passed', 0)


def test_http_external_call_cannot_replay_on_disconnect_or_expired_session(workspace, monkeypatch):
    pool = llm._ConnectionPool(10)
    attempts = []

    def drop(*args):
        attempts.append(args)
        raise http.client.RemoteDisconnected()

    conn = SimpleNamespace(request=drop, sock=SimpleNamespace(settimeout=lambda _: None), close=lambda: None)
    monkeypatch.setattr(pool, '_checkout', lambda route: conn)
    url = 'http://127.0.0.1:1/mcp'
    with pytest.raises(http.client.RemoteDisconnected), pool.response(Request(url, b'{}'), 1, replayable=False):
        pytest.fail('unexpected response')
    assert len(attempts) == 1
    requests = []

    @contextmanager
    def expired(req, timeout, *, replayable):
        requests.append((json.loads(req.data)['method'], replayable))
        yield SimpleNamespace(status=404)

    client = mcp.HttpMcpClient('test', {'url': url})
    client._session, client._initialized = 'old', True
    monkeypatch.setattr(client._pool, 'response', expired)
    with pytest.raises(mcp.McpError):
        client.request('tools/call', {'name': 'change'})
    assert requests == [('tools/call', False)] and client._session is None
    client.close()


def make_server():
    args = cli._parser().parse_args(['acp', '--model', 'test', '--split'])
    return acp._Server(args, lambda _: None, tools_factory=CustomTools)


def test_approval_scope_isolation_single_shot_fork_rebind_and_mode(workspace, tmp_path):
    server = make_server()
    live, _ = server.open_session({'cwd': str(workspace)}, 'session/new')
    live.turn_request = {'id': 1}
    offers = []

    async def select(method, params):
        assert method == 'session/request_permission'
        offers.append((params['toolCall']['title'], [o['optionId'] for o in params['options']]))
        return {'outcome': {'outcome': 'selected', 'optionId': 'allow_always'}}

    server.request_client = select
    bus = mcp.McpBus({})
    bus.clients['test'] = SimpleNamespace(close=lambda: None)
    bus._tools['test'] = {
        'a': {'_meta': {'steward/approval': {'scope': 'shared', 'title': 'First'}}},
        'b': {'_meta': {'steward': {'approval': {'scope': 'shared'}}}},
        'c': {'_meta': {'steward/approval': {'scope': None}}},
        'r': {'annotations': {'readOnlyHint': True}},
    }
    live.mcp_bus = bus
    assert bus.tool_effect('test', 'other').approval.scope == 'test/other'
    assert bus.tool_effect('test', 'r') == Effect()
    dispatched = []
    bus.call = lambda server, **kw: dispatched.append(kw['tool']) or 'ok'
    calls = [ToolCall(str(i), 'mcp_call', {'server': 'test', 'tool': name}) for i, name in enumerate('aabccr')]
    calls += [ToolCall('i', 'inspect', {}), ToolCall('s', 'change', {'scope': 'shared'}), CHANGE]
    try:
        view = server.tools(live, live.store.tree_id(live.branch_id))
        advance(live, *calls, tools=view)
        assert dispatched == ['a', 'a', 'b', 'r']
        assert [name for name, _ in offers] == ['First', 'mcp:test/b', 'mcp:test/c', 'mcp:test/c', 'Inspect', 'Change', 'Change']
        assert all('allow_always' not in offers[i][1] for i in (2, 3, 6))
        assert len(live.store.effects(live.branch_id).operations) == 4
        assert live.approvals == {('mcp', 'test/a', 'shared'), ('mcp', 'test/b', 'shared'),
                                  ('tool', 'inspect', 'shared'), ('tool', 'change', 'shared')}
        live.turn_request = None
        fork, _ = server.open_session({'sessionId': live.sid, 'cwd': str(tmp_path / 'fork')}, 'session/fork')
        assert not fork.approvals and not live.approvals
        asyncio.run(server.close(fork))
        live.approvals.add(('tool', 'change', 'shared'))
        server.configure(live, 'mode', 'bypass')
        assert not live.approvals
        server.configure(live, 'mode', 'accept-edits')
        live.approvals.add(('mcp', 'test/a', 'shared'))
        live.mcp_bus = None
        server.tools(live, live.store.tree_id(live.branch_id))
        assert not live.approvals
    finally:
        asyncio.run(server.close(live))


def test_acp_custom_undo_reap_and_residual_barrier(workspace):
    server = make_server()
    live, _ = server.open_session({'cwd': str(workspace)}, 'session/new')
    try:
        server.configure(live, 'mode', 'bypass')
        advance(live, CHECK)
        base = live.store.branch(live.branch_id)
        result = asyncio.run(server.run_turn(live, 'Task', [], base, Script(WRITE, CHANGE), BatchRunner(2)))
        assert result.state == 'COMPLETE'
        with pytest.raises(ValueError, match='workspaceOnly: true'):
            server.undo(live, {})
        assert server.undo(live, {'workspaceOnly': True})['changed']
        status = server.status(live, {})
        assert status['verification']['status'] != 'passed' and status['externalEffects'] == 1
        assert status['receipts'] and not (workspace / 'new').exists()
        interrupt(live)
        data = asyncio.run(server.reap(live, {'undo': True}))
        assert data['workspaceUndone'] and data['fenced'] and not data['fullyUndone']
        assert data['externalEffects'] == 2 and data['pendingEffects'] == 1
    finally:
        asyncio.run(server.close(live))


@pytest.mark.parametrize('mode', ['race', 'split', 'probe'])
def test_composed_views_block_every_external_writer(workspace, tmp_path, mode):
    server = make_server()
    live, _ = server.open_session({'cwd': str(workspace)}, 'session/new')
    bus = mcp.McpBus({})
    bus.clients['s'] = SimpleNamespace(close=lambda: None)
    bus._tools['s'] = {'change': {}}
    bus.call = lambda *_args, **_kw: pytest.fail('external MCP call')
    live.mcp_bus = bus
    live.dsbot = SimpleNamespace(call_tool=lambda *_: pytest.fail('external dsbot call'))
    server.request_client = lambda *_: pytest.fail('approval before capability check')
    seen = []
    definitions = server.tools(live, live.store.tree_id(live.branch_id)).definitions()

    class Model:
        async def complete(self, messages, tools, branch_id):
            assert tools == definitions
            if branch_id == live.branch_id:
                if seen:
                    return ModelReply(text='Done.')
                return ModelReply(text='STEWARD_SPLIT: ["one", "two"]' if mode == 'split' else 'STEWARD_PROBE: ["one"]')
            if messages[-1]['role'] != 'tool':
                return ModelReply(tool_calls=[CHANGE, ToolCall('d', 'dsbot_call_tool', {'name': 'test'}),
                                             ToolCall('m', 'mcp_call', {'server': 's', 'tool': 'change'})])
            seen.append([msg['content'] for msg in messages if msg['role'] == 'tool'])
            return ModelReply(text='Done.')

    try:
        base = live.store.branch(live.branch_id)
        if mode == 'race':
            asyncio.run(workflows.speculative_race(live.store, base.head_id, 'Task', Model(), BatchRunner(2),
                                                   tools_factory=server._tool_factory(live, race=True),
                                                   workspaces=[tmp_path / 'a', tmp_path / 'b']))
        else:
            server.args.probe = mode == 'probe'
            asyncio.run(server.run_turn(live, 'Task', [], base, Model(), BatchRunner(2)))
        assert len(seen) == (1 if mode == 'probe' else 2)
        for errors in seen:
            assert len(errors) == 3 and all(('read-only probe' if mode == 'probe' else 'trunk-only') in s for s in errors)
        assert all(not live.store.effects(b.branch_id).operations for b in live.store.branches())
    finally:
        asyncio.run(server.close(live))
