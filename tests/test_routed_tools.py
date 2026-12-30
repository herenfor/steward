"""Progressive in-process tools keep the underlying call's effects and identity."""
import asyncio
import json
from collections import defaultdict
from pathlib import Path

import pytest
from agent_runtime.batch import BatchRunner, CommandSpec, TaskSpec

from steward import (ApprovalRequest, Effect, Invocation, ModelReply, RoutedTools, ToolCall, Tools, Write,
                     acp, cli, context, llm, loop, mcp, route_tools, session, workflows)
from steward.dag import EFFECT_INTENT
from steward.tools import MAX_BASH_BYTES, TOOL_NAMES, _definition
from test_acp import workspace  # noqa: F401
from test_effects import READ, Script, advance
from test_golden_trace import wire


CATALOG = {
    name: _definition(name, f'Inspect\n{name} records. ' + 'Details. ' * 20,
                      {'detail': {'type': 'string', 'description': 'Full options for ' + name}}, [])
    for name in ('lookup', 'save', 'publish', 'verify', 'legacy', 'tool_a', 'tool_b',
                 *(f'item_{i:02}' for i in range(60)))
}
SMALL = {'type': 'object', 'properties': {}}
GROUPS = {'lookup': 'Search', 'item_01': 'Search', 'save': 'Storage'}


class Domain(Tools):
    def definitions(self):
        # Deliberately unaware of overlays and frozen wire definitions.
        return [*super().definitions(), *CATALOG.values()]

    def is_exclusive(self, name):
        return name in ('lookup', 'legacy', 'lab_call', 'lab_help') or super().is_exclusive(name)

    def effect(self, name, arguments):
        if name == 'lookup':
            return Effect(exclusive=arguments.get('lock', False))
        if name == 'save':
            return Effect(Write.TREE)
        if name == 'publish':
            return Effect(Write.EXTERNAL)
        if name == 'verify':
            return Effect(check='verify')
        if name in ('tool_a', 'tool_b'):
            return Effect(approval=ApprovalRequest('Shared action', scope='shared'))
        return super().effect(name, arguments)

    def extract_receipt(self, call, text):
        if call.name == 'verify' and 'command' in call.arguments:
            return call.arguments['command'], context.exit_code(text)
        return super().extract_receipt(call, text)

    def invocation(self, name, arguments, task_id):
        if name not in CATALOG:
            return super().invocation(name, arguments, task_id)

        async def run():
            if name == 'save':
                return self._write(arguments)
            if name == 'verify':
                return ('x' * 20000 if arguments.get('large') else 'ok') + '\n[exit code: 0]'
            if name == 'lookup' and 'key' in arguments:
                self.events.append('start ' + arguments['key'])
                await asyncio.sleep(0)
                self.events.append('end ' + arguments['key'])
            return name

        return Invocation(TaskSpec(task_id, run, 5), self._finish_task)


def routed(cid, tool, *, via='lab_call', **args):
    return ToolCall(cid, via, {'tool': tool, 'arguments': args})


@pytest.fixture
def handle(workspace):
    with session.open_session(cwd=workspace) as live:
        yield live


@pytest.fixture
def base(handle, tmp_path):
    return Domain(db=handle.store.db, workspace=handle.cwd, spill_dir=tmp_path / 'spill')


def test_catalog_compression_discovery_and_spill(handle, base):
    original = wire(base.definitions())
    compact = {'lookup': SMALL, 'save': {'description': 'Save.', 'parameters': SMALL},
               'verify': _definition('verify', 'Check.', {}, [])}
    view = RoutedTools(base, prefix='lab', hot=compact, compact=compact, groups=GROUPS)
    definitions = view.definitions()
    assert [d['function']['name'] for d in definitions] == [*TOOL_NAMES, *compact, 'lab_help', 'lab_call']
    assert definitions[:6] == base.definitions()[:6] and len(wire(definitions)) < len(original) // 2
    assert definitions[6]['function']['parameters'] == SMALL
    assert definitions[7]['function']['description'] == 'Save.' and definitions[8] == compact['verify']
    definitions.clear()
    assert len(view.definitions()) == 11
    assert len(RoutedTools(base, hot=CATALOG, compact=compact).definitions()) == len(CATALOG) + 8

    calls = [ToolCall('cold', 'lab_help', {'tool': 'item_01'}), ToolCall('hot', 'lab_help', {'tool': 'lookup'}),
             ToolCall('filtered', 'lab_help', {'group': 'SEARCH', 'query': 'ReCorDs'}),
             ToolCall('by_group', 'lab_help', {'query': 'StorAge'}), ToolCall('all', 'lab_help', {})]
    result = advance(handle, *calls, tools=view)
    cold, hot, filtered, by_group, all_tools = [m['content'] for m in handle.store.node(result.head_id)['messages']
                                               if m['role'] == 'tool']
    assert json.loads(cold) == {**CATALOG['item_01'], 'group': 'Search'}
    assert json.loads(hot) == {**CATALOG['lookup'], 'group': 'Search'}
    assert wire(base.definitions()) == original
    assert filtered.startswith('Groups: Search, Storage') and len(filtered.splitlines()) == 3
    assert filtered.index('item_01') < filtered.index('lookup') and 'save' not in filtered
    assert 'save' in by_group and 'lookup' not in by_group
    empty = advance(handle, ToolCall('none', 'lab_help', {'query': 'no_such_tool'}), tools=view)
    assert handle.store.node(empty.head_id)['messages'][-1]['content'].startswith('No matching tools.\nGroups:')
    big_schema = _definition('mega', 'Large tool.', {f'arg_{i}': {'type': 'string', 'description': 'd' * 120}
                                                     for i in range(90)}, [])
    assert len(json.dumps(big_schema).encode()) > MAX_BASH_BYTES
    class BigDomain(Tools):
        def definitions(self):
            return [*super().definitions(), big_schema]
    big_view = RoutedTools(BigDomain(db=handle.store.db, workspace=handle.cwd, spill_dir=base.spill_dir), prefix='lab')
    looked_up = advance(handle, ToolCall('mega', 'lab_help', {'tool': 'mega'}), tools=big_view)
    assert json.loads(handle.store.node(looked_up.head_id)['messages'][-1]['content']) == big_schema
    [log] = (base.spill_dir / 'logs').glob('lab_help-*.log')
    assert str(log) in all_tools and len(all_tools.encode()) <= MAX_BASH_BYTES
    assert len(log.read_text().splitlines()) == len(CATALOG) + 1


def test_pure_core_and_restricted_views(handle, base):
    options = dict(db=handle.store.db, spill_dir=base.spill_dir)
    plain = Tools(**options)
    assert wire(RoutedTools(plain).definitions()) == wire(plain.definitions())
    factory = route_tools(Domain, hot=iter(['save']), groups=GROUPS, compact={'save': SMALL})
    trunk = factory(**options).definitions()
    assert wire(factory(**options, read_only_probe=True).definitions()) == wire(trunk)
    probe = factory(**options, read_only_probe=True, wire_definitions=trunk)
    assert wire(probe.definitions()) == wire(trunk)
    assert wire(factory(**options, wire_definitions=trunk).definitions()) == wire(trunk)
    for name in ('extension_call', 'extension_help', 'publish'):
        assert 'read-only probe' in asyncio.run(probe.invocation(name, {}, 'blocked').spec.tool())

    class Filtered(Domain):
        def definitions(self):
            return [d for d in super().definitions() if d['function']['name'] != 'save']

    for cls in (Domain, Filtered):
        view = route_tools(cls, hot=['save'], compact={'save': SMALL}, groups=GROUPS)(**options, permissions='read-only')
        assert ('save' in [d['function']['name'] for d in view.definitions()]) == (cls is Domain)
        result = advance(handle, ToolCall('p', 'extension_call', {'tool': 'publish'}), tools=view)
        assert 'read-only mode' in handle.store.node(result.head_id)['messages'][-1]['content']


def test_split_write_surface_is_factory_fixed(base, monkeypatch):
    opts = dict(db=base.db, spill_dir=None)
    plain = Tools(**opts)
    assert wire(RoutedTools(plain, split_writes=True).definitions()) == wire(plain.definitions())
    original = RoutedTools(base, prefix='lab').definitions()
    assert wire(route_tools(Domain, prefix='lab', split_writes=False)(**opts).definitions()) == wire(original)
    factory = route_tools(Domain, prefix='lab', split_writes=True)
    view = factory(**opts)
    definitions = view.definitions()
    assert [d['function']['name'] for d in definitions] == [*TOOL_NAMES, 'lab_help', 'lab_call', 'lab_write']
    assert definitions[-1]['function']['parameters'] == definitions[-2]['function']['parameters']
    for options in ({'writable': Write(0)}, {'writable': Write.TREE}, {'read_only_probe': True},
                    {'read_only_probe': True, 'wire_definitions': definitions}):
        assert wire(factory(**opts, **options).definitions()) == wire(definitions)
    assert wire(factory(**opts, wire_definitions=original).definitions()) == wire(original)
    composed = mcp.McpTools(base=view, mcp_bus=object())
    assert [d['function']['name'] for d in composed.definitions()[len(definitions):]] == ['mcp_list', 'mcp_call']

    for name in ('lab_help', 'lab_call', 'lab_write'):
        with pytest.raises(ValueError, match='reserved'):
            RoutedTools(base, prefix='lab', split_writes=True, hot=[name])
        monkeypatch.setattr(plain, 'definitions', lambda: [_definition(name, '', {}, [])])
        with pytest.raises(ValueError, match='collision'):
            RoutedTools(plain, prefix='lab', split_writes=True)
    # A domain named lab_write is not reserved in the default two-router mode.
    assert RoutedTools(plain, prefix='lab').resolve_call('lab_call', {'tool': 'lab_write'}) == ('lab_write', {})


def test_split_write_classifies_effects_not_names(handle, base, monkeypatch):
    effect = base.effect

    def dynamic(name, arguments):
        if name == 'legacy':
            return Effect(Write.TREE) if arguments['commit'] else Effect(exclusive=True)
        return effect(name, arguments)

    monkeypatch.setattr(base, 'effect', dynamic)
    view = RoutedTools(base, prefix='lab', split_writes=True)
    calls = []
    with monkeypatch.context() as m:
        m.setattr(base, 'invocation', lambda *_: pytest.fail('prepared a forbidden call'))
        for target in ('save', 'publish', 'tool_a', 'legacy'):
            call = routed(target, target, commit=True)
            calls.append(call)
            message = f'{target} mutates state or requires approval; call it via lab_write'
            with pytest.raises(ValueError, match=message):
                view.effect(call.name, call.arguments)
            with pytest.raises(ValueError, match=message):
                asyncio.run(view.resolve_effect(call.name, call.arguments))
            with pytest.raises(ValueError, match=message):
                view.invocation(call.name, call.arguments, target)
            assert view.resolve_call('lab_write', call.arguments) == (target, {'commit': True})
            assert view.effect('lab_write', call.arguments) == dynamic(target, {'commit': True})
            listing = view._help({'query': target})
            assert target in listing and ('[write]' in listing) == (target != 'legacy')
        result = advance(handle, *calls, tools=view)
        outputs = [m['content'] for m in handle.store.node(result.head_id)['messages'] if m['role'] == 'tool']
        assert len(outputs) == len(calls) and all('call it via lab_write' in text for text in outputs)
        assert not handle.store.effects(handle.branch_id).operations
    assert view.effect('lab_call', {'tool': 'legacy', 'arguments': {'commit': False}}) == Effect(exclusive=True)
    assert view.effect('lab_call', {'tool': 'verify'}) == Effect(check='verify')
    assert '[write]' not in view._help({'query': 'verify'})
    view.writable = Write(0)
    result = advance(handle, routed('blocked', 'save', via='lab_write', file_path='blocked', content='no'), tools=view)
    assert 'read-only mode' in handle.store.node(result.head_id)['messages'][-1]['content']
    assert not (handle.cwd / 'blocked').exists()


def test_split_write_async_effect_guards_even_direct_invocations(base, monkeypatch):
    view = RoutedTools(base, prefix='lab', split_writes=True)
    base.events = []

    async def dynamic(name, arguments):
        if arguments.get('key') == 'mutate':
            return Effect(Write.EXTERNAL)
        if arguments.get('key') == 'prompt':
            return Effect(approval=ApprovalRequest('approve'))
        return base.effect(name, arguments)

    monkeypatch.setattr(base, 'resolve_effect', dynamic)
    for key in ('mutate', 'prompt'):
        args = routed('id', 'lookup', key=key).arguments
        assert view.effect('lab_call', args) == Effect()
        with pytest.raises(ValueError, match='lookup mutates state or requires approval; call it via lab_write'):
            asyncio.run(view.resolve_effect('lab_call', args))
        invocation_args = routed('id', 'lookup', key=key).arguments
        invocation = view.invocation('lab_call', invocation_args, 'id')
        if key == 'mutate':
            invocation_args['arguments'] = {'key': 'safe'}
        else:
            invocation_args['arguments']['key'] = 'safe'
        with pytest.raises(ValueError, match='call it via lab_write'):
            asyncio.run(invocation.spec.tool())
        assert asyncio.run(view.resolve_effect('lab_write', args)) == asyncio.run(dynamic('lookup', args['arguments']))
    assert not base.events
    read = view.invocation('lab_call', routed('id', 'lookup', key='safe').arguments, 'id')
    assert asyncio.run(read.spec.tool()) == 'lookup' and base.events == ['start safe', 'end safe']

    spec = CommandSpec('cmd', ['true'], 2)
    monkeypatch.setattr(base, 'invocation', lambda *_: Invocation(spec, base._finish_task))
    with pytest.raises(ValueError, match='lab_write'):
        view.invocation('lab_call', {'tool': 'lookup'}, 'cmd')
    assert view.invocation('lab_write', {'tool': 'lookup'}, 'cmd').spec is spec
    assert RoutedTools(base, prefix='lab').invocation('lab_call', {'tool': 'lookup'}, 'cmd').spec is spec


def test_invalid_configuration_and_escape_attempts(handle, base, monkeypatch):
    for prefix in ('', '1bad', 'two-parts', 'a\n', 'é', 'mcp', 'dsbot'):
        with pytest.raises(ValueError):
            RoutedTools(base, prefix=prefix)
    for name in ('lab_call', 'lab_help'):
        class Colliding(Tools):
            def definitions(self):
                return [*super().definitions(), _definition(name, '', {}, [])]
        with pytest.raises(ValueError, match='collision'):
            RoutedTools(Colliding(db=base.db, spill_dir=None), prefix='lab')
    for name in ('unknown', 'read', 'mcp_list', 'dsbot_call_tool', 'extension_call'):
        for options in ({'hot': [name]}, {'groups': {name: 'x'}}, {'compact': {name: SMALL}}):
            with pytest.raises(ValueError):
                RoutedTools(base, **options)
    for bad in (None, [], {'type': 'string'}, {'parameters': []}, _definition('other', 'wrong name', {}, [])):
        with pytest.raises(ValueError, match='compact'):
            RoutedTools(base, hot=['lookup'], compact={'lookup': bad})

    reserved = ('mcp_list', 'mcp_call', 'dsbot_list_tools', 'dsbot_call_tool', 'dsbot_list', 'dsbot_call')
    definitions = base.definitions() + [_definition(name, name, {}, []) for name in reserved]
    monkeypatch.setattr(base, 'definitions', lambda: definitions)
    monkeypatch.setattr(base, 'invocation', lambda *_: pytest.fail('escaped router'))
    view = RoutedTools(base, prefix='lab')
    invalid = [{'tool': name} for name in (*TOOL_NAMES, *reserved, 'lab_help', 'lab_call', 'missing', ' ', 1)]
    invalid.extend([{}, {'tool': 'lookup', 'arguments': []}, {'tool': 'lookup', 'arguments': False}])
    calls = []
    for i, args in enumerate(invalid):
        with pytest.raises(ValueError):
            view.resolve_call('lab_call', args)
        calls.append(ToolCall(str(i), 'lab_call', args))
    calls.extend(ToolCall(n, 'lab_help', {'tool': n}) for n in ('read', 'missing', 'lab_help', 'lab_call'))
    result = advance(handle, *calls, tools=view)
    outputs = [m for m in handle.store.node(result.head_id)['messages'] if m['role'] == 'tool']
    assert len(outputs) == len(calls) and all(m['content'].startswith('Error:') for m in outputs)
    assert view.resolve_call('lab_call', {'tool': 'lookup', 'arguments': None}) == ('lookup', {})
    assert not list(context.touched_paths_in_call('lab_call', {}, view))


def test_per_call_barriers_and_legacy_exclusivity(handle, base):
    batches = []

    class Runner(BatchRunner):
        async def run(self, specs):
            batches.append([s.task_id.split(':')[-1] for s in specs])
            return await super().run(specs)

    view = RoutedTools(base, prefix='lab')
    assert view.effect('lab_help', {}) == Effect()
    assert view.effect('lab_call', {'tool': 'publish'}) == Effect(Write.EXTERNAL)
    view.authorizer = None
    view.writable = Write.TREE
    assert base.writable == Write.TREE
    view.writable |= Write.EXTERNAL
    base.events = []
    advance(handle, routed('a', 'lookup', key='a'), ToolCall('help', 'lab_help', {'tool': 'verify'}),
            routed('b', 'lookup', key='b'), routed('lock', 'lookup', lock=True), routed('legacy', 'legacy'),
            routed('save', 'save', file_path='new', content='ok'), routed('pub', 'publish'),
            routed('ask', 'tool_a'), routed('check', 'verify'), READ, routed('c', 'lookup'),
            tools=view, runner=Runner(4))
    assert base.events == ['start a', 'start b', 'end a', 'end b']
    assert batches == [['a', 'help', 'b'], ['lock'], ['legacy'], ['save'], ['pub'], ['ask'], ['check'], ['r', 'c']]
    assert base.tree_id == handle.entry['base_tree']


@pytest.mark.parametrize('mode', ['probe', 'split', 'race'])
@pytest.mark.parametrize('split_writes', [False, True])
def test_wire_prefix_and_external_write_barriers(handle, tmp_path, mode, split_writes):
    store, trunk = handle.store, handle.branch_id
    factory = route_tools(Domain, prefix='lab', hot=['lookup'], compact={'lookup': SMALL}, groups=GROUPS,
                          split_writes=split_writes)
    client = llm.OpenAIStreamClient('http://offline', 'test', api='chat')
    requests = defaultdict(list)

    def stream(payload):
        bid = llm._ACTIVE_BRANCH.get()
        requests[bid].append(payload)
        if len(requests[bid]) > 1:
            return ModelReply(text='Done.')
        if bid == trunk:
            return ModelReply(text='STEWARD_SPLIT: ["one", "two"]' if mode == 'split' else 'STEWARD_PROBE: ["one"]')
        if llm._ACTIVE_ROLE.get() == 'recon':
            return ModelReply(tool_calls=[READ])
        return ModelReply(tool_calls=[routed('p', 'publish', via='lab_write' if split_writes else 'lab_call')])

    client._stream_once = stream
    if mode == 'race':
        result = asyncio.run(workflows.speculative_race(
            store, store.branch(trunk).head_id, 'Inspect.', client, BatchRunner(4), tools_factory=factory,
            recon_steps=1, workspaces=[tmp_path / 'one', tmp_path / 'two']))
        parent = result.recon_branch
        assert parent in requests and not result.winner_branch
        client.close()
    else:
        result = asyncio.run(session.execute_turn(handle, 'Inspect.', {f'explicit_{mode}': True}, client.telemetry,
                                                  tools_factory=factory, model_factory=lambda *_: client))
        assert result.state == 'COMPLETE'
        parent = trunk
    assert len(requests) == (2 if mode == 'probe' else 3)
    schemas = requests[parent][0]['tools']
    expected = [*TOOL_NAMES, 'lookup', 'lab_help', 'lab_call']
    if split_writes:
        expected.append('lab_write')
    assert [d['function']['name'] for d in schemas] == sorted(expected)
    for bid, payloads in requests.items():
        assert all(wire(p['tools']) == wire(schemas) for p in payloads)
        if bid != parent:
            assert ('read-only probe' if mode == 'probe' else 'trunk-only') in payloads[-1]['messages'][-1]['content']
        assert not store.effects(bid).operations
    assert client.telemetry.summary()['append_only_rate'] == 1.0


def test_external_intent_audit_and_undo(handle, base):
    store, bid = handle.store, handle.branch_id
    store.append_user(bid, 'Publish.')
    before = store.causal_state(bid)
    view = mcp.McpTools(base=RoutedTools(base, prefix='lab'))
    advance(handle, routed('p', 'publish'), tools=view)
    after = store.causal_state(bid)
    assert before.tree_id == after.tree_id and before.effect_id != after.effect_id
    intent, result = store.raw_chain(bid)[-2:]
    [intent] = intent['messages']
    assert intent['role'] == EFFECT_INTENT
    for audit in (intent, result['messages'][-1]['_steward_effect']):
        assert audit['tool'] == audit['title'] == 'publish'
        assert audit['effect_id'] == after.effect_id
    with pytest.raises(ValueError, match='--workspace-only'):
        session.undo_in_store(store, bid, handle.entry, None, handle.cwd)


@pytest.mark.parametrize('via', ['lab_call', 'lab_write'])
def test_check_receipts_survive_routing_and_spill(handle, base, via):
    checks = ('verify', 'custom')
    base.verification_commands = checks
    view = RoutedTools(base, prefix='lab', hot=['verify'], split_writes=via == 'lab_write')
    calls = [routed('s', 'save', via=via, file_path='new', content='edit'), ToolCall('direct', 'verify', {}),
             routed('via', 'verify'), routed('large', 'verify', large=True),
             routed('custom', 'verify', via=via, large=True, command='custom')]
    result = asyncio.run(loop.run_branch(handle.store, handle.branch_id, Script(*calls), view, BatchRunner(2)))
    assert result.state == 'COMPLETE' and result.error is None
    receipts = handle.store.receipts(handle.branch_id)
    assert [(r['command'], r['exit_code']) for r in receipts] == [('verify', 0)] * 3 + [('custom', 0)]
    assert all(r['tree_id'] == result.tree_id for r in receipts)
    assert receipts[0]['output'] == receipts[1]['output'] == 'ok\n[exit code: 0]'
    for receipt in receipts[2:]:
        text = receipt['output']
        assert text.endswith('\n[exit code: 0]') and len(text.encode()) <= MAX_BASH_BYTES
        log = Path(text.split('full output at ')[1].split(']')[0])
        assert log.name.startswith('verify-') and log.read_text() == 'x' * 20000 + '\n'


def test_targeted_read_invalidation_and_anchored_claims(workspace, tmp_path):
    pad = 'x' * 500 + '\n'
    for name in ('a', 'b'):
        (workspace / name).write_text(pad + 'old\n')
    with session.open_session(cwd=workspace) as h:
        store, bid = h.store, h.branch_id
        view = route_tools(Domain, prefix='lab')(db=store.db, workspace=workspace, spill_dir=tmp_path / 'spill')
        store.record_claim(bid, 'a is old', ['a'])
        a, b = (ToolCall(name, 'read', {'file_path': name, 'limit': 1}) for name in ('a', 'b'))
        advance(h, a, b, tools=view)
        result = advance(h, routed('edit', 'save', file_path='a', content=pad + 'new\n'), a, b, tools=view)
        edit, fresh, same = store.node(result.head_id)['messages'][-3:]
        assert edit['_steward_effect']['edited_paths'] == ['a']
        assert fresh['content'].startswith('1: xxx') and same['content'].startswith('[Unchanged in context: b')
        assert store.stale_claims(bid, mark_reported=False)[0]['paths'] == ['a']
        advance(h, routed('again', 'save', file_path='a', content=pad + 'next\n'), tools=view)
        assert set(context.collect_context_reads(store, bid, view)) == {'b'}


@pytest.mark.parametrize('via', ['lab_call', 'lab_write'])
def test_acp_approval_scope_and_target_payload(workspace, via):
    args = cli._parser().parse_args(['acp', '--model', 'test'])
    factory = route_tools(Domain, prefix='lab', hot=['tool_a'], split_writes=via == 'lab_write')
    server = acp._Server(args, lambda _: None, tools_factory=factory)
    live, _ = server.open_session({'cwd': str(workspace)}, 'session/new')
    live.turn_request = {'id': 1}
    prompts = []

    async def select(method, params):
        assert method == 'session/request_permission'
        prompts.append(params['toolCall'])
        return {'outcome': {'outcome': 'selected', 'optionId': 'allow_always'}}

    server.request_client = select
    try:
        assert live.mode == 'accept-edits'
        view = server.tools(live, live.store.tree_id(live.branch_id))
        advance(live, routed('a', 'tool_a', via=via, value=1), ToolCall('direct', 'tool_a', {}),
                routed('b', 'tool_b', via=via, value=2), routed('again', 'tool_b', via=via), tools=view)
        assert live.approvals == {('tool', 'tool_a', 'shared'), ('tool', 'tool_b', 'shared')}
        assert len(prompts) == 2
        for index, name in enumerate(('tool_a', 'tool_b')):
            assert name in prompts[index]['title'] and prompts[index]['rawInput'] == {'value': index + 1}
    finally:
        asyncio.run(server.close(live))


def test_composed_routers_unwrap_identity_through_audit_and_acp(workspace):
    nested_factory = route_tools(route_tools(Domain, prefix='inner'), prefix='outer')
    args = cli._parser().parse_args(['acp', '--model', 'test'])
    server = acp._Server(args, lambda _: None, tools_factory=nested_factory)
    live, _ = server.open_session({'cwd': str(workspace)}, 'session/new')
    live.turn_request = {'id': 1}
    prompts = []

    async def select(method, params):
        prompts.append(params['toolCall'])
        return {'outcome': {'outcome': 'selected', 'optionId': 'allow_always'}}

    server.request_client = select
    try:
        view = server.tools(live, live.store.tree_id(live.branch_id))
        nested_a = ToolCall('a', 'outer_call', {'tool': 'inner_call', 'arguments': {'tool': 'tool_a', 'arguments': {'k': 1}}})
        nested_pub = ToolCall('p', 'outer_call', {'tool': 'inner_call', 'arguments': {'tool': 'publish', 'arguments': {}}})
        assert view.resolve_call(nested_a.name, nested_a.arguments) == ('tool_a', {'k': 1})
        advance(live, nested_a, nested_pub, tools=view)
        assert live.approvals == {('tool', 'tool_a', 'shared')}
        assert len(prompts) == 1 and 'tool_a' in prompts[0]['title'] and prompts[0]['rawInput'] == {'k': 1}
        intent, result = live.store.raw_chain(live.branch_id)[-2:]
        [intent] = intent['messages']
        assert intent['role'] == EFFECT_INTENT
        assert intent['tool'] == 'publish' and result['messages'][-1]['_steward_effect']['tool'] == 'publish'
    finally:
        asyncio.run(server.close(live))


def test_split_write_hints_introspection_and_misroute_messages(base, monkeypatch):
    assert base.write_hint('lookup') is None
    for bad in ({'missing': 'x'}, {'read': 'x'}, {'lab_write': 'x'}, {'lookup': ''}, {'lookup': '   '}, {'lookup': 1}):
        with pytest.raises(ValueError):
            RoutedTools(base, prefix='lab', split_writes=True, write_hints=bad)

    effect = base.effect

    def dynamic(name, arguments):
        if name == 'legacy':
            return Effect(Write.TREE) if arguments['commit'] else Effect()
        return effect(name, arguments)

    monkeypatch.setattr(base, 'effect', dynamic)
    long_hint = '  when\n\tapply=True ' + ('x' * 140)
    monkeypatch.setattr(base, 'write_hint', lambda name: long_hint if name in ('lookup', 'tool_a') else None)

    plain = RoutedTools(base, prefix='lab', split_writes=False, write_hints={'tool_a': 'when apply=True'})
    assert 'route' not in json.loads(plain._help({'tool': 'save'}))
    assert 'write_hint' not in json.loads(plain._help({'tool': 'tool_a'}))

    factory = route_tools(Domain, prefix='lab', split_writes=True, write_hints={'tool_a': 'when apply=True'})
    opts = dict(db=base.db, spill_dir=None)
    assert wire(factory(**opts).definitions()) == wire(route_tools(Domain, prefix='lab', split_writes=True)(**opts).definitions())

    view = RoutedTools(base, prefix='lab', split_writes=True, write_hints={'tool_a': 'when apply=True'})
    assert '[write]' in view._help({'query': 'save'})
    assert '[write?]' in view._help({'query': 'legacy'}) and '[write]' not in view._help({'query': 'legacy'})
    assert '[read/write]' in view._help({'query': 'tool_a'}) and '(write when: when apply=True) ' in view._help({'query': 'tool_a'})
    lookup_line = view._help({'query': 'lookup'})
    expected_long = ' '.join(long_hint.split())[:120]
    assert '[read/write]' in lookup_line and f'(write when: {expected_long})' in lookup_line

    assert json.loads(view._help({'tool': 'save'}))['route'] == 'lab_write'
    assert 'write_hint' not in json.loads(view._help({'tool': 'save'}))
    assert json.loads(view._help({'tool': 'verify'}))['route'] == 'lab_call'
    assert json.loads(view._help({'tool': 'legacy'}))['route'] == 'lab_call (read) | lab_write (write)'
    assert 'write_hint' not in json.loads(view._help({'tool': 'legacy'}))
    mixed_json = json.loads(view._help({'tool': 'tool_a'}))
    assert mixed_json['route'] == 'lab_call (read) | lab_write (write)' and mixed_json['write_hint'] == 'when apply=True'

    with pytest.raises(ValueError, match=r'save mutates state or requires approval; call it via lab_write \(not lab_call\)$'):
        view.effect('lab_call', {'tool': 'save'})
    with pytest.raises(ValueError, match=r'tool_a mutates state or requires approval; call it via lab_write \(not lab_call; write when: when apply=True\)$'):
        view.effect('lab_call', {'tool': 'tool_a'})

    async def async_effect(name, arguments):
        return Effect()

    monkeypatch.setattr(base, 'resolve_effect', async_effect)
    monkeypatch.setattr(base, 'invocation', lambda *_: Invocation(CommandSpec('cmd', ['true'], 2), base._finish_task))
    with pytest.raises(ValueError, match=r'call it via lab_write \(not lab_call; write when: '):
        view.invocation('lab_call', {'tool': 'lookup'}, 'cmd')
    with pytest.raises(ValueError, match=r'call it via lab_write \(not lab_call\)$'):
        view.invocation('lab_call', {'tool': 'verify'}, 'cmd')


def test_help_fuzzy_suggestions_tokenized_query_and_empty_fallback(base):
    view = RoutedTools(base, prefix='lab', groups=GROUPS)
    assert view._help({'tool': 'look'}) == 'Error: unknown domain tool: look. Did you mean: lookup?'
    assert view._help({'tool': 'svae'}) == 'Error: unknown domain tool: svae. Did you mean: save?'
    assert view._help({'tool': 'item_0'}) == 'Error: unknown domain tool: item_0. Did you mean: item_00, item_01, item_02?'
    assert view._help({'tool': '   '}) == 'Error: unknown domain tool:    '
    assert view._help({'tool': 'zzzzzz'}) == 'Error: unknown domain tool: zzzzzz'
    assert view._help({'tool': 'x' * 140}) == 'Error: unknown domain tool: ' + 'x' * 140

    multi = view._help({'query': 'records   search'})
    assert 'lookup' in multi and 'item_01' in multi and 'save' not in multi

    in_group = view._help({'group': 'Search', 'query': 'no_such_match'})
    assert in_group.startswith('No matching tools.\nGroups: Search, Storage\nAvailable tools:\n')
    assert 'lookup' in in_group and 'item_01' in in_group and 'save' not in in_group and 'more)' not in in_group

    bad_group = view._help({'group': 'Serch'})
    assert bad_group.startswith('No matching tools.\nGroups: Search, Storage\nDid you mean group: Search?\nAvailable tools:\n')
    assert f'... ({len(CATALOG) - 30} more)' in bad_group


def test_sandbox_allowed_roots_hint_never_leaks_protected(handle, tmp_path):
    from steward.paths import make_execution_policy

    read_dir = tmp_path / 'ref_docs'
    write_dir = tmp_path / 'out_dir'
    spill_dir = tmp_path / 'private-spill-root'
    secret_file = handle.cwd / 'secret.env'
    outside = tmp_path / 'outside' / 'file.txt'
    read_dir.mkdir()
    write_dir.mkdir()
    secret_file.write_text('top-secret\n')
    outside.parent.mkdir()
    outside.write_text('nope\n')

    policy = make_execution_policy(read_roots=[read_dir], write_roots=[write_dir])
    read_canon, write_canon = str(read_dir.resolve()), str(write_dir.resolve())
    ws = str(handle.cwd)

    ro = Tools(db=handle.store.db, workspace=handle.cwd, policy=policy, spill_dir=spill_dir,
               protected=[secret_file], permissions='read-only')
    read_err = asyncio.run(ro.invocation('read', {'file_path': str(outside)}, 'r').spec.tool())
    assert 'outside workspace' in read_err and 'Allowed roots:' in read_err
    assert ws in read_err and read_canon in read_err and write_canon in read_err and 'session spill logs' in read_err
    assert str(spill_dir) not in read_err and str(secret_file) not in read_err and str(handle.store.path) not in read_err
    assert 'Allowed roots:' in asyncio.run(ro.invocation('glob', {'path': str(outside.parent)}, 'g').spec.tool())

    ww = Tools(db=handle.store.db, workspace=handle.cwd, policy=policy, spill_dir=spill_dir,
               protected=[secret_file], permissions='workspace-write')
    write_err = asyncio.run(ww.invocation('write', {'file_path': str(outside), 'content': 'x'}, 'w').spec.tool())
    assert 'outside workspace' in write_err and 'Allowed roots:' in write_err
    assert ws in write_err and write_canon in write_err
    assert read_canon not in write_err and 'session spill logs' not in write_err
    assert str(spill_dir) not in write_err and str(secret_file) not in write_err

    diskless = Tools(db=handle.store.db, workspace=None, tree_id=handle.entry['base_tree'], policy=policy,
                     spill_dir=spill_dir, protected=[secret_file], permissions='read-only')
    snap_err = asyncio.run(diskless.invocation('read', {'file_path': str(outside)}, 's').spec.tool())
    assert 'snapshot-relative' in snap_err and 'Allowed roots:' in snap_err
    assert 'snapshot-relative paths' in snap_err and read_canon in snap_err and 'session spill logs' in snap_err
    assert str(spill_dir) not in snap_err and str(secret_file) not in snap_err

    with pytest.raises(ValueError) as exc_info:
        ro.resolve_read_path(str(outside), mounts_only=True)
    mount_err = str(exc_info.value)
    assert 'not under an authorized mount' in mount_err and 'Allowed roots:' in mount_err
    assert read_canon in mount_err and write_canon in mount_err
    assert ws not in mount_err and 'session spill logs' not in mount_err and str(spill_dir) not in mount_err

    prot_err = asyncio.run(ro.invocation('read', {'file_path': 'secret.env'}, 'p').spec.tool())
    assert 'protected path' in prot_err and 'Allowed roots:' not in prot_err
    ro_mount_err = asyncio.run(ww.invocation('write', {'file_path': str(read_dir / 'x'), 'content': 'no'}, 'm').spec.tool())
    assert 'read-only mount' in ro_mount_err and 'Allowed roots:' not in ro_mount_err
