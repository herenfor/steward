"""Live ACP wire tests: no remote servers, model requests or wall-clock waits required."""
import asyncio
import json
import threading

import pytest

from agent_runtime.batch import BatchRunner
from steward import acp, auth, cli, config, context, host, llm, loop, mcp, packs, session, skills
from steward.llm import ModelReply, OpenAIStreamClient, ToolCall
from steward.tools import DEFAULT_SYSTEM_PROMPT, Effect
from test_acp import blocks, install_replies, server, tool_names, workspace
from test_skills import bundle

DESK = {'steward': {'askHost': True, 'milestones': True}}
STDIO = {'name': 'local', 'command': 'never-spawn', 'env': {'TOKEN': 'private-value'}}
PATCH = '_steward/reconfigure'


def ask(question='Which plan?', category='product', **kwargs):
    return ToolCall('question:1', 'ask_host', dict(dict(category=category, question=question,
                    evidence=[dict(source='note.txt', finding='Ambiguous')], options=['One', 'Two']), **kwargs))


def calls(*tools):
    return ModelReply(tool_calls=list(tools))


async def new_desk(wire, cwd, **meta):
    await wire.call('initialize', clientCapabilities={'_meta': DESK})
    return await wire.new(cwd, _meta={'steward': {**DESK['steward'], **meta}})


async def host_request(wire):
    while (message := await wire.receive()).get('method') == 'session/update':
        pass
    assert message['method'] == '_steward/ask_host' and message['id'].startswith('ask-')
    return message


def milestones(wire):
    return [u for u in wire.updates if u['sessionUpdate'] == 'steward_milestone']


async def capabilities(wire, sid):
    return (await wire.call('_steward/status', sessionId=sid))['capabilities']


def test_idle_hotplug_byte_zero_and_sanitized_status(workspace, monkeypatch):
    requests = install_replies(monkeypatch, calls(ToolCall('list', 'mcp_list', {}),
                              ToolCall('call', 'mcp_call', dict(server='absent', tool='peek'))),
                              ModelReply(text='Empty'), ModelReply(text='Attached'), ModelReply(text='Removed'))

    async def exercise():
        async with server() as wire:
            sid = await wire.new(workspace, _meta=DESK)  # session flag alone is insufficient
            p = dict(sessionId=sid)
            initial = await capabilities(wire, sid)
            assert initial['mcpEnabled'] and not initial['askHost'] and not initial['milestones']
            await wire.prompt(sid, 'one')
            for servers in ([STDIO], []):
                result = await wire.call(PATCH, **p, mcpServers=servers)
                assert result['status'] == 'applied' and result['activeEpoch'] == result['epoch']
                assert result['pendingEpoch'] is None
                status = await capabilities(wire, sid)
                assert status['mcpServers'] == ([dict(name='local', transport='stdio', toolCount=0)] if servers else [])
                assert 'private-value' not in str(status) + str(wire.updates)
                await wire.prompt(sid, 'again')
            assert not milestones(wire)
            assert [u['epoch'] for u in wire.updates if u['sessionUpdate'] == 'steward_capabilities_update'] == [1, 2]
            assert not config.read_live_state(sid).get('process_groups')

    asyncio.run(exercise())
    first, empty, attached, removed = [p for _, p in requests]
    assert all(p['messages'][0] == first['messages'][0] and p['tools'] == first['tools'] for _, p in requests)
    assert 'ask_host' not in tool_names(first) and host.ASK_HOST_NOTE not in str(first)
    assert mcp.MCP_NOTE in first['messages'][0]['content'] and mcp.MCP_CATALOG_PREFIX not in str(first)
    assert 'No MCP servers attached.' in str(empty) and 'Error: unknown MCP server: absent' in str(empty)
    assert mcp.MCP_CATALOG_PREFIX + 'local' in attached['messages'][-1]['content']
    assert mcp.MCP_CATALOG_PREFIX + 'none' in removed['messages'][-1]['content']


def test_rebind_reuse_scope_and_pristine_policy(workspace, tmp_path):
    pack = tmp_path / 'pack'
    (pack / 'bin').mkdir(parents=True)
    (pack / 'pack.json').write_text(json.dumps(dict(name='test', schema=packs.PACK_SCHEMA, bin='bin', checks=['ok'])))
    srv = acp._Server(cli._parser().parse_args(['acp']), lambda msg: None)
    live, _ = srv.open_session(dict(cwd=str(workspace), mcpServers=[STDIO]), 'session/new')
    try:
        bus = live.mcp_bus
        client = bus.clients['local']
        bus._tools['local'] = {'query': {}}
        approval = ('mcp', 'local/query', 'shared')
        live.approvals.add(approval)
        srv.reconfigure(live, {'packs': [str(pack)], 'mcpServers': [dict(STDIO, args=[])]})
        assert live.mcp_bus.clients['local'] is client and live.approvals == {approval}
        assert srv.capabilities(live)['mcpServers'][0]['toolCount'] == 1
        assert live.policy.path_prepend == (pack / 'bin',) and live.resolved['verification_commands'] == ('ok',)
        srv.reconfigure(live, {'packs': [], 'mcpServers': [dict(STDIO, args=['new'])]})
        assert not live.policy.path_prepend and not live.resolved['verification_commands']
        assert live.mcp_bus.clients['local'] is not client and not live.approvals and not live.mcp_bus._tools
    finally:
        asyncio.run(srv.close(live))


def test_ceiling_negotiation_is_frozen_and_legacy_notes(workspace, monkeypatch):
    requests = install_replies(monkeypatch, ModelReply(text='One'), ModelReply(text='Next'))
    with session.open_session(cwd=workspace) as handle:
        old = handle.session_id

    async def exercise():
        async with server('--no-mcp', '--no-skills') as wire:
            await wire.call('initialize', clientCapabilities={'_meta': DESK})
            sid = await wire.new(workspace)
            for bad in [dict(skills=['x']), dict(noSkills=False), dict(mcpServers=[STDIO]),
                        dict(askHost=True), dict(milestones=True), dict(skills=1), dict(packs=['/missing'])]:
                await wire.invalid(PATCH, sessionId=sid, **bad)
            assert (await capabilities(wire, sid))['epoch'] == 0
            await wire.prompt(sid, 'One')
            assert not milestones(wire) and not {'mcp_list', 'mcp_call', 'ask_host'} & tool_names(requests[0][1])
        async with server() as wire:
            await wire.call('initialize', clientCapabilities={'_meta': DESK})
            await wire.call('session/load', sessionId=old, _meta=DESK)
            assert not milestones(wire)
            await wire.call('session/set_mode', sessionId=old, modeId='read-only')
            await wire.prompt(old, 'Next')
            assert milestones(wire)

    asyncio.run(exercise())
    payload = requests[-1][1]
    assert payload['messages'][0]['content'] == DEFAULT_SYSTEM_PROMPT
    assert 'ask_host' in tool_names(payload) and host.ASK_HOST_NOTE in str(payload)


def test_mechanical_gates_and_host_observations(workspace, monkeypatch):
    requests = install_replies(monkeypatch,
        calls(ask(), ToolCall('w', 'write', dict(file_path='never', content='yes'))),
        calls(ask(category='fact')), calls(ToolCall('r', 'read', dict(file_path='note.txt'))),
        calls(ask(category='fact')), calls(ask('  WHICH    plan? ')), calls(ask('Next?')),
        calls(ask('Third?')), ModelReply(text='done'), calls(ask('Third?')), ModelReply(text='done'))

    async def exercise():
        async with server() as wire:
            sid = await new_desk(wire, workspace)
            first = wire.send('session/prompt', dict(sessionId=sid, prompt=blocks('one')))
            for reply in [dict(outcome='answered', source='human', answer='answer'),
                          dict(outcome='declined', reason='decide locally')]:
                msg = await host_request(wire)
                assert msg['params']['toolCallId'] == 'question:1'
                wire.send_message(id=msg['id'], result=reply)
            assert (await wire.reply(first))['result']['stopReason'] == 'end_turn'
            status = await wire.call('_steward/status', sessionId=sid)
            assert not status['externalEffects'] and not status['receipts'] and not status['effectId']
            assert not (workspace / 'never').exists()
            again = wire.send('session/prompt', dict(sessionId=sid, prompt=blocks('two')))
            msg = await host_request(wire)
            wire.send_message(id=msg['id'], result={'outcome': 'answered', 'source': 'other'})
            await wire.reply(again)

    asyncio.run(exercise())
    output = [m['content'] for m in requests[-1][1]['messages'] if m['role'] == 'tool']
    assert len(output) == 9 and all('sole' in text for text in output[:2])
    assert 'investigate locally' in output[2] and '[Host answer (human)]: answer' in output[4]
    assert 'duplicate' in output[5] and 'Host declined escalation: decide locally' in output[6]
    assert 'limit' in output[7] and 'Error:' in output[8]


def test_skill_mode_transitions_and_same_request_contradiction(workspace, tmp_path):
    manual = bundle(tmp_path / 'manual')
    bundle(workspace / '.agents/skills/ambient', 'ambient')

    async def exercise():
        async with server() as wire:
            sid = await wire.new(workspace, _meta={'steward': {'skills': [str(manual)]}})
            before = await capabilities(wire, sid)
            assert before['skills'] == ['manual'] and not before['noSkills']
            await wire.invalid(PATCH, sessionId=sid, noSkills=True, skills=[str(manual)])
            assert await capabilities(wire, sid) == before
            # Go omitempty sends {noSkills: true} without skills when switching Selected -> None.
            off = await wire.call(PATCH, sessionId=sid, noSkills=True)
            assert off['skills'] == [] and (await capabilities(wire, sid))['noSkills']
            # Go omitempty sends {skills: [...]} without noSkills when switching None -> Selected.
            back = await wire.call(PATCH, sessionId=sid, skills=[str(manual)])
            assert back['skills'] == ['manual'] and not (await capabilities(wire, sid))['noSkills']
            # Explicit null resets back to Default ambient skill discovery.
            default = await wire.call(PATCH, sessionId=sid, skills=None)
            assert default['skills'] == ['ambient']

    asyncio.run(exercise())


def test_queued_retry_safe_point_atomic_supersession_and_probe(workspace, tmp_path, monkeypatch):
    manual = bundle(tmp_path / 'manual')
    docs = tmp_path / 'docs'
    docs.mkdir()
    requests = install_replies(monkeypatch,
        calls(ToolCall('r1', 'read', dict(file_path='note.txt'))), calls(ask(category='capability')),
        calls(ToolCall('r2', 'read', dict(file_path='note.txt'))),
        calls(ToolCall('skill', 'read', dict(file_path=str(manual / 'SKILL.md')))), ModelReply(text='done'))

    async def exercise():
        async with server('--permissions', 'read-only') as wire:
            sid = await new_desk(wire, workspace, skills=[])
            p = dict(sessionId=sid)
            turn = wire.send('session/prompt', dict(**p, prompt=blocks('need a skill')))
            msg = await host_request(wire)
            params = msg['params']
            assert params['epoch'] == 0 and params['turnId'] and params['timeoutMs'] == 900000
            assert (await capabilities(wire, sid))['hostWait']['requestId'] == msg['id']
            queued = await wire.call(PATCH, **p, skills=[str(manual)], mcpServers=[STDIO])
            assert queued['status'] == 'queued' and queued['activeEpoch'] == 0 and queued['pendingEpoch'] == 1
            updated = await wire.call(PATCH, **p, readDirs=[str(docs)])
            assert updated['pendingEpoch'] == 2 and updated['skills'] == ['manual'] and updated['mcpServers'] == ['local']
            for bad in [dict(noSkills=True, skills=['x']), dict(skills=['unknown']), dict(mcpServers=[{}]),
                        dict(packs=[str(manual)]), dict(readDirs=[str(workspace)])]:
                await wire.invalid(PATCH, **p, **bad)
            status = await capabilities(wire, sid)
            assert status['pendingEpoch'] == 2 and status['epoch'] == 0 and not status['skills']
            wire.send_message(id=msg['id'], result={'outcome': 'retry', 'epoch': 2})
            assert (await wire.reply(turn))['result']['stopReason'] == 'end_turn'
            status = await capabilities(wire, sid)
            assert status['epoch'] == 2 and status['pendingEpoch'] is status['hostWait'] is None
            [swap] = [u for u in wire.updates if u['sessionUpdate'] == 'steward_capabilities_update']
            assert swap['epoch'] == 2 and swap['previousEpoch'] == 0
            events = milestones(wire)
            assert [e['kind'] for e in events] == ['turn.started', 'verification.changed', 'host.waiting',
                                                   'host.resolved', 'turn.finished']
            assert events[-2]['epoch'] == 0 and events[-1]['epoch'] == 2
            assert events[-2]['data']['outcome'] == 'retry'
            for i, event in enumerate(events, 1):
                assert event['schema'] == 'steward.milestone.v1' and event['sequence'] == i
                assert event['turnId'] == params['turnId'] and event['branchId'] and event['timestampMs']

    asyncio.run(exercise())
    assert 'STEWARD_PROBE:' not in str(requests[0][1])
    next_step = requests[2][1]['messages']
    assert 'Host queued capability update (epoch 2)' in next_step[-2]['content']
    for token in ('STEWARD_PROBE:', skills.SKILL_NOTE_PREFIX, mcp.MCP_CATALOG_PREFIX, packs.MOUNT_NOTE_PREFIX):
        assert token in next_step[-1]['content']
    assert context.STALL_HINT not in str(requests[-1][1]) and 'BODY' in requests[-1][1]['messages'][-1]['content']


@pytest.mark.parametrize('method', ['session/cancel', '_steward/reap', 'session/close'])
def test_preempt_wait_drops_epoch_and_ignores_late_reply(workspace, monkeypatch, method):
    install_replies(monkeypatch, calls(ask()))

    async def exercise():
        async with server() as wire:
            sid = await new_desk(wire, workspace)
            p = dict(sessionId=sid)
            turn = wire.send('session/prompt', dict(**p, prompt=blocks('blocked')))
            msg = await host_request(wire)
            await wire.call(PATCH, **p, mcpServers=[STDIO])
            closing = wire.send(method, p)
            assert (await wire.reply(turn))['result']['stopReason'] == 'cancelled'
            await wire.reply(closing)
            wire.send_message(id=msg['id'], result=dict(outcome='declined'))
            if method != 'session/close':
                status = await capabilities(wire, sid)
                assert status['hostWait'] is status['pendingEpoch'] is None and status['epoch'] == 0
            assert not any(u['sessionUpdate'] == 'steward_capabilities_update' for u in wire.updates)
            [finished] = [e for e in milestones(wire) if e['kind'] == 'turn.finished']
            assert finished['data']['reason'] == 'cancelled'

    asyncio.run(exercise())


def test_mid_split_keeps_children_frozen_and_applies_after_collapse(workspace, tmp_path, monkeypatch):
    root = bundle(tmp_path / 'refs')
    started, release = threading.Event(), threading.Event()
    payloads = []

    def stream(client, payload, on_delta):
        payloads.append(payload)
        last = payload['messages'][-1]
        if last['role'] == 'tool':
            return ModelReply(text='done')
        if last['content'].startswith('[W'):
            started.set()
            assert release.wait(3)
            return calls(ask())
        if len(payloads) == 1:
            return ModelReply(text='STEWARD_SPLIT: ["one", "two"]')
        return ModelReply(text='collapsed')

    monkeypatch.setattr(OpenAIStreamClient, '_stream_once', stream)

    async def exercise():
        async with server('--split') as wire:
            sid = await new_desk(wire, workspace)
            turn = wire.send('session/prompt', dict(sessionId=sid, prompt=blocks('split')))
            assert await asyncio.to_thread(started.wait, 2)
            try:
                assert (await wire.call(PATCH, sessionId=sid, skills=[str(root)]))['status'] == 'queued'
                assert (await capabilities(wire, sid))['epoch'] == 0
            finally:
                release.set()
            await wire.reply(turn)
            [finished] = [m for m in milestones(wire) if m['kind'] == 'parallel.finished']
            assert finished['epoch'] == 0 and finished['data']['completed'] == 2
            assert milestones(wire)[-1]['epoch'] == 1

    asyncio.run(exercise())
    assert all(p['tools'] == payloads[0]['tools'] for p in payloads)
    assert sum('Trunk-only' in str(p) for p in payloads) == 2
    assert all(str(root) not in str(p) for p in payloads[:-1]) and str(root) in str(payloads[-1])


def test_milestone_verification_regression(workspace, monkeypatch):
    check = calls(ToolCall('check', 'bash', {'command': 'true'}))
    install_replies(monkeypatch, check, calls(ToolCall('w', 'write', dict(file_path='new', content='changed'))),
                    check, ModelReply(text='done'))

    async def exercise():
        async with server('--permissions', 'full-access') as wire:
            sid = await new_desk(wire, workspace)
            await wire.call('_steward/contract', sessionId=sid, commands=['true'])
            await wire.prompt(sid, 'verify')
            events = milestones(wire)
            assert [e['data']['status'] for e in events if e['kind'] == 'verification.changed'] == [
                'unknown', 'passed', 'unknown', 'passed']
            assert [e['data']['filesChanged'] for e in events if e['kind'] == 'workspace.changed'] == [['new']]
            assert events[-1]['data']['verification'] == 'passed' and events[-1]['data']['steps'] == 4

    asyncio.run(exercise())


@pytest.mark.parametrize('role', ['slice', 'probe', 'race', 'review'])
def test_role_gate_and_sole_effect(workspace, role):
    srv = acp._Server(cli._parser().parse_args(['acp']), lambda _: None)
    srv.desk = {'askHost'}
    live, _ = srv.open_session(dict(cwd=str(workspace), _meta=DESK), 'session/new')
    try:
        tools = srv._tool_factory(live, race=role == 'race', child=role == 'slice')(
            db=live.store.db, workspace=workspace, read_only_probe=role == 'probe')
        assert asyncio.run(tools.resolve_effect('ask_host', {})) == Effect(exclusive=True)
        with llm.causal_scope(role='trunk' if role != 'review' else role):
            with pytest.raises(ValueError, match='Trunk-only'):
                tools.invocation('ask_host', ask().arguments, 'test')
        assert not live.questions and not srv.pending
    finally:
        asyncio.run(srv.close(live))


@pytest.mark.parametrize('changes', [dict(question=' '), dict(question='x' * 801), dict(evidence=[]),
                                     dict(options=['a', ' A ']), dict(category='other'), dict(evidence=[{}]),
                                     dict(options=['x' * 301, 'ok'])])
def test_mechanical_validation(changes):
    with pytest.raises(ValueError):
        host.validate_question(ask(**changes).arguments, set(), None, None)


def test_auth_generation_and_concurrent_login(workspace, monkeypatch):
    url = 'http://localhost/mcp'
    client = mcp.HttpMcpClient('local', dict(url=url))
    sent = []

    def send(method, message=None, authorization=None, **kwargs):
        if method == 'DELETE':
            return
        sent.append((message['method'], authorization, client._session))
        if len(sent) == 1:
            auth.set_entry('mcp:local', dict(resource=url, access_token='login'))
            raise mcp._HttpStatus(401)
        if message['method'] == 'initialize':
            client._session = str(len(sent))
        return {'result': dict(protocolVersion=mcp.MCP_PROTOCOL_VERSION)}

    monkeypatch.setattr(client, '_send', send)
    client.request('tools/list', {})
    client.request('tools/list', {})
    auth.set_entry('mcp:local', dict(resource=url, access_token='next'))
    client.request('tools/list', {})
    auth.set_entry('mcp:other', dict(resource=url, access_token='other'))
    client.request('tools/list', {})
    auth.delete_entry('mcp:local')
    client.request('tools/list', {})
    client.close()
    assert [(authz, sid) for method, authz, sid in sent if method == 'initialize'] == [
        (None, None), ('Bearer login', None), ('Bearer next', None), ('Bearer next', None), (None, None)]
