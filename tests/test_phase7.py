"""Causal guidance is append-only on the graph and on both provider wires."""
import asyncio
import json
from unittest.mock import Mock

import pytest

from agent_runtime.batch import BatchRunner
from steward import cli, context, loop, workflows
from steward.dag import Store, VerificationContract
from steward.llm import ModelReply, ModelResponseError, OpenAIStreamClient, ToolCall, Usage
from steward.tools import DEFAULT_SYSTEM_PROMPT, TOOL_NAMES, Tools

CHECK = 'test -s café'
CHECK_NOTE = context.CHECK_NOTE_PREFIX + '["test -s café"]'


@pytest.fixture
def repo(tmp_path):
    ws = tmp_path / 'ws'
    ws.mkdir()
    (ws / 'café').write_text('ok')
    with Store(tmp_path / 's.db') as store:
        tools = Tools(db=store.db, workspace=ws, spill_dir=tmp_path / 'spill')
        yield store, store.create_root(ws, DEFAULT_SYSTEM_PROMPT), tools


def offline(api, *replies, **kwargs):
    client = OpenAIStreamClient('http://offline', 'test', api=api, **kwargs)
    client._stream_once = Mock(side_effect=replies)
    return client


def payloads(client):
    return [call.args[0] for call in client._stream_once.call_args_list]


def wire(value):
    return json.dumps(value, ensure_ascii=False, separators=(',', ':')).encode()


def items(payload):
    if 'input' in payload:
        assert payload['instructions'] == DEFAULT_SYSTEM_PROMPT
        return payload['input']
    assert payload['messages'][0] == {'role': 'system', 'content': DEFAULT_SYSTEM_PROMPT}
    return payload['messages']


def assert_prefix(before, after):
    prefix = items(before)
    assert wire(prefix) == wire(items(after)[:len(prefix)])
    assert wire(before['tools']) == wire(after['tools'])
    assert before.get('prompt_cache_key') == after.get('prompt_cache_key')


def wire_user(api, text):
    return {'role': 'user', 'content': text if api == 'chat' else [{'type': 'input_text', 'text': text}]}


@pytest.mark.parametrize('api', ['responses', 'chat'])
def test_mid_turn_check_and_fold_handoff(repo, api):
    store, branch, tools = repo
    store.append_user(branch, 'Inspect café.')

    def read(n, tokens=0):
        return ModelReply(tool_calls=[ToolCall(str(n), 'read', {'file_path': 'café'})],
                          reasoning=f'plan {n}', usage=Usage(prompt_tokens=tokens))

    runner = BatchRunner(1)
    client = offline(api, read(1), read(2))
    for _ in range(2):
        asyncio.run(loop.step(store, branch, client, tools, runner))
    before = store.projection(branch)
    tools.verification_commands = (CHECK,)  # Resume within this task, with a cold client and a new check.
    summary = ModelReply(text='SUMMARY: Inspected café.')
    resumed = offline(api, read(3, 250_010), summary, telemetry=client.telemetry)
    result = asyncio.run(loop.step(store, branch, resumed, tools, runner))
    assert result.folded
    first, second, third, handoff = payloads(client) + payloads(resumed)
    for old, new in ((first, second), (second, third), (third, handoff)):
        assert_prefix(old, new)
    assert items(first)[-1] == wire_user(api, context.NOGIT_NOTE)
    assert items(third)[-1] == wire_user(api, CHECK_NOTE)
    assert items(handoff)[-1] == wire_user(api, context.HANDOFF_PROMPT)
    assert handoff['tool_choice'] == 'none'
    assert client.telemetry.last_record(branch).prefix_ratio == 1.0
    assert client.telemetry.last_record(branch + ':handoff') is not None
    assert [t.get('function', t)['name'] for t in handoff['tools']] == sorted(TOOL_NAMES)
    if api == 'chat':
        for n, payload in enumerate((second, third, handoff), 1):
            assert [m['reasoning_content'] for m in items(payload) if 'tool_calls' in m] == [
                f'plan {i}' for i in range(1, n + 1)]

    committed = store.node(result.head_id)['messages']
    assert [m['role'] for m in committed] == ['context', 'assistant', 'tool']
    cold = offline(api, summary)
    messages = [*before, *committed, {'role': 'user', 'content': context.HANDOFF_PROMPT}]
    asyncio.run(context._fold_handoff(store, branch, result.tree_id, cold.with_effort(None), messages,
                                      list(reversed(tools.definitions()))))
    assert wire(payloads(cold)[0]) == wire(handoff)


@pytest.mark.parametrize('api', ['responses', 'chat'])
@pytest.mark.parametrize('retry', [False, True])
def test_renewed_step_is_the_fold_handoff_prefix(repo, monkeypatch, api, retry):
    store, branch, tools = repo
    store.append_user(branch, 'Inspect café.')
    tools.verification_commands = (CHECK,)
    monkeypatch.setattr(loop, 'EXPLORE_LEASE_STEPS', 1)
    client = offline(api, ModelReply(tool_calls=[ToolCall('r', 'read', {'file_path': 'café'})]),
                     ModelReply(text='Verify next.\nSTEWARD_STATUS: RENEW'),
                     *([ModelResponseError.output_limit('reply')] if retry else []),
                     ModelReply(tool_calls=[ToolCall('v', 'bash', {'command': CHECK})], usage=Usage(prompt_tokens=250_010)),
                     ModelReply(text='SUMMARY: Verified.'), ModelReply(text='Done.'))
    result = asyncio.run(loop.run_branch(store, branch, client, tools, BatchRunner(1), max_steps=3))
    assert result.state == 'COMPLETE' and result.folded == 1
    _, _, *renewed, handoff, after = payloads(client)
    assert b'lease renewed' in wire(items(renewed[-1]))
    assert_prefix(renewed[-1], handoff)
    call, output, prompt = items(handoff)[len(items(renewed[-1])):]
    assert b'"bash"' in wire(call) and b'[exit code: 0]' in wire(output)
    assert prompt == wire_user(api, context.HANDOFF_PROMPT) and handoff['tool_choice'] == 'none'
    assert b'lease renewed' not in wire(store.raw_chain(branch)) and b'lease renewed' not in wire(items(after))


@pytest.mark.parametrize('checkpoint', [False, True])
def test_cold_tool_free_turn_pins_schemas(repo, checkpoint):
    store, branch, tools = repo
    store.append_user(branch, 'Inspect café.')
    client = offline('chat', ModelReply(text='Inspected.\nSTEWARD_STATUS: COMPLETE'))
    args = (store, branch, client, tools, DEFAULT_SYSTEM_PROMPT, None)
    ledger = dict(wrote_workspace=False, contract=VerificationContract(store.tree_id(branch), ()))
    if checkpoint:
        asyncio.run(loop._lease_checkpoint(*args, steps=1, max_steps=2, **ledger))
    else:
        asyncio.run(loop._closing_turn(*args, stop_reason='step_limit_reached', spec=loop.AUTHOR_CLOSING, **ledger))
    payload, = payloads(client)
    assert payload['tool_choice'] == 'none'
    assert payload['tools'] == sorted(tools.definitions(), key=lambda t: t['function']['name'])


@pytest.mark.parametrize('api', ['responses', 'chat'])
def test_continue_and_new_turn_append_checks(tmp_path, monkeypatch, api):
    ws = tmp_path / 'ws'
    ws.mkdir()
    monkeypatch.setenv('STEWARD_HOME', str(tmp_path / 'home'))
    client = offline(api, *(ModelReply(text='done') for _ in range(3)))
    monkeypatch.setattr(cli, '_make_model', lambda *_: client)
    for args in (['first'], ['-c', 'second', '--check', CHECK], ['-c', '--new-turn', 'third', '--check', 'true']):
        assert cli.main(['run', *args, '--cwd', str(ws), '--no-guide', '--base-url', 'http://offline',
                         '--model', 'test', '--api', api]) == 0
    first, second, third = payloads(client)
    assert_prefix(first, second)
    assert_prefix(second, third)
    for payload, prompt, note in ((first, 'first', context.NOGIT_NOTE), (second, 'second', CHECK_NOTE),
                                 (third, 'third', context.CHECK_NOTE_PREFIX + '["true"]')):
        assert items(payload)[-2:] == [wire_user(api, prompt), wire_user(api, note)]
    assert client.telemetry.summary()['append_only_rate'] == 1.0


def test_only_context_blocks_count_and_latest_check_wins(repo):
    _, _, tools = repo
    contract = VerificationContract(None, (CHECK,))
    both = context.NOGIT_NOTE + '\n\n' + CHECK_NOTE
    quoted = [{'role': role, 'content': both} for role in ('user', 'tool')]
    note = context.pending_context_note(quoted, tools, contract)
    assert note == {'role': 'context', 'content': both}
    assert context.pending_context_note([note, *quoted], tools, contract) is None
    changed = {'role': 'context', 'content': context.CHECK_NOTE_PREFIX + '["other"]'}
    assert context.pending_context_note([note, changed, *quoted], tools, contract) == {
        'role': 'context', 'content': CHECK_NOTE}
    tools.allowed -= {'bash'}
    assert context.pending_context_note(quoted, tools, contract) is None


@pytest.mark.parametrize('window,override,soft', [
    (None, None, 250_000), (None, 400_000, 400_000), (475_000, None, 250_000), (800_000, None, 250_000),
    (475_000, 360_800, 360_800), (800_000, 620_800, 620_800), (100_000, 90_000, 76_000),
    (100_000, None, 60_800), (110_000, None, 68_800), (8_000, None, 4_800)])
def test_soft_fold_headroom(window, override, soft):
    client = offline('chat', fold_tokens=window, soft_fold_tokens=override)
    assert client.soft_fold_tokens == client.with_effort('high').soft_fold_tokens == soft


def test_renew_folds_at_low_water_without_replaying_the_tool_tail(repo, monkeypatch):
    store, branch, tools = repo
    store.append_user(branch, 'Inspect café.')
    monkeypatch.setattr(loop, 'EXPLORE_LEASE_STEPS', 1)
    client = offline('chat',
                     ModelReply(text='work ' * 500, tool_calls=[ToolCall('r', 'read', {'file_path': 'café'})]),
                     ModelReply(text='Check next.\nSTEWARD_STATUS: RENEW', usage=Usage(prompt_tokens=185_000)),
                     ModelReply(text='SUMMARY: first\nsecond\nRULED_OUT:\n- none\nNEXT: check\nthen finish'),
                     ModelReply(text='Done.'))
    result = asyncio.run(loop.run_branch(store, branch, client, tools, BatchRunner(1), max_steps=20))
    assert (result.state, result.folded) == ('COMPLETE', 1)
    _, checkpoint, handoff, resumed = payloads(client)
    assert_prefix(checkpoint, handoff)
    assert sum(m['role'] == 'tool' for m in items(handoff)) == 1
    assert not any(m['role'] == 'tool' for m in items(resumed))
    assert 'SUMMARY: first\nsecond\nRULED_OUT: - none\nNEXT: check\nthen finish' in store.folds(branch)[0]['receipt']
    assert b'lease renewed' in wire(items(resumed)) and b'lease renewed' not in wire(store.raw_chain(branch))


def test_stalled_successful_reads_drop_the_tail(repo):
    store, branch, tools = repo
    store.append_user(branch, 'Inspect café.')
    call = ToolCall('r', 'read', {'file_path': 'café'})
    client = offline('chat', ModelReply(text='work ' * 500, tool_calls=[call]),
                     ModelReply(tool_calls=[call], usage=Usage(prompt_tokens=250_010)),
                     ModelReply(text='SUMMARY: inspected\n' + 'x' * 1100 + '\nNEXT: finish'), ModelReply(text='Done.'))
    result = asyncio.run(loop.run_branch(store, branch, client, tools, BatchRunner(1)))
    assert result.state == 'COMPLETE' and result.folded == 1
    _, _, handoff, resumed = payloads(client)
    assert context.STALL_HINT in items(handoff)[-2]['content']
    assert not any(m['role'] == 'tool' for m in items(resumed))
    assert 'SUMMARY: inspected\n' + 'x' * 990 + '\nNEXT: finish' in store.folds(branch)[0]['receipt']


@pytest.mark.parametrize('inplace', [True, False])
def test_step_limit_without_declared_completion_skips_blind_review(repo, tmp_path, monkeypatch, inplace):
    store, branch, _ = repo
    blind = Mock(side_effect=AssertionError('incomplete candidate sent to review'))
    monkeypatch.setattr(workflows, 'blind_review', blind)
    client = offline('chat', ModelReply(tool_calls=[ToolCall('w', 'write', {'file_path': 'f', 'content': 'ok'})]),
                     ModelReply(text='Partial report.'))
    runner = BatchRunner(1)
    if inplace:
        result = asyncio.run(workflows.run_turn_inplace(store, branch, 'write', client, runner, review=True, max_steps=1))
        assert result.state == 'INCOMPLETE' and result.review is None
    else:
        result = asyncio.run(workflows.solve_with_review(store, store.branch(branch).head_id, 'write', client, runner,
                                                         workspace=tmp_path / 'author', author_max_steps=1))
        assert result.author_state == 'INCOMPLETE' and result.review is None
    blind.assert_not_called()
    _, closing = payloads(client)
    prompt = closing['messages'][-1]['content']
    assert 'closing turn' in prompt and 'Kernel ledger: has_changes=True' in prompt
    assert 'Required final line' in prompt
    assert prompt.splitlines()[-2:] == ['- STEWARD_STATUS: COMPLETE', '- STEWARD_STATUS: INCOMPLETE']


def test_nogit_note_persists_in_fold_receipt_and_is_not_reinjected(repo, tmp_path):
    store, branch, tools = repo
    contract = VerificationContract(None, (CHECK,))
    folded_msg = {'role': 'user', 'content': f'[Earlier work folded: 3 messages | epoch #1]\n{context.NOGIT_NOTE}'}
    assert context.pending_context_note([folded_msg], tools, VerificationContract(None, ())) is None
    assert context.pending_context_note([folded_msg], tools, contract) == {'role': 'context', 'content': CHECK_NOTE}

    store.append_user(branch, 'Inspect café across folds.')
    call = ToolCall('r', 'read', {'file_path': 'café'})
    client = offline(
        'chat',
        ModelReply(text='epoch 1 ' * 500, tool_calls=[call], usage=Usage(prompt_tokens=250_010)),
        ModelReply(text='SUMMARY: Fold 1.'),
        ModelReply(text='epoch 2 ' * 500, tool_calls=[call], usage=Usage(prompt_tokens=250_010)),
        ModelReply(text='SUMMARY: Fold 2.'),
        ModelReply(text='Done.'),
    )
    result = asyncio.run(loop.run_branch(store, branch, client, tools, BatchRunner(1), max_steps=6))
    assert (result.state, result.folded) == ('COMPLETE', 2)

    folds = store.folds(branch)
    assert len(folds) == 2
    for fold in folds:
        assert fold['receipt'].startswith('[Earlier work folded:')
        assert context.NOGIT_NOTE in fold['receipt'].splitlines()

    step1, _handoff1, step2, _handoff2, final = payloads(client)
    assert items(step1)[-1] == wire_user('chat', context.NOGIT_NOTE)
    assert not any(m == wire_user('chat', context.NOGIT_NOTE) for m in items(step2))
    assert not any(m == wire_user('chat', context.NOGIT_NOTE) for m in items(final))
    nogit_context_nodes = [
        m for node in store.raw_chain(branch) for m in node['messages']
        if m.get('role') == 'context' and context.NOGIT_NOTE in m.get('content', '')
    ]
    assert len(nogit_context_nodes) == 1

    # A normal git repo must never emit NOGIT_NOTE in a fold receipt even if tool output quotes it.
    git_ws = tmp_path / 'git-ws'
    git_ws.mkdir()
    (git_ws / '.git').mkdir()
    with Store(tmp_path / 'git.db') as git_store:
        gb = git_store.create_root(git_ws)
        git_store.append_user(gb, 'inspect context.py')
        head = git_store.append_node(gb, [
            {'role': 'assistant', 'content': 'read it'},
            {'role': 'tool', 'tool_call_id': 'c1', 'content': f'NOGIT_NOTE = {context.NOGIT_NOTE!r}'},
        ])
        receipt = context.fold_receipt(git_store, gb, head, git_store.young_messages(gb), None)
        assert context.NOGIT_NOTE not in receipt
