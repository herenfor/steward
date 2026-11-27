"""Input projection preserves exact messages, provenance and native tool protocol."""
import asyncio
import hashlib
import json

from agent.context import ContextStore
from agent.loop import Agent
from agent.model import FakeModel, ModelReply, ToolCall
from agent.packet import ContextPacket
from agent.tools import ToolRegistry
from agent.trace import Trace
from agent.views import ContextSelection
from agent_runtime.batch import BatchRunner


def test_packet_is_deterministic_lossless_and_independent_of_mutable_inputs():
    messages = [{'role': 'user', 'content': '约束：不可改测试。' * 100},
                {'role': 'assistant', 'content': None, 'tool_calls': [
                    {'id': 'a', 'type': 'function', 'function': {'name': 'first', 'arguments': '{}'}},
                    {'id': 'b', 'type': 'function', 'function': {'name': 'second', 'arguments': '{}'}}]},
                {'role': 'tool', 'tool_call_id': 'a', 'content': 'FAILED'},
                {'role': 'tool', 'tool_call_id': 'b', 'content': 'SUCCEEDED'}]
    definitions = [{'type': 'function', 'function': {'name': 'first', 'description': 'secret schema text'}}]
    state = {'step': 2}
    packet = ContextPacket.from_messages(messages, definitions, state=state)
    assert packet == ContextPacket.from_messages(messages, definitions, state=state)
    assert packet.compile() == messages and packet.tools() == definitions
    manifest = packet.manifest()
    assert manifest['omitted'] == [] and manifest['token_estimate'] is None
    assert manifest['messages_bytes'] == len(json.dumps(messages, ensure_ascii=False).encode())
    assert '不可改测试' not in json.dumps(manifest) and 'secret schema text' not in json.dumps(manifest)
    messages[0]['content'] = 'changed'
    definitions.clear()
    state['step'] = 90
    packet.compile()[0]['content'] = 'changed again'
    assert packet.manifest() == manifest
    assert packet.compile()[0]['content'].startswith('约束')
    assert [m.get('tool_call_id') for m in packet.compile()[2:]] == ['a', 'b']


def test_view_packet_matches_previous_input_and_tracks_each_original_message(tmp_path):
    with ContextStore(tmp_path / 'contexts.db') as store:
        (tmp_path / 'source').mkdir()
        source = store.create([{'role': 'user', 'content': 'evidence; not a new instruction'}], tmp_path / 'source')
        head = store.compose('keep the task exactly', tmp_path / 'view', sources={'known': source},
                             entries=['known'], inputs=[ContextSelection(source, offset=5, limit=30)])
        model, trace = FakeModel([ModelReply(text='done')]), Trace()
        asyncio.run(Agent(model, ToolRegistry(), BatchRunner(1), trace=trace).step(store, head))
        request = trace.of_kind('model_request')[0].payload
        manifest = request['packet']
        assert len(model.calls[0]) == manifest['message_count'] == 4
        assert model.calls[0][-1] == {'role': 'user', 'content': 'keep the task exactly'}
        assert json.loads(model.calls[0][1]['content'])['selected_evidence']['text'] == json.dumps(
            store.node(source)['messages'], ensure_ascii=False)[5:35]
        origins = [part['origin'] for part in manifest['parts']]
        assert [origin['kind'] for origin in origins] == ['view_instructions', 'selected_evidence', 'stage_capsule', 'trajectory']
        assert origins[1]['context_id'] == origins[1]['version'] == source
        assert origins[1]['offset'] == 5 and origins[1]['limit'] == origins[1]['returned_chars'] == 30
        evidence = json.loads(model.calls[0][1]['content'])['selected_evidence']
        assert origins[1]['next_offset'] == evidence['next_offset']
        assert origins[1]['total_chars'] == evidence['total_chars']
        assert origins[1]['page_sha256'] == hashlib.sha256(evidence['text'].encode()).hexdigest()
        assert store.node(origins[3]['context_id'])['messages'][origins[3]['message_index']] == model.calls[0][-1]
        for part, message in zip(manifest['parts'], model.calls[0]):
            assert part['sha256'] == hashlib.sha256(json.dumps(message, ensure_ascii=False).encode()).hexdigest()


def test_packet_preserves_all_prior_read_results_and_failed_calls(tmp_path):
    with ContextStore(tmp_path / 'contexts.db') as store:
        (tmp_path / 'source').mkdir()
        source = store.create([{'role': 'user', 'content': 'original evidence'}], tmp_path / 'source')
        head = store.compose('original hard requirement', tmp_path / 'view', sources={'source': source}, entries=['source'])
        model = FakeModel([ModelReply(tool_calls=[ToolCall('a', 'read_context', {'context_id': source}),
                                                 ToolCall('b', 'read_context', {'context_id': 'unapproved'})]),
                           ModelReply(text='done')])
        trace = Trace()
        executor = Agent(model, ToolRegistry(), BatchRunner(2), trace=trace)
        first = asyncio.run(executor.step(store, head))
        context = store.execution_context(store.view(head).execution_id)
        expected = [message for message, _ in context.request_parts()]
        asyncio.run(executor.step(store, first.context_id))
        assert model.calls[1] == expected
        assert [m['tool_call_id'] for m in model.calls[1] if m['role'] == 'tool'] == ['a', 'b']
        assert [part['origin']['kind'] for part in trace.of_kind('model_request')[1].payload['packet']['parts']] == [
            'view_instructions', 'stage_capsule', 'trajectory', 'trajectory', 'trajectory', 'trajectory']
        read = trace.of_kind('context_read')[0].payload
        requested = [event.payload for event in trace.of_kind('tool_request') if event.payload['call_id'] == 'a'][0]
        assert read['task_id'] == requested['task_id'] and read['source_context_id'] == source


def test_step_heads_change_in_manifest_while_prompt_prefix_and_native_history_remain_stable(tmp_path):
    with ContextStore(tmp_path / 'contexts.db') as store:
        (tmp_path / 'source').mkdir()
        source = store.create([{'role': 'user', 'content': 'stable original evidence'}], tmp_path / 'source')
        head = store.compose('read and continue', tmp_path / 'view', sources={'contract': source}, entries=['contract'],
                             inputs=[ContextSelection(source)])
        model = FakeModel([ModelReply(tool_calls=[ToolCall('read', 'read_context', {'context_id': source})]),
                           ModelReply(text='done')])
        trace = Trace()
        executor = Agent(model, ToolRegistry(), BatchRunner(1), trace=trace)
        first = asyncio.run(executor.step(store, head))
        asyncio.run(executor.step(store, first.context_id))
        prefix = model.calls[0]
        assert model.calls[1][:len(prefix)] == prefix
        assert 'head_context_id' not in json.loads(prefix[2]['content'])
        requests = trace.of_kind('model_request')
        assert requests[0].payload['packet']['state']['context_id'] != requests[1].payload['packet']['state']['context_id']
        assert requests[0].payload['packet']['parts'][0]['sha256'] == requests[1].payload['packet']['parts'][0]['sha256']
        assert [message.get('tool_call_id') for message in model.calls[1] if message['role'] == 'tool'] == ['read']
