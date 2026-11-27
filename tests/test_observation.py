"""Every model attempt is observable without copying prompts, tool arguments or credentials."""
import asyncio
import hashlib
import json

import pytest

from agent.context import ContextStore
from agent.context_tools import ContextReader
from agent.loop import Agent
from agent.model import FakeModel, ModelReply, ModelTransportError, OpenAICompatibleModel, parse_openai_reply
from agent.observation import complete
from agent.packet import ContextPacket
from agent.tools import ToolRegistry
from agent.trace import SQLiteTrace, Trace
from agent.usage import ModelUsage
from agent_runtime.batch import BatchRunner


def test_attempt_metadata_records_wire_bytes_and_usage_without_request_bodies(monkeypatch):
    captured = []
    def offline(self, payload):
        captured.append(json.dumps(payload).encode())
        return {'choices': [{'finish_reason': 'stop', 'message': {'role': 'assistant', 'content': 'secret reply'}}],
                'usage': {'prompt_tokens': 50, 'completion_tokens': 4, 'total_tokens': 54}}
    monkeypatch.setattr(OpenAICompatibleModel, '_post', offline)
    model = OpenAICompatibleModel('https://example.invalid/v1', 'fake', api_key='secret credential',
        tools=[{'type': 'function', 'function': {'name': 'echo', 'description': 'secret tool description'}}])
    packet = ContextPacket.from_messages([{'role': 'user', 'content': '秘密 prompt'}], model.tools)
    trace = Trace()
    reply = asyncio.run(complete(model, packet, trace, step=1))
    request, response = [event.payload for event in trace.events]
    assert request['request_id'] == response['request_id']
    assert request['request_body_bytes'] == len(captured[0])
    assert request['packet']['tool_count'] == 1
    assert response['usage']['input_tokens'] == 50 and response['elapsed'] >= 0
    assert reply.text == 'secret reply'
    logged = json.dumps([event.payload for event in trace.events], ensure_ascii=False)
    assert 'secret' not in logged and '秘密' not in logged


def test_failure_is_observed_before_explicit_retry_at_same_step_without_replaying_tools(tmp_path):
    class OnceUnavailable(FakeModel):
        async def complete(self, messages):
            if not self.calls:
                await super().complete(messages)
                raise ModelTransportError('untrusted secret body')
            return await super().complete(messages)
    with ContextStore(tmp_path / 'contexts.db') as store, SQLiteTrace(tmp_path / 'trace.db', 'retry') as trace:
        head = store.compose('keep goal', tmp_path / 'view')
        model = OnceUnavailable([ModelReply(), ModelReply(text='done')])
        executor = Agent(model, ToolRegistry(), BatchRunner(1), trace=trace)
        with pytest.raises(ModelTransportError):
            asyncio.run(executor.step(store, head))
        cursor = store.branch(store.view(head).execution_id)
        assert store.execution(cursor.branch_id)['phase'] == 'READY'
        result = asyncio.run(executor.step(store, cursor.head_id))
        assert result.done and result.steps == 1 and model.calls[0] == model.calls[1]
        requests = trace.of_kind('model_request')
        responses = trace.of_kind('model_response')
        assert [event.payload['step'] for event in requests] == [1, 1]
        assert len({event.payload['request_id'] for event in requests}) == 2
        assert [event.payload['outcome'] for event in responses] == ['raised', 'returned']
        assert all(event.payload['usage']['status'] == 'unavailable' for event in responses)
        assert 'untrusted secret body' not in json.dumps([event.payload for event in responses])
    with SQLiteTrace(tmp_path / 'trace.db', 'retry') as trace:
        assert len(trace.of_kind('model_request')) == len(trace.of_kind('model_response')) == 2


@pytest.mark.parametrize('failure', ['cancel', 'protocol'])
def test_cancelled_and_protocol_failed_attempts_are_not_missing_or_marked_success(failure):
    class Broken(FakeModel):
        async def complete(self, messages):
            if failure == 'cancel':
                raise asyncio.CancelledError()
            return parse_openai_reply({'choices': [], 'usage': {'prompt_tokens': 9}})
    trace = Trace()
    with pytest.raises(BaseException):
        asyncio.run(complete(Broken([]), ContextPacket.from_messages([]), trace))
    response = trace.of_kind('model_response')[0].payload
    assert response['outcome'] == 'raised'
    assert response['error_type'] == ('CancelledError' if failure == 'cancel' else 'ModelResponseError')
    assert response['usage']['input_tokens'] == (None if failure == 'cancel' else 9)


def test_source_reads_record_full_file_hash_and_exact_page_without_changing_results(tmp_path):
    with ContextStore(tmp_path / 'contexts.db') as store:
        workspace = tmp_path / 'source'
        workspace.mkdir()
        file = workspace / 'data.txt'
        file.write_text('original body')
        source = store.create([{'role': 'user', 'content': 'original fact'}], workspace)
        branch = store.fork(source, 'question', tmp_path / 'branch')
        trace = Trace()
        reader = ContextReader(store, source, [store.branch(branch)], trace=trace)
        plain = ContextReader(store, source, [store.branch(branch)])
        args = {'context_id': source, 'path': 'data.txt', 'offset': 2, 'limit': 4}
        assert reader.read('read_file', args) == plain.read('read_file', args)
        file.write_text('modified body')
        reader.read('read_file', args)
        (store.branch(branch).workspace / 'data.txt').write_text('modified body')
        reader.read('read_file', {'branch_id': 'current', 'path': 'data.txt', 'offset': 2, 'limit': 4})
        reader.read('read_context', {'context_id': source})
        first, second, current, node = [event.payload for event in trace.of_kind('context_read')]
        assert first['source_context_id'] == source and first['offset'] == 2 and first['returned_chars'] == 4
        assert first['sha256'] == hashlib.sha256(b'original body').hexdigest()
        # Stage 1: immutable node reads retain their version; current branch reads remain live.
        assert second['sha256'] == first['sha256']
        assert current['sha256'] == hashlib.sha256(b'modified body').hexdigest()
        assert node['version'] == source
        assert 'original body' not in json.dumps(first) and 'original fact' not in json.dumps(node)


def test_shared_model_concurrent_views_keep_provider_usage_with_the_correct_execution(tmp_path):
    class BoundFake(FakeModel):
        def with_tools(self, definitions):
            # Each call gets a fresh model tool view, as with the real adapter.
            parent = self
            class Bound(FakeModel):
                async def complete(self, messages):
                    await asyncio.sleep(0)
                    count = 10 if messages[-1]['content'] == 'first' else 20
                    parent.calls.append(messages)
                    return ModelReply(text='done', usage=ModelUsage('available', count, 2, count + 2))
            return Bound([])
    async def run():
        with ContextStore(tmp_path / 'contexts.db') as store:
            trace = Trace()
            model = BoundFake([])
            executor = Agent(model, ToolRegistry(), BatchRunner(2), trace=trace)
            heads = [store.compose(task, tmp_path / task) for task in ('first', 'second')]
            executions = [store.view(head).execution_id for head in heads]
            await asyncio.gather(*(executor.step(store, head) for head in heads))
            responses = {event.payload['branch_id']: event.payload for event in trace.of_kind('model_response')}
            assert [responses[execution]['usage']['input_tokens'] for execution in executions] == [10, 20]
            requests = {event.payload['request_id']: event.payload for event in trace.of_kind('model_request')}
            assert all(requests[response['request_id']]['branch_id'] == execution
                       for execution, response in responses.items())
    asyncio.run(run())


def test_pending_checkpoint_preserves_usage_and_old_checkpoint_without_usage_still_loads(tmp_path):
    from agent.job import Job
    from agent.session import Session
    usage = ModelUsage('available', 7, 2, 9, 3)
    with Job(tmp_path / 'job.db', 'run') as job:
        job.save('PREPARED', 1, Session('task'), pending=ModelReply(text='pending', usage=usage))
        assert job.read().pending.usage == usage
        snapshot = json.loads(job._db.execute('SELECT snapshot FROM jobs').fetchone()[0])
        del snapshot['pending']['usage']
        job._db.execute('UPDATE jobs SET snapshot=?', (json.dumps(snapshot),))
        job._db.commit()
        assert job.read().pending.usage == ModelUsage()


def test_sigkill_during_model_request_leaves_durable_unanswered_attempt(tmp_path):
    import signal
    import sys
    from agent.metrics import summarize
    from agent_runtime.batch import CommandSpec
    path = tmp_path / 'trace.db'
    code = '''import asyncio, os, signal, sys
from agent.model import FakeModel
from agent.observation import complete
from agent.packet import ContextPacket
from agent.trace import SQLiteTrace
class Killed(FakeModel):
    async def complete(self, messages):
        os.kill(os.getpid(), signal.SIGKILL)
with SQLiteTrace(sys.argv[1], 'killed') as trace:
    asyncio.run(complete(Killed([]), ContextPacket.from_messages([{'role': 'user', 'content': 'task'}]), trace, step=1))
'''
    report = asyncio.run(BatchRunner(1).run([CommandSpec('killed-model', [sys.executable, '-c', code, str(path)], 5)]))
    assert report.records[0].result.returncode == -signal.SIGKILL
    with SQLiteTrace(path, 'killed') as trace:
        assert len(trace.events) == 1 and trace.events[0].kind == 'model_request'
        summary = summarize(trace.events)
        assert summary['unanswered_requests'] == 1
        assert summary['provider_usage']['input_tokens'] == {
            'known_sum': None, 'reported_requests': 0, 'unavailable_requests': 1}
