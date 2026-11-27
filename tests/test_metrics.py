"""Known counters and exact byte repeats do not imply complete token or cost measurements."""
import asyncio
import json

from agent.cli import main, render_timeline
from agent.metrics import summarize
from agent.model import FakeModel, ModelReply, ModelTransportError
from agent.observation import complete
from agent.packet import ContextPacket
from agent.trace import SQLiteTrace, Trace
from agent.usage import ModelUsage


def test_partial_usage_unanswered_requests_and_repeated_input_are_counted_separately():
    trace = Trace()
    packet = ContextPacket.from_messages([{'role': 'user', 'content': 'same input'}])
    asyncio.run(complete(FakeModel([ModelReply(text='done', usage=ModelUsage('available', 10, 2, 12))]), packet, trace, step=1))
    class Failed(FakeModel):
        async def complete(self, messages):
            raise ModelTransportError('not logged')
    try:
        asyncio.run(complete(Failed([]), packet, trace, step=2))
    except ModelTransportError:
        pass
    trace.record('model_request', request_id='interrupted', step=2, packet=packet.manifest(), request_body_bytes=None)
    result = summarize(trace.events)
    assert result['model_attempts'] == 3 and result['unanswered_requests'] == 1
    assert result['model_outcomes'] == {'returned': 1, 'raised': 1}
    assert result['repeated_step_attempts'] == 1
    assert result['provider_usage']['input_tokens'] == {'known_sum': 10, 'reported_requests': 1, 'unavailable_requests': 2}
    assert result['provider_usage']['cached_input_tokens']['known_sum'] is None
    assert result['input_bytes']['resent_identical_message_bytes'] == 2 * packet.manifest()['parts'][0]['bytes']
    assert result['token_estimate'] is None and result['estimated_cost'] is None


def test_source_versions_tool_retries_and_independent_acceptance_are_not_model_claims():
    trace = Trace()
    for sha in ['old', 'old', 'new']:
        trace.record('context_read', name='read_file', source_context_id='source', path='a.py', sha256=sha,
                     offset=0, limit=20)
    trace.record('tool_request', name='check', prior_failures=0)
    trace.record('tool_request', name='check', prior_failures=1)
    trace.record('tool', results=[{'state': 'FAILED'}, {'state': 'SUCCEEDED'}])
    trace.record('model', text='I verified everything')
    assert summarize(trace.events)['acceptance_results'] == []
    trace.record('acceptance', check='independent_test', passed=True, artifact_sha256='new', secret='must not copy')
    result = summarize(trace.events)
    assert result['observation_status'] == 'unavailable'
    assert result['source_reads'] == 3 and result['repeated_identical_page_reads'] == 1
    assert {version['sha256'] for version in result['source_versions']} == {'old', 'new'}
    assert result['failed_tool_retries'] == 1 and result['tool_outcomes'] == {'FAILED': 1, 'SUCCEEDED': 1}
    assert result['acceptance_results'] == [{'check': 'independent_test', 'passed': True, 'artifact_sha256': 'new'}]
    assert 'must not copy' not in json.dumps(result)


def test_cli_reads_metrics_as_json_and_distinguishes_interrupted_requests(tmp_path, capsys):
    path = tmp_path / 'trace.db'
    packet = ContextPacket.from_messages([{'role': 'user', 'content': 'sensitive body'}])
    with SQLiteTrace(path, 'run') as trace:
        asyncio.run(complete(FakeModel([ModelReply(text='done')]), packet, trace, step=1))
        trace.record('model_request', request_id='unfinished', step=2, packet=packet.manifest(), request_body_bytes=None)
        timeline = render_timeline(trace.events)
        assert 'outcome=returned' in timeline and 'usage=unavailable' in timeline
        assert 'request=unfinished outcome=UNKNOWN' in timeline
        assert 'sensitive body' not in timeline
    assert main(['trace', 'run', '--db', str(path), '--metrics']) == 0
    result = json.loads(capsys.readouterr().out)
    assert result['run_id'] == 'run' and result['unanswered_requests'] == 1
    assert result['provider_usage']['input_tokens']['known_sum'] is None
