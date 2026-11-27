"""Aggregate metadata only; known sums never claim to include unavailable provider usage."""
from collections import Counter
from .cache import prefix_diagnostics, provider_cache, regime_cache


def summarize(events):
    requests = [e.payload for e in events if e.kind == 'model_request']
    responses = [e.payload for e in events if e.kind == 'model_response']
    responses_by_id = {response['request_id']: response for response in responses}
    fields = ('input_tokens', 'output_tokens', 'total_tokens', 'cached_input_tokens', 'reasoning_tokens')
    usage = {}
    for field in fields:
        reported = [r['usage'].get(field) for r in responses if r['usage'].get(field) is not None]
        usage[field] = {'known_sum': sum(reported) if reported else None,
                        'reported_requests': len(reported), 'unavailable_requests': len(requests) - len(reported)}
    seen, resent = set(), 0
    for request in requests:
        parts = request['packet']['parts']
        resent += sum(part['bytes'] for part in parts if part['sha256'] in seen)
        seen.update(part['sha256'] for part in parts)
    lengths = [r['packet']['messages_bytes'] for r in requests]
    wire = [r['request_body_bytes'] for r in requests if r.get('request_body_bytes') is not None]
    reads = [e.payload for e in events if e.kind == 'context_read']
    unique_reads = {(r['name'], r['source_context_id'], r['path'], r['sha256'], r['offset'], r['limit']) for r in reads}
    outcomes = [item['state'] for e in events if e.kind == 'tool' for item in e.payload['results']]
    outcomes += [e.payload['state'] for e in events if e.kind == 'tool_outcome']
    attempts = [e.payload for e in events if e.kind == 'tool_request']
    logical = [(r.get('branch_id'), r.get('decision_id'), r['step']) for r in requests if 'step' in r]
    acceptance = [{key: e.payload[key] for key in ('check', 'passed', 'artifact_sha256', 'tool_task_id')
                   if key in e.payload} for e in events if e.kind == 'acceptance']
    return {'version': 1, 'observation_status': 'available' if requests else 'unavailable',
        'model_attempts': len(requests), 'repeated_step_attempts': len(logical) - len(set(logical)),
        'model_outcomes': dict(Counter(r['outcome'] for r in responses)),
        'unanswered_requests': sum(r['request_id'] not in responses_by_id for r in requests),
        'provider_usage_status': dict(Counter(r['usage']['status'] for r in responses)), 'provider_usage': usage,
        'provider_cache': provider_cache(requests, responses),
        'regime_cache': regime_cache(requests, responses),
        'prefix_diagnostics': prefix_diagnostics(requests),
        'model_elapsed_seconds': sum(r['elapsed'] for r in responses),
        'input_bytes': {'encoding': 'json_utf8_ensure_ascii_false', 'first': lengths[0] if lengths else None,
            'last': lengths[-1] if lengths else None, 'max': max(lengths) if lengths else None,
            'sum': sum(lengths), 'resent_identical_message_bytes': resent},
        'request_body_bytes': {'known_sum': sum(wire) if wire else None, 'reported_requests': len(wire)},
        'source_reads': len(reads), 'repeated_identical_page_reads': len(reads) - len(unique_reads),
        'source_versions': [dict(zip(('context_id', 'path', 'sha256'), version)) for version in
            sorted({(r['source_context_id'] or '', r['path'] or '', r['sha256']) for r in reads})],
        'model_requested_tools': sum(len(r.get('tool_calls', [])) for r in responses),
        'tool_execution_requests': len(attempts), 'tool_outcomes': dict(Counter(outcomes)),
        'failed_tool_retries': sum(bool(a.get('prior_failures')) for a in attempts),
        'decision_protocol_errors': sum(e.kind == 'context_decision_error' for e in events),
        'coordination_protocol_errors': sum(e.kind == 'dialogue_protocol_error' for e in events),
        'coordination_proposals': sum(e.kind == 'dialogue_proposed' for e in events),
        'coordination_applications': sum(e.kind == 'dialogue_applied' for e in events),
        'acceptance_results': acceptance, 'token_estimate': None, 'estimated_cost': None}
