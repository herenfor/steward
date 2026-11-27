"""Compose independent sources, offer late evidence, replace the executor every turn.

    PYTHONPATH=. .venv/bin/python examples/demo_views_real.py

Real API calls belong only to examples; tools execute fixed commands via BatchRunner.
"""
import asyncio
import hashlib
import json
import sys
import tempfile
from pathlib import Path

from agent.collaboration import ContextWorkbench
from agent.context import ContextStore
from agent.loop import Agent
from agent.metrics import summarize
from agent.tools import Tool, ToolRegistry
from agent.trace import SQLiteTrace
from agent.views import ContextSelection
from agent_runtime.batch import BatchRunner
from examples.demo_context_steps_real import model
from examples.explicit_model_retry import step_with_retry


WRITE = """import json, sys
from pathlib import Path
payload = json.loads(sys.argv[1])
assert set(payload) == {'total', 'currency'}
Path('result.json').write_text(json.dumps(payload))
print('result.json written')
"""
CHECK = """import json
from decimal import Decimal
from pathlib import Path
payload = json.loads(Path('result.json').read_text())
assert Decimal(str(payload['total'])) == Decimal('118.65'), payload
assert payload['currency'] == 'CNY', payload
Path('verified.txt').write_text('118.65 CNY')
print('verified: invoice total and currency')
"""


def tools():
    registry = ToolRegistry()
    registry.register(Tool('write_result', 'Write the computed invoice total and currency to result.json.',
        lambda a: [sys.executable, '-c', WRITE, json.dumps(a)], timeout=5, parameters={
            'type': 'object', 'properties': {'total': {'type': 'number'}, 'currency': {'type': 'string'}},
            'required': ['total', 'currency'], 'additionalProperties': False}))
    registry.register(Tool('check_result', 'Check the saved invoice against the independent acceptance check.',
        lambda a: [sys.executable, '-c', CHECK], timeout=5))
    registry.register(Tool('unselected_tool', 'An unrelated capability excluded from this view.',
        lambda a: [sys.executable, '-c', "raise RuntimeError('must not run')"]))
    return registry


def source(store, root, name, content, artifact=None):
    workspace = root / name
    workspace.mkdir()
    if artifact:
        filename, payload = artifact
        (workspace / filename).write_text(json.dumps(payload))
    return store.create([{'role': 'user', 'content': content}], workspace)


async def demo(root):
    with ContextStore(root / 'contexts.db') as store:
        catalog = {
            'order': source(store, root, 'order', 'Order: quantity 3; unit price 40.00 CNY. Compute the final invoice.'),
            'account': source(store, root, 'account', 'Current account terms are in account.json.',
                              ('account.json', {'tier': 'gold', 'discount_rate': 0.10})),
            'shipping': source(store, root, 'shipping', 'Current delivery fee is in shipping.json.',
                               ('shipping.json', {'fee': 5.00})),
            'archive': source(store, root, 'archive', 'Unrelated historical notes. ' * 500),
        }
        head = store.compose(
            'Compute and save the final invoice: apply account discount to goods, add shipping, then apply tax. '
            'Only the order is attached initially. Discover approved sources with list_sources; attach and read '
            'the current account, shipping and tax evidence yourself. Tax evidence will be offered after your '
            'first turn; list_sources again afterwards. Do not invent a tax rate. Use read_file with context_id. '
            'Call write_result with the calculated total and currency, then check_result in a later turn. '
            'Finish only after observing a successful check. Avoid unrelated archive contents.',
            root / 'invoice', sources=catalog, entries=('order',),
            inputs=(ContextSelection(catalog['order']),), tools=('write_result', 'check_result'))
        view_root = head
        cursor = store.view(head).execution_id
        definition = store.db.execute('SELECT catalog FROM context_views WHERE root=?', (head,)).fetchone()[0]
    for turn in range(1, 19):
        with ContextStore(root / 'contexts.db') as store, SQLiteTrace(root / 'trace.db', 'views') as trace:
            executor = Agent(model(), tools(), BatchRunner(4), trace=trace, max_steps=18)
            result = await step_with_retry(ContextWorkbench(store, executor), head)
            print(f'turn={turn} steps={result.steps} state={result.state} head={result.context_id}', flush=True)
            head = result.context_id
            if turn == 1 and result.state == 'RUNNING':
                tax = source(store, root, 'tax', 'Current tax rules are in tax.json.',
                    ('tax.json', {'rate': 0.05, 'base': 'discounted goods plus shipping'}))
                head = store.offer_sources(head, {'tax': tax})
                catalog['tax'] = tax
                print('offered new tax source; its content is neither attached nor read', flush=True)
            if result.state != 'RUNNING':
                break
    with ContextStore(root / 'contexts.db') as store:
        history = store.history(head, stop_at=view_root)
        calls = [call['function']['name'] for message in history for call in message.get('tool_calls', [])]
        check_ids = {call['id'] for message in history for call in message.get('tool_calls', [])
                     if call['function']['name'] == 'check_result'}
        checks = [json.loads(message['content']) for message in history
                  if message['role'] == 'tool' and message['tool_call_id'] in check_ids]
        attached = {node['id'] for node in store.walk([head])}
        assert result.done and (root / 'invoice' / 'verified.txt').read_text() == '118.65 CNY'
        assert checks and checks[-1]['state'] == 'SUCCEEDED' and checks[-1]['returncode'] == 0
        assert checks[-1]['cleanup'] == 'DONE'
        assert set(catalog.values()) - {catalog['archive']} <= attached
        assert catalog['archive'] not in attached and 'unselected_tool' not in calls
        assert store.db.execute('SELECT catalog FROM context_views WHERE root=?', (view_root,)).fetchone()[0] == definition
        assert store.db.execute('SELECT count(*) FROM context_decisions').fetchone()[0] == 0
        assert store.db.execute('SELECT count(*) FROM context_continuations').fetchone()[0] == 0
        for name, context_id in catalog.items():
            assert store.node(context_id)['parent'] is None
            assert not (root / name / 'result.json').exists()
        assert json.loads((root / 'account' / 'account.json').read_text())['discount_rate'] == 0.10
        assert json.loads((root / 'shipping' / 'shipping.json').read_text())['fee'] == 5.00
        assert json.loads((root / 'tax' / 'tax.json').read_text())['rate'] == 0.05
        print(json.dumps({'execution_id': cursor, 'context_id': head, 'steps': result.steps,
                          'tool_calls': calls, 'unused_source': 'archive', 'result': result.text}, ensure_ascii=False))
        print('verified: independent composition, late source offer, selective reads, executor replacement, checked output')
    with SQLiteTrace(root / 'trace.db', 'views') as trace:
        trace.record('acceptance', check='invoice_total_and_currency', passed=True,
            artifact_sha256=hashlib.sha256((root / 'invoice' / 'result.json').read_bytes()).hexdigest(),
            tool_task_id=checks[-1]['task_id'])
        report = summarize(trace.events)
        (root / 'metrics.json').write_text(json.dumps(report, ensure_ascii=False, indent=2))
        print(json.dumps({'metrics': report}, ensure_ascii=False), flush=True)


if __name__ == '__main__':
    directory = Path(tempfile.mkdtemp(prefix='steward-views-real-'))
    print(f'evidence={directory}', flush=True)
    asyncio.run(demo(directory))
