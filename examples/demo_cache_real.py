"""Four tasks reuse one original ledger; no generated handoff document or cache padding.

    PYTHONPATH=. .venv/bin/python examples/demo_cache_real.py
"""
import asyncio
import hashlib
import json
import sys
import tempfile
from decimal import Decimal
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
Path('result.json').write_text(sys.argv[1])
print('result.json written')
"""
CHECK = """import json, sys
from decimal import Decimal
from pathlib import Path
value = json.loads(Path('result.json').read_text())
assert set(value) == {'total', 'currency'}
assert Decimal(str(value['total'])) == Decimal(sys.argv[1]), value
assert value['currency'] == 'CNY', value
Path('verified.txt').write_text(sys.argv[1] + ' CNY')
print('independent check passed')
"""


def tools(expected):
    registry = ToolRegistry()
    registry.register(Tool('write_result', 'Save the computed invoice total and currency.',
        lambda a: [sys.executable, '-c', WRITE, json.dumps(a)], timeout=5, parameters={
            'type': 'object', 'properties': {'total': {'type': 'number'}, 'currency': {'type': 'string'}},
            'required': ['total', 'currency'], 'additionalProperties': False}))
    registry.register(Tool('check_result', 'Run the fixed independent acceptance check on result.json.',
        lambda a: [sys.executable, '-c', CHECK, str(expected)], timeout=5))
    return registry


async def demo(root, factory=None):
    rows = [{'line': i, 'item': f'component-{i:03}', 'quantity': 1, 'unit_price': f'{i}.00'} for i in range(1, 81)]
    original = 'Original invoice ledger. All 80 lines apply; currency CNY. No discounts or shipping.\n' + json.dumps(rows)
    subtotal = sum(Decimal(row['unit_price']) * row['quantity'] for row in rows)
    expected = [subtotal * (1 + Decimal(rate) / 100) for rate in (5, 10, 15, 20)]
    with ContextStore(root / 'contexts.db') as store:
        (root / 'ledger').mkdir()
        source = store.create([{'role': 'user', 'content': original}], root / 'ledger')
        size = len(json.dumps(store.node(source)['messages'], ensure_ascii=False))
        inputs = [ContextSelection(source, offset=offset) for offset in range(0, size, 4000)]
        heads = [store.compose(
            f'Compute the invoice using ALL ledger lines, then add {rate}% tax to the subtotal. '
            'Save total and currency with write_result, call check_result in a later turn, and finish '
            'only after seeing its successful result. Do not round intermediate values; use two decimals. '
            'The original ledger is supplied in consecutive selected_evidence pages; join their text in order.',
            root / f'tax-{rate}', sources={'ledger': source}, entries=['ledger'], inputs=inputs,
            tools=['write_result', 'check_result']) for rate in (5, 10, 15, 20)]
    completed = []
    for index, head in enumerate(heads):
        for turn in range(1, 9):
            with ContextStore(root / 'contexts.db') as store, SQLiteTrace(root / 'trace.db', 'cache') as trace:
                worker = factory(index, turn) if factory else model()
                executor = Agent(worker, tools(expected[index]), BatchRunner(3), trace=trace, max_steps=8)
                result = await step_with_retry(ContextWorkbench(store, executor), head)
                head = result.context_id
                print(f'task={index} turn={turn} state={result.state}', flush=True)
                if result.state != 'RUNNING':
                    assert result.done and (root / f'tax-{(5, 10, 15, 20)[index]}' / 'verified.txt').exists()
                    completed.append({'task': index, 'turns': turn, 'result': str(expected[index])})
                    break
        else:
            raise RuntimeError('task did not finish within budget')
    with SQLiteTrace(root / 'trace.db', 'cache') as trace:
        for index, rate in enumerate((5, 10, 15, 20)):
            artifact = root / f'tax-{rate}' / 'result.json'
            saved = json.loads(artifact.read_text())
            assert Decimal(str(saved['total'])) == expected[index] and saved['currency'] == 'CNY'
            trace.record('acceptance', check=f'tax-{rate}', passed=True,
                         artifact_sha256=hashlib.sha256(artifact.read_bytes()).hexdigest())
        report = {'accepted': True, 'tasks': completed, 'metrics': summarize(trace.events)}
        (root / 'report.json').write_text(json.dumps(report, ensure_ascii=False, indent=2))
        print(json.dumps({'accepted': True, 'tasks': completed,
                          'provider_cache': report['metrics']['provider_cache']}, ensure_ascii=False), flush=True)
    return report


if __name__ == '__main__':
    directory = Path(tempfile.mkdtemp(prefix='steward-cache-real-'))
    print(f'evidence={directory}', flush=True)
    asyncio.run(demo(directory))
