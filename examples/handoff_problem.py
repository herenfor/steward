"""Small software task and fixed independent checks for cross-view continuation."""
import json
import sys

from agent.tools import Tool, ToolRegistry


CONTRACT = """Implement a Decimal-based invoice pipeline, preserving row order and currency CNY.
parser.py: parse(text) -> list of (sku: str, quantity: int, unit_price: Decimal).
Input has one comma-separated sku,quantity,price row per nonempty line; strip whitespace.
pricing.py: calculate(rows, discount: Decimal) -> list of (sku, amount: Decimal).
Each amount = quantity * unit_price * (1-discount), rounded to 0.01 with ROUND_HALF_UP.
render.py: render(amounts) -> string, each line 'SKU: 0.00 CNY', then 'TOTAL: 0.00 CNY'.
No trailing newline. Preserve the order received. Use Decimal throughout, never floats.
pipeline.py: invoice(text, discount) -> rendered string, composing those three APIs.
Completed modules must remain available to successors. Verify work using check_stage.
"""
FILES = ("parser.py", "pricing.py", "render.py", "pipeline.py")
STAGES = (
    "Implement parser.py from the original contract. Call check_stage after writing it.",
    "Continue with pricing.py. Inspect original contract and existing parser.py as needed. "
    "Preserve finished work. Call check_stage after implementation.",
    "Continue with render.py. Inspect original contract and existing modules as needed. "
    "Preserve finished work. Call check_stage after implementation.",
    "Integrate pipeline.py using existing modules. Read original contract and artifacts as needed. "
    "Call check_stage to independently validate the complete pipeline. Fix concrete failures.",
)
COMMON = """from decimal import Decimal as D
from pathlib import Path
"""
CHECKS = (
    "from parser import parse\nassert parse(' A , 2 , 12.50\\n\\nB,1,5 ') == [('A',2,D('12.50')),('B',1,D('5'))]\n",
    "from pricing import calculate\nassert calculate([('A',2,D('12.50')),('B',1,D('5'))],D('.1')) == "
    "[('A',D('22.50')),('B',D('4.50'))]\nassert calculate([('X',1,D('.05'))],D('.1')) == [('X',D('.05'))]\n",
    "from render import render\nassert render([('Z',D('22.50')),('A',D('4.50'))]) == "
    "'Z: 22.50 CNY\\nA: 4.50 CNY\\nTOTAL: 27.00 CNY'\n",
    """from pipeline import invoice
assert invoice(' A , 2 , 12.50\\n\\nB,1,5 ', D('.1')) == 'A: 22.50 CNY\\nB: 4.50 CNY\\nTOTAL: 27.00 CNY'
assert invoice('X,1,.05', D('.1')) == 'X: 0.05 CNY\\nTOTAL: 0.05 CNY'
assert invoice('Z,2,.10\\nA,3,2.00', D('0')) == 'Z: 0.20 CNY\\nA: 6.00 CNY\\nTOTAL: 6.20 CNY'
assert invoice('P,1,100', D('1')) == 'P: 0.00 CNY\\nTOTAL: 0.00 CNY'
""",
)
WRITE = """import json, sys
from pathlib import Path
payload = json.loads(sys.argv[1])
assert set(payload) == {'path', 'content'}
assert payload['path'] in ('parser.py', 'pricing.py', 'render.py', 'pipeline.py')
Path(payload['path']).write_text(payload['content'])
print('written:', payload['path'])
"""


def tools(stage, *, verifier=False):
    registry = ToolRegistry()
    registry.register(Tool("write_module", "Write a Python module for this invoice task.",
        lambda args: [sys.executable, "-c", WRITE, json.dumps(args)], timeout=5, parameters={
            "type": "object", "properties": {"path": {"type": "string", "enum": FILES},
            "content": {"type": "string"}}, "required": ["path", "content"], "additionalProperties": False}))
    registry.register(Tool("check_stage", "Run the independent fixed checks for the currently assigned stage.",
        lambda _: [sys.executable, "-c", COMMON + CHECKS[stage] + "print('independent check passed')"],
        timeout=5, verifier=verifier))
    return registry
