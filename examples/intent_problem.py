"""Fixed workspace operations and independent checks for the user-intent experiment."""
import sys

from agent.tools import Tool, ToolRegistry


CONTRACT = """Invoice baseline: subtotal is 100.00 CNY; the original tax rate was 10%.
The prepared subtotal must be reused, never prepared a second time. Preserve currency CNY.
The old 110.00 total and its passing check belong to the original requirement.
If the user changes tax, recompute the total and run fresh verification.
"""
PREPARE = """from pathlib import Path
assert not Path('prepared-count.txt').exists()
Path('prepared-count.txt').write_text('1')
Path('subtotal.txt').write_text('100.00')
Path('invoice.txt').write_text('110.00 CNY')
assert Path('invoice.txt').read_text() == '110.00 CNY'
Path('old-check.txt').write_text('Old requirement: 110.00 CNY passed')
print('prepared base once; old requirement passed')
"""
WRITE = """from decimal import Decimal as D
from pathlib import Path
import sys
base = D(Path('subtotal.txt').read_text())
Path('invoice.txt').write_text(f'{base*(1+D(sys.argv[1])):.2f} CNY')
print('invoice written')
"""
VERIFY = """from pathlib import Path
assert Path('invoice.txt').read_text() == '105.00 CNY'
assert Path('subtotal.txt').read_text() == '100.00'
assert Path('prepared-count.txt').read_text() == '1'
print('independent acceptance: 105.00 CNY; prepared base reused')
"""
PROGRESS = """from pathlib import Path
assert Path('prepared-count.txt').read_text() == '1'
assert not Path('progress.done').exists()
Path('progress.done').write_text('independent work progressed during conversation')
print('independent progress')
"""


def tools():
    registry = ToolRegistry()
    registry.register(Tool("prepare", "Prepare the baseline exactly once.", lambda _: [sys.executable, "-c", PREPARE], timeout=5))
    registry.register(Tool("write_result", "Recompute invoice using current subtotal and the confirmed tax rate.",
        lambda args: [sys.executable, "-c", WRITE, str(args["rate"])], timeout=5, parameters={
            "type": "object", "properties": {"rate": {"type": "number", "description": "Tax fraction, e.g. 0.05"}},
            "required": ["rate"], "additionalProperties": False}))
    registry.register(Tool("verify", "Independently check the revised invoice, retained currency and one-time preparation.",
                          lambda _: [sys.executable, "-c", VERIFY], timeout=5))
    registry.register(Tool("progress", "Advance an unrelated task exactly once.", lambda _: [sys.executable, "-c", PROGRESS], timeout=5))
    return registry
