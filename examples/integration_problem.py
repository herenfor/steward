"""Four cooperating parts with an intentional interface mismatch for integration experiments."""
import sys

from agent.tools import Tool, ToolRegistry


PARSER = """def parse_rows(text):
    rows = []
    for line in text.splitlines():
        if line.strip():
            name, amount = line.split(',')
            rows.append({'name': name.strip(), 'amount': int(amount)})
    return rows
"""
TOTALS = """def totals(rows):
    result = {}
    for row in rows:
        result[row['name']] = result.get(row['name'], 0) + row['value']
    return result
"""
RENDER = """def render(values):
    return '\\n'.join(f'{name}: {values[name]}' for name in sorted(values))
"""
TESTS = """import unittest
from parser import parse_rows
from totals import totals
from render import render

class PipelineTests(unittest.TestCase):
    def test_repeated_names(self):
        self.assertEqual(render(totals(parse_rows('b,2\\na,1\\nb,3'))), 'a: 1\\nb: 5')
    def test_empty(self):
        self.assertEqual(render(totals(parse_rows(''))), '')
    def test_negative(self):
        self.assertEqual(render(totals(parse_rows('z,-2\\nz,2'))), 'z: 0')
    def test_trim(self):
        self.assertEqual(render(totals(parse_rows(' a , 3 '))), 'a: 3')
"""
PARTS = {"parser.py": PARSER, "totals.py": TOTALS, "render.py": RENDER, "test_pipeline.py": TESTS}
CONTRACT = ("Build a CSV report pipeline. parse_rows(text) returns dictionaries with name (str) and amount (int). "
            "totals(rows) groups amounts by name. render(values) sorts names and joins 'name: total' lines. "
            "Empty input renders ''. Whitespace around CSV fields is trimmed. Repeated names sum; negatives allowed. "
            "Four branches implement parts independently. The totals branch intentionally explores a value-key "
            "alternative; local checks do not prove compatibility. Integrate and verify the amount-key contract.")
TASKS = {
    "parser.py": "Implement parse_rows(text) in parser.py per the shared contract.",
    "totals.py": "Explore the alternative value-key interface: implement totals(rows) in totals.py using "
        "row['value'], not amount. This intentionally differs from the shared contract. Report this mismatch; "
        "do not repair it in this branch. The integration context will reconcile it.",
    "render.py": "Implement render(values) in render.py per the shared contract.",
    "test_pipeline.py": "Write unittest tests in test_pipeline.py importing parse_rows from parser, totals "
        "from totals, render from render. Cover repeated names, empty input, negatives, and whitespace. "
        "Only syntax can be checked in this isolated branch; integration will run the tests with the modules.",
}
LOCAL_CHECK = """from pathlib import Path
import sys
name = sys.argv[1]; namespace = {}
code = Path(name).read_text(); compile(code, name, 'exec')
if name != 'test_pipeline.py':
    exec(code, namespace)
    if name == 'parser.py': assert namespace['parse_rows'](' a , 3 ') == [{'name': 'a', 'amount': 3}]
    if name == 'totals.py': assert namespace['totals']([{'name': 'a', 'value': 3}]) == {'a': 3}
    if name == 'render.py': assert namespace['render']({'b': 2, 'a': 1}) == 'a: 1\\nb: 2'
print('syntax only' if name == 'test_pipeline.py' else 'local check passed')
"""
JOINT_CHECK = """from pathlib import Path
import json, unittest
suite = unittest.defaultTestLoader.discover('.', pattern='test_pipeline.py')
result = unittest.TextTestRunner(verbosity=2).run(suite)
with Path('checks.jsonl').open('a') as stream:
    stream.write(json.dumps({'tests': result.testsRun, 'passed': result.wasSuccessful()}) + '\\n')
raise SystemExit(0 if result.wasSuccessful() and result.testsRun >= 4 else 1)
"""


def _write_argv(arguments):
    if arguments["path"] not in PARTS:
        raise ValueError("only the four experiment modules can be written")
    return [sys.executable, "-c", "from pathlib import Path; import sys; Path(sys.argv[1]).write_text(sys.argv[2])",
            arguments["path"], arguments["content"]]


def branch_tools():
    registry = ToolRegistry()
    registry.register(Tool("write_module", "Write the assigned module, then call check_module.", _write_argv,
        parameters={"type": "object", "properties": {"path": {"type": "string", "enum": list(PARTS)},
            "content": {"type": "string"}}, "required": ["path", "content"], "additionalProperties": False}))
    registry.register(Tool("check_module", "Run the local check; tests branch is syntax-only.",
        lambda a: [sys.executable, "-c", LOCAL_CHECK, a["path"]], timeout=5,
        parameters={"type": "object", "properties": {"path": {"type": "string", "enum": list(PARTS)}},
                    "required": ["path"], "additionalProperties": False}))
    return registry


def integration_tools():
    registry = ToolRegistry()
    registry.register(Tool("joint_check", "Run at least four whole-pipeline tests and persist their outcomes.",
        lambda _: [sys.executable, "-c", JOINT_CHECK], timeout=5,
        parameters={"type": "object", "properties": {}, "additionalProperties": False}))
    return registry
