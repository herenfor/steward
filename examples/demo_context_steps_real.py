"""Small real-model experiment: alternate contexts, replace executor, inspect conflicting evidence.

    PYTHONPATH=. .venv/bin/python examples/demo_context_steps_real.py

Uses NEARTOKEN_API_KEY; stores evidence in a new temporary directory, printed at startup.
Only fixed implementation/check commands are exposed; model text is never executed as code.
"""
import asyncio
import json
import os
import sys
import tempfile
from pathlib import Path

from agent.collaboration import ContextWorkbench
from agent.context import ContextStore
from agent.loop import Agent
from agent.model import OpenAICompatibleModel
from agent.tools import Tool, ToolRegistry
from agent.trace import SQLiteTrace
from agent_runtime.batch import BatchRunner


IMPLEMENTATIONS = {
    "normalize": "def slug(text):\n    return '-'.join(text.lower().replace('_', ' ').split())\n",
    "preserve": "def slug(text):\n    return '-'.join(text.lower().split())\n",
}
CHECK = """from pathlib import Path
import sys
code = sys.argv[1]
Path('slug.py').write_text(code)
namespace = {}; exec(code, namespace)
cases = [('Hello World', 'hello-world'), ('a_b', 'a-b')]
bad = False
for text, expected in cases:
    actual = namespace['slug'](text)
    print(f'{text!r}: expected={expected!r} actual={actual!r}', flush=True)
    bad |= actual != expected
raise SystemExit(1 if bad else 0)
"""


def tools():
    registry = ToolRegistry()
    registry.register(Tool("implement_and_check", "Write the assigned fixed strategy and run the contract checks.",
        lambda a: [sys.executable, "-c", CHECK, IMPLEMENTATIONS[a["strategy"]]], timeout=5,
        parameters={"type": "object", "properties": {"strategy": {
            "type": "string", "enum": list(IMPLEMENTATIONS)}}, "required": ["strategy"],
            "additionalProperties": False}))
    return registry


def model():
    return OpenAICompatibleModel(os.environ.get("OPENAI_BASE_URL", "https://neartoken.cc/v1"),
        os.environ.get("OPENAI_MODEL", "deepseek-flash"), api_key=os.environ["NEARTOKEN_API_KEY"],
        timeout=float(os.environ.get("STEWARD_MODEL_TIMEOUT", "120")))


async def demo(root):
    baseline = root / "base"
    baseline.mkdir()
    with ContextStore(root / "contexts.db") as store:
        base = store.create([{"role": "user", "content":
            "Contract: slug lowercases words and replaces whitespace AND underscores with hyphens. "
            "'Hello World' -> 'hello-world'; 'a_b' -> 'a-b'. Compare both implementations against this contract. "
            "One strategy intentionally preserves underscores; do not treat a branch stopping as success."}], baseline)
        branches = [store.fork(base,
            f"Evaluate strategy '{strategy}'. Read the baseline with read_context if needed. "
            f"Call implement_and_check with strategy='{strategy}' exactly once. "
            "After observing its result, report whether checks passed, then stop without further tool calls. "
            "Do not repair a failed strategy in this branch; the convergence role will decide next steps.",
            root / strategy) for strategy in IMPLEMENTATIONS]
    # Every round closes the store and creates a fresh Agent/model/runner; no private branch sessions survive.
    for turn in range(1, 5):
        with ContextStore(root / "contexts.db") as store, SQLiteTrace(root / "trace.db", f"turn-{turn}") as trace:
            workbench = ContextWorkbench(store, Agent(model(), tools(), BatchRunner(2), trace=trace, max_steps=4))
            active = [store.branch(b).head_id for b in branches if store.branch(b).state in {"PENDING", "RUNNING"}]
            if not active:
                break
            for context_id in active:
                result = await workbench.step(context_id)
                print(f"turn={turn} context={result.context_id} state={result.state}", flush=True)
    with ContextStore(root / "contexts.db") as store, SQLiteTrace(root / "trace.db", "decision") as trace:
        # These checks concern mechanics/evidence only, not the correctness of the model's reasoning.
        for branch_id, strategy in zip(branches, IMPLEMENTATIONS):
            branch = store.branch(branch_id)
            history = store.history(branch.head_id, stop_at=base)
            calls = [c for m in history for c in m.get("tool_calls", [])
                     if c["function"]["name"] == "implement_and_check"]
            assert len(calls) == 1
            results = [json.loads(m["content"]) for m in history if m["role"] == "tool"]
            executed = [r for r in results if r["returncode"] is not None]
            assert len(executed) == 1
            assert executed[0]["returncode"] == (0 if strategy == "normalize" else 1)
        assert not (baseline / "slug.py").exists()
        print("verified: executor replacement, one implementation per branch, distinct check outcomes", flush=True)
        executor = Agent(model(), tools(), BatchRunner(2), trace=trace)
        result = await ContextWorkbench(store, executor).decide(base, branches, max_steps=8)
        print(json.dumps({"action": result.action, "reason": result.reason,
                          "context_id": result.context_id}, ensure_ascii=False), flush=True)
        assert store.node(result.context_id)["sources"] == [store.branch(b).head_id for b in branches]
        print("verified: convergence source references")


if __name__ == "__main__":
    directory = Path(tempfile.mkdtemp(prefix="steward-step-real-"))
    print(f"evidence={directory}", flush=True)
    asyncio.run(demo(directory))
