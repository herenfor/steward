"""Four real-model branches -> one decision -> runnable context -> joint failure -> repair.

    PYTHONPATH=. .venv/bin/python examples/demo_integration_real.py

Uses the existing neartoken/deepseek-flash configuration. Branches generate actual Python files.
The totals branch deliberately explores a conflicting interface; integration must reconcile it.
"""
import asyncio
import argparse
import json
import tempfile
from pathlib import Path

from agent.collaboration import ContextWorkbench
from agent.context import ContextStore
from agent.loop import Agent
from agent.trace import SQLiteTrace
from agent_runtime.batch import BatchRunner
from examples.demo_context_steps_real import model
from examples.integration_problem import CONTRACT, PARTS, TASKS, branch_tools, integration_tools
from examples.explicit_model_retry import decide_with_retry, step_with_retry


async def demo(root, resume=False):
    (root / "base").mkdir(exist_ok=resume)
    with ContextStore(root / "contexts.db") as store, SQLiteTrace(root / "trace.db", "four-way") as trace:
        if resume:
            base = store.db.execute("SELECT id FROM context_nodes WHERE parent IS NULL").fetchone()[0]
            branches = [row[0] for row in store.db.execute("SELECT id FROM context_branches WHERE base=? ORDER BY rowid", (base,))]
        else:
            base = store.create([{"role": "user", "content": CONTRACT +
                " After independent work, use a single continuation to integrate and verify all four parts."}], root / "base")
            branches = [store.fork(base, task + " Read the shared context with read_context. "
                "Write your assigned file with write_module, then call check_module and observe its result. "
                "After the local check, report its exact scope and stop; do not integrate other parts here.",
                root / name.removesuffix(".py")) for name, task in TASKS.items()]
        executor = Agent(model(), branch_tools(), BatchRunner(4), trace=trace, max_steps=8)
        workbench = ContextWorkbench(store, executor, max_parallel=4)
        print("implementing 4 branches", flush=True)
        async def implement(branch):
            if store.branch(branch).state == "COMPLETE":
                return
            head = store.branch(branch).head_id
            while True:
                result = await step_with_retry(workbench, head)
                if result.state != "RUNNING":
                    return
                head = result.context_id
        await asyncio.gather(*(implement(b) for b in branches))
        heads = [store.branch(b).head_id for b in branches]
        for b in branches:
            print(f"branch={b} state={store.branch(b).state}", flush=True)
            assert store.branch(b).state == "COMPLETE"
        result = await decide_with_retry(workbench, base, branches, max_steps=14, max_repairs=3)
        print(f"decision={result.action} context={result.context_id}", flush=True)
        if result.action != "continue":
            raise RuntimeError(f"Model requested {result.action}: {result.reason}")
        head = workbench.continue_from(result.context_id,
            "Continue from the decision and its original sources. Inspect the decision, source reports, code "
            "and verification evidence with read_context/read_file(context_id=...). Integrate parser.py, "
            "totals.py, render.py and test_pipeline.py into the current workspace. "
            "First adopt all four source files UNCHANGED with adopt_file, then run joint_check once before editing. "
            "Do not batch checks with writes/adoptions: await their results first. "
            "Use the failed joint check to reconcile the shared amount-key contract. "
            "For edits use read_file(branch_id='current', path=...) to obtain sha256, then write_file with "
            "that expected_sha256. Do not rewrite test expectations to hide a failure. "
            "Run joint_check again after fixing the implementation. Finish only after at least four joint tests pass. "
            "Original source contexts/workspaces remain available; do not modify them.", root / "joined")
        executor.tools, executor.max_steps = integration_tools(), 18
        while True:
            current = await step_with_retry(workbench, head)
            print(f"integration_step={current.steps} state={current.state} context={current.context_id}", flush=True)
            if current.state != "RUNNING":
                break
            head = current.context_id
        checks = [json.loads(line) for line in (root / "joined" / "checks.jsonl").read_text().splitlines()]
        assert current.done and checks[0]["passed"] is False and checks[-1]["passed"] is True
        assert checks[-1]["tests"] >= 4
        assert [store.branch(b).head_id for b in branches] == heads
        assert store.node(result.context_id)["sources"] == heads
        assert not list((root / "base").iterdir())
        for b, name in zip(branches, PARTS):
            assert (store.branch(b).workspace / name).is_file()
        print(json.dumps({"checks": checks, "sources": len(heads), "context_id": current.context_id,
                          "result": current.text}, ensure_ascii=False), flush=True)
        print("verified: four independent implementations, preserved original sources, joint failure then successful repair")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--resume", type=Path, help="Resume retained evidence at safe steps; never replay UNKNOWN work")
    arguments = parser.parse_args()
    directory = arguments.resume or Path(tempfile.mkdtemp(prefix="steward-integration-real-"))
    print(f"evidence={directory}", flush=True)
    asyncio.run(demo(directory, resume=arguments.resume is not None))
