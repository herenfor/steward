"""Four locally checked parts must expose and repair an interface error during joint validation."""
import asyncio
import hashlib
import json

from agent.collaboration import ContextWorkbench
from agent.context import ContextStore
from agent.loop import Agent
from agent.model import FakeModel, ModelReply, ToolCall
from agent_runtime.batch import BatchRunner
from examples.integration_problem import CONTRACT, PARTS, TASKS, TOTALS, branch_tools, integration_tools


def test_four_parts_join_fail_then_repair_using_original_artifacts(tmp_path):
    async def run():
        (tmp_path / "base").mkdir()
        with ContextStore(tmp_path / "contexts.db") as store:
            base = store.create([{"role": "user", "content": CONTRACT}], tmp_path / "base")
            branches = [store.fork(base, TASKS[name], tmp_path / name.removesuffix(".py")) for name in PARTS]
            model = FakeModel([
                *(ModelReply(tool_calls=[ToolCall("write", "write_module", {"path": name, "content": code})])
                  for name, code in PARTS.items()),
                *(ModelReply(tool_calls=[ToolCall("check", "check_module", {"path": name})]) for name in PARTS),
                *(ModelReply(text="local check passed; compatibility not established") for _ in PARTS)])
            executor = Agent(model, branch_tools(), BatchRunner(4), max_steps=10)
            workbench = ContextWorkbench(store, executor, max_parallel=4)
            await workbench.implement(branches)
            heads = [store.branch(b).head_id for b in branches]
            assert all(r.result.returncode == 0 for r in executor.runner.records.values())
            arbiter = FakeModel([ModelReply(tool_calls=[ToolCall(f"read-{i}", "read_file", {
                "context_id": context_id, "path": name}) for i, (context_id, name) in enumerate(zip(heads, PARTS))]),
                ModelReply(text=json.dumps({"action": "continue", "reason": "integration must reconcile value vs amount",
                                            "question": None, "tasks": []}))])
            decision = await workbench.decide(base, branches, model=arbiter)
            head = workbench.continue_from(decision.context_id, "integrate and verify", tmp_path / "joined")
            repaired = TOTALS.replace("['value']", "['amount']")
            model = FakeModel([
                ModelReply(tool_calls=[ToolCall("decision", "read_context", {"context_id": decision.context_id})]),
                ModelReply(tool_calls=[ToolCall(f"adopt-{i}", "adopt_file", {
                    "context_id": context_id, "path": name}) for i, (context_id, name) in enumerate(zip(heads, PARTS))]),
                ModelReply(tool_calls=[ToolCall("joint", "joint_check", {})]),
                ModelReply(tool_calls=[ToolCall("inspect", "read_file", {"branch_id": "current", "path": "totals.py"})]),
                ModelReply(tool_calls=[ToolCall("repair", "write_file", {"path": "totals.py", "content": repaired,
                    "expected_sha256": hashlib.sha256(TOTALS.encode()).hexdigest()})]),
                ModelReply(tool_calls=[ToolCall("joint", "joint_check", {})]),
                ModelReply(text="all joint checks passed")])
            executor.model, executor.tools = model, integration_tools()
            current = await workbench.step(head)
            while current.state == "RUNNING":
                current = await workbench.step(current.context_id)
            assert current.done and current.steps == 7
            failed = json.loads(model.calls[3][-1]["content"])
            assert failed["state"] == "FAILED" and "KeyError: 'value'" in failed["stderr_tail"]
            assert json.loads(model.calls[-1][-1]["content"])["returncode"] == 0
            checks = [json.loads(line) for line in (tmp_path / "joined" / "checks.jsonl").read_text().splitlines()]
            assert [check["passed"] for check in checks] == [False, True]
            assert all(check["tests"] == 4 for check in checks)
            assert store.node(decision.context_id)["sources"] == heads
            assert [store.branch(b).head_id for b in branches] == heads
            assert (tmp_path / "totals" / "totals.py").read_text() == TOTALS
            assert (tmp_path / "joined" / "totals.py").read_text() == repaired
            assert not list((tmp_path / "base").iterdir())
            assert store.execution(store.branch_at(current.context_id).branch_id)["failures"] == {}
    asyncio.run(run())
