"""Fault injection: replay one malformed decision, then ask the real DS model to correct it.

    PYTHONPATH=. .venv/bin/python examples/demo_decision_repair_real.py

Branch implementations and the rejected response are scripted. Correction is a real API call.
Evidence is retained in the printed directory; only fixed commands from demo_context_steps_real run.
"""
import asyncio
import json
import tempfile
from pathlib import Path

from agent.collaboration import ContextWorkbench
from agent.context import ContextStore
from agent.loop import Agent
from agent.model import FakeModel, ModelReply, ToolCall
from agent.trace import SQLiteTrace
from agent_runtime.batch import BatchRunner
from examples.demo_context_steps_real import IMPLEMENTATIONS, model, tools


class SeedThenLive:
    def __init__(self, live, prefix, observed):
        self.live, self.prefix, self.observed = live, prefix, observed

    def with_tools(self, definitions):
        return SeedThenLive(self.live.with_tools(definitions), self.prefix, self.observed)

    async def complete(self, messages):
        if self.prefix:
            return self.prefix.pop(0)
        self.observed["live_calls"] += 1
        if "decision_protocol_error" in messages[-1].get("content", ""):
            self.observed["feedback_seen"] = True
        return await self.live.complete(messages)


async def demo(root):
    (root / "base").mkdir()
    with ContextStore(root / "contexts.db") as store, SQLiteTrace(root / "trace.db", "repair") as trace:
        base = store.create([{"role": "user", "content":
            "Compare slug implementations against this contract: lowercase, whitespace AND underscores "
            "become hyphens. 'Hello World' -> 'hello-world', 'a_b' -> 'a-b'. "
            "Inspect original evidence and artifacts; choose the conforming implementation."}], root / "base")
        branches = [store.fork(base, f"evaluate {name}", root / name) for name in IMPLEMENTATIONS]
        scripted = FakeModel([*(ModelReply(tool_calls=[ToolCall("impl", "implement_and_check", {"strategy": name})])
                                for name in IMPLEMENTATIONS),
                              ModelReply(text="checks passed"), ModelReply(text="checks failed")])
        executor = Agent(scripted, tools(), BatchRunner(2), trace=trace)
        workbench = ContextWorkbench(store, executor)
        await workbench.implement(branches)
        heads = [store.branch(b).head_id for b in branches]
        reads = [ToolCall("base", "read_context", {"context_id": base})]
        for i, b in enumerate(branches):
            reads.extend([ToolCall(f"report-{i}", "read_context", {"context_id": heads[i]}),
                          ToolCall(f"evidence-{i}", "read_context", {"context_id": store.node(heads[i])["parent"]}),
                          ToolCall(f"diff-{i}", "workspace_diff", {"branch_id": b})])
        malformed = "Comparison complete.\n```json\n" + json.dumps({
            "action": "continue", "reason": "choose the conforming implementation",
            "question": None, "tasks": []}) + "\n```"
        observed = {"live_calls": 0, "feedback_seen": False}
        live = SeedThenLive(model(), [ModelReply(tool_calls=reads), ModelReply(text=malformed)], observed)
        result = await workbench.decide(base, branches, model=live, max_steps=8, max_repairs=3)
        assert observed["feedback_seen"] and observed["live_calls"] >= 1
        assert trace.of_kind("context_decision_error") and len(trace.of_kind("context_decision")) == 1
        assert store.node(result.context_id)["sources"] == heads
        assert [store.branch(b).head_id for b in branches] == heads
        assert len([r for r in executor.runner.records.values() if getattr(r.result, "returncode", None) is not None]) == 2
        assert not (root / "base" / "slug.py").exists()
        assert await workbench.decide(base, branches, model=FakeModel([])) == result
        print(json.dumps({**observed, "action": result.action, "reason": result.reason,
                          "context_id": result.context_id}, ensure_ascii=False), flush=True)
        print("verified: real model received rejection feedback, corrected submission committed once, no implementations replayed")


if __name__ == "__main__":
    directory = Path(tempfile.mkdtemp(prefix="steward-repair-real-"))
    print(f"evidence={directory}", flush=True)
    asyncio.run(demo(directory))
