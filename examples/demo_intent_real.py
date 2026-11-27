"""Normal user conversation redirects background work into a freshly composed context.

    PYTHONPATH=. .venv/bin/python examples/demo_intent_real.py

Four partial workspaces are prepared with FakeModel fixtures; dialogue and revised execution use DS.
All commands use BatchRunner. The human-facing agent has no implementation tools.
"""
import asyncio
import hashlib
import json
import tempfile
from pathlib import Path

from agent.context import ContextStore
from agent.collaboration import ContextWorkbench
from agent.dialogue_store import Dialogue
from agent.loop import Agent
from agent.metrics import summarize
from agent.model import FakeModel, ModelReply, ModelTransportError, ToolCall
from agent.trace import SQLiteTrace
from agent.views import ContextSelection
from agent.workspace import WorkspaceTools
from agent_runtime.batch import BatchRunner
from examples.demo_context_steps_real import model
from examples.explicit_model_retry import step_with_retry
from examples.intent_problem import CONTRACT, tools


def call(name):
    return ModelReply(tool_calls=[ToolCall("fixture", name, {})])


async def talk(dialogue, trace, text):
    print("用户：" + text, flush=True)
    dialogue.receive(text)
    for attempt in range(3):
        try:
            plan = await dialogue.propose(model(), BatchRunner(3), trace=trace, max_steps=12, max_repairs=3)
            return plan
        except ModelTransportError:
            if attempt == 2:
                raise
            print("explicit dialogue transport retry; no proposal applied", flush=True)


async def demo(root):
    with ContextStore(root / "contexts.db") as store, SQLiteTrace(root / "trace.db", "intent") as trace:
        evidence = root / "evidence"
        evidence.mkdir()
        contract = store.create([{"role": "user", "content": CONTRACT}], evidence)
        heads = {}
        for name in ("invoice", "copy", "audit", "independent"):
            head = store.compose("Prepare the baseline once, then finish the invoice using the original contract.",
                root / name, sources={"contract": contract}, entries=("contract",),
                inputs=(ContextSelection(contract),), tools=("prepare", "write_result", "verify", "progress"))
            result = await Agent(FakeModel([call("prepare")]), tools(), BatchRunner(1), max_steps=24).step(store, head)
            heads[name] = result.context_id
        (root / "conversation").mkdir()
        Dialogue.create(store, "user", root / "conversation", tasks=heads, sources={"original_contract": contract},
            capabilities={"invoice": ("write_result", "verify"), "copy": ("write_result", "verify"),
                          "audit": ("progress",), "independent": ("progress",)})
        dialogue = Dialogue(store, "user")
        first = await talk(dialogue, trace, "税率还没确认，发票和副本先等我确认，其他工作照常。")
        first_result = dialogue.apply(first["id"], trace=trace)
        print("助手：" + first_result["reply"], flush=True)
        tasks = {task["name"]: task for task in dialogue.snapshot()["tasks"]}
        assert all(tasks[name]["execution"]["phase"] == "WAITING" for name in ("invoice", "copy"))
        for name in ("audit", "independent"):
            assert tasks[name]["execution"]["phase"] == "READY"
            result = await Agent(FakeModel([call("progress")]), tools(), BatchRunner(1)).step(store, tasks[name]["head_context_id"])
            assert result.report.records[0].result.returncode == 0
        unrelated = {name: store.branch(task["execution_id"]).head_id for name, task in tasks.items() if name in {"audit", "independent"}}
        second = await talk(dialogue, trace, "现在确定税率5%。发票换个上下文接着做，保留已经准备好的基数，不要重做准备。"
                            "副本继续等我，其他工作不用调整。")
        assert [action["task"] for action in second["actions"] if action["action"] == "recompose"] == ["invoice"]
        applied = dialogue.apply(second["id"], workspaces={"invoice": root / "revised-invoice"}, trace=trace)
        print("助手：" + applied["reply"], flush=True)
        updated = dialogue.snapshot()
        for name, head in unrelated.items():
            assert next(task for task in updated["tasks"] if task["name"] == name)["head_context_id"] == head
        assert next(task for task in updated["tasks"] if task["name"] == "copy")["execution"]["phase"] == "WAITING"
        head = applied["changes"]["invoice"]["context_id"]
        intent = second["intent_context_id"]
    first_write = None
    for turn in range(1, 20):
        with ContextStore(root / "contexts.db") as store, SQLiteTrace(root / "trace.db", "intent") as trace:
            executor = Agent(model(), tools(), BatchRunner(3), trace=trace, max_steps=24)
            result = await step_with_retry(ContextWorkbench(store, executor), head)
            head = result.context_id
            requested = {event.payload["task_id"]: event.payload["name"] for event in trace.of_kind("tool_request")}
            records = result.report.records if result.report else []
            names = [requested[record.task_id] for record in records]
            if "write_result" in names and first_write is None:
                first_write = turn
            print(f"worker_turn={turn} tools={names} state={result.state}", flush=True)
            if result.done:
                break
            if result.state != "RUNNING":
                raise RuntimeError("revised task stopped before completion")
    else:
        raise RuntimeError("revised task did not finish")
    with ContextStore(root / "contexts.db") as store, SQLiteTrace(root / "trace.db", "intent") as trace:
        spec = WorkspaceTools(tools(), root / "revised-invoice").build("verify", {}, "independent-final")
        checked = (await BatchRunner(1).run([spec])).records[0]
        assert checked.state.value == "SUCCEEDED" and checked.cleanup.value == "DONE" and checked.result.returncode == 0
        assert (root / "invoice/invoice.txt").read_text() == "110.00 CNY"
        assert (root / "revised-invoice/invoice.txt").read_text() == "105.00 CNY"
        assert (root / "invoice/subtotal.txt").read_bytes() == (root / "revised-invoice/subtotal.txt").read_bytes()
        assert all((root / name / "progress.done").exists() for name in ("audit", "independent"))
        dialogue = Dialogue(store, "user")
        assert next(task for task in dialogue.snapshot()["tasks"] if task["name"] == "copy")["execution"]["phase"] == "WAITING"
        trace.record("acceptance", check="new-user-intent", passed=True, tool_task_id=checked.task_id,
                     artifact_sha256=hashlib.sha256((root / "revised-invoice/invoice.txt").read_bytes()).hexdigest())
        final = await talk(dialogue, trace, "现在结果怎么样？")
        assert final["actions"] == [], "status reporting must not change execution"
        final_result = dialogue.apply(final["id"], trace=trace)
        print("助手：" + final_result["reply"], flush=True)
        output = {"accepted": True, "tasks": 4, "user_turns": dialogue.info()["revision"], "intent_context_id": intent,
            "first_write_turn": first_write, "worker_turns": turn, "original": "110.00 CNY", "updated": "105.00 CNY",
            "plans": [first_result, applied, final_result], "observations": summarize(trace.events)}
        (root / "workflow.json").write_text(json.dumps(output, indent=2, ensure_ascii=False))
        print(json.dumps({key: value for key, value in output.items() if key not in {"observations", "plans"}}, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    root = Path(tempfile.mkdtemp(prefix="steward-intent-real-"))
    print(f"evidence: {root}", flush=True)
    asyncio.run(demo(root))
