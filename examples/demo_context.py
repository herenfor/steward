"""离线演示：共享执行器并行实现两个部分，由单个收敛角色阅读产物并决定下一步。

    PYTHONPATH=. .venv/bin/python examples/demo_context.py
"""
import asyncio
import json
import sys
import tempfile
from pathlib import Path

from agent.collaboration import ContextWorkbench
from agent.context import ContextStore
from agent.loop import Agent
from agent.model import FakeModel, ModelReply, ToolCall
from agent.tools import Tool, ToolRegistry
from agent_runtime.batch import BatchRunner


async def demo(root: Path) -> None:
    baseline = root / "base"
    baseline.mkdir()
    (baseline / "README.txt").write_text("Implement the left and right modules, then integrate and verify.\n")
    tools = ToolRegistry()
    tools.register(Tool("implement", "write a module and verify it", lambda args: [
        sys.executable, "-c", "from pathlib import Path; import sys; "
        "p=Path(sys.argv[1]); p.write_text('value = '+sys.argv[2]+'\\n'); "
        "namespace={}; exec(p.read_text(),namespace); assert namespace['value']==int(sys.argv[2]); "
        "print('verified '+p.name)", args["path"], str(args["value"])]))
    model = FakeModel([
        ModelReply(tool_calls=[ToolCall("c1", "implement", {"path": "left.py", "value": 1})]),
        ModelReply(tool_calls=[ToolCall("c1", "implement", {"path": "right.py", "value": 2})]),
        ModelReply(text="module implemented and checked"), ModelReply(text="module implemented and checked"),
    ])
    with ContextStore(root / "contexts.db") as store:
        base_id = store.create([{"role": "user", "content": "Build two modules; each must pass its check."}], baseline)
        branches = [store.fork(base_id, "implement left module", root / "left"),
                    store.fork(base_id, "implement right module", root / "right")]
        workbench = ContextWorkbench(store, Agent(model, tools, BatchRunner(2)))
        await workbench.implement(branches)
        read_calls = []
        evidence_calls = []
        for index, branch_id in enumerate(branches):
            head_id = store.branch(branch_id).head_id
            read_calls.extend([ToolCall(f"context-{index}", "read_context", {"context_id": head_id}),
                               ToolCall(f"diff-{index}", "workspace_diff", {"branch_id": branch_id})])
            # 节点读取不再展开历史，显式沿 parent 读取此前的工具结果。
            evidence_calls.append(ToolCall(f"evidence-{index}", "read_context",
                                            {"context_id": store.node(head_id)["parent"]}))
        arbiter = FakeModel([ModelReply(tool_calls=read_calls), ModelReply(tool_calls=evidence_calls),
                            ModelReply(text=json.dumps({
            "action": "continue", "reason": "Both implementations have passing local checks. "
                "Next integrate left.py and right.py and run a combined check; no files have been merged yet.",
            "question": None, "tasks": [],
        }))])
        decision = await workbench.decide(base_id, branches, model=arbiter)
        for branch_id in branches:
            branch = store.branch(branch_id)
            print(f"branch={branch_id} state={branch.state} context={branch.head_id}")
        print(f"decision={decision.action} context={decision.context_id}")
        print(decision.reason)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="steward-context-") as directory:
        asyncio.run(demo(Path(directory)))
