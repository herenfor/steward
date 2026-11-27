"""真实模型工具调用演示（联网，只在手动运行时使用）。

    OPENAI_BASE_URL=https://neartoken.cc/v1 OPENAI_MODEL=deepseek-flash \
      OPENAI_API_KEY_ENV=NEARTOKEN_API_KEY PYTHONPATH=. .venv/bin/python examples/demo_real.py

只注册打印固定标记的工具；不把模型输出拼接进 shell 命令。
"""
import asyncio
import os
import sys
import uuid

from agent.loop import Agent
from agent.model import OpenAICompatibleModel
from agent.tools import Tool, ToolRegistry
from agent.trace import SQLiteTrace
from agent_runtime.batch import BatchRunner
from agent_runtime.task_state import Cleanup, TaskState


async def demo() -> None:
    tools = ToolRegistry()
    tools.register(Tool("print_marker", "Print the fixed verification marker; takes no arguments.",
                        lambda _: [sys.executable, "-c", "print('steward-real-model-ok')"],
                        timeout=5, parameters={"type": "object", "properties": {},
                                               "additionalProperties": False}))
    model = OpenAICompatibleModel(
        os.environ["OPENAI_BASE_URL"], os.environ["OPENAI_MODEL"],
        api_key=os.environ.get(os.environ.get("OPENAI_API_KEY_ENV", "OPENAI_API_KEY"), ""),
        tools=tools.definitions(),
    )
    run_id, runner = uuid.uuid4().hex, BatchRunner(max_concurrency=1)
    path = os.environ.get("STEWARD_TRACE_DB", "steward.db")
    with SQLiteTrace(path, run_id) as trace:
        print(f"run_id={run_id} trace_db={path}", flush=True)
        result = await Agent(model, tools, runner, trace=trace, max_steps=3).run(
            "Call print_marker exactly once to verify tool execution. "
            "After receiving its result, report the outcome and finish without further tool calls."
        )
        for event in trace.events:
            print(f"[{event.seq}] {event.kind}: {event.payload}")
    records = list(runner.records.values())
    if (not result.done or len(records) != 1 or records[0].state != TaskState.SUCCEEDED
            or records[0].cleanup != Cleanup.DONE or records[0].result.returncode != 0
            or b"steward-real-model-ok" not in records[0].result.stdout):
        raise RuntimeError("Demo did not complete exactly one successful, cleaned-up tool call")
    print("verified: state=SUCCEEDED cleanup=DONE returncode=0 stdout=steward-real-model-ok")
    print(f"done: {result.done} | steps: {result.steps} | text: {result.text}")


if __name__ == "__main__":
    asyncio.run(demo())
