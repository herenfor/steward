"""用 FakeModel 跑一遍完整的循环，打印每一步发生了什么。

    .venv/bin/python examples/demo.py

真实模型接进来时，只要实现 `Model.complete(messages) -> ModelReply` 这一个方法。
"""
import asyncio

from agent.loop import Agent
from agent.model import FakeModel, ModelReply, ToolCall
from agent.tools import Tool, ToolRegistry
from agent.trace import Trace
from agent_runtime.batch import BatchRunner


def main() -> None:
    tools = ToolRegistry()
    tools.register(Tool("run_tests", "跑测试", lambda a: ["sh", "-c", "echo 3 passed; exit 0"], timeout=10))
    tools.register(Tool("write_file", "写文件", lambda a: ["sh", "-c", f"echo {a['text']!r} > /tmp/steward_demo.txt"],
                        timeout=5))

    model = FakeModel([
        ModelReply(tool_calls=[ToolCall("c1", "run_tests", {})]),
        ModelReply(tool_calls=[ToolCall("c2", "write_file", {"text": "done"})]),
        ModelReply(text="测试通过，结果已写入"),
    ])

    trace = Trace()
    agent = Agent(model, tools, BatchRunner(max_concurrency=2), trace=trace)
    result = asyncio.run(agent.run("跑测试，然后把结果写进文件"))

    for event in trace.events:
        print(f"[{event.seq}] {event.kind}: {event.payload}")
    print("---")
    print("done:", result.done, "| steps:", result.steps, "| text:", result.text)


if __name__ == "__main__":
    main()
