"""Agent 循环：模型回复 → 工具调用 → 执行 → 结果回填 → 下一步。

边界（重要）：
- 循环不自己起子进程，所有工具调用都经过 BatchRunner；
- 执行层给的 state / cleanup / returncode 原样带回给模型，循环不重新解释，
  也不把「清理未完成」当成失败——那是两件事。
"""
from __future__ import annotations

from dataclasses import dataclass

from agent_runtime.batch import BatchReport, BatchRunner

from .model import Model, ModelReply
from .tools import ToolRegistry
from .trace import Trace


@dataclass
class AgentResult:
    done: bool
    text: str
    steps: int
    report: BatchReport | None = None


def format_report(report: BatchReport) -> str:
    """把执行结果压成模型能读的几行。字段名保持执行层的原话，不翻译成别的词。"""
    lines = []
    for rec in report.records:
        rc = getattr(rec.result, "returncode", None)
        lines.append(f"{rec.task_id}: state={rec.state.value} cleanup={rec.cleanup.value if rec.cleanup else None} "
                     f"returncode={rc}")
    return "\n".join(lines)


class Agent:
    def __init__(self, model: Model, tools: ToolRegistry, runner: BatchRunner,
                 trace: Trace | None = None, max_steps: int = 10) -> None:
        self.model = model
        self.tools = tools
        self.runner = runner
        self.trace = trace if trace is not None else Trace()
        self.max_steps = max_steps

    async def run(self, task: str) -> AgentResult:
        messages: list[dict] = [{"role": "user", "content": task}]
        for step in range(1, self.max_steps + 1):
            reply: ModelReply = await self.model.complete(messages)
            self.trace.record("model", step=step, text=reply.text,
                              tool_calls=[c.name for c in reply.tool_calls])
            if not reply.tool_calls:                       # 没有工具调用 = 它认为做完了
                return AgentResult(done=True, text=reply.text, steps=step)

            specs = [self.tools.build(c.name, c.arguments, f"s{step}-{c.call_id}")
                     for c in reply.tool_calls]
            report = await self.runner.run(specs)
            self.trace.record("tool", step=step, report=format_report(report))

            messages.append({"role": "assistant", "content": reply.text})
            messages.append({"role": "user", "content": format_report(report)})

        return AgentResult(done=False, text=f"达到最大步数 {self.max_steps}", steps=self.max_steps)
