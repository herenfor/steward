"""Agent 循环：模型回复 → 工具调用 → 执行 → 结果回填 → 下一步。

边界（重要）：
- 循环不自己起子进程，所有工具调用都经过 BatchRunner；
- 执行层给的 state / cleanup / returncode 原样带回给模型，循环不重新解释，
  也不把「清理未完成」当成失败——那是两件事。
"""
from __future__ import annotations

import json
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING

from agent_runtime.batch import BatchReport, BatchRunner
from agent_runtime.task_state import TaskRecord, TaskState

from .job import Job
from .context import ContextStore
from .model import Model, ModelReply
from .observation import complete
from .packet import ContextPacket, digest, encode
from .session import Session
from .tools import ToolRegistry
from .trace import Trace

if TYPE_CHECKING:
    from .step import ContextStepResult


@dataclass
class AgentResult:
    done: bool
    text: str
    steps: int
    report: BatchReport | None = None


class RetryLimitExceeded(RuntimeError):
    """相同工具和参数的失败重试已用完。"""


def format_report(report: BatchReport) -> str:
    """结构化的执行结果；命令结局和清理结局分别保留。"""
    return json.dumps([record_payload(rec) for rec in report.records], ensure_ascii=False)


def assistant_message(reply: ModelReply) -> dict:
    message = {"role": "assistant", "content": reply.text or None}
    if reply.tool_calls:
        message["tool_calls"] = [{"id": c.call_id, "type": "function", "function": {
            "name": c.name, "arguments": json.dumps(c.arguments),
        }} for c in reply.tool_calls]
    return message


def record_payload(rec: TaskRecord) -> dict:
    def tail(name: str) -> str:
        value = getattr(rec.result, name, b"")
        if isinstance(value, bytes):
            return value[-4096:].decode("utf-8", errors="replace")
        return str(value)[-4096:]

    payload = {"task_id": rec.task_id, "state": rec.state.value,
            "cleanup": rec.cleanup.value if rec.cleanup else None,
            "returncode": getattr(rec.result, "returncode", None),
            "stdout_tail": tail("stdout"), "stderr_tail": tail("stderr"),
            "elapsed": rec.elapsed,
            "error": str(rec.error)[-1024:] if rec.error else None}
    if isinstance(rec.result, dict):
        payload["value"] = rec.result
    return payload


class Agent:
    def __init__(self, model: Model, tools: ToolRegistry, runner: BatchRunner,
                 trace: Trace | None = None, max_steps: int = 10,
                 job: Job | None = None, max_retries: int = 2) -> None:
        if max_steps < 1 or max_retries < 0:
            raise ValueError("max_steps must be positive and max_retries nonnegative")
        self.model = model
        self.tools = tools
        self.runner = runner
        self.trace = trace if trace is not None else Trace()
        self.max_steps = max_steps
        self.job = job
        self.max_retries = max_retries
        if job and getattr(self.trace, "run_id", job.run_id) != job.run_id:
            raise ValueError("trace and job must use the same run_id")

    async def step(self, store: ContextStore, context_id: str, *,
                   tools: ToolRegistry | None = None) -> ContextStepResult:
        """Advance exactly one context turn; all continuation state belongs to the store."""
        from .step import advance
        if self.job:
            raise ValueError("context branches and single-run Job cannot share checkpoints")
        branch = store.branch_at(context_id)
        if branch.workspace is None and tools is not None:
            raise ValueError("diskless views cannot override their built-in tools")
        if tools is None:
            from .context_tools import ContextReader, ContextTools
            from .integration import IntegrationTools
            from .workspace import WorkspaceTools
            from .views import find_view
            from .view_tools import ViewTools
            from .snapshots import database_files
            registry = (WorkspaceTools(self.tools, branch.workspace, protected_paths=database_files(store))
                        if branch.workspace is not None else ToolRegistry())
            view = find_view(store, branch.branch_id)
            if view:
                tools = ViewTools(registry, store, view, trace=self.trace)
            else:
                reader = ContextReader(store, branch.base_id, [branch], trace=self.trace,
                                       scope={"execution_id": branch.branch_id})
                tools = (IntegrationTools(registry, reader, branch.workspace) if store.is_continuation(branch.branch_id)
                         else ContextTools(registry, reader))
        return await advance(self, store, context_id, tools)

    async def run(self, task: str, *, tools: ToolRegistry | None = None) -> AgentResult:
        registry = tools if tools is not None else self.tools
        model = self.model
        if tools is not None and hasattr(model, "with_tools"):
            model = model.with_tools(registry.definitions())
        session = Session(task)
        checkpoint = self.job.load(session) if self.job else None
        if checkpoint:
            session = checkpoint.session
            if checkpoint.phase == "DONE":
                return AgentResult(**checkpoint.result)
        failures = session.failures
        start = checkpoint.step if checkpoint else 1
        for step in range(start, self.max_steps + 1):
            if checkpoint and step == start and checkpoint.phase == "PREPARED":
                reply = checkpoint.pending
            else:
                started = time.monotonic()
                packet = ContextPacket.from_messages(session.messages, getattr(model, "tools", []),
                    state={"mode": "session", "step": step, "phase": "READY"},
                    origins=[{"kind": "session", "message_index": index}
                             for index in range(len(session.messages))])
                reply: ModelReply = await complete(model, packet, self.trace, step=step)
                self.trace.record("model", step=step, text=reply.text, elapsed=time.monotonic() - started,
                                  tool_calls=[c.name for c in reply.tool_calls])
            assistant = assistant_message(reply)
            if not reply.tool_calls:                       # 没有工具调用 = 它认为做完了
                self.trace.record("result", step=step, done=True, text=reply.text)
                if self.job:
                    self.job.save("DONE", step, session,
                                  result={"done": True, "text": reply.text, "steps": step})
                return AgentResult(done=True, text=reply.text, steps=step)

            if self.job:
                self.job.save("PREPARED", step, session, pending=reply)

            report, observations = await self._execute_tools(reply, registry, step, failures,
                                                              max_retries=self.max_retries, session=session)
            session.add_step([assistant, *observations])
            if self.job:
                self.job.save("READY", step + 1, session)

        completed = max(self.max_steps, start - 1)
        self.trace.record("result", step=completed, done=False, reason="max_steps")
        return AgentResult(done=False, text=f"达到最大步数 {self.max_steps}", steps=completed)

    async def _execute_tools(self, reply, registry, step, failures, *, max_retries,
                             namespace="", session=None):
        """Shared single-turn tool path for standalone runs and context steps."""
        signatures = [json.dumps([c.name, c.arguments], sort_keys=True, ensure_ascii=False,
                                 allow_nan=False) for c in reply.tool_calls]
        reserved = dict(failures)
        for signature in signatures:
            prior_failures = failures.get(signature, 0)
            if prior_failures:
                if reserved[signature] > max_retries:
                    self.trace.record("error", step=step, error="RetryLimitExceeded")
                    raise RetryLimitExceeded(f"step {step}: failed tool exhausted {max_retries} retries")
                reserved[signature] += 1
        specs = [registry.build(c.name, c.arguments, f"{namespace}s{step}-{c.call_id}")
                 for c in reply.tool_calls]
        for call, spec, signature in zip(reply.tool_calls, specs, signatures):
            self.trace.record("tool_request", step=step, task_id=spec.task_id, call_id=call.call_id,
                name=call.name, arguments_sha256=digest(encode(call.arguments)),
                prior_failures=failures.get(signature, 0))
        self.trace.record("tool_started", step=step, task_ids=[spec.task_id for spec in specs])
        if self.job:
            self.job.save("EXECUTING", step, session, pending=reply)
        try:
            report = await self.runner.run(specs)
        except Exception as exc:
            self.trace.record("error", step=step, error=type(exc).__name__, message=str(exc)[-1024:])
            raise
        self.trace.record("tool", step=step, results=[record_payload(rec) for rec in report.records])

        messages = []
        records = {rec.task_id: rec for rec in report.records}
        for call, spec, signature in zip(reply.tool_calls, specs, signatures):
            rec = records[spec.task_id]
            if rec.state in {TaskState.FAILED, TaskState.TIMEOUT}:
                failures[signature] = failures.get(signature, 0) + 1
            elif rec.state == TaskState.SUCCEEDED:
                failures.pop(signature, None)
            content = json.dumps(record_payload(rec), ensure_ascii=False)
            messages.append({"role": "tool", "tool_call_id": call.call_id, "content": content})
        return report, messages
