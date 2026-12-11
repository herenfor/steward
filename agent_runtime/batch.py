"""并发执行一批互不相关的任务（A/B/C 设计题，设计见 docs/runtime.md）。

- 工具失败只影响自己（记为 FAILED）；Runtime 自身的 bug 通过 TaskGroup 快速失败，取消整批。
- 每次状态变化都写进 self.records，所以整批被外部取消时，已完成任务的结果仍然可以按 ID 查到。
- 超时从进入 RUNNING 开始计时，排队时间不计入。
- 工具自己结束（成功或失败）：清理记 DONE，和子进程命令一致；它自己另开的后台 Task 看不见，属于已知局限。
- 超时或取消时：先请求工具停止，最多等 grace 秒；仍未停止则记为清理未完成（INCOMPLETE）。
- 清理途中又被取消（再按一次 Esc）：不再等，协程无法强制终止，按当时的样子如实记录（通常是 INCOMPLETE）。
- 调用方的每一次取消都转发给还在运行的任务（TaskGroup 只转发第一次），第二次取消才能让子进程命令立刻 SIGKILL。

子进程任务（CommandSpec，设计见 docs/runtime.md「接入 BatchRunner」）：
- 超时和清理交给 run_command：它自己计时、自己清理进程组，BatchRunner 只等它返回，再把结果翻译成状态。
- DONE 且 returncode == 0 → SUCCEEDED；DONE 且非 0（含被外部信号杀死的负数）→ FAILED；TIMEOUT → TIMEOUT。
- 结果状态和清理情况分开记：cleanup 总是抄自 run_command 的结果（命令成功但有进程逃逸 → SUCCEEDED + INCOMPLETE）。
- 整批被取消：run_command 清理完把取消抛出来，清理结果从 CommandRecord 里取。
- 兜底计时：timeout + grace + DRAIN_GRACE + 1 秒内还没返回，说明 run_command 自身有 bug，按 RuntimeBug 处理。
"""
from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import time
import uuid
from collections import Counter
from contextlib import AbstractContextManager, ExitStack, nullcontext
from dataclasses import dataclass
from typing import Any, Awaitable, Callable

from . import store as task_store
from .process import DRAIN_GRACE, CommandRecord, CommandResult, run_command
from .task_state import Cleanup, TaskRecord, TaskState


class RuntimeBug(RuntimeError):
    """包装函数结束时记录仍不是最终状态：Runtime 自身有 bug。"""


@dataclass
class TaskSpec:
    task_id: str
    tool: Callable[[], Awaitable[Any]]   # 无参数的 async 函数
    timeout: float


@dataclass
class CommandSpec:
    task_id: str
    argv: list[str]
    timeout: float
    env: dict[str, str] | None = None
    grace: float = 2.0                   # 交给 run_command：SIGTERM 之后等工具收尾的时间
    resources: Callable[[TaskRecord], AbstractContextManager] = nullcontext


class CommandFailed(Exception):
    """命令自己退出了，但退出码不是 0。"""

    def __init__(self, result: CommandResult):
        tail = result.stderr.decode(errors="replace").strip().splitlines()[-1:] or [""]
        super().__init__(f"returncode={result.returncode}  stderr 最后一行：{tail[0]}")
        self.result = result


@dataclass
class BatchReport:
    summary: dict[TaskState, int]
    records: list[TaskRecord]


class BatchRunner:
    def __init__(self, max_concurrency: int, grace: float = 0.5, store: sqlite3.Connection | None = None) -> None:
        self._sem = asyncio.Semaphore(max_concurrency)
        self._grace = grace
        self._store = store                 # 给了就把子进程任务落盘（第 10 站）；不给和 v0.1 完全一样
        self._boot_id = task_store.boot_id() if store is not None else None
        self.records: dict[str, TaskRecord] = {}

    async def run(self, specs: list[TaskSpec | CommandSpec]) -> BatchReport:
        for spec in specs:
            self.records[spec.task_id] = TaskRecord(spec.task_id, spec.timeout)
        with ExitStack() as resources:
            for spec in specs:
                if isinstance(spec, CommandSpec):
                    resources.enter_context(spec.resources(self.records[spec.task_id]))
            async with asyncio.TaskGroup() as tg:
                tasks = [tg.create_task(self._run_one(spec, self.records[spec.task_id]), name=spec.task_id)
                         for spec in specs]
                await self._wait_forwarding_cancels(tasks)
        return self.report([s.task_id for s in specs])

    async def _wait_forwarding_cancels(self, tasks: list[asyncio.Task]) -> None:
        """在 async with 里面自己等子任务，把调用方的每一次取消都转发下去，全部结束后再把取消抛出去。

        TaskGroup 自己只转发第一次取消，之后只管等，第二次 Esc 就到不了 run_command。
        第 n 次取消只转发给收到的取消还不到 n 次的子任务：TaskGroup 快速失败时已经取消过它们一次，
        这次落到 run() 上的取消就是 TaskGroup 发的，不能再转发一次，否则会被当成“第二次 Esc”而直接 SIGKILL。
        """
        received = 0
        while unfinished := [t for t in tasks if not t.done()]:
            try:
                await asyncio.wait(unfinished)
            except asyncio.CancelledError:
                received += 1
                for t in unfinished:
                    if t.cancelling() < received:
                        t.cancel()
        if received:
            raise asyncio.CancelledError()

    def report(self, task_ids: list[str]) -> BatchReport:
        records = [self.records[i] for i in task_ids]
        counts = Counter(r.state for r in records)
        return BatchReport(summary={s: counts.get(s, 0) for s in TaskState}, records=records)

    async def _run_one(self, spec: TaskSpec | CommandSpec, rec: TaskRecord) -> None:
        if isinstance(spec, CommandSpec):
            return await self._run_command(spec, rec)
        inner: asyncio.Task | None = None
        stopping = False                                            # 已经在超时清理途中
        try:
            async with self._sem:                                   # 排队也在 try 里面
                rec.transition(TaskState.RUNNING)
                inner = asyncio.create_task(spec.tool(), name=f"{spec.task_id}:tool")
                done, _ = await asyncio.wait({inner}, timeout=spec.timeout)
                if not done:
                    stopping = True
                    cleanup = await self._stop(inner)
                    rec.transition(TaskState.TIMEOUT, cleanup=cleanup)
                elif inner.cancelled():                             # 工具自己抛出了 CancelledError
                    rec.transition(TaskState.FAILED, error=asyncio.CancelledError("tool cancelled itself"),
                                   cleanup=Cleanup.DONE)
                elif inner.exception() is not None:                 # 只有工具的异常记为 FAILED
                    rec.transition(TaskState.FAILED, error=inner.exception(), cleanup=Cleanup.DONE)
                else:
                    rec.transition(TaskState.SUCCEEDED, result=inner.result(), cleanup=Cleanup.DONE)
        except asyncio.CancelledError:
            # PENDING → CANCELLED 和 RUNNING → CANCELLED 都合法，交给状态机判断当前状态
            if inner is None:
                cleanup = Cleanup.NOT_STARTED
            elif stopping:                                          # 超时清理途中被取消：不再等
                cleanup = self._cleanup_now(inner)
            else:
                try:
                    cleanup = await self._stop(inner)
                except asyncio.CancelledError:                      # 取消清理途中再次被取消：不再等
                    cleanup = self._cleanup_now(inner)
            rec.transition(TaskState.CANCELLED, cleanup=cleanup)
            raise
        finally:
            if not rec.state.is_final:
                raise RuntimeBug(f"{spec.task_id}: 包装函数结束时状态仍是 {rec.state.value}")

    async def _run_command(self, spec: CommandSpec, rec: TaskRecord) -> None:
        cmd = CommandRecord()                 # 被取消时，run_command 把清理结果写在这里
        try:
            async with self._sem:
                rec.transition(TaskState.RUNNING)
                backstop = spec.timeout + spec.grace + DRAIN_GRACE + 1.0
                env, on_spawn = self._persist_start(spec) if self._store is not None else (spec.env, None)
                try:
                    r = await asyncio.wait_for(
                        run_command(spec.argv, spec.timeout, env=env, grace=spec.grace, record=cmd,
                                    on_spawn=on_spawn), backstop)
                except TimeoutError:
                    raise RuntimeBug(f"{spec.task_id}: run_command 超过兜底时限 {backstop:.1f} 秒仍未返回") from None
                if r.status == "TIMEOUT":
                    rec.transition(TaskState.TIMEOUT, result=r, cleanup=r.cleanup)
                elif r.returncode == 0:
                    rec.transition(TaskState.SUCCEEDED, result=r, cleanup=r.cleanup)
                else:
                    rec.transition(TaskState.FAILED, result=r, error=CommandFailed(r), cleanup=r.cleanup)
        except asyncio.CancelledError:
            if rec.state is TaskState.PENDING:
                cleanup = Cleanup.NOT_STARTED
            elif cmd.result is not None:
                cleanup = cmd.result.cleanup
            else:
                cleanup = Cleanup.INCOMPLETE  # 取消发生在子进程启动过程中：无法确认，按未完成如实记录
            rec.transition(TaskState.CANCELLED, result=cmd.result, cleanup=cleanup)
            raise
        finally:
            if not rec.state.is_final:
                raise RuntimeBug(f"{spec.task_id}: 包装函数结束时状态仍是 {rec.state.value}")
            if self._store is not None:     # 排队中就被取消的任务没有落盘的行，FINISH 改到 0 行，无害
                task_store.finish(self._store, spec.task_id, rec.state.value,
                                  getattr(rec.result, "returncode", None), rec.cleanup.value if rec.cleanup else None)

    def _persist_start(self, spec: CommandSpec):
        """启动前：生成 token、写入 STARTING；返回带 token 的环境变量和启动后补写进程信息的回调。"""
        db, token = self._store, uuid.uuid4().hex
        env = dict(os.environ if spec.env is None else spec.env)
        env[task_store.TOKEN_ENV] = token
        task_store.insert_starting(db, spec.task_id, token, self._boot_id, json.dumps(spec.argv), spec.timeout)

        def on_spawn(pid: int) -> None:
            # 目前只有本函数所在的 Runtime 会写这一行，STARTING 不可能被别人改掉；改不到就是 bug。
            # 以后有了外部取消接口，要改成“按第一次 Esc 处理”（用户的判断 1）。
            if not task_store.mark_running(db, spec.task_id, pid, task_store.start_time(pid), time.time()):
                raise RuntimeBug(f"{spec.task_id}: 补写进程信息时状态已不是 STARTING")
        return env, on_spawn

    async def _stop(self, inner: asyncio.Task) -> Cleanup:
        """请求工具停止，最多等 grace 秒。"""
        if inner.done():
            return Cleanup.DONE
        inner.cancel()
        done, _ = await asyncio.wait({inner}, timeout=self._grace)
        return Cleanup.DONE if done else Cleanup.INCOMPLETE

    @staticmethod
    def _cleanup_now(inner: asyncio.Task) -> Cleanup:
        """不再等了：按工具此刻停没停下记录。"""
        return Cleanup.DONE if inner.done() else Cleanup.INCOMPLETE
