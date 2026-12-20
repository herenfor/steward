"""在独立进程组里运行一条命令（设计见 docs/runtime.md）。

规则：
- 每条命令自成一个新的进程组（start_new_session=True），组号 = 直接子进程的 pid；子孙默认继承这个组。
- 直接子进程退出就决定结果（方案甲）；之后立刻清理整个进程组里的残留进程。
- 超时只看直接子进程；超时后同样清理整个进程组。
- 清理 = 先礼后兵：对整组发 SIGTERM，给 grace 秒让工具自己收尾；整组都退出了就结束，
  宽限期到了还有进程活着，再对整组发 SIGKILL。grace 加在 timeout 之后（工作时长和收尾时长分开）。
- status 说明 Runtime 为什么结束它（DONE / TIMEOUT）；returncode 如实报告直接子进程是怎么结束的
  （自己收尾退出 0、被 SIGTERM 默认终止 -15、被 SIGKILL -9），Runtime 不改写。
- stdout / stderr 由 Runtime 自己的读取任务持续读取，只保留最后 max_output 字节。
- 清理前先确认归属：只对本次创建的进程组发信号，绝不对 Runtime 自己所在的组发信号。
- 有进程用 setsid 逃出了进程组、还拿着 pipe 时，读取等不到 EOF：等 drain_grace 后放弃，记为清理未完成。
- 外部取消：同样先清理，再把 CancelledError 原样抛出；清理结果写进调用方传入的 record。
  清理期间再次被取消：立刻升级到 SIGKILL，确认组清空（最多 drain_grace）后再抛；之后的取消一律忽略。
"""
from __future__ import annotations

import asyncio
import os
import signal
from dataclasses import dataclass
from typing import Callable

from agent_runtime.task_state import Cleanup


DRAIN_GRACE = 0.5        # 清理后等读取任务读完剩余数据的上限（秒）


def process_group_capabilities() -> tuple[str, ...]:
    """Return missing process-group capabilities without importing Steward.

    ``agent_runtime`` is intentionally usable as an independent package.  It
    therefore performs this small stdlib-only check itself instead of relying
    on Steward's package preflight.
    """
    missing = []
    if os.name != "posix":
        missing.append("POSIX process groups")
    if not callable(getattr(os, "getpgrp", None)):
        missing.append("os.getpgrp")
    if not callable(getattr(os, "killpg", None)):
        missing.append("os.killpg")
    if not hasattr(signal, "SIGTERM"):
        missing.append("signal.SIGTERM")
    if not hasattr(signal, "SIGKILL"):
        missing.append("signal.SIGKILL")
    return tuple(missing)


def _require_process_groups() -> None:
    missing = process_group_capabilities()
    if missing:
        raise RuntimeError(
            "command execution requires POSIX process-group capabilities "
            f"({', '.join(missing)}); Windows users should run the Linux build inside WSL2"
        )


class TailBuffer:
    """只保留最后 limit 字节，同时记录一共收到多少字节。"""

    def __init__(self, limit: int):
        self.limit = limit
        self.data = bytearray()
        self.total = 0

    def feed(self, chunk: bytes) -> None:
        self.total += len(chunk)
        self.data += chunk
        if len(self.data) > self.limit:
            del self.data[:len(self.data) - self.limit]

    @property
    def truncated(self) -> bool:
        return self.total > len(self.data)


class OwnedGroup:
    """Runtime 自己创建的进程组。所有发往进程组的信号都必须经过这里的归属检查。"""

    def __init__(self, pgid: int):
        # 归属检查：组号必须合法，且不能是 Runtime 自己所在的组（否则会杀掉 Runtime 和宿主）
        if pgid <= 1 or pgid == os.getpgrp():
            raise RuntimeError(f"拒绝管理进程组 {pgid}：不是本任务创建的组")
        self.pgid = pgid

    def has_members(self) -> bool:
        try:
            os.killpg(self.pgid, 0)        # 信号 0：只检查组里还有没有进程，不真的发信号
            return True
        except ProcessLookupError:
            return False

    def _send(self, sig: signal.Signals) -> None:
        try:
            os.killpg(self.pgid, sig)
        except ProcessLookupError:
            pass                           # 组里已经没有进程了

    def terminate(self) -> None:
        self._send(signal.SIGTERM)         # 停止请求：工具可以捕获它、自己收尾

    def kill(self) -> None:
        self._send(signal.SIGKILL)         # 强制结束：无法捕获，工具没有收尾的机会


@dataclass
class CommandResult:
    status: str                 # "DONE"：直接子进程自己退出；"TIMEOUT"：超时，被 Runtime 结束；"CANCELLED"：被外部取消
    returncode: int
    stdout: bytes               # 最后 max_output 字节
    stderr: bytes
    stdout_total: int           # 一共收到的字节数
    stderr_total: int
    stdout_truncated: bool
    stderr_truncated: bool
    group_stopped: bool         # 清理时组里还有进程、Runtime 发了停止信号（DONE 时即“有残留进程”）
    group_killed: bool          # 宽限期到了还有进程活着，升级到了 SIGKILL
    cleanup: Cleanup            # DONE：组内无残留且读到 EOF；INCOMPLETE：有进程逃出组、还拿着 pipe


@dataclass
class CommandRecord:
    """调用方传入的记录本。run_command 被取消时会抛出 CancelledError、没有返回值，清理结果写在这里。"""
    result: CommandResult | None = None


async def _drain(stream: asyncio.StreamReader, buf: TailBuffer) -> None:
    while chunk := await stream.read(65536):
        buf.feed(chunk)


async def _leader_exited(proc: asyncio.subprocess.Process) -> None:
    # 不能用 proc.wait()：它要等所有 pipe 都到 EOF 才返回，后代拿着 pipe 时会一直等下去
    while proc.returncode is None:
        await asyncio.sleep(0.01)


async def _group_gone(group: OwnedGroup, deadline: float, hurry: asyncio.Event | None = None) -> bool:
    loop = asyncio.get_running_loop()
    while group.has_members():
        if loop.time() >= deadline or (hurry is not None and hurry.is_set()):
            return False
        await asyncio.sleep(0.01)
    return True


async def _stop_group(group: OwnedGroup, grace: float, drain_grace: float,
                      hurry: asyncio.Event) -> tuple[bool, bool, bool]:
    """先礼后兵地结束整个进程组。返回 (发过停止信号, 升级到了 SIGKILL, 组里已无进程)。
    hurry 被设置（清理期间又被取消）时，不再等宽限期，立刻 SIGKILL。"""
    if not group.has_members():
        return False, False, True
    loop = asyncio.get_running_loop()
    if grace > 0 and not hurry.is_set():
        group.terminate()
        if await _group_gone(group, loop.time() + grace, hurry):   # 整组都退出了才算结束，不白等满 grace
            return True, False, True
    group.kill()
    return True, True, await _group_gone(group, loop.time() + drain_grace)


async def _finish(proc: asyncio.subprocess.Process, group: OwnedGroup, readers: list[asyncio.Task],
                  out: TailBuffer, err: TailBuffer, status: str,
                  grace: float, drain_grace: float, hurry: asyncio.Event) -> CommandResult:
    # 方案甲：无论正常退出、超时还是被取消，都结束整个进程组
    group_stopped, group_killed, group_clean = await _stop_group(group, grace, drain_grace, hurry)
    deadline = asyncio.get_running_loop().time() + drain_grace

    # 组里的进程都死了，pipe 的写端就都关了，读取任务会读完剩余数据并遇到 EOF
    _, pending = await asyncio.wait(readers, timeout=max(0.0, deadline - asyncio.get_running_loop().time()))
    if pending:
        # 有进程逃出了进程组还拿着 pipe：放弃读取，关闭我们这一端
        for t in pending:
            t.cancel()
        await asyncio.gather(*pending, return_exceptions=True)
        proc._transport.close()             # asyncio 没有公开的“关闭子进程 pipe”接口
    await proc.wait()                       # 所有 pipe 都已断开，wait() 可以返回

    cleanup = Cleanup.DONE if group_clean and not pending else Cleanup.INCOMPLETE
    return CommandResult(status, proc.returncode,
                         bytes(out.data), bytes(err.data), out.total, err.total,
                         out.truncated, err.truncated, group_stopped, group_killed, cleanup)


async def run_command(argv: list[str], timeout: float, *, env: dict[str, str] | None = None,
                      stdin: int | None = None,
                      max_output: int = 64 * 1024, grace: float = 2.0, drain_grace: float = DRAIN_GRACE,
                      record: CommandRecord | None = None,
                      on_spawn: Callable[[int], None] | None = None) -> CommandResult:
    if grace < 0:
        raise ValueError(f"grace 不能为负数：{grace}")
    _require_process_groups()
    proc = await asyncio.create_subprocess_exec(
        *argv, stdin=stdin, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        env=env, start_new_session=True)
    group = OwnedGroup(proc.pid)            # start_new_session 让子进程成为组长：组号 = pid
    if on_spawn is not None:                # 进程一启动就通知调用方（落盘 pgid 等）
        try:
            on_spawn(proc.pid)
        except BaseException:               # 通知失败：进程不能没人管，杀掉整组、回收后再抛出
            group.kill()
            await proc.wait()
            raise
    out, err = TailBuffer(max_output), TailBuffer(max_output)
    readers = [asyncio.create_task(_drain(proc.stdout, out)),
               asyncio.create_task(_drain(proc.stderr, err))]

    status, cancelled = "DONE", False
    try:
        await asyncio.wait_for(_leader_exited(proc), timeout)
    except TimeoutError:
        status = "TIMEOUT"
    except asyncio.CancelledError:          # 外部取消（Esc）：先清理，最后再把取消抛出去
        status, cancelled = "CANCELLED", True

    # 清理放在单独的 Task 里，用 shield 挡住取消：再次取消只会让清理加速，不会让清理半途而废
    hurry = asyncio.Event()
    finishing = asyncio.create_task(_finish(proc, group, readers, out, err, status, grace, drain_grace, hurry))
    while True:
        try:
            result = await asyncio.shield(finishing)
            break
        except asyncio.CancelledError:
            cancelled = True
            hurry.set()                     # 清理期间被取消：立刻 SIGKILL；之后的取消一律忽略

    if record is not None:
        record.result = result              # 被取消时，清理结果只能通过记录本交给调用方
    if cancelled:
        raise asyncio.CancelledError()      # 不吞掉取消：调用方（Agent）必须知道整个任务停了
    return result
