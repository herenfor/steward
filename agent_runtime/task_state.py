"""任务状态与状态机（设计见 docs/runtime.md）。

规则：
- 只允许 ALLOWED 里的 6 条转换，其他一律视为 Runtime 自身的 bug，抛出 IllegalTransition。
- 每条记录只由它自己的包装函数写入（单一写入者），所以任何非法转换都不是“正常竞争”。
"""
from __future__ import annotations

import enum
import time
from dataclasses import dataclass, field
from typing import Any


class TaskState(enum.Enum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    TIMEOUT = "TIMEOUT"
    CANCELLED = "CANCELLED"

    @property
    def is_final(self) -> bool:
        return self in FINAL_STATES


FINAL_STATES = frozenset({TaskState.SUCCEEDED, TaskState.FAILED, TaskState.TIMEOUT, TaskState.CANCELLED})

ALLOWED = frozenset({
    (TaskState.PENDING, TaskState.RUNNING),     # 拿到名额
    (TaskState.PENDING, TaskState.CANCELLED),   # 排队时被外部取消
    (TaskState.RUNNING, TaskState.SUCCEEDED),   # 正常返回
    (TaskState.RUNNING, TaskState.FAILED),      # 工具抛出异常
    (TaskState.RUNNING, TaskState.TIMEOUT),     # 超过执行时限
    (TaskState.RUNNING, TaskState.CANCELLED),   # 执行中被外部取消
})


class IllegalTransition(RuntimeError):
    """非法状态转换：说明 Runtime 自身有 bug。"""


class Cleanup(enum.Enum):
    NOT_STARTED = "NOT_STARTED"   # 任务还没开始执行，没有需要清理的东西
    DONE = "DONE"                 # 工具在宽限期内停下来了
    INCOMPLETE = "INCOMPLETE"     # 宽限期过后工具仍未停止（协程层面无法强制终止）


@dataclass
class TaskRecord:
    task_id: str
    timeout: float
    state: TaskState = TaskState.PENDING
    submitted_at: float = field(default_factory=time.monotonic)
    started_at: float | None = None
    ended_at: float | None = None
    result: Any = None
    error: BaseException | None = None
    cleanup: Cleanup | None = None
    history: list[tuple[TaskState, float]] = field(default_factory=list)

    def __post_init__(self) -> None:
        self.history.append((self.state, self.submitted_at))

    @property
    def elapsed(self) -> float | None:
        """执行耗时：从进入 RUNNING 算起（排队时间不计入）。"""
        if self.started_at is None:
            return None
        end = self.ended_at if self.ended_at is not None else time.monotonic()
        return end - self.started_at

    def transition(self, new: TaskState, *, result: Any = None,
                   error: BaseException | None = None, cleanup: Cleanup | None = None) -> None:
        if (self.state, new) not in ALLOWED:
            raise IllegalTransition(f"{self.task_id}: {self.state.value} -> {new.value} 不是允许的转换")
        now = time.monotonic()
        if new is TaskState.RUNNING:
            self.started_at = now
        if new.is_final:
            self.ended_at = now
        self.state = new
        self.result = result
        self.error = error
        self.cleanup = cleanup
        self.history.append((new, now))
