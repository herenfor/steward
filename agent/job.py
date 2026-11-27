"""步骤检查点。已提交的工具步骤不重放；执行中断的副作用不猜测、不重跑。"""
from __future__ import annotations

import json
import sqlite3
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from .model import ModelReply, ToolCall
from .session import Session
from .usage import ModelUsage


class RecoveryRequired(RuntimeError):
    """工具执行窗口中断，无法证明副作用结局，必须先人工核对。"""


@dataclass
class Checkpoint:
    phase: str
    step: int
    session: Session
    pending: ModelReply | None
    result: dict | None


class Job:
    """一个 run_id 一个 worker；检查点与事件可共用同一个 SQLite 文件。"""

    def __init__(self, path: str | Path, run_id: str) -> None:
        if not run_id.strip():
            raise ValueError("run_id must not be empty")
        self.run_id = run_id
        self._db = sqlite3.connect(path)
        self._db.execute("""CREATE TABLE IF NOT EXISTS jobs (
            run_id TEXT PRIMARY KEY, snapshot TEXT NOT NULL
        )""")
        self._db.commit()

    def read(self) -> Checkpoint | None:
        row = self._db.execute("SELECT snapshot FROM jobs WHERE run_id=?", (self.run_id,)).fetchone()
        if row is None:
            return None
        data = json.loads(row[0])
        if data["version"] != 1 or data["phase"] not in {"READY", "PREPARED", "EXECUTING", "DONE"}:
            raise ValueError("unsupported or corrupt job checkpoint")
        pending = data["pending"]
        reply = (ModelReply(pending["text"], [ToolCall(**c) for c in pending["tool_calls"]],
                            ModelUsage(**pending.get("usage", {})))
                 if pending is not None else None)
        return Checkpoint(data["phase"], data["step"], Session.restore(data["session"]),
                          reply, data["result"])

    def load(self, session: Session) -> Checkpoint:
        checkpoint = self.read()
        if checkpoint is None:
            self.save("READY", 1, session)
            checkpoint = self.read()
        if checkpoint.session.task != session.task:
            raise ValueError("run_id already belongs to a different task")
        if checkpoint.phase == "EXECUTING":
            raise RecoveryRequired(f"{self.run_id}: step {checkpoint.step} has an unknown outcome; not replaying")
        return checkpoint

    def save(self, phase: str, step: int, session: Session, *,
             pending: ModelReply | None = None, result: dict | None = None) -> None:
        snapshot = json.dumps({"version": 1, "phase": phase, "step": step,
                               "session": session.snapshot(), "pending": asdict(pending) if pending else None,
                               "result": result}, ensure_ascii=False, allow_nan=False)
        with self._db:
            self._db.execute("INSERT INTO jobs VALUES (?, ?) ON CONFLICT(run_id) "
                             "DO UPDATE SET snapshot=excluded.snapshot", (self.run_id, snapshot))

    def close(self) -> None:
        self._db.close()

    def __enter__(self) -> Job:
        return self

    def __exit__(self, *args: Any) -> None:
        self.close()
