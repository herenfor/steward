"""事件记录：每一步发生了什么，按顺序留一条。

Trace 用于内存测试，SQLiteTrace 每条事件提交一次，支持按 run_id 恢复。
"""
from __future__ import annotations

import json
import sqlite3
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any


@dataclass
class Event:
    seq: int
    kind: str                  # "model" / "tool" / "result"
    payload: dict[str, Any]
    at: float


class Trace:
    def __init__(self) -> None:
        self.events: list[Event] = []

    def record(self, kind: str, **payload: Any) -> Event:
        event = Event(len(self.events) + 1, kind, payload, time.time())
        self.events.append(event)
        return event

    def of_kind(self, kind: str) -> list[Event]:
        return [e for e in self.events if e.kind == kind]


class SQLiteTrace(Trace):
    """单 worker 事件流；同一个 run_id 同时只能有一个写入者。"""

    def __init__(self, path: str | Path, run_id: str) -> None:
        if not run_id.strip():
            raise ValueError("run_id must not be empty")
        self.run_id = run_id
        self._db = sqlite3.connect(path)
        self._db.execute("""CREATE TABLE IF NOT EXISTS events (
            run_id TEXT NOT NULL, seq INTEGER NOT NULL, kind TEXT NOT NULL,
            payload TEXT NOT NULL, at REAL NOT NULL, PRIMARY KEY (run_id, seq)
        )""")
        self._db.commit()
        self.events = [Event(seq, kind, json.loads(payload), at) for seq, kind, payload, at
                       in self._db.execute(
                           "SELECT seq, kind, payload, at FROM events WHERE run_id=? ORDER BY seq",
                           (run_id,))]
        self._next_seq = max((e.seq for e in self.events), default=0) + 1

    def record(self, kind: str, **payload: Any) -> Event:
        encoded = json.dumps(payload, ensure_ascii=False, allow_nan=False)
        event = Event(self._next_seq, kind, payload, time.time())
        with self._db:
            self._db.execute("INSERT INTO events VALUES (?, ?, ?, ?, ?)",
                             (self.run_id, event.seq, kind, encoded, event.at))
        self._next_seq += 1
        self.events.append(event)
        return event

    def close(self) -> None:
        self._db.close()

    def __enter__(self) -> SQLiteTrace:
        return self

    def __exit__(self, *args: Any) -> None:
        self.close()
