"""事件记录：每一步发生了什么，按顺序留一条。

现在只在内存里。下一步换成写 SQLite——agent 被杀之后还能查它做到了哪一步，
这是「长跑」和「跑一次」的分界线。
"""
from __future__ import annotations

import time
from dataclasses import dataclass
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
