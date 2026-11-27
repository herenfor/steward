"""单会话 Job 的消息记录；不参与上下文分支，不做继承、截断或摘要。"""
from __future__ import annotations

class Session:
    def __init__(self, task: str) -> None:
        self.task = task
        self.rounds: list[list[dict]] = []
        self.failures: dict[str, int] = {}

    @property
    def messages(self) -> list[dict]:
        return [{"role": "user", "content": self.task}] + [
            message for group in self.rounds for message in group]

    def add_step(self, messages: list[dict]) -> None:
        self.rounds.append(messages)

    def snapshot(self) -> dict:
        return {"task": self.task, "rounds": self.rounds, "failures": self.failures}

    @classmethod
    def restore(cls, data: dict) -> Session:
        if data.get("summary") or data.get("prefix"):
            raise ValueError("legacy summarized or inherited checkpoint requires explicit migration")
        session = cls(data["task"])
        session.rounds = data["rounds"]
        session.failures = data.get("failures", {})
        return session
