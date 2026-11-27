"""模型接口：一次回复里带文本和零个或多个工具调用。

真实模型和 FakeModel 都实现 `Model` 协议。测试里只用 FakeModel（录好的回复），
循环的行为就不依赖网络和模型的随机性。
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Protocol


@dataclass
class ToolCall:
    call_id: str
    name: str
    arguments: dict[str, Any]


@dataclass
class ModelReply:
    text: str = ""
    tool_calls: list[ToolCall] = field(default_factory=list)


class Model(Protocol):
    async def complete(self, messages: list[dict]) -> ModelReply: ...


class FakeModel:
    """按顺序返回录好的回复；用完之后再被调用就报错，防止循环跑飞。"""

    def __init__(self, replies: list[ModelReply]) -> None:
        self._replies = list(replies)
        self.calls: list[list[dict]] = []      # 每次调用收到的上下文，测试用来断言

    async def complete(self, messages: list[dict]) -> ModelReply:
        self.calls.append(messages)
        if not self._replies:
            raise RuntimeError("FakeModel 的回复用完了：循环比预期多走了一步")
        return self._replies.pop(0)
