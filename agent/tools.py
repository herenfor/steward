"""工具注册表：把模型给的「工具名 + 参数」翻译成执行层认识的 CommandSpec。

这里只做翻译、不执行。执行统一交给 BatchRunner，所以超时、取消、进程组清理
这些语义只有一份实现，agent 层不重复造。
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Callable

from agent_runtime.batch import CommandSpec


@dataclass
class Tool:
    name: str
    description: str
    argv: Callable[[dict], list[str]]       # 模型给的参数 → 命令行
    timeout: float = 30.0


class ToolRegistry:
    def __init__(self) -> None:
        self._tools: dict[str, Tool] = {}

    def register(self, tool: Tool) -> None:
        self._tools[tool.name] = tool

    def names(self) -> list[str]:
        return sorted(self._tools)

    def build(self, name: str, arguments: dict, task_id: str) -> CommandSpec:
        """没注册的工具直接报错：模型幻觉出来的工具不能悄悄当成成功。"""
        if name not in self._tools:
            raise KeyError(f"模型调用了没注册的工具：{name}")
        tool = self._tools[name]
        return CommandSpec(task_id, tool.argv(arguments), tool.timeout)
