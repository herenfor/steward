"""工具注册表：把模型给的「工具名 + 参数」翻译成执行层认识的 CommandSpec。

这里只做翻译、不执行。执行统一交给 BatchRunner，所以超时、取消、进程组清理
这些语义只有一份实现，agent 层不重复造。
"""
from __future__ import annotations

from dataclasses import dataclass, field
from inspect import isawaitable
from pathlib import Path
from typing import Callable

from agent_runtime.batch import CommandSpec, TaskSpec


@dataclass
class Tool:
    name: str
    description: str
    argv: Callable[[dict], list[str]] | None = None
    timeout: float = 30.0
    parameters: dict = field(default_factory=lambda: {"type": "object", "properties": {}})
    verifier: bool = False
    workspace: Callable[[Path, dict, frozenset[Path]], object] | None = None


class ToolRegistry:
    def __init__(self) -> None:
        self._tools: dict[str, Tool] = {}

    def register(self, tool: Tool) -> None:
        self._tools[tool.name] = tool

    def names(self) -> list[str]:
        return sorted(self._tools)

    def definitions(self) -> list[dict]:
        """给模型声明已注册工具及参数，不执行工具。"""
        return [{"type": "function", "function": {
            "name": name, "description": self._tools[name].description,
            "parameters": self._tools[name].parameters,
        }} for name in self.names()]

    def build(self, name: str, arguments: dict, task_id: str) -> CommandSpec:
        """没注册的工具直接报错：模型幻觉出来的工具不能悄悄当成成功。"""
        if name not in self._tools:
            raise KeyError(f"模型调用了没注册的工具：{name}")
        tool = self._tools[name]
        if tool.workspace is not None:
            raise ValueError(f"{name} requires a bound physical workspace")
        return CommandSpec(task_id, tool.argv(arguments), tool.timeout)

    def build_in_workspace(self, name, arguments, task_id, workspace, protected_paths):
        tool = getattr(self, "_tools", {}).get(name)
        if tool is None or tool.workspace is None:
            return self.build(name, arguments, task_id)

        async def operation():
            result = tool.workspace(workspace, arguments, protected_paths)
            return await result if isawaitable(result) else result

        return TaskSpec(task_id, operation, tool.timeout)

    def select(self, names):
        return SelectedTools(self, names)

    def is_verifier(self, name):
        if name not in self.names():
            return False
        if hasattr(self, "registry"):
            return self.registry.is_verifier(name)
        return self._tools[name].verifier is True if name in self._tools else False


class SelectedTools(ToolRegistry):
    """A capability view over shared tool implementations; no mutation of the source registry."""

    def __init__(self, registry, names):
        self.registry, self.selected = registry, frozenset(names)
        missing = self.selected - set(registry.names())
        if missing:
            raise ValueError(f"selected tools unavailable: {sorted(missing)}")

    def names(self):
        return sorted(self.selected)

    def definitions(self):
        return [d for d in self.registry.definitions() if d["function"]["name"] in self.selected]

    def build(self, name, arguments, task_id):
        if name not in self.selected:
            raise PermissionError(f"tool not selected in this context view: {name}")
        return self.registry.build(name, arguments, task_id)


    def build_in_workspace(self, name, arguments, task_id, workspace, protected_paths):
        if name not in self.selected:
            raise PermissionError(f"tool not selected in this context view: {name}")
        return self.registry.build_in_workspace(name, arguments, task_id, workspace, protected_paths)
