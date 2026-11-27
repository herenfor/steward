"""工作目录视图及可分页的代码差异；目录隔离不等于权限沙箱。"""
from __future__ import annotations

import difflib
import os
import sys
from dataclasses import replace
from pathlib import Path

from agent_runtime.batch import TaskSpec

from .tools import ToolRegistry


class WorkspaceTools(ToolRegistry):
    def __init__(self, registry: ToolRegistry, workspace: Path, *, protected_paths=()) -> None:
        self.registry, self.workspace = registry, workspace.resolve(strict=True)
        self.protected_paths = frozenset(protected_paths)

    def names(self) -> list[str]:
        return self.registry.names()

    def definitions(self) -> list[dict]:
        return self.registry.definitions()

    def build(self, name: str, arguments: dict, task_id: str):
        spec = self.registry.build_in_workspace(name, arguments, task_id, self.workspace, self.protected_paths)
        if isinstance(spec, TaskSpec):
            # Trusted coroutines manage their own paths; never change the process-wide cwd.
            return spec
        # exec 替换当前进程，进程组、信号、退出码与清理仍由 BatchRunner 管理。
        code = "import os,sys; os.chdir(sys.argv[1]); os.execvpe(sys.argv[2],sys.argv[2:],os.environ)"
        return replace(spec, argv=[sys.executable, "-c", code, str(self.workspace), *spec.argv])


def workspace_diff(base: Path, branch: Path) -> str:
    ignored = {".git", ".venv", "__pycache__", ".pytest_cache"}
    def files(root):
        found = {}
        for directory, dirs, names in os.walk(root, followlinks=False):
            dirs[:] = sorted(d for d in dirs if d not in ignored and not (Path(directory) / d).is_symlink())
            for name in sorted(names):
                path = Path(directory) / name
                relative = path.relative_to(root).as_posix()
                # 不跟随符号链接，不把外部文件当作工作目录内的代码读取。
                found[relative] = (f"symlink: {os.readlink(path)}".encode() if path.is_symlink()
                                   else path.read_bytes())
        return found
    before, after = files(base), files(branch)
    chunks = []
    for name in sorted(before.keys() | after.keys()):
        left, right = before.get(name, b""), after.get(name, b"")
        if left == right and (name in before) == (name in after):
            continue
        kind = "added" if name not in before else "deleted" if name not in after else "changed"
        chunks.append(file_diff(name, kind, left, right))
    return "".join(chunks)


def file_diff(name, kind, left, right):
    heading = f"file: {name} ({kind})\n"
    if b"\0" in left or b"\0" in right:
        return heading + "binary content differs\n"
    return heading + "".join(difflib.unified_diff(left.decode(errors="replace").splitlines(True),
        right.decode(errors="replace").splitlines(True), fromfile=f"base/{name}", tofile=f"branch/{name}"))
