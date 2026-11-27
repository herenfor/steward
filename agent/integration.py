"""Explicit artifact adoption and guarded edits for a converged context."""
from __future__ import annotations

import hashlib
import os
import tempfile
from pathlib import Path

from agent_runtime.batch import TaskSpec

from .context_tools import DECISION_TOOLS, _definition
from .tools import ToolRegistry


def _path(root: Path, name: str) -> Path:
    if not isinstance(name, str) or not name or Path(name).is_absolute() or ".." in Path(name).parts:
        raise ValueError("path must be a relative file path without traversal")
    target = root
    for part in Path(name).parts:
        target = target / part
        if target.is_symlink():
            raise PermissionError("integration file operations do not follow symlinks")
    if target == root or not target.resolve().is_relative_to(root):
        raise PermissionError("file outside integration workspace")
    return target


def _digest(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def _write(target: Path, payload: bytes, mode: int = 0o644) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=target.parent, delete=False) as temporary:
        name = temporary.name
        try:
            temporary.write(payload)
            temporary.flush()
            os.chmod(name, mode)
            os.replace(name, target)
        finally:
            if os.path.exists(name):
                os.unlink(name)


FILE_TOOLS = [
    _definition("adopt_file", {"context_id": {"type": "string"}, "path": {"type": "string"}},
                ["context_id", "path"]),
    _definition("write_file", {"path": {"type": "string"}, "content": {"type": "string"},
                               "expected_sha256": {"type": ["string", "null"]}},
                ["path", "content", "expected_sha256"]),
]
FILE_TOOLS[0]["function"]["description"] = (
    "Adopt one source context file. Changed local content causes a conflict, never a silent overwrite.")
FILE_TOOLS[1]["function"]["description"] = (
    "Write or resolve a file. expected_sha256 must match read_file(branch_id='current'); null requires a new file.")


class IntegrationTools(ToolRegistry):
    def __init__(self, registry, reader, workspace):
        reserved = {d["function"]["name"] for d in [*DECISION_TOOLS, *FILE_TOOLS]}
        if reserved.intersection(registry.names()):
            raise ValueError("integration tool names are reserved")
        self.registry, self.reader, self.workspace = registry, reader, Path(workspace)
        self.reader.workspaces["current"] = self.workspace

    def names(self):
        return sorted([*self.registry.names(), *(d["function"]["name"] for d in [*DECISION_TOOLS, *FILE_TOOLS])])

    def definitions(self):
        return [*self.registry.definitions(), *DECISION_TOOLS, *FILE_TOOLS]

    def build(self, name, arguments, task_id):
        if name in {d["function"]["name"] for d in DECISION_TOOLS}:
            return self.reader.spec(name, arguments, task_id)
        if name not in {"adopt_file", "write_file"}:
            return self.registry.build(name, arguments, task_id)
        async def change():
            return self.change(name, arguments)
        return TaskSpec(task_id, change, 5)

    def change(self, name, arguments):
        required = {"context_id", "path"} if name == "adopt_file" else {"path", "content", "expected_sha256"}
        if arguments.keys() != required:
            raise ValueError(f"expected arguments: {sorted(required)}")
        target = _path(self.workspace, arguments["path"])
        current = target.read_bytes() if target.exists() else None
        if name == "adopt_file":
            context_id = arguments["context_id"]
            if context_id not in self.reader.allowed:
                raise PermissionError("source context outside integration scope")
            source = _path(self.reader.workspaces[context_id], arguments["path"])
            payload = source.read_bytes()
            if current == payload:
                return {"path": arguments["path"], "source_context_id": context_id,
                        "sha256": _digest(payload), "changed": False}
            baseline = _path(self.reader.base, arguments["path"])
            original = baseline.read_bytes() if baseline.exists() else None
            if current != original:
                raise ValueError("file conflict: current content differs from baseline; inspect and use write_file")
            mode = source.stat().st_mode & 0o777
        else:
            if not isinstance(arguments["content"], str):
                raise ValueError("content must be a string")
            actual = _digest(current) if current is not None else None
            if arguments["expected_sha256"] != actual:
                raise ValueError(f"file changed: expected_sha256 does not match; current sha256={actual}")
            payload = arguments["content"].encode("utf-8")
            mode = target.stat().st_mode & 0o777 if target.exists() else 0o644
        _write(target, payload, mode)
        return {"path": arguments["path"], "sha256": _digest(payload), "changed": True,
                **({"source_context_id": context_id} if name == "adopt_file" else {})}
