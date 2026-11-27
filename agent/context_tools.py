"""已有上下文读取工具：按节点读取，不展开祖先或生成摘要。"""
from __future__ import annotations

import json
import hashlib
from pathlib import Path

from agent_runtime.batch import BatchRunner, TaskSpec
from agent_runtime.task_state import TaskState

from .model import ModelResponseError, _reject_constant
from .packet import digest, encode
from .tools import ToolRegistry
from .workspace import file_diff, workspace_diff
from . import snapshots


def _definition(name: str, properties: dict, required: list[str]) -> dict:
    return {"type": "function", "function": {"name": name,
            "description": name.replace("_", " "), "parameters": {
                "type": "object", "properties": properties, "required": required,
                "additionalProperties": False}}}


_PAGING = {"offset": {"type": "integer", "minimum": 0},
           "limit": {"type": "integer", "minimum": 1, "maximum": 4000}}
DECISION_TOOLS = [
    _definition("read_context", {"context_id": {"type": "string"},
        "message_index": {"type": "integer", "minimum": 0}, **_PAGING}, ["context_id"]),
    _definition("read_file", {"branch_id": {"type": "string"}, "context_id": {"type": "string"},
                              "path": {"type": "string"}, **_PAGING}, ["path"]),
    _definition("workspace_diff", {"branch_id": {"type": "string"}, "context_id": {"type": "string"},
                                   **_PAGING}, []),
]


def _snapshot_diff(store, base, head):
    if base == head:
        return ""
    left = {entry["path"]: entry for entry in snapshots.entries_for(store, base)} if base else {}
    right = {entry["path"]: entry for entry in snapshots.entries_for(store, head)} if head else {}
    chunks = []
    for change in snapshots.tree_diff(store, base, head):
        path, kind = change["path"], change["kind"]
        kind = "changed" if kind == "modified" else kind
        before, after = left.get(path), right.get(path)
        if any(entry and entry.get("external") for entry in (before, after)):
            chunks.append(f"file: {path} ({kind})\nexternal snapshot content is unavailable\n")
        else:
            chunks.append(file_diff(path, kind, snapshots.blob(store, before) if before else b"",
                snapshots.blob(store, after) if after else b""))
    return "".join(chunks)


class ContextReader:
    def __init__(self, store, base_id, branches, *, trace=None, scope=None):
        self.store, self.allowed = store, set()
        self.trace, self.scope = trace, dict(scope or {})
        from .teamwork import blind_baseline
        self.blind_baseline = blind_baseline(store, base_id)
        self.workspaces = {b.branch_id: b.workspace for b in branches}
        self.workspace_contexts = {b.branch_id: b.head_id for b in branches}
        self.workspace_contexts["base"] = base_id
        if len(branches) == 1:
            self.workspace_contexts["current"] = branches[0].head_id
            self.workspaces["current"] = branches[0].workspace
        workspace = store.links(base_id)["workspace"]
        self.workspaces["base"] = Path(workspace) if workspace else None
        self.base = self.workspaces["base"]
        for node in store.walk([base_id, *(b.head_id for b in branches)]):
            self.allowed.add(node["id"])
            self.workspaces[node["id"]] = Path(node["workspace"]) if node["workspace"] else None

    def read(self, name: str, arguments: dict, *, task_id=None) -> dict:
        allowed_keys = {"offset", "limit", "context_id", "message_index"} if name == "read_context" else {
            "offset", "limit", "branch_id", "context_id"}
        if name == "read_file":
            allowed_keys.add("path")
        if arguments.keys() - allowed_keys:
            raise ValueError("unexpected read arguments")
        offset, limit = arguments.get("offset", 0), arguments.get("limit", 4000)
        if type(offset) is not int or type(limit) is not int or offset < 0 or not 1 <= limit <= 4000:
            raise ValueError("invalid page bounds")
        metadata = {}
        if name == "read_context":
            context_id = arguments["context_id"]
            if context_id not in self.allowed:
                raise PermissionError("context outside convergence scope")
            node = self.store.node(context_id)
            metadata = {key: node[key] for key in ("id", "parent", "sources")}
            index = arguments.get("message_index")
            if index is None:
                text = json.dumps(node["messages"], ensure_ascii=False)
            else:
                if type(index) is not int or not 0 <= index < len(node["messages"]):
                    raise ValueError("message_index is outside the selected node")
                message = dict(node["messages"][index])
                if message.get("role") == "tool" and isinstance(message.get("content"), str):
                    try:
                        message["content"] = json.loads(message["content"], parse_constant=_reject_constant)
                    except (ValueError, TypeError):
                        pass
                text = json.dumps(message, ensure_ascii=False)
                metadata["message_index"] = index
        else:
            selectors = [arguments[key] for key in ("branch_id", "context_id") if key in arguments]
            if len(selectors) != 1:
                raise ValueError("provide exactly one context_id or branch_id workspace reference")
            reference = selectors[0]
            workspace = self.workspaces[reference]
            context_id = self.workspace_contexts.get(reference, reference)
            tree = snapshots.tree_for(self.store, context_id)
            if name == "read_file":
                if tree is not None and ("context_id" in arguments or workspace is None):
                    payload, captured = snapshots.read_file(self.store, context_id, arguments["path"])
                    metadata.update(captured)
                elif workspace is None:
                    raise ValueError("workspace has no immutable file snapshot")
                else:
                    path = (workspace / arguments["path"]).resolve(strict=True)
                    if not path.is_relative_to(workspace):
                        raise PermissionError("file outside branch workspace")
                    payload = path.read_bytes()
                text = payload.decode("utf-8")
                metadata["sha256"] = hashlib.sha256(payload).hexdigest()
            elif name == "workspace_diff":
                base_tree = snapshots.tree_for(self.store, self.workspace_contexts["base"])
                if base_tree is not None and tree is not None:
                    if self.blind_baseline == context_id:
                        text = _snapshot_diff(self.store, tree, base_tree)
                    else:
                        text = _snapshot_diff(self.store, base_tree, tree)
                elif self.base is None or workspace is None:
                    raise ValueError("workspace diff requires immutable snapshots for diskless views")
                else:
                    text = workspace_diff(self.base, workspace)
            else:
                raise KeyError(name)
        end = offset + limit
        if self.trace is not None:
            reference = arguments.get("context_id", arguments.get("branch_id"))
            context_id = reference if reference in self.allowed else self.workspace_contexts.get(reference)
            checksum = metadata.get("sha256") or hashlib.sha256(text.encode("utf-8")).hexdigest()
            self.trace.record("context_read", **self.scope, name=name, task_id=task_id, source_context_id=context_id,
                workspace_ref=reference, path=arguments.get("path"), offset=offset, limit=limit,
                returned_chars=len(text[offset:end]), total_chars=len(text), next_offset=end if end < len(text) else None,
                sha256=checksum,
                version=context_id if name == "read_context" else None)
        return {**metadata, "text": text[offset:end], "total_chars": len(text),
                "next_offset": end if end < len(text) else None}

    def spec(self, name, arguments, task_id):
        if name not in {"read_context", "read_file", "workspace_diff"}:
            raise ModelResponseError("unsupported context tool")
        async def read():
            return self.read(name, arguments, task_id=task_id)
        return TaskSpec(task_id, read, 5)

    async def fill(self, messages, reply, runner: BatchRunner, namespace: str) -> None:
        calls = reply.tool_calls
        if len({c.call_id for c in calls}) != len(calls):
            raise ModelResponseError("duplicate convergence tool call IDs")
        specs = [self.spec(c.name, c.arguments, f"{namespace}-{c.call_id}") for c in calls]
        if self.trace is not None:
            for call, spec in zip(calls, specs):
                self.trace.record("tool_request", **self.scope, task_id=spec.task_id, call_id=call.call_id,
                    name=call.name, arguments_sha256=digest(encode(call.arguments)), prior_failures=None)
        report = await runner.run(specs)
        messages.append({"role": "assistant", "content": reply.text or None, "tool_calls": [
            {"id": c.call_id, "type": "function", "function": {
                "name": c.name, "arguments": json.dumps(c.arguments)}} for c in calls]})
        for call, rec in zip(calls, report.records):
            if self.trace is not None:
                self.trace.record("tool_outcome", **self.scope, task_id=rec.task_id, state=rec.state.value,
                                  cleanup=rec.cleanup.value if rec.cleanup else None)
            result = {"state": rec.state.value, "cleanup": rec.cleanup.value if rec.cleanup else None,
                      "value": rec.result if rec.state == TaskState.SUCCEEDED else None,
                      "error": str(rec.error) if rec.error else None}
            messages.append({"role": "tool", "tool_call_id": call.call_id,
                             "content": json.dumps(result, ensure_ascii=False)})


class ContextTools(ToolRegistry):
    """复用同一个节点读取入口，分支需要背景时显式读取祖先。"""

    def __init__(self, registry: ToolRegistry, reader: ContextReader) -> None:
        if "read_context" in registry.names():
            raise ValueError("read_context is reserved for context access")
        self.registry, self.reader = registry, reader

    def names(self) -> list[str]:
        return sorted([*self.registry.names(), "read_context"])

    def definitions(self) -> list[dict]:
        return [*self.registry.definitions(), DECISION_TOOLS[0]]

    def build(self, name, arguments, task_id):
        if name == "read_context":
            return self.reader.spec(name, arguments, task_id)
        return self.registry.build(name, arguments, task_id)
