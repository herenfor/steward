"""Read, discover and attach sources in a composed view; all operations use BatchRunner."""
from __future__ import annotations

from copy import deepcopy
import json

from agent_runtime.batch import TaskSpec

from .context_tools import ContextReader, DECISION_TOOLS, _definition
from .packet import digest
from .tools import ToolRegistry
from .views import attach


VIEW_TOOLS = [*deepcopy(DECISION_TOOLS[:2]),
    _definition("list_sources", {"offset": {"type": "integer", "minimum": 0},
        "limit": {"type": "integer", "minimum": 1, "maximum": 50}}, []),
    _definition("attach_context", {"source": {"type": "string"}}, ["source"]),
    _definition("read_handoff", {"offset": {"type": "integer", "minimum": 0},
        "limit": {"type": "integer", "minimum": 1, "maximum": 50}}, []),
]
VIEW_TOOLS[2]["function"]["description"] = "Page through approved candidate references; this does not read or attach their contents."
VIEW_TOOLS[3]["function"]["description"] = "Attach an approved candidate by name or context ID; inspect its original context afterwards."
VIEW_TOOLS[1]["function"]["description"] = (
    "Read a file. For the active working directory use branch_id='current'. "
    "Use context_id only for a source's own workspace. Provide exactly one of branch_id or context_id.")
VIEW_TOOLS[1]["function"]["parameters"]["oneOf"] = [
    {"required": ["branch_id"], "not": {"required": ["context_id"]}},
    {"required": ["context_id"], "not": {"required": ["branch_id"]}},
]
VIEW_TOOLS[4]["function"]["description"] = (
    "Read the immutable handoff record and page through captured artifact versions. "
    "The current copies are readable with read_file(branch_id='current', path=...).")

PROBE_TOOLS = [
    _definition("spawn_probe", {"goal": {"type": "string"}, "tools": {"type": "array", "items": {"type": "string"},
        "description": "Optional EXTRA verifier tools selected by the parent. Omit or use [] for default read_context/read_file/list_sources/attach_context. Do NOT list those default tools."},
        "max_steps": {"type": "integer", "minimum": 1}}, ["goal"]),
    _definition("return_probe", {"conclusion": {"type": "string", "maxLength": 1000},
        "evidence": {"type": "array", "minItems": 1, "items": {"type": "object", "properties": {
            "context_id": {"type": "string"}, "message_index": {"type": "integer", "minimum": 0},
            "path": {"type": "string"}, "start_line": {"type": "integer", "minimum": 1},
            "end_line": {"type": "integer", "minimum": 1}, "offset": {"type": "integer", "minimum": 0},
            "limit": {"type": "integer", "minimum": 1, "maximum": 600}},
            "required": ["context_id"], "additionalProperties": False}}}, ["conclusion", "evidence"]),
]
PROBE_TOOLS[0]["function"]["description"] = "Call ALONE to investigate sources in a temporary read-only frame. Use tools=[] for the default read tools; only optional extra parent verifier tools go in tools. No nested probes."
PROBE_TOOLS[1]["function"]["description"] = "Call ALONE inside a probe to return a conclusion of at most 1000 characters plus original message/file references; pass start_line..end_line (1-based, <=600 chars) or offset/limit to attach a kernel-verified verbatim excerpt. Not available in parent."

TRAP_TOOL = _definition("trap_blocked", {
    "question": {"type": "string", "minLength": 1, "maxLength": 1000},
    "options": {"type": "array", "maxItems": 5, "uniqueItems": True,
                "items": {"type": "string", "minLength": 1}},
    "evidence": {**deepcopy(PROBE_TOOLS[1]["function"]["parameters"]["properties"]["evidence"]), "minItems": 0},
}, ["question"])
TRAP_TOOL["function"]["description"] = (
    "Call ALONE in the parent frame to ask the user about a missing prerequisite or ambiguous requirement. "
    "Suspends this task until the user replies. Optional evidence uses immutable message/file references "
    "with kernel-verified excerpts. Inside a probe return_probe first.")


class ViewTools(ToolRegistry):
    def __init__(self, registry, store, view, *, trace=None):
        self.registry = registry.select(view.tools)
        self.store, self.view = store, view
        self.trace = trace
        has_handoff = store.db.execute("SELECT 1 FROM context_handoffs WHERE target=?",
                                       (view.context_id,)).fetchone() is not None
        self.view_tools = [*(VIEW_TOOLS if has_handoff else VIEW_TOOLS[:-1]),
                           *(PROBE_TOOLS if view.probe_enabled else []), *([TRAP_TOOL] if view.trap_enabled else [])]
        self.diskless = store.branch(view.execution_id).workspace is None
        if self.diskless:
            self.view_tools.append(deepcopy(DECISION_TOOLS[2]))
        self.probe_action, self.calls = None, []
        self.trap_action = None

    def prepare_calls(self, calls):
        self.calls = calls

    def names(self):
        return sorted([*self.registry.names(), *(d["function"]["name"] for d in self.view_tools)])

    def definitions(self):
        return [*self.registry.definitions(), *self.view_tools]

    def reader(self):
        cursor = self.store.branch(self.view.execution_id)
        reader = ContextReader(self.store, self.view.context_id, [cursor], trace=self.trace,
                               scope={"execution_id": self.view.execution_id})
        reader.workspaces["current"] = cursor.workspace
        return reader

    def _already_in_frame(self, name, arguments, page):
        text = page.get("text", "")
        if not text:
            return False
        parts = self.store.execution_context(self.view.execution_id).request_parts()
        for message, origin in parts:
            kind = origin.get("kind")
            if kind in {"selected_evidence", "selected_file"}:
                if origin.get("context_id") == arguments.get("context_id") and origin.get("path") == arguments.get("path"):
                    loaded = json.loads(message["content"]).get("selected_evidence", {}).get("text", "")
                    if text in loaded:
                        return True
            elif kind == "trajectory" and message.get("role") == "tool" and isinstance(message.get("content"), str):
                try:
                    payload = json.loads(message["content"])
                except ValueError:
                    continue
                if isinstance(payload.get("evidence"), list):
                    if any(ev.get("kernel_verified") is True and ev.get("context_id") == arguments.get("context_id")
                           and ev.get("path") == arguments.get("path") and text in ev.get("kernel_excerpt", "")
                           for ev in payload["evidence"]):
                        return True
                value = payload.get("value") if payload.get("state") == "SUCCEEDED" else None
                if isinstance(value, dict) and isinstance(value.get("text"), str) and text in value["text"]:
                    same = (value.get("id") == arguments.get("context_id") if name == "read_context"
                            else value.get("sha256") == page.get("sha256"))
                    if same:
                        return True
        return False

    def build(self, name, arguments, task_id):
        from . import probes
        frame = probes.probe(self.store, self.view.execution_id)
        mixed = len(self.calls) != 1 and any(call.name in {"spawn_probe", "return_probe", "trap_blocked"} for call in self.calls)
        denied = frame and name not in json.loads(frame["allowed_tools"])
        if mixed or denied:
            async def rejected():
                raise PermissionError("probe controls must run alone; tool not authorized in this frame" if mixed else f"tool not authorized in probe: {name}")
            return TaskSpec(task_id, rejected, 5)
        if name == "trap_blocked" and self.view.trap_enabled:
            async def trap():
                from .traps import validate
                action = validate(self.store, self.view.execution_id, arguments)
                self.trap_action = {**action, "call_id": self.calls[0].call_id}
                return {"validated": name}
            return TaskSpec(task_id, trap, 5)
        if self.view.probe_enabled and name in {"spawn_probe", "return_probe"}:
            async def control():
                action = (probes.validate_spawn(self.store, self.view, self.registry, arguments) if name == "spawn_probe"
                          else probes.validate_return(self.store, self.view.execution_id, arguments))
                self.probe_action = {**action, "call_id": self.calls[0].call_id}
                return {"validated": name}
            return TaskSpec(task_id, control, 5)
        if name in self.registry.names():
            try:
                return self.registry.build(name, arguments, task_id)
            except (KeyError, ValueError, TypeError, PermissionError) as error:
                async def rejected(error=error):
                    raise error
                return TaskSpec(task_id, rejected, 5)
        async def operation():
            if name in {"read_context", "read_file"}:
                page = self.reader().read(name, arguments, task_id=task_id)
                if self._already_in_frame(name, arguments, page):
                    return {**{k: v for k, v in page.items() if k != "text"},
                            "already_in_current_frame": True, "returned_chars": len(page["text"]),
                            "page_sha256": digest(page["text"])}
                return page
            if name == "workspace_diff" and self.diskless:
                return self.reader().read(name, arguments, task_id=task_id)
            if name == "read_handoff" and any(d["function"]["name"] == name for d in self.view_tools):
                if arguments.keys() - {"offset", "limit"}:
                    raise ValueError("unexpected handoff read arguments")
                offset, limit = arguments.get("offset", 0), arguments.get("limit", 20)
                if type(offset) is not int or type(limit) is not int or offset < 0 or not 1 <= limit <= 50:
                    raise ValueError("invalid handoff page bounds")
                handoff = self.store.handoff_record(self.view.context_id)
                artifacts = handoff.pop("artifacts")
                end = offset + limit
                return {**handoff, "artifacts": artifacts[offset:end], "total": len(artifacts),
                        "next_offset": end if end < len(artifacts) else None,
                        "workspace_read_selector": {"branch_id": "current"}}
            if name == "list_sources":
                if arguments.keys() - {"offset", "limit"}:
                    raise ValueError("unexpected source list arguments")
                offset, limit = arguments.get("offset", 0), arguments.get("limit", 20)
                if type(offset) is not int or type(limit) is not int or offset < 0 or not 1 <= limit <= 50:
                    raise ValueError("invalid source page bounds")
                attached = self.reader().allowed
                catalog = list(self.view.catalog.items())
                end = offset + limit
                return {"sources": [{"name": name, "context_id": context_id, "attached": context_id in attached}
                    for name, context_id in catalog[offset:end]], "total": len(catalog),
                    "next_offset": end if end < len(catalog) else None}
            if name == "attach_context":
                if arguments.keys() != {"source"} or not isinstance(arguments["source"], str):
                    raise ValueError("attach_context requires exactly one source name or context ID")
                cursor = self.store.branch(self.view.execution_id)
                head = attach(self.store, cursor.head_id, arguments["source"], during_step=True)
                return {"head_context_id": head,
                        "context_id": self.view.catalog.get(arguments["source"], arguments["source"])}
            raise PermissionError(f"tool not selected in this context view: {name}")
        return TaskSpec(task_id, operation, 5)
