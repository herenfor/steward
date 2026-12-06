"""Peripheral ACP server: JSON-RPC, session orchestration and the DS Bot bridge."""
from __future__ import annotations

import asyncio
import base64
import json
import logging
import os
import sys
import tempfile
import threading
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

from agent_runtime.batch import BatchReport, BatchRunner, CommandSpec, TaskSpec

from . import config, loop, snapshots, workflows
from .dag import Store
from .llm import OpenAIStreamClient, Telemetry, VALID_REASONING_EFFORTS, _to_daemon_thread
from .race_apply import apply_tree_delta
from .session import make_usage_sink
from .tools import DEFAULT_SYSTEM_PROMPT, Invocation, Tools, _definition, _opt_str, _req_str

VERSION = "2.0.0"
_MODES = {"read-only": "Read only", "accept-edits": "Workspace", "bypass": "Full access"}
_PERMISSIONS = {"read-only": "read-only", "accept-edits": "workspace-write", "bypass": "full-access"}
_MODE_ALIASES = dict.fromkeys(("plan", "ask", "readonly"), "read-only") | dict.fromkeys(
    ("accept_edits", "acceptEdits"), "accept-edits") | dict.fromkeys(
    ("yolo", "bypassPermissions"), "bypass") | {value: mode for mode, value in _PERMISSIONS.items()}
_EFFORTS = {value: value.title() for value in (
    "none", "minimal", "low", "medium", "high", "xhigh", "max", "ultra")}
_EFFORTS["xhigh"] = "Extra high"
_DSBOT_LIST = "dsbot_list_tools"
_DSBOT_CALL = "dsbot_call_tool"
_DSBOT_NOTE = (
    "Use dsbot_list_tools to discover DS Bot team actions and inspect their schemas.\n"
    "Use dsbot_call_tool with a discovered tool name and its arguments to perform a team action."
)
_DSBOT_DEFINITIONS = (
    _definition(_DSBOT_LIST, "List DS Bot team tools or inspect the schema of a named tool.",
                {"query": {"type": "string"}, "name": {"type": "string"}}, []),
    _definition(_DSBOT_CALL, "Call a DS Bot team tool by name.",
                {"name": {"type": "string"}, "arguments": {"type": "object"}}, ["name"]),
)
_TOOL_KINDS = {"read": "read", "glob": "search", "grep": "search", "edit": "edit",
               "write": "edit", "bash": "execute", _DSBOT_LIST: "fetch", _DSBOT_CALL: "fetch"}
_FAILURE_PREFIXES = ("Error:", "[command timed out", "[command cancelled", "[command failed")
_PERMISSION_TIMEOUT = 600
_PERMISSION_OPTIONS = [
    {"optionId": kind, "name": name, "kind": kind} for kind, name in (
        ("allow_once", "Allow once"), ("allow_always", "Allow for session"), ("reject_once", "Reject"))
]


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


@dataclass(frozen=True)
class _Dsbot:
    url: str
    headers: dict[str, str]

    @classmethod
    def attached(cls, servers: list) -> _Dsbot | None:
        if not isinstance(servers, list):
            raise ValueError("mcpServers must be a list")
        for server in servers:
            if (not isinstance(server, dict) or server.get("name") != "dsbot"
                    or server.get("type", "http") != "http"):
                continue
            url = server.get("url")
            if not isinstance(url, str):
                continue
            endpoint = urlsplit(url)
            if (endpoint.scheme == "http" and endpoint.hostname in {"127.0.0.1", "localhost", "::1"}
                    and endpoint.username is None and not endpoint.fragment):
                headers = {_required_str(header, "name"): _required_str(header, "value")
                           for header in server.get("headers", [])}
                return cls(url, headers)
        return None

    def request(self, method: str, params: dict) -> dict:
        body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode()
        req = Request(self.url, body, self.headers)
        req.add_header("Content-Type", "application/json")
        req.add_header("Accept", "application/json, text/event-stream")
        with build_opener(ProxyHandler({}), _NoRedirect()).open(req, timeout=60) as response:
            ctype = response.headers.get("Content-Type", "").lower()
            if "text/event-stream" in ctype:
                payload = self._read_sse(response)
            else:
                payload = json.load(response)
        if error := payload.get("error"):
            raise ValueError(error.get("message") or "DS Bot RPC failed")
        return payload["result"]

    @staticmethod
    def _read_sse(response) -> dict:
        data_lines: list[str] = []
        for raw_line in response:
            line = raw_line.decode("utf-8", errors="replace").rstrip("\r\n")
            if line.startswith("data:"):
                data_lines.append(line[5:].lstrip())
            elif not line and data_lines:
                frame = json.loads("\n".join(data_lines))
                data_lines.clear()
                if isinstance(frame, dict) and frame.get("id") == 1:
                    return frame
        if data_lines:
            frame = json.loads("\n".join(data_lines))
            if isinstance(frame, dict) and frame.get("id") == 1:
                return frame
        raise ValueError("DS Bot SSE stream ended without a JSON-RPC reply")

    def list_tools(self, query: str | None, name: str | None) -> str:
        tools = self.request("tools/list", {})["tools"]
        if name is not None:
            for tool in tools:
                if tool["name"] == name:
                    return json.dumps(tool, ensure_ascii=False)
            return f"Error: no DS Bot tool named {name!r}"
        lines = []
        for tool in tools:
            description = " ".join((tool.get("description") or "").split())
            if not query or query.casefold() in f"{tool['name']} {description}".casefold():
                lines.append(f"{tool['name']}: {description[:160]}")
        return "\n".join(lines) or "No matching DS Bot tools."

    def call_tool(self, name: str, arguments: dict) -> str:
        result = self.request("tools/call", {"name": name, "arguments": arguments})
        text = "\n".join(block["text"] for block in result.get("content", [])
                         if block.get("type") == "text")
        return f"Error: {text}" if result.get("isError") else text


@dataclass(kw_only=True)
class _PermissionCommand(CommandSpec):
    approve: Callable[[], Awaitable[bool]]

    async def authorize(self) -> CommandSpec | TaskSpec:
        try:
            if await self.approve():
                return self
        except Exception as exc:  # noqa: BLE001 - client RPC errors are tool results
            message = f"Error: {exc}"
        else:
            message = "Error: permission denied by user for bash command"

        async def denied() -> str:
            return message

        return TaskSpec(self.task_id, denied, 1)


class _AcpBatchRunner(BatchRunner):
    async def run(self, specs: list[TaskSpec | CommandSpec]) -> BatchReport:
        # The loop emits tool.started before handing off each exclusive bash call.
        # Authorize before dispatch so BatchRunner owns the command through cleanup.
        return await super().run([
            await spec.authorize() if isinstance(spec, _PermissionCommand) else spec for spec in specs
        ])


class AcpTools(Tools):
    def __init__(self, *, dsbot: _Dsbot | None = None,
                 approve_bash: Callable[[str, dict], Awaitable[bool]] | None = None, **kwargs):
        super().__init__(**kwargs)
        self.dsbot = dsbot
        self.approve_bash = approve_bash

    def _bash_invocation(self, arguments: dict, task_id: str) -> Invocation:
        inner = super()._bash_invocation(arguments, task_id)
        spec = inner.spec
        if self.approve_bash is None or not isinstance(spec, CommandSpec):
            return inner

        call_id = task_id.split(":", 1)[-1]
        gated = _PermissionCommand(task_id, spec.argv, spec.timeout, env=spec.env, grace=spec.grace,
                                   approve=partial(self.approve_bash, call_id, arguments))

        def finish(record) -> str:
            return record.result if isinstance(record.result, str) else inner.finish(record)

        return Invocation(gated, finish)

    def definitions(self) -> list[dict]:
        return super().definitions() + (list(_DSBOT_DEFINITIONS) if self.dsbot else [])

    def invocation(self, name: str, arguments: dict, task_id: str) -> Invocation:
        if self.dsbot is None or name not in (_DSBOT_LIST, _DSBOT_CALL):
            return super().invocation(name, arguments, task_id)
        if not isinstance(arguments, dict):
            raise ValueError("tool arguments must be an object")
        if name == _DSBOT_LIST:
            method = self.dsbot.list_tools
            args = (_opt_str(arguments, "query"), _opt_str(arguments, "name"))
        else:
            method = self.dsbot.call_tool
            payload = arguments.get("arguments")
            if payload is not None and not isinstance(payload, dict):
                raise ValueError("arguments must be an object")
            args = (_req_str(arguments, "name", "name is required"), payload or {})

        async def run() -> str:
            return await _to_daemon_thread(method, *args)

        timeout_sec = 300 if name == _DSBOT_CALL else 15
        return Invocation(TaskSpec(task_id, run, timeout_sec), self._finish_task)


def _required_str(params: dict, key: str) -> str:
    if not isinstance(params, dict):
        raise ValueError("expected an object")
    return _req_str(params, key, f"{key} must be a non-empty string")


def _prompt_image(block: dict) -> dict[str, str]:
    mime_type = block.get("mimeType", block.get("mediaType"))
    if (not isinstance(mime_type, str) or not mime_type.startswith("image/")
            or len(mime_type) == len("image/") or any(c.isspace() or c == ";" for c in mime_type)):
        raise ValueError("image mimeType must be an image media type without parameters")
    data = _required_str(block, "data")
    if len(data) > 20_000_000:
        raise ValueError("image data must be at most 20,000,000 base64 characters")
    base64.b64decode(data, validate=True)
    return {"mime_type": mime_type, "data": data}


def _workspace(value: str) -> Path:
    cwd = Path(value).expanduser().absolute()
    if cwd.is_symlink() or not cwd.is_dir():
        raise ValueError("cwd must be an existing non-symlink directory")
    return cwd.resolve()


def _options(values: dict) -> list[dict]:
    return [{"id": key, "value": key, "name": label} for key, label in values.items()]


@dataclass
class _Session:
    store: Store
    cwd: Path
    entry: dict
    spill: tempfile.TemporaryDirectory
    resolved: dict
    model_key: str
    dsbot: _Dsbot | None
    bash_approved: bool = False
    turn: asyncio.Task | None = None
    turn_request: dict | None = None
    heartbeat: asyncio.TimerHandle | None = None

    @property
    def mode(self) -> str:
        return _MODE_ALIASES[self.resolved["permissions"]]

    @property
    def sid(self) -> str:
        return self.entry["session_id"]

    @property
    def branch_id(self) -> str:
        return self.entry["branch_id"]

    def save(self, **updates) -> None:
        entry = {**self.entry, **updates, "workspace": str(self.cwd),
                 "updated_ms": int(time.time() * 1000)}
        config.update_session_index(self.cwd, entry)
        self.entry = entry

    def flush_live(self, active: bool) -> None:
        try:
            config.write_live_state(self.sid, {
                "owner_pid": os.getpid() if active else None,
                "owner_ns": config.pid_namespace_id() if active else None,
                "owner_token": config.proc_start_token(os.getpid()) if active else None,
                "updated_ms": int(time.time() * 1000),
                "live_unrecorded": active,
            })
        except OSError:
            pass
        if active:
            self.heartbeat = asyncio.get_running_loop().call_later(
                loop.HEARTBEAT_INTERVAL_SECONDS, self.flush_live, True)
        elif self.heartbeat is not None:
            self.heartbeat.cancel()
            self.heartbeat = None

    def interrupt(self) -> None:
        for branch_id in self.store.running_here:
            if self.store.branch(branch_id).state == "RUNNING":
                self.store.set_state(branch_id, "INCOMPLETE")


class _RpcError(ValueError):
    def __init__(self, code: int, message: str):
        super().__init__(message)
        self.code = code


class _Server:
    def __init__(self, args, write):
        self.args = args
        self.write = write
        self.sessions: dict[str, _Session] = {}
        self.pending: dict[str | int, asyncio.Future] = {}
        self.next_permission_id = 0

    async def request_client(self, method: str, params: dict):
        self.next_permission_id += 1
        request_id = f"perm-{self.next_permission_id}"
        future = self.pending[request_id] = asyncio.get_running_loop().create_future()
        try:
            self.write({"jsonrpc": "2.0", "id": request_id, "method": method, "params": params})
            return await future
        finally:
            self.pending.pop(request_id, None)

    async def approve_bash(self, session: _Session, call_id: str, arguments: dict) -> bool:
        if session.bash_approved:
            return True
        try:
            async with asyncio.timeout(_PERMISSION_TIMEOUT):
                result = await self.request_client("session/request_permission", {
                    "sessionId": session.sid,
                    "toolCall": {"toolCallId": call_id, "name": "bash", "title": "bash",
                                 "kind": "execute", "rawInput": arguments},
                    "options": _PERMISSION_OPTIONS,
                })
        except TimeoutError:
            return False
        outcome = result.get("outcome") if isinstance(result, dict) else None
        if session.turn_request is None or not isinstance(outcome, dict) or outcome.get("outcome") != "selected":
            return False
        option = outcome.get("optionId")
        if option == "allow_always":
            session.bash_approved = True
        return option in ("allow_once", "allow_always")

    def update(self, sid: str, update_type: str, **fields) -> None:
        self.write({"jsonrpc": "2.0", "method": "session/update", "params": {
            "sessionId": sid, "update": {"sessionUpdate": update_type, **fields}}})

    def chunk(self, sid: str, kind: str, text: str) -> None:
        if text:
            self.update(sid, kind, content={"type": "text", "text": text})

    def reply(self, request: dict, *, result=None, error=None) -> None:
        if "id" in request:
            fields = {"error": error} if error else {"result": result}
            self.write({"jsonrpc": "2.0", "id": request["id"], **fields})

    def fail(self, request: dict, exc: Exception) -> None:
        if isinstance(exc, _RpcError):
            code = exc.code
        elif isinstance(exc, (ValueError, FileNotFoundError)):
            code = -32602
        else:
            logging.getLogger(__name__).exception("ACP request failed", exc_info=exc)
            self.reply(request, error={"code": -32603, "message": "Internal error"})
            return
        self.reply(request, error={"code": code, "message": str(exc)})

    def open_session(self, params: dict, *, load: bool) -> _Session:
        dsbot = _Dsbot.attached(params.get("mcpServers", []))
        sid = _required_str(params, "sessionId") if load else config.new_session_id()
        path = config.session_db_path(sid)
        if sid in self.sessions:
            raise ValueError("session is already open")
        if load and not path.is_file():
            raise FileNotFoundError(f"session database is missing: {sid}")
        cfg = config.load_config()
        resolved = config.resolve_profile(cfg, self.args.profile, {
            key: vars(self.args)[key] for key in (
                "base_url", "api", "service_tier", "api_key", "model",
                "effort", "max_tokens", "fold_tokens", "permissions")})
        model_key = (resolved["profile"] if resolved["profile"] in cfg.get("profiles", {})
                     and resolved["model"] == cfg["profiles"][resolved["profile"]].get("model")
                     else resolved["model"] or resolved["profile"])
        cwd = _workspace(_required_str(params, "cwd")) if not load or "cwd" in params else None
        store = Store(path)
        store.__enter__()
        try:
            if load:
                entry = self.resume_entry(store, sid)
                branch = store.branch(entry["branch_id"])
                cwd = cwd or _workspace(entry.get("workspace") or str(branch.workspace))
                if cwd != branch.workspace:
                    fork = store.fork_in_place(branch.head_id, cwd, source_branch=branch.branch_id)
                    entry = {**entry, "branch_id": fork}
                elif branch.state == "RUNNING":
                    store.set_state(branch.branch_id, "INCOMPLETE")
            else:
                guide = config.load_workspace_guide(cwd, enabled=not self.args.no_guide)
                prompt = "\n\n".join(part for part in (
                    DEFAULT_SYSTEM_PROMPT, guide, _DSBOT_NOTE if dsbot else "") if part)
                branch = store.branch(store.create_root(cwd, prompt))
                entry = {"session_id": sid, "branch_id": branch.branch_id,
                         "base_node": branch.head_id, "base_tree": branch.tree_id}
            with_spill = tempfile.TemporaryDirectory(prefix="steward-acp-")
            try:
                session = _Session(store, cwd, entry, with_spill, resolved, model_key, dsbot)
                session.save()
            except BaseException:
                with_spill.cleanup()
                raise
        except BaseException:
            store.close()
            raise
        self.sessions[sid] = session
        return session

    @staticmethod
    def resume_entry(store: Store, sid: str) -> dict:
        matches = [entry for entry in config.load_index().values()
                   if isinstance(entry, dict) and entry.get("session_id") == sid]
        if matches:
            return max(reversed(matches), key=lambda entry: entry["updated_ms"])
        # The CLI index keeps only the latest session for each workspace.
        for branch in reversed(store.branches()):
            if branch.workspace is not None:
                chain = store.raw_chain(branch.branch_id)
                for parent, node in reversed(list(zip(chain, chain[1:]))):
                    if any(message["role"] == "user" for message in node["messages"]):
                        break
                else:
                    parent = node = chain[0]
                return {"session_id": sid, "branch_id": branch.branch_id,
                        "base_node": parent["id"], "base_tree": node["tree_id"]}
        raise ValueError("session has no workspace branch")

    def session(self, params: dict) -> _Session:
        sid = _required_str(params, "sessionId")
        if sid not in self.sessions:
            raise ValueError(f"session is not open: {sid}")
        return self.sessions[sid]

    def configuration(self, session: _Session) -> dict:
        models = {name: name for name in config.load_config().get("profiles", {})}
        models.setdefault(session.model_key, session.model_key)
        return {
            "sessionId": session.sid,
            "modes": {"currentModeId": session.mode, "availableModes": [
                {"id": key, "name": label} for key, label in _MODES.items()]},
            "models": {"currentModelId": session.model_key, "availableModels": [
                {"modelId": key, "name": label} for key, label in models.items()]},
            "configOptions": [
                {"id": key, "category": key, "name": name, "type": "select",
                 "currentValue": current, "options": _options(values)}
                for key, name, current, values in (
                    ("mode", "Mode", session.mode, _MODES),
                    ("model", "Model", session.model_key, models),
                    ("thought_level", "Thinking", session.resolved["reasoning_effort"] or "none", _EFFORTS))],
        }

    def configure(self, session: _Session, key: str, value: str) -> dict:
        if session.turn is not None:
            raise ValueError("a prompt is already in progress")
        if key == "mode":
            mode = _MODE_ALIASES.get(value, value)
            if mode not in _MODES:
                raise ValueError(f"unknown mode: {value}")
            session.resolved["permissions"] = _PERMISSIONS[mode]
            if mode != "accept-edits":
                session.bash_approved = False
        elif key == "model":
            cfg = config.load_config()
            if value in cfg.get("profiles", {}):
                resolved = config.resolve_profile(cfg, value)
                for field in ("profile", "base_url", "api", "service_tier",
                              "api_key", "model", "fold_tokens"):
                    session.resolved[field] = resolved[field]
            else:
                session.resolved["model"] = value
            session.model_key = value
        elif key == "thought_level":
            effort = None if value in ("off", "none") else value
            if effort is not None and effort not in VALID_REASONING_EFFORTS:
                raise ValueError(f"invalid reasoning effort: {value}")
            session.resolved["reasoning_effort"] = effort
        else:
            raise ValueError(f"unknown config option: {key}")
        return {"configOptions": self.configuration(session)["configOptions"]}

    def replay_history(self, session: _Session) -> None:
        kinds = {"user": "user_message_chunk", "assistant": "agent_message_chunk"}
        for node in session.store.raw_chain(session.branch_id):
            for message in node["messages"]:
                role = message["role"]
                kind = kinds.get(role)
                content = message.get("content")
                if kind and isinstance(content, str):
                    self.chunk(session.sid, kind, content)
                if role == "user":
                    for image in message.get("images", ()):
                        self.update(session.sid, "user_message_chunk", content={
                            "type": "image", "mimeType": image["mime_type"], "data": image["data"]})

    def compaction(self, sid: str) -> None:
        self.update(sid, "compaction_update", status="started")
        self.update(sid, "compaction_update", status="completed")

    def event(self, sid: str, event: dict) -> None:
        if event["type"] == "tool.started":
            name = event["name"]
            meta = {"_meta": {"mcpServer": "dsbot"}} if name.startswith("dsbot_") else {}
            self.update(sid, "tool_call", toolCallId=event["call_id"], name=name, title=name,
                        kind=_TOOL_KINDS.get(name, "other"), status="in_progress",
                        rawInput=event["arguments"], **meta)
        elif event["type"] == "tool.finished":
            status = "failed" if event["preview"].startswith(_FAILURE_PREFIXES) else "completed"
            self.update(sid, "tool_call_update", toolCallId=event["call_id"], status=status)
        elif event["type"] == "step.committed" and event["folded"]:
            self.compaction(sid)

    def undo(self, session: _Session) -> str:
        if session.mode == "read-only":
            raise ValueError("!undo requires a writable mode")
        store, branch_id = session.store, session.branch_id
        target, target_tree = session.entry["base_node"], session.entry["base_tree"]
        branch = store.branch(branch_id)
        if target == branch.head_id:
            return "No turn to undo."

        def publish(merged: str) -> None:
            new_id = store.fork_in_place(target, session.cwd, source_branch=branch_id,
                                         system_prompt=branch.system_prompt, tree_id=merged)
            session.save(branch_id=new_id, base_node=store.branch(new_id).head_id,
                         base_tree=merged, undo_tree=None)

        current_tree = session.entry.get("undo_tree") or branch.tree_id
        apply_tree_delta(store.db, session.cwd, current_tree, target_tree, publish)
        return f"Undid to {target}; active branch {session.branch_id}."

    async def prompt(self, session: _Session, text: str, images: list[dict[str, str]]) -> dict:
        sid, store, branch_id = session.sid, session.store, session.branch_id
        branch = store.branch(branch_id)
        response = {"stopReason": "end_turn"}
        command = text.strip() if not images else ""
        if command == "/compact":
            if loop._maybe_fold(store, branch_id, branch.head_id, branch.tree_id, DEFAULT_SYSTEM_PROMPT):
                self.compaction(sid)
            else:
                self.chunk(sid, "agent_message_chunk", "Nothing to compact.")
            return response
        if command == "!undo":
            self.chunk(sid, "agent_message_chunk", self.undo(session))
            return response

        started = time.monotonic()
        resolved = session.resolved
        telemetry = Telemetry(on_record=make_usage_sink(
            sid, session.cwd, resolved, main_branch_id=None if command == "!review" else branch_id))
        active = threading.Event()
        active.set()
        event_loop = asyncio.get_running_loop()
        streamed: dict[int, list[str]] = {}

        def emit_delta(kind: str, piece: str, attempt: int) -> None:
            if not active.is_set() or session.turn_request is None:
                return
            if kind == "reasoning":
                self.chunk(sid, "agent_thought_chunk", piece)
            elif kind == "text" and command != "!review":
                streamed.setdefault(attempt, []).append(piece)
                self.chunk(sid, "agent_message_chunk", piece)

        def on_delta(kind: str, piece: str) -> None:
            # The HTTP worker can outlive a cancelled turn.
            if active.is_set():
                event_loop.call_soon_threadsafe(emit_delta, kind, piece, len(telemetry.attempts))

        model = OpenAIStreamClient(
            resolved["base_url"], resolved["model"], api=resolved["api"],
            service_tier=resolved["service_tier"], api_key=resolved["api_key"],
            reasoning_effort=resolved["reasoning_effort"], max_tokens=resolved["max_tokens"],
            fold_tokens=resolved["fold_tokens"], telemetry=telemetry, on_delta=on_delta)
        runner = _AcpBatchRunner(4)
        try:
            if command == "!review":
                task = next((message["content"] for node in reversed(store.raw_chain(branch_id))
                             for message in node["messages"] if message["role"] == "user"),
                            "") or "Review the current workspace changes."
                result = await workflows.blind_review(
                    store, branch.head_id, task, model, runner, baseline_tree=session.entry["base_tree"],
                    spill_dir=session.spill.name, max_steps=min(self.args.max_steps, workflows.DEFAULT_REVIEW_MAX_STEPS))
                message = f"{result.verdict}: {result.reason}"
            else:
                result = await self.run_turn(session, text, images, branch, model, runner)
                message = result.text
                for index, parts in streamed.items():
                    streamed_text = "".join(parts).strip()
                    if telemetry.attempts[index].ok and message.strip() in (
                            streamed_text, loop._split_lease_status(streamed_text)[0].strip()):
                        message = ""
                        break
                if result.error:
                    message += ("\n\n" if result.text else "") + f"Error: {result.error}"
        finally:
            active.clear()
        self.chunk(sid, "agent_message_chunk", message)
        if telemetry.records:
            last = telemetry.records[-1]
            if used := last.prompt_tokens + last.completion_tokens:
                self.update(sid, "usage_update", used=used)
        summary = telemetry.summary()
        session.save()
        config.append_run({"session_id": sid, "branch_id": branch_id, "cwd": str(session.cwd),
                           "model": resolved["model"], "reasoning_effort": resolved["reasoning_effort"],
                           "state": result.state, "steps": result.steps, "error": result.error,
                           "elapsed_ms": (time.monotonic() - started) * 1000, "telemetry": summary})
        return {**response, "usage": {
            "inputTokens": summary["prompt_tokens"], "outputTokens": summary["completion_tokens"],
            "cachedReadTokens": summary["cached_tokens"], "thoughtTokens": summary["reasoning_tokens"],
            "calls": summary["requests"],
        }}

    async def run_turn(self, session: _Session, text: str, images: list[dict[str, str]], branch, model, runner):
        store, branch_id = session.store, session.branch_id
        read_only = session.mode == "read-only"
        tree = snapshots.capture(store.db, session.cwd, base_tree_id=branch.tree_id,
                                 protected=snapshots.database_files(store.db))
        if read_only:
            # Observing a user's dirty files must not make them eligible for undo.
            if tree != branch.tree_id and not session.entry.get("undo_tree"):
                session.save(undo_tree=branch.tree_id)
        else:
            session.save(base_node=branch.head_id, base_tree=tree, undo_tree=None)
            store.clear_verification(branch_id)
        store.append_user(branch_id, text, tree_id=tree, images=images)
        approve_bash = partial(self.approve_bash, session) if session.mode == "accept-edits" else None
        tools = AcpTools(db=store.db, workspace=None if read_only else session.cwd, tree_id=tree, spill_dir=session.spill.name,
                         permissions=session.resolved["permissions"], verification_commands=session.resolved["verification_commands"],
                         dsbot=session.dsbot, approve_bash=approve_bash)
        return await loop.run_branch(store, branch_id, model, tools, runner, baseline_tree=tree,
                                     max_steps=self.args.max_steps,
                                     on_event=lambda event: self.event(session.sid, event))

    def start_prompt(self, session: _Session, request: dict, blocks: list) -> None:
        if session.turn is not None:
            raise ValueError("a prompt is already in progress")
        if not isinstance(blocks, list):
            raise ValueError("prompt must be a list of content blocks")
        text_parts = []
        images = []
        for block in blocks:
            if not isinstance(block, dict):
                continue
            if block.get("type") == "text":
                text_parts.append(_opt_str(block, "text", ""))
            elif block.get("type") == "image":
                images.append(_prompt_image(block))
        text = "\n".join(text_parts)
        if not text.strip():
            text = "" if images else "[Unsupported non-text prompt content]" if blocks else "[Empty prompt]"
        session.turn_request = request
        session.flush_live(True)
        session.turn = asyncio.create_task(self.prompt(session, text, images))
        session.turn.add_done_callback(lambda task: self.finish_prompt(session, task))

    def finish_prompt(self, session: _Session, task: asyncio.Task) -> None:
        request = session.turn_request
        session.turn = session.turn_request = None
        if task.cancelled():
            session.interrupt()
        session.store.running_here.clear()
        session.flush_live(False)
        try:
            result = task.result() if not task.cancelled() else {"stopReason": "cancelled"}
        except Exception as exc:
            self.fail(request or {}, exc)
        else:
            if request is not None:
                self.reply(request, result=result)

    def cancel(self, session: _Session) -> None:
        task = session.turn
        if task is not None and not task.cancelling() and task.cancel():
            session.interrupt()
            self.reply(session.turn_request, result={"stopReason": "cancelled"})
            session.turn_request = None

    async def close(self, session: _Session) -> None:
        try:
            self.cancel(session)
            if session.turn is not None:
                await asyncio.wait((session.turn,))
        finally:
            del self.sessions[session.sid]
            try:
                session.store.close()
            finally:
                session.spill.cleanup()

    async def dispatch(self, request: dict) -> None:
        if (not isinstance(request, dict) or request.get("jsonrpc") != "2.0"
                or type(request.get("id")) not in (str, int, float, type(None))):
            self.fail({"id": None}, _RpcError(-32600, "Invalid request"))
            return
        if "method" not in request and "id" in request:
            future = self.pending.pop(request["id"], None)
            if future is not None:
                if not future.done():
                    if "error" in request:
                        future.set_exception(ValueError(f"Client RPC failed: {request['error']}"))
                    else:
                        future.set_result(request.get("result"))
                return
            if "result" in request or "error" in request:
                return  # A reply can arrive after its prompt was cancelled.
        if not isinstance(request.get("method"), str):
            self.fail({"id": None}, _RpcError(-32600, "Invalid request"))
            return
        method, params = request["method"], request.get("params", {})
        opened = None
        try:
            if not isinstance(params, dict):
                raise ValueError("params must be an object")
            if method == "initialize":
                result = {"protocolVersion": 1, "agentInfo": {"name": "steward", "version": VERSION},
                          "agentCapabilities": {"loadSession": True,
                                                "mcpCapabilities": {"http": True, "sse": False},
                                                "sessionCapabilities": {"close": {}},
                                                "promptCapabilities": {"image": True}}}
            elif method in ("session/new", "session/load"):
                opened = self.open_session(params, load=method == "session/load")
                result = self.configuration(opened)
                if method == "session/load":
                    self.replay_history(opened)
            elif method in ("session/prompt", "session/cancel", "session/close",
                            "session/set_config_option", "session/set_mode", "session/set_model"):
                session = self.session(params)
                result = {}
                if method == "session/prompt":
                    self.start_prompt(session, request, params.get("prompt"))
                    return
                if method == "session/cancel":
                    self.cancel(session)
                elif method == "session/close":
                    await self.close(session)
                elif method == "session/set_config_option":
                    result = self.configure(session, _required_str(params, "configId"),
                                            _required_str(params, "value"))
                elif method == "session/set_mode":
                    self.configure(session, "mode", _required_str(params, "modeId"))
                else:
                    self.configure(session, "model", _required_str(params, "modelId"))
            else:
                raise _RpcError(-32601, "Method not found")
        except Exception as exc:
            self.fail(request, exc)
            return
        self.reply(request, result=result)
        if opened is not None:
            self.update(opened.sid, "available_commands_update", availableCommands=[
                {"name": "compact", "description": "Fold older context"}])


async def run_acp_stdio(args, *, read_line=None, stdout=None) -> int:
    """Serve newline-delimited UTF-8 JSON. Only the event loop writes to stdout."""
    if read_line is None:
        stdin_fd = sys.stdin.fileno()
        pending = bytearray()

        async def read_line():
            # Read the fd, not a buffered stream whose lock could be held at shutdown.
            while (end := pending.find(b"\n")) < 0:
                chunk = await _to_daemon_thread(os.read, stdin_fd, 65536)
                if not chunk:
                    line = bytes(pending)
                    pending.clear()
                    return line
                pending.extend(chunk)
            line = bytes(pending[:end + 1])
            del pending[:end + 1]
            return line

    if stdout is None:
        stdout = sys.stdout.buffer

    def write(message: dict) -> None:
        stdout.write((json.dumps(message, separators=(",", ":")) + "\n").encode("utf-8"))
        stdout.flush()

    server = _Server(args, write)
    try:
        while line := await read_line():
            try:
                request = json.loads(line.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                server.fail({"id": None}, _RpcError(-32700, "Parse error"))
            else:
                await server.dispatch(request)
    finally:
        await asyncio.gather(*(server.close(session) for session in list(server.sessions.values())))
    return 0
