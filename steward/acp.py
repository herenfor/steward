"""Peripheral ACP server: JSON-RPC, session orchestration and the DS Bot bridge."""
from __future__ import annotations

import asyncio
import base64
import json
import logging
import os
import sys
import threading
import time
from collections.abc import Awaitable, Callable
from contextlib import ExitStack, closing
from dataclasses import dataclass, field
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

from agent_runtime.batch import BatchReport, CommandSpec, TaskSpec

from . import __version__, config, context, llm, loop, mcp, packs, reap, session as lifecycle, snapshots, workflows, worldline
from .dag import Store, VerificationContract
from .llm import OpenAIStreamClient, Telemetry, _ACTIVE_BRANCH, _to_daemon_thread
from .paths import ExecutionPolicy
from .tools import DEFAULT_SYSTEM_PROMPT, Invocation, _definition, _opt_str, _req_str

VERSION = __version__
_MODES = {"read-only": "Read only", "accept-edits": "Workspace", "bypass": "Full access"}
_PERMISSIONS = {"read-only": "read-only", "accept-edits": "workspace-write", "bypass": "full-access"}
_MODE_ALIASES = dict.fromkeys(("plan", "ask", "readonly"), "read-only") | dict.fromkeys(
    ("accept_edits", "acceptEdits"), "accept-edits") | dict.fromkeys(
    ("yolo", "bypassPermissions"), "bypass") | {value: mode for mode, value in _PERMISSIONS.items()}
_DSBOT_LIST = "dsbot_list_tools"
_DSBOT_CALL = "dsbot_call_tool"
_METHODS = [f"_steward/{name}" for name in ("status", "contract", "undo", "review", "race", "reap")]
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
               "write": "edit", "bash": "execute", _DSBOT_LIST: "fetch", _DSBOT_CALL: "fetch",
               mcp.MCP_LIST: "fetch", mcp.MCP_CALL: "fetch"}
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


class _AcpBatchRunner(reap.TrackedBatchRunner):
    async def run(self, specs: list[TaskSpec | CommandSpec]) -> BatchReport:
        # The loop emits tool.started before handing off each exclusive bash call.
        # Authorize before dispatch so BatchRunner owns the command through cleanup.
        return await super().run([
            await spec.authorize() if isinstance(spec, _PermissionCommand) else spec for spec in specs
        ])


class AcpTools(mcp.McpTools):
    def __init__(self, *, dsbot: _Dsbot | None = None, trunk_only_dsbot=False,
                 approve_bash: Callable[[str, dict], Awaitable[bool]] | None = None, **kwargs):
        super().__init__(**kwargs)
        self.dsbot = dsbot
        self.trunk_only_dsbot = trunk_only_dsbot
        self.approve_bash = approve_bash

    def _bash_invocation(self, arguments: dict, task_id: str) -> Invocation:
        inner = super()._bash_invocation(arguments, task_id)
        spec = inner.spec
        if self.approve_bash is None or not isinstance(spec, CommandSpec):
            return inner

        call_id = task_id if self.trunk_only_dsbot else task_id.split(":", 1)[-1]
        gated = _PermissionCommand(task_id, spec.argv, spec.timeout, env=spec.env, grace=spec.grace,
                                   resources=spec.resources,
                                   approve=partial(self.approve_bash, call_id, arguments))

        def finish(record) -> str:
            return record.result if isinstance(record.result, str) else inner.finish(record)

        return Invocation(gated, finish)

    def definitions(self) -> list[dict]:
        definitions = super().definitions()
        if self.dsbot and self._wire_definitions is None:
            definitions.extend(_DSBOT_DEFINITIONS)
        return definitions

    def invocation(self, name: str, arguments: dict, task_id: str) -> Invocation:
        if self.read_only_probe or self.dsbot is None or name not in (_DSBOT_LIST, _DSBOT_CALL):
            return super().invocation(name, arguments, task_id)
        if self.trunk_only_dsbot:
            return self._error_invocation(task_id, 'Error: dsbot team tools are trunk-only; complete workspace '
                                          'changes here and defer team actions to trunk.')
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


def _model_key(profile: str, mid: str, pcfg: dict, fallback: str) -> str:
    if models := config.profile_models(pcfg):
        if mid in models:
            return f"{profile}/{mid}"
    elif mid == pcfg.get("model"):
        return profile
    return fallback


def _object(params: dict, key: str) -> dict:
    value = params.get(key, {})
    if not isinstance(value, dict):
        raise ValueError(f"{key} must be an object")
    return value


def _flag(params, key, default):
    value = params.get(key, default)
    if type(value) is not bool:
        raise ValueError(f"{key} must be a boolean")
    return value


def _integer(params, key, default, minimum):
    value = params.get(key, default)
    if type(value) is not int or value < minimum:
        raise ValueError(f"{key} must be an integer >= {minimum}")
    return value


def _session_path(sid: str) -> tuple[Path, str | None]:
    path = config.session_db_path(sid)
    if not all(sid.split(".")):
        raise ValueError("invalid session id")
    if path.is_file():
        return path, None
    root, _, branch = sid.partition(".")
    if branch and (path := config.session_db_path(root)).is_file():
        return path, branch
    raise FileNotFoundError(f"session database is missing: {sid}")


def _ancestor(store, branch_id, params):
    target = _required_str(params, "nodeId")
    for node in store.raw_chain(branch_id):
        if node["id"] == target:
            return node
    raise ValueError("nodeId is not in the source branch")


def _title(store, branch_id):
    for node in store.raw_chain(branch_id):
        for msg in node["messages"]:
            if msg["role"] == "user" and context.is_genuine_user_task(msg.get("content")):
                return " ".join(msg["content"].strip().splitlines()[0].split())[:80]
    return None


def _iso(ms):
    return datetime.fromtimestamp(ms / 1000, UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _usage(summary):
    return {"inputTokens": summary["prompt_tokens"], "outputTokens": summary["completion_tokens"],
            "cachedReadTokens": summary["cached_tokens"], "thoughtTokens": summary["reasoning_tokens"],
            "calls": summary["requests"]}


@dataclass
class _Session:
    store: Store
    cwd: Path
    entry: dict
    spill: Path
    resolved: dict
    model_key: str
    allowed_efforts: tuple[str, ...]
    dsbot: _Dsbot | None
    policy: ExecutionPolicy | None = None
    pack_checks: tuple[str, ...] = ()
    checks_cleared: bool = False
    cli_api: str | None = None
    bash_approved: bool = False
    mcp_bus: mcp.McpBus | None = None
    mcp_approved: set[str] = field(default_factory=set)
    permission_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    turn: asyncio.Task | None = None
    preempting: bool = False
    steerable: bool = False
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
        if not entry.get("title") or "branch_id" in updates:
            entry["title"] = _title(self.store, entry["branch_id"])
        config.update_session_index(self.cwd, entry)
        self.entry = entry

    def idle(self) -> None:
        if self.turn is not None:
            raise ValueError("an operation is already in progress")

    def writable(self) -> None:
        if self.mode == "read-only":
            raise ValueError("operation requires a writable mode")

    def model(self, *, main: bool) -> OpenAIStreamClient:
        telemetry = Telemetry(on_record=lifecycle.make_usage_sink(
            self.sid, self.cwd, self.resolved, main_branch_id=self.branch_id if main else None))
        return lifecycle.make_model(self.resolved, telemetry)  # Shares the CLI's OAuth bearer slot.

    def flush_live(self, active: bool) -> None:
        reap.update_live_state(self.sid, lambda state: state.update(
            owner_pid=os.getpid() if active else None, owner_ns=config.pid_namespace_id() if active else None,
            owner_token=config.proc_start_token(os.getpid()) if active else None,
            updated_ms=int(time.time() * 1000), live_unrecorded=active))
        if active:
            self.heartbeat = asyncio.get_running_loop().call_later(
                loop.HEARTBEAT_INTERVAL_SECONDS, self.flush_live, True)
        elif self.heartbeat is not None:
            self.heartbeat.cancel()
            self.heartbeat = None

    def interrupt(self) -> list[str]:
        recovered: list[str] = []
        for branch_id in list(self.store.running_here):
            try:
                if self.store.branch(branch_id).state == "RUNNING":
                    self.store.set_state(branch_id, "INCOMPLETE")
                    recovered.append(branch_id)
            except Exception:
                pass
        return recovered


class _RpcError(ValueError):
    def __init__(self, code: int, message: str):
        super().__init__(message)
        self.code = code


class _Server:
    def __init__(self, args, write, *, policy=None, tools_factory=None):
        self.args = args
        self.policy = policy or ExecutionPolicy()
        self.tools_factory = tools_factory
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
        async with session.permission_lock:
            return await self._request_bash(session, call_id, arguments)

    async def _request_bash(self, session, call_id, arguments):
        if session.bash_approved:
            return True
        option = await self._permission_option(session, {"toolCallId": call_id, "name": "bash", "title": "bash",
                                                         "kind": "execute", "rawInput": arguments})
        if option == "allow_always":
            session.bash_approved = True
        return option in ("allow_once", "allow_always")

    async def approve_mcp(self, session: _Session, call_id: str, server: str, arguments: dict) -> bool:
        async with session.permission_lock:
            if server in session.mcp_approved:
                return True
            option = await self._permission_option(session, {
                "toolCallId": call_id, "name": mcp.MCP_CALL, "title": f"mcp:{server}/{arguments['tool']}",
                "kind": "fetch", "rawInput": arguments, "_meta": {"mcpServer": server},
            })
            if option == "allow_always":
                session.mcp_approved.add(server)
            return option in ("allow_once", "allow_always")

    async def _permission_option(self, session, tool_call):
        try:
            async with asyncio.timeout(_PERMISSION_TIMEOUT):
                result = await self.request_client("session/request_permission", {
                    "sessionId": session.sid, "toolCall": tool_call, "options": _PERMISSION_OPTIONS,
                })
        except TimeoutError:
            return None
        outcome = result.get("outcome") if isinstance(result, dict) else None
        if session.turn_request is None or not isinstance(outcome, dict) or outcome.get("outcome") != "selected":
            return None
        return outcome.get("optionId")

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
        elif isinstance(exc, (ValueError, KeyError, FileNotFoundError)):
            code = -32602
        else:
            logging.getLogger(__name__).exception("ACP request failed", exc_info=exc)
            self.reply(request, error={"code": -32603, "message": "Internal error"})
            return
        self.reply(request, error={"code": code, "message": str(exc)})

    def _resolve_policy(self, resolved, cwd, spill_dir, read_dirs, pack_dirs):
        policy, checks = packs.resolve_execution_policy(
            explicit_read_dirs=(*self.policy.read_roots, *read_dirs), explicit_packs=pack_dirs,
            workspace=cwd, spill_dir=spill_dir,
            ambient_read_dirs=(*resolved["read_dirs"], *(self.args.read_dirs or ())),
            ambient_packs=(*resolved["packs"], *(self.args.packs or ())))
        # The aggregate mount paragraph replaces any server-only mount list.
        notes = tuple(n for n in self.policy.context_notes if not n.startswith(packs.MOUNT_NOTE_PREFIX))
        return ExecutionPolicy(policy.read_roots, tuple(dict.fromkeys(self.policy.path_prepend + policy.path_prepend)),
                               self.policy.env, policy.context_notes + notes), checks

    def open_session(self, params: dict, method: str) -> tuple[_Session, dict]:
        servers = params.get("mcpServers", [])
        dsbot = _Dsbot.attached(servers)
        mcp_specs = mcp.parse_acp_servers(servers)
        new, fork = method == "session/new", method == "session/fork"
        sid = config.new_session_id() if new else _required_str(params, "sessionId")
        path, explicit = (config.session_db_path(sid), None) if new else _session_path(sid)
        source = self.sessions.get(sid)
        if source and not fork:
            raise ValueError("session is already open")
        cfg = config.load_config()
        resolved = config.resolve_profile(cfg, self.args.profile, {
            key: getattr(self.args, key, None) for key in (
                "base_url", "api", "service_tier", "api_key", "model",
                "effort", "max_tokens", "fold_tokens", "permissions", *config.TIMEOUT_FIELDS)})
        profile, mid = resolved["profile"], resolved["model"]
        pcfg = cfg["profiles"].get(profile, {})
        model_key = _model_key(profile, mid, pcfg, mid or profile)
        allowed = config.model_efforts(mid, pcfg, self.args.effort)
        resolved["reasoning_effort"] = config.converge_effort(resolved["reasoning_effort"], allowed)
        extra = {}
        meta = _object(_object(params, "_meta"), "steward")
        dirs, pack_dirs = config.path_list(meta, "readDirs"), config.path_list(meta, "packs")
        with ExitStack() as stack:
            if new:
                cwd = _workspace(_required_str(params, "cwd"))
            else:
                store = stack.enter_context(Store(path))
                entry = source.entry if source else lifecycle.resume_entry(store, sid, explicit)
                branch = store.branch(entry["branch_id"])
                cwd = Path(_required_str(params, "cwd")).expanduser().absolute() if "cwd" in params else branch.workspace
            checks_cleared = False
            if fork and source:
                policy, pack_checks, checks_cleared = source.policy, source.pack_checks, source.checks_cleared
                if source.resolved["checks_configured"]:
                    resolved.update(checks_configured=True, verification_commands=source.resolved["verification_commands"])
            else:
                policy, pack_checks = self._resolve_policy(resolved, branch.workspace if fork else cwd, config.session_spill_dir(sid),
                                                           () if fork else dirs, () if fork else pack_dirs)
            packs.apply_pack_checks(resolved, pack_checks)
            if new:
                guide = config.load_workspace_guide(cwd, enabled=not self.args.no_guide)
                prompt = "\n\n".join(part for part in (
                    DEFAULT_SYSTEM_PROMPT, guide, _DSBOT_NOTE if dsbot else "", mcp.MCP_NOTE if mcp_specs else "") if part)
                store = stack.enter_context(Store(path))
                branch = store.branch(store.create_root(cwd, prompt))
            elif fork:
                policy.validate_workspace(cwd)
                target = _ancestor(store, branch.branch_id, meta)["id"] if "nodeId" in meta else branch.head_id
                if cwd.is_symlink() or (cwd.exists() and not cwd.is_dir()):
                    raise ValueError("fork cwd must be a non-symlink directory")
                create = store.fork_in_place if cwd.exists() and any(cwd.iterdir()) else store.fork
                fork_id = create(target, cwd, source_branch=branch.branch_id, system_prompt=branch.system_prompt,
                                 carry_history=_flag(meta, "carryHistory", True))
                extra = {"_meta": {"steward": {"branchId": fork_id, "parentSessionId": sid, "fromNodeId": target}}}
                sid = f"{sid.partition('.')[0]}.{fork_id}"
                branch = store.branch(fork_id)
                cwd = branch.workspace
            else:
                cwd = _workspace(str(cwd))
                if cwd != branch.workspace:
                    branch_id = store.fork_in_place(branch.head_id, cwd, source_branch=branch.branch_id)
                    entry = {**entry, "branch_id": branch_id}
                elif any((s.branch_id == branch.branch_id or branch.branch_id in s.store.running_here)
                         and path.samefile(s.store.path) for s in self.sessions.values()):
                    raise ValueError("session branch is already open")
                elif branch.state == "RUNNING":
                    store.set_state(branch.branch_id, "INCOMPLETE")
            if new or fork:
                entry = {"session_id": sid, "branch_id": branch.branch_id,
                         "base_node": branch.head_id, "base_tree": branch.tree_id}
            bus = stack.enter_context(mcp.McpBus(mcp_specs, session_id=sid)) if mcp_specs else None
            session = _Session(store, cwd, entry, config.session_spill_dir(sid), resolved, model_key, allowed, dsbot,
                               policy=policy, pack_checks=pack_checks, checks_cleared=checks_cleared,
                               cli_api=resolved["api"] if self.args.api else None, mcp_bus=bus)
            session.save()
            stack.pop_all()
        self.sessions[sid] = session
        return session, extra

    def list_sessions(self, params: dict) -> dict:
        cwd = Path(_required_str(params, "cwd")).expanduser().resolve() if "cwd" in params else None
        cursor = params.get("cursor", 0)
        if not ((type(cursor) is int and cursor >= 0) or
                (isinstance(cursor, str) and cursor.isascii() and cursor.isdecimal())):
            raise ValueError("cursor must be a non-negative offset")
        offset = int(cursor)
        index = config.load_index()
        ids = set(self.sessions) | {e["session_id"] for e in index.values() if isinstance(e, dict) and "session_id" in e}
        ids.update(path.stem for path in config.sessions_dir().glob("*.db"))
        rows = []
        for sid in ids:
            with ExitStack() as stack:
                if session := self.sessions.get(sid):
                    store, entry = session.store, session.entry
                else:
                    try:
                        path, explicit = _session_path(sid)
                        store = stack.enter_context(Store(path))
                        entry = lifecycle.resume_entry(store, sid, explicit, index)
                    except FileNotFoundError:
                        continue
                branch = store.branch(entry["branch_id"])
                if cwd is not None and branch.workspace != cwd:
                    continue
                title = entry["title"] if "title" in entry else _title(store, branch.branch_id)
                ms = entry["updated_ms"]
                rows.append((ms, sid, {"sessionId": sid, "cwd": str(branch.workspace), "updatedAt": _iso(ms),
                                       **({"title": title} if title else {}),
                                       "_meta": {"steward": {"branchId": branch.branch_id, "state": branch.state}}}))
        rows.sort(reverse=True)
        end = offset + 50
        return {"sessions": [info for _, _, info in rows[offset:end]],
                **({"nextCursor": str(end)} if end < len(rows) else {})}

    def info_update(self, session):
        title = session.entry.get("title")
        self.update(session.sid, "session_info_update", updatedAt=_iso(session.entry["updated_ms"]),
                    **({"title": title} if title else {}))

    def session(self, params: dict) -> _Session:
        sid = _required_str(params, "sessionId")
        if sid not in self.sessions:
            raise ValueError(f"session is not open: {sid}")
        return self.sessions[sid]

    def configuration(self, session: _Session) -> dict:
        catalog = {m["id"]: m for m in config.model_catalog(config.load_config())}
        active = catalog.setdefault(session.model_key, {"id": session.model_key, "name": session.model_key})
        active["efforts"] = session.allowed_efforts
        models = {key: m["name"] for key, m in catalog.items()}
        levels = {e: config.EFFORT_LABELS[e] for e in session.allowed_efforts}
        return {
            "sessionId": session.sid,
            "modes": {"currentModeId": session.mode, "availableModes": [
                {"id": key, "name": label} for key, label in _MODES.items()]},
            "models": {"currentModelId": session.model_key, "availableModels": [
                {"modelId": m["id"], "name": m["name"], "_meta": {"reasoningEfforts": [
                    {"id": e, "name": config.EFFORT_LABELS[e]} for e in m["efforts"]]}} for m in catalog.values()]},
            "configOptions": [
                {"id": key, "category": key, "name": name, "type": "select",
                 "currentValue": current, "options": _options(values)}
                for key, name, current, values in (
                    ("mode", "Mode", session.mode, _MODES),
                    ("model", "Model", session.model_key, models),
                    ("thought_level", "Thinking", session.resolved["reasoning_effort"] or "none", levels))],
        }

    def _switch_model(self, session: _Session, value: str) -> None:
        cfg = config.load_config()
        pool, mid = config.parse_model_selector(cfg, value)
        profile = pool or session.resolved["profile"]
        pcfg = cfg["profiles"].get(profile, {})
        resolved = config.resolve_profile(cfg, profile, {"model": mid})
        mid = resolved["model"]
        models = config.profile_models(pcfg)
        entry = models.get(mid, {})
        for key in ("max_tokens", *config.TIMEOUT_FIELDS):
            if key not in entry and key not in pcfg and getattr(self.args, key, None) is not None:
                resolved[key] = getattr(self.args, key)

        cli_effort = (self.args.effort
                      if (pool or mid in models) and "reasoning_effort" not in entry and "reasoning_effort" not in pcfg
                      else None)
        allowed = config.model_efforts(mid, pcfg, cli_effort)
        desired = session.resolved["reasoning_effort"]
        if pool or mid in models:
            desired = entry.get("reasoning_effort", pcfg.get("reasoning_effort",
                                self.args.effort if self.args.effort is not None else desired))
        effort = config.converge_effort(desired, allowed)
        model_fields = ("api", "service_tier", "fold_tokens", "max_tokens", *config.TIMEOUT_FIELDS)
        if pool:
            session.cli_api = None  # A profile selection replaces the startup connection.
            fields = ("profile", "base_url", "api_key", "oauth", *model_fields)
        else:
            # Raw IDs stay on the active connection. Replace only model-specific settings.
            if session.cli_api and not entry.get("api"):
                resolved["api"] = session.cli_api
            previous = models.get(session.resolved["model"], {})
            fields = [k for k in model_fields if k in entry or k in previous]
        session.resolved.update({k: resolved[k] for k in fields}, model=mid, reasoning_effort=effort)
        session.model_key = _model_key(pool, mid, pcfg, value) if pool else value
        session.allowed_efforts = allowed

    def configure(self, session: _Session, key: str, value: str) -> dict:
        session.idle()
        if key == "mode":
            mode = _MODE_ALIASES.get(value, value)
            if mode not in _MODES:
                raise ValueError(f"unknown mode: {value}")
            session.resolved["permissions"] = _PERMISSIONS[mode]
            if not session.checks_cleared:
                packs.apply_pack_checks(session.resolved, session.pack_checks)
            if mode != "accept-edits":
                session.bash_approved = False
                session.mcp_approved.clear()
        elif key == "model":
            self._switch_model(session, value)
        elif key == "thought_level":
            token = "none" if value == "off" else value
            if token not in session.allowed_efforts:
                raise ValueError(f"invalid reasoning effort: {value}")
            session.resolved["reasoning_effort"] = None if token == "none" else token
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

    def compaction(self, session: _Session) -> None:
        fold = session.store.folds(session.branch_id)[-1]
        for status in ("in_progress", "completed"):
            self.update(session.sid, "compaction_update", compactionId=f"cmp-{fold['id']}", status=status)

    def usage_update(self, session, model, system_prompt, folded):
        branch = session.branch_id
        if folded or model.telemetry.token_gauge(branch) is None:
            messages = session.store.projection(branch, default_system_prompt=system_prompt)
            used = context.estimated_tokens(model, branch, messages)
        else:
            last = model.telemetry.last_record(branch)
            used = last.prompt_tokens + last.completion_tokens
        self.update(session.sid, "usage_update", used=used, size=model.fold_tokens or model.soft_fold_tokens)

    def event(self, session: _Session, event: dict) -> None:
        call_id = event.get('call_id')
        prefix = f"[W{event['slice']}] " if 'slice' in event else f"[P{event['probe']}] " if 'probe' in event else ''
        if prefix and call_id is not None:
            call_id = f"{event['branch_id']}:{event['step']}:{call_id}"
        if event["type"] == "tool.started":
            name = event["name"]
            meta = {"_meta": {"mcpServer": "dsbot"}} if name in (_DSBOT_LIST, _DSBOT_CALL) else {}
            if name in (mcp.MCP_LIST, mcp.MCP_CALL):
                arguments = event["arguments"]
                server = arguments.get("server") if isinstance(arguments, dict) else None
                meta = {"_meta": {"mcpServer": server if isinstance(server, str) and server else "*"}}
            title = prefix + name
            self.update(session.sid, "tool_call", toolCallId=call_id, name=name, title=title,
                        kind=_TOOL_KINDS.get(name, "other"), status="in_progress",
                        rawInput=event["arguments"], **meta)
        elif event["type"] == "tool.finished":
            status = "failed" if event["preview"].startswith(_FAILURE_PREFIXES) else "completed"
            title = {'title': prefix + event['name']} if prefix else {}
            self.update(session.sid, "tool_call_update", toolCallId=call_id, status=status, **title)
        elif event["type"] == "step.committed" and event["folded"] and not prefix:
            self.compaction(session)

    def undo(self, session: _Session, params: dict) -> dict:
        session.writable()
        store, branch_id = session.store, session.branch_id
        target, target_tree = session.entry["base_node"], session.entry["base_tree"]
        if "nodeId" in params:
            node = _ancestor(store, branch_id, params)
            target, target_tree = node["id"], node["tree_id"]
        branch = store.branch(branch_id)

        changed = target != branch.head_id
        if changed:
            lifecycle.undo_in_store(store, branch_id, session.entry, target, session.cwd,
                                    current_tree=session.entry.get('undo_tree'), target_tree=target_tree,
                                    reset_base=True)
            branch = store.branch(session.branch_id)
        return {"changed": changed, "undoneToNodeId": target, "branchId": branch.branch_id,
                "headId": branch.head_id, "treeId": branch.tree_id}

    def contract(self, session, params):
        if "commands" in params:
            session.idle()
            commands = params["commands"]
            session.resolved["verification_commands"] = config.check_commands(commands, "commands")
            session.checks_cleared = not commands
            session.resolved["checks_configured"] = True
            if session.checks_cleared:
                session.store.clear_verification(session.branch_id)
        lock = session.store.verification_contract(session.branch_id)
        return {"commands": lock.commands if lock and lock.commands else session.resolved["verification_commands"],
                "locked": lock is not None, "baseline": lock.baseline if lock else session.entry["base_tree"]}

    def status(self, session, params):
        store, branch_id = session.store, session.branch_id
        branch = store.branch(branch_id)
        base, tree = session.entry["base_tree"], branch.tree_id
        contract = self.contract(session, {})
        receipts = store.receipts(branch_id)
        floor = context.receipt_floor(store.raw_chain(branch_id), receipts)
        status, code = context.check_status(context.tree_checks(receipts, tree, contract["commands"], floor or 0))
        return {"sessionId": session.sid, "branchId": branch_id, "headId": branch.head_id, "treeId": tree,
                "baseNode": session.entry["base_node"], "baseTree": base, "state": branch.state, "mode": session.mode,
                "blastRadius": context.tree_blast_radius(store, base, tree),
                "filesChanged": snapshots.changed_files(store.db, base, tree),
                "verification": {"commands": contract["commands"], "status": status, "exitCode": code,
                                 "locked": contract["locked"]}, "folds": store.folds(branch_id), "receipts": receipts,
                **({"diff": snapshots.tree_diff(store.db, base, tree)} if _flag(params, "includeDiff", False) else {})}

    def gate_race_bash(self, session, client):
        # run_race owns its runners. Gate model-issued commands before handing a reply to a candidate.
        complete = client.complete

        async def gated(messages, tools=None, *, branch_id, **kwargs):
            reply = await complete(messages, tools=tools, branch_id=branch_id, **kwargs)
            for call in reply.tool_calls:
                if tools and call.name == "bash" and session.store.branch(branch_id).workspace is not None:
                    if not await self._request_bash(session, f"{branch_id}:{call.call_id}", call.arguments):
                        raise ValueError("permission denied by user for candidate bash command")
            return reply

        client.complete = gated
        return lambda: delattr(client, "complete")

    async def race(self, session, params):
        session.writable()
        task = _required_str(params, "prompt")
        count = _integer(params, "candidates", None, 2) if "candidates" in params else None
        strategies = params.get("strategies")
        if strategies is not None and (not isinstance(strategies, list) or
                                       not all(isinstance(s, str) and s.strip() for s in strategies)):
            raise ValueError("strategies must list non-empty strings")
        strategies = lifecycle.resolve_race_strategies(count, strategies)
        policy = session.policy or self.policy
        policy.validate_workspace(session.cwd)
        store = session.store
        base = store.branch(session.branch_id)
        live = snapshots.capture(store.db, session.cwd, base_tree_id=base.tree_id,
                                 protected=snapshots.database_files(store.db))
        entry = {**session.entry, "base_tree": live, "base_node": base.head_id, "undo_tree": None}
        handle = lifecycle.SessionHandle(store, base.branch_id, entry, session.cwd)
        try:
            result = await lifecycle.run_race(handle, task, session.resolved, strategies=strategies,
                                              policy=policy, tools_factory=self.tools_factory,
                                              attach_client=partial(self.gate_race_bash, session)
                                              if session.mode == "accept-edits" else None,
                                              recon_steps=_integer(params, "reconSteps", 0, 0),
                                              max_steps=_integer(params, "maxSteps", self.args.max_steps, 1),
                                              share_deps=_flag(params, "shareDeps", True))
        finally:
            if handle.branch_id != base.branch_id:
                # Reverse only the winner's delta, not unrelated edits captured at publication.
                published = store.node(store.branch(handle.branch_id).head_id)
                entry["undo_tree"] = store.node(published["parent"])["tree_id"]
                session.save(**entry)
        return {"state": result.state, "winnerBranch": result.winner_branch, "branchId": result.branch_id,
                "treeId": result.tree_id, "verification": result.verification, "materialized": result.materialized,
                "filesChanged": result.files_changed, "candidates": result.candidates, "text": result.text,
                "error": result.error, "usage": _usage(result.telemetry.summary())}

    def _tool_factory(self, session, tools_factory=None, *, child=False):
        factory = tools_factory or self.tools_factory or AcpTools
        accept = session.mode == "accept-edits"
        factory = mcp.bind_tools(factory, getattr(session, "mcp_bus", None), trunk_only_mcp=child,
                                 approve_mcp=partial(self.approve_mcp, session) if accept else None)
        return partial(factory, dsbot=session.dsbot, approve_bash=partial(self.approve_bash, session) if accept else None,
                       **({"trunk_only_dsbot": True} if child else {}))

    def tools(self, session, tree, *, policy: ExecutionPolicy | None = None, tools_factory=None):
        factory = self._tool_factory(session, tools_factory)
        return factory(db=session.store.db, workspace=None if session.mode == "read-only" else session.cwd,
                       snapshot_root=session.cwd if session.mode == "read-only" else None,
                       tree_id=tree, spill_dir=session.spill, permissions=session.resolved["permissions"],
                       verification_commands=session.resolved["verification_commands"],
                       **(policy or session.policy).tool_options())

    async def review(self, session, params, model):
        branch = session.store.branch(session.branch_id)
        task = (_required_str(params, "task") if "task" in params else
                lifecycle.last_user_task(session.store, branch.branch_id))
        baseline = _required_str(params, "baseTree") if "baseTree" in params else session.entry["base_tree"]
        steps = _integer(params, "maxSteps", min(self.args.max_steps, workflows.DEFAULT_REVIEW_MAX_STEPS), 1)
        return await workflows.blind_review(session.store, branch.head_id, task, model,
                                            _AcpBatchRunner(4, session_id=session.sid),
                                            policy=session.policy, tools_factory=self.tools_factory,
                                            snapshot_root=session.cwd,
                                            baseline_tree=baseline, spill_dir=session.spill, max_steps=steps)

    async def review_result(self, session, params):
        with closing(session.model(main=False)) as model:
            result = await self.review(session, params, model)
            return {"verdict": result.verdict, "reason": result.reason, "branchId": result.branch_id,
                    "steps": result.steps, "usage": _usage(model.telemetry.summary())}

    async def prompt(self, session: _Session, text: str, images: list[dict[str, str]]) -> dict:
        sid, store, branch_id = session.sid, session.store, session.branch_id
        branch = store.branch(branch_id)
        response = {"stopReason": "end_turn"}
        command = text.strip() if not images else ""
        system_prompt = branch.system_prompt or DEFAULT_SYSTEM_PROMPT
        if command == "!undo":
            undo = self.undo(session, {})
            self.chunk(sid, "agent_message_chunk", f"Undid to {undo['undoneToNodeId']}; active branch {session.branch_id}."
                       if undo["changed"] else "No turn to undo.")
            if undo["changed"]:
                self.info_update(session)
            return response

        started = time.monotonic()
        resolved = session.resolved
        with closing(session.model(main=command != "!review")) as model:
            telemetry = model.telemetry
            if command == "/compact":
                effective = self.contract(session, {})
                contract = VerificationContract(effective["baseline"], effective["commands"])
                if context.maybe_fold(store, branch_id, branch.head_id, branch.tree_id, system_prompt,
                                      tools=self.tools(session, branch.tree_id), contract=contract, min_reclaim=1,
                                      reasoning_mode=model.reasoning_mode, low_water_bytes=model.soft_fold_low_tokens * 4,
                                      keep_tail=True):
                    self.compaction(session)
                    self.usage_update(session, model, system_prompt, True)
                    session.save()
                    self.info_update(session)
                else:
                    self.chunk(sid, "agent_message_chunk", "Nothing to compact.")
                return response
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
                if command != '!review' and _ACTIVE_BRANCH.get() not in (None, branch_id):
                    return
                if active.is_set():
                    event_loop.call_soon_threadsafe(emit_delta, kind, piece, len(telemetry.attempts))

            model.on_delta = on_delta
            try:
                if command == "!review":
                    result = await self.review(session, {}, model)
                    message = f"{result.verdict}: {result.reason}"
                else:
                    result = await self.run_turn(session, text, images, branch, model,
                                                 _AcpBatchRunner(4, session_id=session.sid))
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
            self.usage_update(session, model, system_prompt, command != "!review" and result.folded)
            summary = telemetry.summary()
        session.save()
        self.info_update(session)
        config.append_run({"session_id": sid, "branch_id": branch_id, "cwd": str(session.cwd),
                           "model": resolved["model"], "reasoning_effort": resolved["reasoning_effort"],
                           "state": result.state, "steps": result.steps, "error": result.error,
                           "elapsed_ms": (time.monotonic() - started) * 1000, "telemetry": summary})
        return {**response, "usage": _usage(summary)}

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
        system_prompt = branch.system_prompt or DEFAULT_SYSTEM_PROMPT
        sources = ((session.dsbot, _DSBOT_NOTE), (getattr(session, "mcp_bus", None), mcp.MCP_NOTE))
        notes = tuple(note for attached, note in sources if attached)
        messages = mcp.missing_context_notes(store, branch_id, system_prompt, notes)
        if branch.state in ("COMPLETE", "FAILED"):
            store.set_state(branch_id, "READY")
        messages.append({"role": "user", "content": text, **({"images": images} if images else {})})
        store.append_node(branch_id, messages, tree_id=tree)
        policy = getattr(session, 'policy', None) or self.policy
        tools = self.tools(session, tree, policy=policy)
        allow_probe = (bool(policy.read_roots) or getattr(self.args, 'probe', False)) and self.args.max_worldlines >= 1
        turn = None if read_only and not allow_probe else worldline.SplitTurn(
            branch_id, explicit_split=self.args.split, max_worldlines=self.args.max_worldlines,
            timeout=session.resolved.get("worldline_timeout"),
            allow_split=not read_only, allow_probe=allow_probe,
            child_tools=self._tool_factory(session, child=True))
        return await loop.run_branch(store, branch_id, model, tools, runner, baseline_tree=tree,
                                     max_steps=self.args.max_steps, default_system_prompt=system_prompt, turn=turn,
                                     on_event=partial(self.event, session))

    def start_prompt(self, session: _Session, request: dict, blocks: list) -> None:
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
        steerable = bool(images) or text.strip() not in ("!review", "!undo", "/compact")
        self.start(session, request, self.prompt(session, text, images), steerable=steerable)

    def start(self, session, request, operation, *, steerable=False):
        session.turn_request = request
        session.steerable = steerable
        if request["method"] != "_steward/race":  # run_race owns its lease.
            session.flush_live(True)
        with llm.causal_scope(session=session.sid, branch=session.branch_id, role="trunk", parent_branch=None):
            session.turn = asyncio.create_task(operation)
        session.turn.add_done_callback(lambda task: self.finish_prompt(session, task))

    def steer(self, session, params):
        blocks = params.get("prompt")
        if not isinstance(blocks, list) or not blocks or not all(
                isinstance(b, dict) and b.get("type") == "text" for b in blocks):
            raise ValueError("steering requires text blocks")
        text = "\n".join(_required_str(b, "text") for b in blocks)
        meta = _object(params, "_meta")
        steering = _object(meta, "steering")
        behavior = steering.get("idleBehavior", "promptRequired")
        if behavior not in ("enqueue", "promptRequired"):
            raise ValueError("unknown idleBehavior")
        supersedes = _flag(steering if "supersedes" in steering else _object(meta, "steward"), "supersedes", False)
        if session.turn is None and behavior == "promptRequired":
            return {"outcome": "promptRequired"}
        if session.turn is not None and (not session.steerable or session.turn.done() or session.turn.cancelling()):
            raise ValueError("operation is not steerable")
        inbox_id = session.store.enqueue_inbox(session.branch_id, text, supersedes=supersedes)
        return {"outcome": "injected", "messageId": f"inbox-{inbox_id}"}

    def finish_prompt(self, session: _Session, task: asyncio.Task) -> None:
        request = session.turn_request
        session.turn = session.turn_request = None
        if task.cancelled() and not session.preempting:
            session.interrupt()
        if not session.preempting:
            session.store.running_here.clear()
        if session.heartbeat is not None:
            session.flush_live(False)
        try:
            result = task.result() if not task.cancelled() else {"stopReason": "cancelled"}
        except Exception as exc:
            self.fail(request or {}, exc)
        else:
            if request is not None:
                self.reply(request, result=result)

    def cancel(self, session: _Session) -> list[str]:
        task = session.turn
        if task is not None and not task.cancelling() and task.cancel():
            recovered = [] if session.preempting else session.interrupt()
            try:
                if session.turn_request is not None:
                    self.reply(session.turn_request, result={"stopReason": "cancelled"})
            except OSError:
                pass
            session.turn_request = None
            return recovered
        return []

    async def stop_turn(self, session, grace):
        task = session.turn
        self.cancel(session)
        if task is not None and not task.done():
            await asyncio.wait((task,), timeout=grace)
            if not task.done():
                task.cancel()  # Forward a second cancel into the runtime's SIGKILL phase.
                await asyncio.wait((task,), timeout=1.0)
        return task

    async def reap(self, session: _Session, params: dict) -> dict:
        grace = _integer(params, "graceMs", 500, 0) / 1000
        undo = _flag(params, "undo", False)
        if undo:
            session.writable()
        root = reap.root_session_id(session.sid)
        groups = reap.session_groups(reap._read(root), root, session.sid)
        running = set(session.store.running_here)
        present = {g['pgid'] for g in groups if reap._alive(g['pgid'], g['start_token'])}
        session.preempting = True
        try:
            task = await self.stop_turn(session, grace)
            sweep = await _to_daemon_thread(partial(reap.sweep_session_children, session.sid, grace=grace,
                                                    extra_groups=groups, stopped=task is None or task.done()))
            if session.mcp_bus:
                await _to_daemon_thread(session.mcp_bus.stop_stdio)
            fenced = sweep['fenced']
            recovered = []
            if fenced:
                for bid in running | session.store.running_here | {session.branch_id}:
                    state = session.store.branch(bid).state
                    if state == 'RUNNING':
                        session.store.set_state(bid, 'INCOMPLETE')
                    if state == 'RUNNING' or (bid in running and state == 'INCOMPLETE'):
                        recovered.append(bid)
                session.store.running_here.clear()
            changed = self.undo(session, {})['changed'] if undo and fenced else False
            return dict(sessionId=session.sid, cancelled=task is not None, fenced=fenced,
                        recoveredBranches=sorted(recovered), changed=changed, undone=undo and fenced,
                        killedPgids=sorted(set(sweep['killed_pgids']) | (present if fenced else set())),
                        killedEscapedPids=sweep['killed_escaped_pids'])
        finally:
            session.preempting = False

    async def close(self, session: _Session) -> None:
        task = await self.stop_turn(session, 2.0)
        if session.mcp_bus:
            await _to_daemon_thread(session.mcp_bus.close)
        sweep = await _to_daemon_thread(partial(reap.sweep_session_children, session.sid,
                                                stopped=task is None or task.done()))
        if not sweep['fenced']:
            raise RuntimeError('session did not stop')
        try:
            session.store.close()
        finally:
            self.sessions.pop(session.sid, None)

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
                                                "sessionCapabilities": {k: {} for k in ("list", "resume", "fork", "close")},
                                                "promptCapabilities": {"image": True},
                                                "_meta": {"steering": {"supported": True}, "steward": {
                                                    "contractVersion": 1, "readMounts": True, "methods": _METHODS, "hostBridge": {
                                                        "server": "dsbot", "tools": [_DSBOT_LIST, _DSBOT_CALL]}}}}}
            elif method == "session/list":
                result = self.list_sessions(params)
            elif method in ("session/new", "session/load", "session/resume", "session/fork"):
                opened, extra = self.open_session(params, method)
                result = {**self.configuration(opened), **extra}
                if method == "session/load":
                    self.replay_history(opened)
            elif method == "_session/steering":
                result = self.steer(self.session(params), params)
            elif method in _METHODS:
                session = self.session(params)
                if method == "_steward/status":
                    result = self.status(session, params)
                elif method == "_steward/contract":
                    result = self.contract(session, params)
                elif method == "_steward/reap":
                    result = await self.reap(session, params)
                else:
                    session.idle()
                    if method == "_steward/undo":
                        result = self.undo(session, params)
                    else:
                        operation = (self.race(session, params) if method == "_steward/race" else
                                     self.review_result(session, params))
                        self.start(session, request, operation)
                        return
            elif method in ("session/prompt", "session/cancel", "session/close",
                            "session/set_config_option", "session/set_mode", "session/set_model"):
                session = self.session(params)
                result = {}
                if method == "session/prompt":
                    session.idle()
                    self.start_prompt(session, request, params.get("prompt"))
                    return
                if method == "session/cancel":
                    if session.turn is not None and session.mcp_bus:
                        await self.stop_turn(session, 0.5)
                        await _to_daemon_thread(session.mcp_bus.stop_stdio)
                    else:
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
            if method in ("session/fork", "session/resume") and opened.entry["title"]:
                self.info_update(opened)


def _arm_eof_watchdog(server: _Server, *, deadline: float = 3.5):
    def snapshot():
        identities = {}
        for session in server.sessions.copy().values():
            bridge = session.store.db
            pid = bridge.pid if bridge else None
            identities[session.sid, pid] = bridge, config.proc_start_token(pid) if pid else None
        return identities

    armed = snapshot()

    def _watchdog() -> None:
        for (sid, pid), (bridge, token) in (armed | snapshot()).items():
            try:
                # Popen.poll distinguishes our child from a recycled numeric PID.
                extra = [dict(pid=pid, pgid=pid, start_token=token)] if pid and bridge.pid == pid else []
                reap.emergency_kill_session(sid, bridges=extra)
            except (OSError, ValueError):
                continue  # One inaccessible session must not disable the other fuses.

    timer = threading.Timer(deadline, _watchdog)
    timer.daemon = True
    timer.start()

    def disarm(*, failed=False):
        timer.cancel()
        if failed:
            _watchdog()  # A failed cleanup must not exit ahead of the daemon.

    return disarm


async def run_acp_stdio(args, *, read_line=None, stdout=None, policy=None, tools_factory=None) -> int:
    """Serve newline-delimited UTF-8 JSON. Only the event loop writes to stdout."""
    watchdog = None
    if read_line is None:
        stdin_fd = sys.stdin.fileno()
        pending = bytearray()

        def read_chunk():
            nonlocal watchdog
            chunk = os.read(stdin_fd, 65536)
            if not chunk and watchdog is None:
                # Do not wait for the event loop to schedule the EOF continuation.
                watchdog = _arm_eof_watchdog(server)
            return chunk

        async def read_line():
            # Read the fd, not a buffered stream whose lock could be held at shutdown.
            while (end := pending.find(b"\n")) < 0:
                chunk = await _to_daemon_thread(read_chunk)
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

    server = _Server(args, write, policy=policy, tools_factory=tools_factory)
    try:
        while line := await read_line():
            try:
                request = json.loads(line.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                server.fail({"id": None}, _RpcError(-32700, "Parse error"))
            else:
                await server.dispatch(request)
    finally:
        watchdog = watchdog or _arm_eof_watchdog(server)
        try:
            await asyncio.gather(*(server.close(session) for session in list(server.sessions.values())))
        except BaseException:
            watchdog(failed=True)
            raise
        else:
            watchdog()
    return 0
