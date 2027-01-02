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
import uuid
from contextlib import ExitStack, closing, nullcontext, suppress
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

from agent_runtime.batch import TaskSpec

from . import (__version__, artifacts, budget, config, context, host, llm, loop, mcp, overlay, packs, reap,
               session as lifecycle, skills, snapshots, telemetry as _telemetry, trace, workflows, worldline)
from .dag import Store, VerificationContract, effect_history
from .llm import SOFT_FOLD_TOKENS, OpenAIStreamClient, Telemetry, _ACTIVE_BRANCH, _to_daemon_thread
from .paths import DeclaredTool, ExecutionPolicy, ReadMount, is_read_only_permission
from .tools import DEFAULT_SYSTEM_PROMPT, ApprovalRequest, Effect, Invocation, Tools, Write, _definition, _opt_str, _req_str

VERSION = __version__
DESK_PROTOCOL_VERSION = 2
_MODES = {"read-only": "Read only", "read-only-exec": "Read only (gated shell)",
          "accept-edits": "Workspace", "bypass": "Full access"}
_PERMISSIONS = {"read-only": "read-only", "read-only-exec": "read-only-exec",
                "accept-edits": "workspace-write", "bypass": "full-access"}
_MODE_ALIASES = dict.fromkeys(("plan", "ask", "readonly"), "read-only") | dict.fromkeys(
    ("read_only_exec", "readOnlyExec"), "read-only-exec") | dict.fromkeys(
    ("accept_edits", "acceptEdits"), "accept-edits") | dict.fromkeys(
    ("yolo", "bypassPermissions"), "bypass") | {value: mode for mode, value in _PERMISSIONS.items()}
_DSBOT_LIST = "dsbot_list_tools"
_DSBOT_CALL = "dsbot_call_tool"
_METHODS = [f"_steward/{name}" for name in (
    "status", "contract", "undo", "review", "race", "reap", "reconfigure", "trace", "telemetry", "events")]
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


class AcpTools(mcp.McpTools):
    _peripherals = (*mcp.McpTools._peripherals, _DSBOT_LIST, _DSBOT_CALL, host.ASK_HOST)

    def __init__(self, *, dsbot: _Dsbot | None = None, authorizer=None, ask_host=None, trunk=True, **kwargs):
        super().__init__(**kwargs)
        self.dsbot = dsbot
        self.authorizer = authorizer
        self.ask_host = ask_host
        self.trunk = trunk
        self.host_wait_seconds = 0.0

    def requires_sole_call(self, name):
        return name == host.ASK_HOST and self.ask_host is not None

    async def resolve_effect(self, name, arguments):
        if self.requires_sole_call(name):
            return Effect(exclusive=True)
        if self.dsbot and name == _DSBOT_CALL:
            tool = _req_str(arguments, 'name', 'name is required')
            request = ApprovalRequest(f'dsbot:{tool}', 'fetch', tool, {'mcpServer': 'dsbot'})
            return Effect(Write.EXTERNAL, approval=request)
        if self.dsbot and name == _DSBOT_LIST:
            return Effect()
        return await super().resolve_effect(name, arguments)

    def write_denied(self, name):
        if name == _DSBOT_CALL and self.writable:
            return ('dsbot team tools are trunk-only; complete workspace changes here and defer team actions to trunk.')
        return self._base.write_denied(name)

    def definitions(self) -> list[dict]:
        definitions = super().definitions()
        if self.dsbot and self._wire_definitions is None:
            definitions.extend(_DSBOT_DEFINITIONS)
        if self.ask_host and self._wire_definitions is None:
            definitions.append(host.ASK_HOST_DEFINITION)
        return definitions

    def invocation(self, name: str, arguments: dict, task_id: str) -> Invocation:
        if self.requires_sole_call(name):
            if not self.trunk or self.read_only_probe or loop._ACTIVE_ROLE.get() not in (None, 'trunk'):
                raise ValueError('ask_host is Trunk-only; return findings to Trunk instead')
            return Invocation(TaskSpec(task_id, partial(self.ask_host, self, arguments, task_id),
                                       host.TIMEOUT + 5), self._finish_task)
        if self.read_only_probe or self.dsbot is None or name not in (_DSBOT_LIST, _DSBOT_CALL):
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


def _status_diff(path, store_root, base, tree, paths, max_bytes):
    """Inspect the captured trees without holding the session bridge's I/O lock."""
    with Store(path, read_only=True, store_root=store_root) as store:
        try:
            if paths is None and max_bytes is None:
                files = snapshots.changed_files(store.db, base, tree)
                diff = snapshots.tree_diff(store.db, base, tree)
                truncated = False
                diffs = None
            else:
                batch = snapshots.diff_batch(store.db, base, tree, paths=paths or (), max_bytes=max_bytes,
                                             max_file_bytes=min(max_bytes, 262_144) if max_bytes else None)
                files, entries = batch['changed_files'], batch['entries']
                diff = ''.join(entry['diff'] for entry in entries)
                truncated = batch['truncated'] or any(entry['truncated'] for entry in entries)
                diffs = {} if truncated else {entry['path']: entry['diff'] for entry in entries}
        except KeyError as exc:
            raise ValueError("unknown baseTree") from exc
        radius, detail = context.tree_blast_radius_summary(
            store, base, tree, files=files, diffs=diffs, lightweight=True)
        return {'filesChanged': files, 'blastRadius': radius, 'blastRadiusDetail': detail,
                'diff': diff, 'diffTruncated': truncated}


def _trace_snapshot(path, store_root, active_branch_id, entry, runs_file, *,
                    branch_id, after_node_id, include_diffs, max_diff_bytes, seq):
    """Build causal DAG trace on a read-only bridge without blocking live turns."""
    with Store(path, read_only=True, store_root=store_root) as store:
        payload = trace.build_session_trace(
            store,
            active_branch_id=active_branch_id,
            entry=entry,
            runs_path=runs_file,
            branch_id=branch_id,
            after_node_id=after_node_id,
            include_diffs=include_diffs,
            max_diff_bytes=max_diff_bytes,
        )
    payload["seq"] = seq
    return payload


def _telemetry_snapshot(session_id: str | None, limit: int) -> dict:
    report = _telemetry.status_report()
    summary = _telemetry.summarise_runs()
    errors = _telemetry.sanitize(_telemetry.read_errors(limit=limit, session_id=session_id))
    payload = {
        "status": report,
        "summary": summary,
        "errors": errors,
    }
    if session_id is not None:
        runs = [r for r in _telemetry.read_runs() if r.get("session_id") == session_id]
        payload["sessionRuns"] = _telemetry.sanitize(runs[-limit:] if limit > 0 else runs)
    return payload


def _effective_fold_size(fold_tokens: int | None, soft_fold_tokens: int | None) -> int:
    return fold_tokens or soft_fold_tokens or SOFT_FOLD_TOKENS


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


@dataclass(frozen=True)
class _CapabilitySpec:
    read_dirs: tuple[str, ...] = ()
    write_dirs: tuple[str, ...] = ()
    fold_tokens: int | None = None  # None inherits the ambient window.
    soft_fold_tokens: int | None = None
    packs: tuple[str, ...] = ()
    skills: tuple[str, ...] | None = None
    no_skills: bool = False
    servers: dict[str, dict] = field(default_factory=dict)
    host_tools: tuple[DeclaredTool, ...] = ()


@dataclass(frozen=True)
class _Epoch:
    number: int
    spec: _CapabilitySpec
    policy: ExecutionPolicy
    checks: tuple[str, ...]
    selected: tuple[skills.Skill, ...]
    bus: mcp.McpBus | None
    fold_tokens: int | None
    soft_fold_tokens: int | None

    def catalog(self) -> dict:
        return dict(skills=[s.name for s in self.selected], readDirs=list(self.spec.read_dirs),
                    writeDirs=list(self.spec.write_dirs), foldTokens=self.fold_tokens, softFoldTokens=self.soft_fold_tokens,
                    packs=list(self.spec.packs), mcpServers=sorted(self.spec.servers),
                    hostTools=[t.name for t in self.spec.host_tools],
                    packTools={tp.name: [t.name for t in tp.tools] for tp in self.policy.tool_packs if tp.tools})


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
    ambient_fold_tokens: int | None = None
    ambient_soft_fold_tokens: int | None = None
    last_usage_tokens: int | None = None
    policy: ExecutionPolicy | None = None
    artifact_dir: Path | None = None
    pack_checks: tuple[str, ...] = ()
    checks_cleared: bool = False
    cli_api: str | None = None
    mcp_bus: mcp.McpBus | None = None
    mcp_enabled: bool = False
    active_epoch: _Epoch | None = None
    pending_epoch: _Epoch | None = None
    ask_host_enabled: bool = False
    milestones_enabled: bool = False
    desk_version: int = 0
    seq: int = 0
    events: host.EventBuffer = field(default_factory=host.EventBuffer)
    last_node_id: str | None = None
    active_model: OpenAIStreamClient | None = None
    active_system_prompt: str | None = None
    last_stop_detail: str | None = None
    last_turn_error: str | None = None
    turn_id: str = ''
    turn_artifact_baseline: dict[str, tuple[int, str]] | None = None
    turn_deliverables: list[dict] | None = None
    turn_budget: budget.TurnBudget | None = None
    questions: set[str] = field(default_factory=set)
    host_wait: host.HostWait | None = None
    milestones: host.MilestoneReducer | None = None
    approvals: set[tuple[str, str, str]] = field(default_factory=set)
    approval_binding: tuple = ()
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
        config.update_session_index(self.cwd, entry, self.store.store_root)
        self.entry = entry

    def idle(self) -> None:
        if self.turn is not None:
            raise ValueError("an operation is already in progress")

    def discard_pending(self):
        if self.pending_epoch and self.pending_epoch.bus is not None:
            self.pending_epoch.bus.close()  # Pending buses own only new, cold clients.
        self.pending_epoch = None

    def observe(self, method, *args, **kwargs):
        if self.milestones is not None:
            try:
                getattr(self.milestones, method)(*args, **kwargs)
            except Exception:
                logging.getLogger(__name__).debug('milestone unavailable', exc_info=True)

    def writable(self) -> None:
        if is_read_only_permission(self.mode):
            raise ValueError("operation requires a writable mode")

    def model(self, *, main: bool) -> OpenAIStreamClient:
        telemetry = Telemetry(
            on_record=lifecycle.make_usage_sink(
                self.sid, self.cwd, self.resolved, main_branch_id=self.branch_id if main else None,
                store_root=self.store.store_root if self.store is not None else None),
            on_error=lifecycle.make_error_sink(self.sid, self.cwd, self.resolved),
        )
        return lifecycle.make_model(self.resolved, telemetry)  # Shares the CLI's OAuth bearer slot.

    def flush_live(self, active: bool) -> None:
        reap.update_live_state(self.sid, lambda state: state.update(
            owner_pid=os.getpid() if active else None, owner_ns=config.pid_namespace_id() if active else None,
            owner_token=config.proc_start_token(os.getpid()) if active else None,
            updated_ms=int(time.time() * 1000), live_unrecorded=active), self.store.store_root)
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
        self.store_root = config.store_dir()
        self.pending: dict[str | int, asyncio.Future] = {}
        self.next_permission_id = 0
        self.next_ask_id = 0
        self.next_host_id = 0
        self.desk = set()
        self.desk_version = 0
        self.bg_tasks: set[asyncio.Task] = set()
        self.session_ops: dict[str, asyncio.Task] = {}

    def _track_task(self, coro, *, root_key: str | None = None) -> asyncio.Task:
        task = asyncio.create_task(coro)
        self.bg_tasks.add(task)
        if root_key is not None:
            self.session_ops[root_key] = task

        def _cleanup(done: asyncio.Task) -> None:
            self.bg_tasks.discard(done)
            if root_key is not None and self.session_ops.get(root_key) is done:
                self.session_ops.pop(root_key, None)

        task.add_done_callback(_cleanup)
        return task

    async def request_client(self, method: str, params: dict):
        if method == '_steward/ask_host':
            wait = self.session(params).host_wait
            request_id, future = wait.request_id, wait.future
        elif method == '_steward/call_host_tool':
            self.next_host_id += 1
            request_id = f"host-{self.next_host_id}"
            future = asyncio.get_running_loop().create_future()
        else:
            self.next_permission_id += 1
            request_id = f"perm-{self.next_permission_id}"
            future = asyncio.get_running_loop().create_future()
        self.pending[request_id] = future
        try:
            self.write({"jsonrpc": "2.0", "id": request_id, "method": method, "params": params})
            return await future
        finally:
            self.pending.pop(request_id, None)

    async def call_host_tool(self, session: _Session, name: str, arguments: dict,
                             task_id: str, timeout_ms: int) -> dict:
        params = {
            "sessionId": session.sid,
            "turnId": session.turn_id,
            "epoch": session.active_epoch.number if session.active_epoch is not None else 0,
            "toolCallId": task_id.removeprefix(session.branch_id + ":"),
            "name": name,
            "arguments": arguments,
            "timeoutMs": timeout_ms,
        }
        try:
            async with asyncio.timeout(timeout_ms / 1000.0):
                reply = await self.request_client("_steward/call_host_tool", params)
        except TimeoutError:
            raise mcp.McpError(f"host tool {name} timed out after {timeout_ms}ms") from None
        except ValueError as exc:
            raise mcp.McpError(str(exc)) from None
        if not isinstance(reply, dict) or not isinstance(reply.get("content"), list):
            raise mcp.McpError(f"malformed host tool response for {name}")
        if "isError" in reply and not isinstance(reply["isError"], bool):
            raise mcp.McpError(f"malformed host tool response for {name}: isError must be boolean")
        if any(not isinstance(b, dict) for b in reply["content"]):
            raise mcp.McpError(f"malformed host tool response for {name}: content blocks must be objects")
        return reply

    async def ask_host(self, session, tools, arguments, task_id):
        try:
            key = host.validate_question(arguments, session.questions, session.store, session.branch_id)
        except ValueError as exc:
            return f'Error: {exc}'
        self.next_ask_id += 1
        wait = session.host_wait = host.HostWait(f'ask-{self.next_ask_id}', arguments['category'])
        params = dict(sessionId=session.sid, turnId=session.turn_id, epoch=session.active_epoch.number,
                      toolCallId=task_id.removeprefix(session.branch_id + ':'), timeoutMs=host.TIMEOUT * 1000, **arguments)
        session.questions.add(key)
        session.observe('emit', 'host.waiting', requestId=wait.request_id, category=wait.category,
                        timeoutMs=params['timeoutMs'])
        outcome, source = 'cancelled', None
        try:
            async with asyncio.timeout(host.TIMEOUT):
                reply = await self.request_client('_steward/ask_host', params)
            result = host.format_reply(reply)
            outcome = reply['outcome']
            if outcome == 'answered':
                source = reply['source']
            return result
        except TimeoutError:
            outcome = 'timeout'
            return 'Error: ask_host timed out'
        except ValueError:
            outcome = 'error'
            return 'Error: malformed or failed ask_host response'
        finally:
            elapsed = time.monotonic() - wait.started
            tools.host_wait_seconds += elapsed
            session.host_wait = None
            session.observe('emit', 'host.resolved', requestId=wait.request_id, outcome=outcome,
                            source=source, elapsedMs=int(elapsed * 1000))

    async def authorize(self, session, task_id, call, request: ApprovalRequest, *, tools, child=False, race=False):
        title, raw_input = request.title, call.arguments
        if call.name == mcp.MCP_CALL:
            authority, operation = 'mcp', f"{call.arguments['server']}/{call.arguments['tool']}"
        elif call.name == _DSBOT_CALL:
            authority, operation = 'dsbot', call.arguments['name']
        else:
            target, raw_input = tools.resolve_call(call.name, call.arguments)
            authority, operation = 'tool', target
            if target != call.name and title != target and not title.startswith(f'{target}:'):
                title = f'{target}: {title}'
        key = ((authority, operation, request.scope)
               if isinstance(request.scope, str) and request.scope.strip() else None)
        # Independent candidates must be able to request permission concurrently.
        async with nullcontext() if race else session.permission_lock:
            if key and key in session.approvals:
                return True
            tool = dict(toolCallId=task_id if child or race else call.call_id, name=call.name,
                        title=title, kind=request.kind, rawInput=raw_input)
            if request.meta:
                tool['_meta'] = request.meta
            options = [o for o in _PERMISSION_OPTIONS if key or o['optionId'] != 'allow_always']
            option = await self._permission_option(session, tool, options)
            if key and option == "allow_always":
                session.approvals.add(key)
            allowed = option in ('allow_once', 'allow_always')
            if race and not allowed:
                raise PermissionError(f'permission denied by user for candidate {request.title}')
            return allowed

    async def _permission_option(self, session, tool_call, options):
        try:
            async with asyncio.timeout(_PERMISSION_TIMEOUT):
                result = await self.request_client("session/request_permission", {
                    "sessionId": session.sid, "toolCall": tool_call, "options": options,
                })
        except (TimeoutError, ValueError):
            return None
        outcome = result.get("outcome") if isinstance(result, dict) else None
        if session.turn_request is None or not isinstance(outcome, dict) or outcome.get("outcome") != "selected":
            return None
        return next((o['optionId'] for o in options if o['optionId'] == outcome.get('optionId')), None)

    def update(self, sid: str, update_type: str, **fields) -> None:
        session = self.sessions.get(sid)
        caller_meta = fields.pop("_meta", None)
        update_payload = {"sessionUpdate": update_type, **fields}
        params: dict = {"sessionId": sid, "update": update_payload}
        if session is not None:
            session.seq += 1
            steward_meta: dict = {"seq": session.seq}
            if session.turn_id:
                steward_meta["turnId"] = session.turn_id
            node_id = fields.get("nodeId") or session.last_node_id
            if node_id:
                steward_meta["nodeId"] = node_id
            extra_steward = caller_meta.get("steward") if isinstance(caller_meta, dict) else None
            if isinstance(extra_steward, dict):
                steward_meta.update(extra_steward)
            params["_meta"] = {"steward": dict(steward_meta)}
            if session.desk_version >= 2 or isinstance(extra_steward, dict):
                merged_meta = dict(caller_meta) if isinstance(caller_meta, dict) else {}
                merged_meta["steward"] = dict(steward_meta)
                update_payload["_meta"] = merged_meta
            elif caller_meta is not None:
                update_payload["_meta"] = caller_meta
            session.events.append(session.seq, {"seq": session.seq, **params})
        elif caller_meta is not None:
            update_payload["_meta"] = caller_meta
        self.write({"jsonrpc": "2.0", "method": "session/update", "params": params})

    def inbox_update(self, session: _Session, status: str, message_ids: list[str], *,
                     pending_count: int, **extra) -> None:
        self.update(session.sid, "steward_inbox_update", status=status, action=status,
                    messageIds=message_ids, pendingCount=pending_count, **extra)

    def chunk(self, sid: str, kind: str, text: str, *, role: str | None = None) -> None:
        if text:
            meta = {"_meta": {"steward": {"role": role}}} if role else {}
            self.update(sid, kind, content={"type": "text", "text": text}, **meta)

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

    def _spec(self, params, base):
        def paths(key, default):
            return tuple(config.path_list(params, key)) if key in params else default

        def tokens(key, default):
            value = params.get(key, default)
            return None if type(value) is int and value == 0 else config.normalise_fold_tokens(value)

        ceiling = getattr(self.args, 'no_skills', False)
        has_skills, has_flag = 'skills' in params, 'noSkills' in params
        disabled = _flag(params, 'noSkills', base.no_skills)
        if has_skills:
            targets = None if params['skills'] is None else tuple(config.path_list(params, 'skills'))
            if has_flag and disabled and targets:
                raise ValueError('cannot combine skills and noSkills')
            if not has_flag and not ceiling:
                disabled = False
        elif has_flag:
            targets = () if disabled else (None if base.no_skills else base.skills)
        else:
            targets, disabled = base.skills, base.no_skills
        if ceiling and (targets or not disabled):
            raise ValueError('skills disabled by --no-skills')
        servers = base.servers
        if 'mcpServers' in params:
            servers = mcp.parse_acp_servers(params['mcpServers'])
            if getattr(self.args, 'no_mcp', False) and params['mcpServers']:
                raise ValueError('MCP disabled by --no-mcp')
        host_tools = base.host_tools
        if 'hostTools' in params:
            host_tools = packs.parse_declared_tools(params['hostTools'], require_exec=False)
            if getattr(self.args, 'no_mcp', False) and host_tools:
                raise ValueError('hostTools disabled by --no-mcp')
        return _CapabilitySpec(read_dirs=paths('readDirs', base.read_dirs),
                               write_dirs=paths('writeDirs', base.write_dirs),
                               fold_tokens=tokens('foldTokens', base.fold_tokens),
                               soft_fold_tokens=tokens('softFoldTokens', base.soft_fold_tokens),
                               packs=paths('packs', base.packs), skills=targets, no_skills=disabled,
                               servers=servers, host_tools=host_tools)

    def _resolve_policy(self, resolved, cwd, spill_dir, spec, cfg, *, write_workspace=None,
                        bound_write_roots: tuple[ReadMount, ...] | None = None):
        base = self.policy
        if bound_write_roots is None:
            explicit_write_dirs = spec.write_dirs
            ambient_write_dirs = (*resolved['write_dirs'], *(getattr(self.args, 'write_dirs', None) or ()))
        else:
            # Revalidate the bound mounts against the new policy, not their alias targets.
            base = replace(base, write_roots=bound_write_roots)
            explicit_write_dirs = ambient_write_dirs = ()
        try:
            selected = skills.select_skills(cfg, cwd=cwd, explicit_skills=() if spec.no_skills else spec.skills)
            policy, checks = packs.resolve_execution_policy(
                base_policy=base, explicit_read_dirs=spec.read_dirs, explicit_write_dirs=explicit_write_dirs,
                explicit_packs=spec.packs, selected_skills=selected, workspace=cwd, spill_dir=spill_dir,
                write_workspace=write_workspace, store_root=self.store_root,
                ambient_read_dirs=(*resolved['read_dirs'], *(self.args.read_dirs or ())),
                ambient_write_dirs=ambient_write_dirs,
                ambient_packs=(*resolved['packs'], *(self.args.packs or ())))
        except (OSError, RuntimeError) as exc:
            raise ValueError(str(exc)) from exc
        mcp_names = sorted((
            *spec.servers.keys(),
            *(("@host",) if spec.host_tools else ()),
            *(f"@pack:{tp.name}" for tp in policy.tool_packs if tp.tools),
        ))
        if mcp_names:
            note = mcp.MCP_CATALOG_PREFIX + ', '.join(mcp_names)
            policy = replace(policy, context_notes=(*policy.context_notes, note))
        return policy, checks, selected

    def reconfigure(self, session, params):
        if unknown := set(params) - {'sessionId', 'readDirs', 'writeDirs', 'foldTokens', 'softFoldTokens',
                                     'packs', 'skills', 'noSkills', 'mcpServers', 'hostTools'}:
            raise ValueError(f'cannot reconfigure: {", ".join(sorted(unknown))}')
        active = session.active_epoch
        desired = session.pending_epoch or active
        spec = self._spec(params, desired.spec)
        if len(params.get('mcpServers', [])) > len(spec.servers):
            raise ValueError('the DS Bot bridge is fixed at session open')
        policy, checks, selected = self._resolve_policy(
            session.resolved, session.cwd, session.spill, spec, config.load_config(),
            bound_write_roots=desired.policy.write_roots if 'writeDirs' not in params else None)
        policy = lifecycle.session_policy(session.entry.copy(), policy)
        policy.validate_workspace(session.cwd, spill_dir=session.spill, store_root=self.store_root)
        # Stage only new clients. Transfer unchanged clients and their live caches at the safe point.
        additions = {n: s for n, s in spec.servers.items() if s != active.spec.servers.get(n)}
        bus = (mcp.McpBus(additions, session_id=session.sid, store_root=self.store_root,
                          tool_packs=policy.tool_packs, host_tools=spec.host_tools,
                          host_caller=partial(self.call_host_tool, session))
               if session.mcp_enabled else None)
        candidate = _Epoch(desired.number + 1, spec, policy, checks, selected, bus,
                           spec.fold_tokens or session.ambient_fold_tokens,
                           spec.soft_fold_tokens or session.ambient_soft_fold_tokens)
        session.discard_pending()
        session.pending_epoch = candidate
        idle = session.turn is None
        if idle:
            self._promote(session)
        return dict(epoch=candidate.number, status='applied' if idle else 'queued',
                    activeEpoch=session.active_epoch.number, pendingEpoch=None if idle else candidate.number,
                    **candidate.catalog())

    def _promote(self, session, *, model=None, system_prompt=None):
        old, new = session.active_epoch, session.pending_epoch
        if new is None:
            return False
        prev, catalog = old.catalog(), new.catalog()
        changed = [k for k in catalog if catalog[k] != prev[k]]
        if old.policy.write_roots != new.policy.write_roots and 'writeDirs' not in changed:
            changed.append('writeDirs')
        if old.spec.no_skills != new.spec.no_skills:
            changed.append('noSkills')
        if old.spec.servers != new.spec.servers and 'mcpServers' not in changed:
            changed.append('mcpServers')
        if old.spec.host_tools != new.spec.host_tools and 'hostTools' not in changed:
            changed.append('hostTools')
        if old.policy.tool_packs != new.policy.tool_packs and 'packTools' not in changed:
            changed.append('packTools')
        if new.bus is not None:
            for name in new.spec.servers.keys() - new.bus.clients.keys():
                client = old.bus.clients.pop(name)
                new.bus.clients[name] = client
                new.bus.timeouts[name] = old.bus.timeouts.get(name, getattr(client, 'timeout', 120))
                if name in old.bus._tools:
                    new.bus._tools[name] = old.bus._tools.pop(name)
            retired = set(old.bus.clients.keys())
            retired_ops: set[str] = set()
            for tname, desc in old.bus.host_tools.items():
                if new.bus.host_tools.get(tname) != desc:
                    retired_ops.add(f'@host/{tname}')
            for pname, (pack_obj, _) in old.bus.pack_providers.items():
                new_pack = new.bus.pack_providers.get(pname)
                if new_pack is None or new_pack[0] != pack_obj:
                    retired.add(pname)
            session.approvals = {
                k for k in session.approvals
                if k[0] != 'mcp' or (k[1].partition('/')[0] not in retired and k[1] not in retired_ops)
            }
            session.approval_binding = (new.bus, session.dsbot, tuple(new.bus.clients.items()))
        session.active_epoch, session.pending_epoch = new, None
        session.policy, session.pack_checks, session.mcp_bus = new.policy, new.checks, new.bus
        session.resolved['fold_tokens'] = new.fold_tokens
        session.resolved['soft_fold_tokens'] = new.soft_fold_tokens
        if model is not None:
            model.fold_tokens = new.fold_tokens
            model._soft_fold_tokens = new.soft_fold_tokens
        if not session.resolved['checks_configured']:
            session.resolved['verification_commands'] = () if is_read_only_permission(session.mode) else new.checks
        if old.bus is not None and old.bus.clients:
            threading.Thread(target=old.bus.close, daemon=True).start()
        self.update(session.sid, 'steward_capabilities_update', epoch=new.number, previousEpoch=old.number,
                     status='applied', changed=changed, **catalog)
        if {'foldTokens', 'softFoldTokens'} & set(changed):
            if model is not None:
                self.usage_update(session, model, system_prompt)
            elif session.last_usage_tokens is not None:
                self.update(session.sid, 'usage_update', used=session.last_usage_tokens,
                            size=_effective_fold_size(new.fold_tokens, new.soft_fold_tokens))
        return True

    def capabilities(self, session):
        active, pending = session.active_epoch, session.pending_epoch
        servers = [dict(name=n, transport=spec['transport'],
                        toolCount=len(active.bus._tools.get(n, ())) if active.bus is not None else 0)
                   for n, spec in sorted(active.spec.servers.items())]
        return {**active.catalog(), 'epoch': active.number, 'pendingEpoch': pending.number if pending else None,
                'effectiveFoldTokens': _effective_fold_size(active.fold_tokens, active.soft_fold_tokens),
                'noSkills': active.spec.no_skills, 'mcpEnabled': session.mcp_enabled, 'mcpServers': servers,
                'askHost': session.ask_host_enabled, 'milestones': session.milestones_enabled,
                'deskProtocolVersion': session.desk_version,
                'hostWait': session.host_wait.summary() if session.host_wait else None}

    def open_session(self, params: dict, method: str) -> tuple[_Session, dict]:
        meta = _object(_object(params, "_meta"), "steward")
        dsbot = _Dsbot.attached(meta.get('mcpServers', params.get('mcpServers', [])))
        mcp_enabled = not getattr(self.args, 'no_mcp', False)
        new, fork = method == "session/new", method == "session/fork"
        sid = config.new_session_id() if new else _required_str(params, "sessionId")
        root = self.store_root
        path, explicit = config.resolve_session(sid, root, existing=not new)
        source = self.sessions.get(sid)
        if source and not fork:
            raise ValueError("session is already open")
        cfg = config.load_config()
        resolved = config.resolve_profile(cfg, self.args.profile, {
            key: getattr(self.args, key, None) for key in (
                "base_url", "api", "service_tier", "api_key", "model",
                "effort", "max_tokens", "fold_tokens", "soft_fold_tokens", "permissions", *config.TIMEOUT_FIELDS)})
        profile, mid = resolved["profile"], resolved["model"]
        pcfg = cfg["profiles"].get(profile, {})
        model_key = _model_key(profile, mid, pcfg, mid or profile)
        allowed = config.model_efforts(mid, pcfg, self.args.effort)
        resolved["reasoning_effort"] = config.converge_effort(resolved["reasoning_effort"], allowed)
        resolved["no_mcp"] = not mcp_enabled
        extra = {}
        if 'deskProtocolVersion' in meta:
            req_ver = meta['deskProtocolVersion']
            if type(req_ver) is not int or req_ver not in (1, 2):
                raise ValueError('deskProtocolVersion must be 1 or 2')
            if self.desk_version and req_ver > self.desk_version:
                raise ValueError('session deskProtocolVersion exceeds negotiated client version')
            desk_ver = req_ver
        else:
            desk_ver = self.desk_version
        meta_for_spec = {k: v for k, v in meta.items() if k != 'deskProtocolVersion'}
        ask_host = _flag(meta, 'askHost', False) and 'askHost' in self.desk
        milestones = _flag(meta, 'milestones', False) and 'milestones' in self.desk
        initial = _CapabilitySpec(skills=tuple(self.args.skills) if getattr(self.args, 'skills', None) else None,
                                  no_skills=getattr(self.args, 'no_skills', False))
        if fork and source:
            initial = source.active_epoch.spec
        capability_params = {'mcpServers': params['mcpServers'], **meta_for_spec} if 'mcpServers' in params else meta_for_spec
        spec = self._spec(capability_params, initial)
        ambient_fold_tokens = source.ambient_fold_tokens if fork and source else resolved['fold_tokens']
        ambient_soft_fold_tokens = source.ambient_soft_fold_tokens if fork and source else resolved['soft_fold_tokens']
        resolved['fold_tokens'] = spec.fold_tokens or ambient_fold_tokens
        resolved['soft_fold_tokens'] = spec.soft_fold_tokens or ambient_soft_fold_tokens
        with ExitStack() as stack:
            if new:
                cwd = _workspace(_required_str(params, "cwd"))
            else:
                store = stack.enter_context(Store(path, store_root=root))
                entry = source.entry if source else lifecycle.resume_entry(store, sid, explicit)
                branch = store.branch(entry["branch_id"])
                cwd = Path(_required_str(params, "cwd")).expanduser().absolute() if "cwd" in params else branch.workspace
            checks_cleared = False
            bound_write_roots = None
            if fork and source:
                checks_cleared = source.checks_cleared
                resolved.update({key: source.resolved[key] for key in config.MOUNT_FIELDS})
                if source.resolved["checks_configured"]:
                    resolved.update(checks_configured=True, verification_commands=source.resolved["verification_commands"])
                if 'writeDirs' not in meta:
                    bound_write_roots = source.active_epoch.policy.write_roots
            policy, pack_checks, selected = self._resolve_policy(
                resolved, branch.workspace if fork else cwd, config.session_spill_dir(sid, root), spec, cfg,
                write_workspace=cwd, bound_write_roots=bound_write_roots)
            packs.apply_pack_checks(resolved, pack_checks)
            policy.validate_workspace(cwd, store_root=root)
            if not new:
                policy = lifecycle.session_policy(entry, policy)
            if new:
                guide = config.load_workspace_guide(cwd, enabled=not self.args.no_guide)
                prompt = "\n\n".join(part for part in (
                    DEFAULT_SYSTEM_PROMPT, guide, _DSBOT_NOTE if dsbot else '', mcp.MCP_NOTE if mcp_enabled else '',
                    host.ASK_HOST_NOTE if ask_host else '') if part)
                store = stack.enter_context(Store(path, store_root=root))
                branch = store.branch(store.create_root(cwd, prompt, protected=policy.protected_for(cwd)))
            elif fork:
                target = _ancestor(store, branch.branch_id, meta)["id"] if "nodeId" in meta else branch.head_id
                if cwd.is_symlink() or (cwd.exists() and not cwd.is_dir()):
                    raise ValueError("fork cwd must be a non-symlink directory")
                create = store.fork_in_place if cwd.exists() and any(cwd.iterdir()) else store.fork
                fork_id = create(target, cwd, source_branch=branch.branch_id, system_prompt=branch.system_prompt,
                                 carry_history=_flag(meta, "carryHistory", True))
                extra = {"_meta": {"steward": {"branchId": fork_id, "parentSessionId": sid, "fromNodeId": target}}}
                sid = f"{path.stem}.{fork_id}"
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
            artifact_dir = config.session_artifact_dir(sid, root)
            if new or fork:
                entry = {"session_id": sid, "branch_id": branch.branch_id,
                         "base_node": branch.head_id, "base_tree": branch.tree_id}
                lifecycle.session_policy(entry, policy)
            bus = stack.enter_context(mcp.McpBus(
                spec.servers, session_id=sid, store_root=root,
                tool_packs=policy.tool_packs, host_tools=spec.host_tools)) if mcp_enabled else None
            epoch = _Epoch(0, spec, policy, pack_checks, selected, bus, resolved['fold_tokens'], resolved['soft_fold_tokens'])
            session = _Session(store, cwd, entry, config.session_spill_dir(sid, root), resolved, model_key, allowed, dsbot,
                               ambient_fold_tokens=ambient_fold_tokens, ambient_soft_fold_tokens=ambient_soft_fold_tokens,
                               policy=policy, artifact_dir=artifact_dir,
                               pack_checks=pack_checks, checks_cleared=checks_cleared,
                               active_epoch=epoch, mcp_enabled=mcp_enabled,
                               ask_host_enabled=ask_host, milestones_enabled=milestones,
                               desk_version=desk_ver, last_node_id=branch.head_id,
                               cli_api=resolved["api"] if self.args.api else None, mcp_bus=bus)
            if bus is not None:
                bus.host_caller = partial(self.call_host_tool, session)
            session.save()
            stack.pop_all()
        self.sessions[sid] = session
        if fork and source:
            source.approvals.clear()
        return session, extra

    def _prepare_list_sessions(self, params: dict):
        cwd = Path(_required_str(params, "cwd")).expanduser().resolve() if "cwd" in params else None
        cursor = params.get("cursor", 0)
        if not ((type(cursor) is int and cursor >= 0) or
                (isinstance(cursor, str) and cursor.isascii() and cursor.isdecimal())):
            raise ValueError("cursor must be a non-negative offset")
        offset = int(cursor)
        open_entries = {sid: s.entry.copy() for sid, s in self.sessions.items()}
        store_root = self.store_root

        def _scan() -> dict:
            index = config.load_index(store_root)
            ids = set(open_entries) | {
                e["session_id"] for e in index.values() if isinstance(e, dict) and "session_id" in e
            }
            ids.update(path.stem for path in config.sessions_dir(store_root).glob("*.db"))
            rows = []
            for sid in ids:
                try:
                    path, explicit = config.resolve_session(sid, store_root)
                except FileNotFoundError:
                    continue
                with Store(path, read_only=True, store_root=store_root) as store:
                    try:
                        entry = (open_entries[sid] if sid in open_entries else
                                 lifecycle.resume_entry(store, sid, explicit, index))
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

        return _scan

    def list_sessions(self, params: dict) -> dict:
        return self._prepare_list_sessions(params)()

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
        resolved = config.resolve_profile(cfg, profile, {
            "model": mid, "fold_tokens": getattr(self.args, 'fold_tokens', None),
            "soft_fold_tokens": getattr(self.args, 'soft_fold_tokens', None)})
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
        model_fields = ("api", "service_tier", "fold_tokens", "soft_fold_tokens", "max_tokens", *config.TIMEOUT_FIELDS)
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
        if (active := getattr(session, 'active_epoch', None)) is not None:
            if 'fold_tokens' in fields:
                session.ambient_fold_tokens = resolved['fold_tokens']
                session.resolved['fold_tokens'] = active.spec.fold_tokens or session.ambient_fold_tokens
            if 'soft_fold_tokens' in fields:
                session.ambient_soft_fold_tokens = resolved['soft_fold_tokens']
                session.resolved['soft_fold_tokens'] = active.spec.soft_fold_tokens or session.ambient_soft_fold_tokens
            session.active_epoch = replace(active, fold_tokens=session.resolved['fold_tokens'],
                                           soft_fold_tokens=session.resolved['soft_fold_tokens'])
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
            session.approvals.clear()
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
                            "type": "image", "mimeType": image["mime_type"],
                            "data": session.store.hydrate_image(image)["data"]})

    def usage_update(self, session, model=None, system_prompt: str | None = None, folded: bool = False):
        branch = session.branch_id
        if system_prompt is None:
            system_prompt = session.store.branch(branch).system_prompt or DEFAULT_SYSTEM_PROMPT
        if folded and model is not None and getattr(model, "telemetry", None) is not None:
            model.telemetry.clear_gauge(branch)
        if model is None or model.telemetry.token_gauge(branch) is None:
            messages = session.store.projection(branch, default_system_prompt=system_prompt)
            used = context.estimated_tokens(model, branch, messages)
        else:
            last = model.telemetry.last_record(branch)
            if last is not None:
                used = last.prompt_tokens + last.completion_tokens
            else:
                messages = session.store.projection(branch, default_system_prompt=system_prompt)
                used = context.estimated_tokens(model, branch, messages)
        session.last_usage_tokens = used
        size = ((model.fold_tokens or model.soft_fold_tokens) if model is not None else
                _effective_fold_size(session.active_epoch.fold_tokens, session.active_epoch.soft_fold_tokens))
        self.update(session.sid, "usage_update", used=used, size=size)

    def event(self, session: _Session, event: dict) -> None:
        call_id = event.get('call_id')
        if 'slice' in event:
            role, prefix, qualify_step = 'slice', f"[W{event['slice']}] ", True
        elif 'probe' in event:
            role, prefix, qualify_step = 'probe', f"[P{event['probe']}] ", True
        elif 'candidate' in event:
            role, prefix, qualify_step = 'candidate', f"[C{event['candidate'] + 1}] ", False
        elif event.get('stage') == 'recon':
            role, prefix, qualify_step = 'recon', '[recon] ', False
        elif event.get('role') == 'review':
            role, prefix, qualify_step = 'review', '[review] ', False
        else:
            role, prefix, qualify_step = None, '', False

        if not prefix and event.get('node_id'):
            session.last_node_id = event['node_id']
        if not prefix and getattr(session, 'milestones', None):
            self._milestone_event(session, event)
        if prefix and call_id is not None:
            call_id = (f"{event['branch_id']}:{event['step']}:{call_id}"
                       if qualify_step else f"{event['branch_id']}:{call_id}")
        kind_type = event["type"]
        if kind_type == "tool.started":
            name = event["name"]
            target_tool = event.get("target_tool") or name
            raw_input = event.get("target_arguments", event["arguments"]) if target_tool != name else event["arguments"]
            meta_dict: dict = {}
            if name in (_DSBOT_LIST, _DSBOT_CALL):
                meta_dict["mcpServer"] = "dsbot"
            elif name in (mcp.MCP_LIST, mcp.MCP_CALL):
                arguments = event["arguments"]
                server = arguments.get("server") if isinstance(arguments, dict) else None
                meta_dict["mcpServer"] = server if isinstance(server, str) and server else "*"
            steward_tool_meta: dict = {}
            if target_tool != name:
                steward_tool_meta["targetTool"] = target_tool
            if role is not None:
                steward_tool_meta["role"] = role
                if event.get("branch_id"):
                    steward_tool_meta["branchId"] = event["branch_id"]
            if steward_tool_meta:
                meta_dict["steward"] = steward_tool_meta
            meta = {"_meta": meta_dict} if meta_dict else {}
            display_name = target_tool if target_tool != name else name
            title = prefix + display_name
            tool_kind = _TOOL_KINDS.get(target_tool, _TOOL_KINDS.get(name, "other"))
            self.update(session.sid, "tool_call", toolCallId=call_id, name=name, title=title,
                        kind=tool_kind, status="in_progress", rawInput=raw_input, **meta)
        elif kind_type == "tool.finished":
            failed = bool(event.get("failed", str(event.get("preview", "")).startswith(_FAILURE_PREFIXES)))
            status = "failed" if failed else "completed"
            target_tool = event.get("target_tool")
            display_name = target_tool or event["name"]
            title = {'title': prefix + display_name} if (prefix or target_tool) else {}
            steward_finish_meta: dict = {
                "failed": failed,
                "preview": event.get("preview", ""),
            }
            if "exit_code" in event:
                steward_finish_meta["exitCode"] = event["exit_code"]
            if "spill_path" in event:
                steward_finish_meta["spillPath"] = event["spill_path"]
            if "edited_paths" in event:
                steward_finish_meta["editedPaths"] = event["edited_paths"]
            if target_tool:
                steward_finish_meta["targetTool"] = target_tool
            if role is not None:
                steward_finish_meta["role"] = role
                if event.get("branch_id"):
                    steward_finish_meta["branchId"] = event["branch_id"]
            self.update(session.sid, "tool_call_update", toolCallId=call_id, status=status,
                        _meta={"steward": steward_finish_meta}, **title)
        elif kind_type in ("compaction.started", "compaction.completed", "compaction.failed") and not prefix:
            cmp_status = ("in_progress" if kind_type == "compaction.started" else
                          "completed" if kind_type == "compaction.completed" else "failed")
            self.update(session.sid, "compaction_update", compactionId=event["compaction_id"], status=cmp_status)
            if cmp_status == "completed" and session.desk_version >= 2 and session.active_model is not None:
                self.usage_update(session, session.active_model, session.active_system_prompt)
        elif kind_type in ("step.committed", "worldline.collapse", "worldline.probe_collapse") and not prefix:
            if session.desk_version >= 2 and session.active_model is not None:
                self.usage_update(session, session.active_model, session.active_system_prompt)
        elif kind_type == "inbox.absorbed" and not prefix:
            remaining = len(session.store.pending_inbox(session.branch_id))
            self.inbox_update(session, "absorbed", [f"inbox-{i}" for i in event["ids"]],
                              pending_count=remaining, nodeId=event.get("node_id"))
        elif kind_type in ("step.heartbeat", "tool.heartbeat"):
            if session.milestones_enabled or session.desk_version >= 2:
                step_num = event.get("step")
                if step_num is None:
                    step_num = session.milestones.step if session.milestones is not None else 0
                hb: dict = {
                    "phase": "tool" if kind_type == "tool.heartbeat" else (event.get("phase") or "model"),
                    "step": step_num,
                    "elapsedMs": event.get("elapsed_ms", 0),
                }
                if "attempt" in event:
                    hb["attempt"] = event["attempt"]
                if "stream_chars" in event:
                    hb["streamChars"] = event["stream_chars"]
                if "tools" in event:
                    hb["tools"] = list(event["tools"])
                hb_meta = ({"_meta": {"steward": {"role": role, **(
                    {"branchId": event["branch_id"]} if event.get("branch_id") else {})}}}
                    if role is not None else {})
                self.update(session.sid, "steward_heartbeat", **hb, **hb_meta)

    def _milestone_event(self, session, event):
        reducer = session.milestones
        kind = event['type']
        if kind == 'step.started':
            reducer.step = event['step']
        elif kind == 'lease.renewed':
            reducer.emit(kind, reason=event['reason'], steps=event['steps'], leaseLimit=event['lease_limit'])
        elif kind == 'progress.stalled':
            reducer.emit(kind, severity=event['severity'])
        elif kind in ('worldline.split', 'worldline.probe_split'):
            extra = {'slices': event['slices']} if 'slices' in event else {}
            reducer.parallel_start('split' if kind == 'worldline.split' else 'probe', event['count'], **extra)
        elif kind in ('worldline.collapse', 'worldline.probe_collapse'):
            reducer.step += event['steps']
            extra = {}
            if 'slices' in event:
                extra['slices'] = event['slices']
            if event.get('conflicts'):
                extra['conflicts'] = event['conflicts']
            reducer.parallel_finish([session.store.branch(b).state for b in event['children']],
                                    event.get('collapse_base') != event.get('collapse_merged'), **extra)
        if kind in ('step.committed', 'worldline.collapse', 'worldline.probe_collapse'):
            reducer.reason = event.get('stop_reason')
            reducer.committed(session.store, session.branch_id, self.contract(session, {})['commands'])

    def _send_milestone(self, session, **fields):
        branch = session.store.branch(session.branch_id)
        self.update(session.sid, 'steward_milestone', branchId=branch.branch_id, epoch=session.active_epoch.number,
                    nodeId=branch.head_id, treeId=branch.tree_id, **fields)

    def undo(self, session: _Session, params: dict) -> dict:
        session.writable()
        store, branch_id = session.store, session.branch_id
        branch = store.branch(branch_id)
        if "nodeId" in params:
            node = _ancestor(store, branch_id, params)
            target, target_tree = node["id"], node["tree_id"]
        else:
            target, target_tree = lifecycle.undo_baseline(store, branch, session.entry)

        changed = target != branch.head_id
        workspace_only = _flag(params, 'workspaceOnly', False)
        if changed:
            lifecycle.undo_in_store(store, branch_id, session.entry, target, session.cwd,
                                    target_tree=target_tree,
                                    reset_base=True, policy=session.policy or self.policy, workspace_only=workspace_only)
            branch = store.branch(session.branch_id)
            session.last_node_id = branch.head_id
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
        result, diff = self._prepare_status(session, params)
        if diff is not None:
            result.update(diff())
        return result

    def _prepare_status(self, session, params):
        """Capture session state and leave only immutable snapshot reads for the worker."""
        include_diff = _flag(params, 'includeDiff', False)
        include_receipts = _flag(params, 'includeReceipts', True)
        include_folds = _flag(params, 'includeFolds', True)
        paths = max_bytes = None
        if include_diff and 'maxDiffBytes' in params:
            max_bytes = _integer(params, 'maxDiffBytes', None, 1)
        if include_diff and 'diffPaths' in params:
            if not isinstance(params['diffPaths'], list):
                raise ValueError('diffPaths must be a list of relative paths')
            paths = tuple(snapshots.normalise_path(path) for path in params['diffPaths'])
        store, branch_id = session.store, session.branch_id
        branch = store.branch(branch_id)
        session.last_node_id = branch.head_id
        tree = branch.tree_id
        base = (_required_str(params, "baseTree") if params.get("baseTree") is not None
                else session.entry["base_tree"])
        contract = self.contract(session, {})
        chain = store.raw_chain(branch_id)
        history = effect_history(chain)
        receipts = (store.receipts(branch_id)
                    if (include_receipts or contract['commands']) else [])
        if contract['commands']:
            checks = context.tree_checks(receipts, tree, contract['commands'],
                                         context.receipt_floor(chain, receipts) or 0,
                                         pending=history.pending)
            status, code = context.check_status(checks)
        else:
            status, code = 'not_configured', None
        pending_inbox = store.pending_inbox(branch_id)
        result: dict = {
            "sessionId": session.sid, "seq": session.seq, "streamId": session.events.stream_id,
            "branchId": branch_id, "headId": branch.head_id, "treeId": tree,
            "effectId": history.effect_id, "externalEffects": len(history.operations),
            "pendingEffects": len(history.pending),
            "baseNode": session.entry["base_node"], "baseTree": base, "state": branch.state, "mode": session.mode,
            "externalFilesChanged": history.external_files_changed,
            "pendingInbox": {
                "count": len(pending_inbox),
                "ids": [m["id"] for m in pending_inbox],
                "messageIds": [f"inbox-{m['id']}" for m in pending_inbox],
            },
            "capabilities": self.capabilities(session),
            "verification": {"commands": contract["commands"], "status": status, "exitCode": code,
                             "locked": contract["locked"]},
        }
        if include_folds:
            result["folds"] = store.folds(branch_id)
        if include_receipts:
            result["receipts"] = receipts
        if include_diff:
            return result, partial(_status_diff, store.path, store.store_root, base, tree, paths, max_bytes)
        try:
            files = snapshots.changed_files(store.db, base, tree)
        except KeyError as exc:
            raise ValueError("unknown baseTree") from exc
        radius, detail = context.tree_blast_radius_summary(
            store, base, tree, files=files, lightweight=True)
        result.update(filesChanged=files, diffTruncated=False,
                      blastRadius=radius, blastRadiusDetail=detail)
        return result, None

    def _prepare_trace(self, session: _Session, params: dict):
        branch_id = _required_str(params, "branchId") if params.get("branchId") is not None else None
        after_node_id = _required_str(params, "afterNodeId") if params.get("afterNodeId") is not None else None
        include_diffs = _flag(params, "includeDiffs", False)
        max_diff_bytes = _integer(params, "maxDiffBytes", 65536, 1) if "maxDiffBytes" in params else 65536
        runs_file = _telemetry._readonly_telemetry_dir() / "runs.jsonl"
        return partial(
            _trace_snapshot,
            session.store.path,
            session.store.store_root,
            session.branch_id,
            session.entry.copy(),
            runs_file,
            branch_id=branch_id,
            after_node_id=after_node_id,
            include_diffs=include_diffs,
            max_diff_bytes=max_diff_bytes,
            seq=session.seq,
        )

    def _prepare_telemetry(self, params: dict):
        sid = None
        if params.get("sessionId") is not None:
            sid = _required_str(params, "sessionId")
            _telemetry.validate_session_id(sid)
        limit = _integer(params, "limit", 20, 1) if "limit" in params else 20
        return partial(_telemetry_snapshot, sid, limit)

    def events(self, session: _Session, params: dict) -> dict:
        if unknown := set(params) - {"sessionId", "afterSeq"}:
            raise ValueError(f"unknown _steward/events params: {', '.join(sorted(unknown))}")
        after_seq = _integer(params, "afterSeq", 0, 0)
        if after_seq > session.seq:
            raise ValueError(f"afterSeq ({after_seq}) exceeds current seq ({session.seq})")
        return session.events.snapshot(session.sid, after_seq, session.seq)

    def deliverable_summary(self, session: _Session, *, state: str | None = None,
                            stop_detail: str | None = None, error: str | None = None,
                            deliverables: list[dict] | None = None) -> dict:
        store, branch_id = session.store, session.branch_id
        branch = store.branch(branch_id)
        tree = branch.tree_id
        base_node = session.entry.get("base_node")
        base_tree = session.entry.get("base_tree")
        contract = self.contract(session, {})
        chain = store.raw_chain(branch_id)
        history = effect_history(chain)
        commands = contract["commands"]
        if commands:
            receipts = store.receipts(branch_id)
            checks_map = context.tree_checks(
                receipts, tree, commands, context.receipt_floor(chain, receipts) or 0,
                pending=history.pending)
            ver_status, ver_code = context.check_status(checks_map)
            per_check = [
                {
                    "command": cmd,
                    "exitCode": checks_map.get(cmd),
                    "status": ("passed" if checks_map.get(cmd) == 0 else
                               "failed" if checks_map.get(cmd) is not None else "unknown"),
                }
                for cmd in commands
            ]
        else:
            ver_status, ver_code = "not_configured", None
            per_check = []
        try:
            files_changed = snapshots.changed_files(store.db, base_tree, tree) if base_tree is not None else []
        except KeyError:
            files_changed = []
        if deliverables is None:
            deliverables = session.turn_deliverables if session.turn_deliverables is not None else []
        resolved_state = state or branch.state
        resolved_stop = stop_detail or session.last_stop_detail or (
            "end_turn" if resolved_state == "COMPLETE" else resolved_state.lower())
        resolved_error = error if error is not None else session.last_turn_error
        summary = {
            "state": resolved_state,
            "stopDetail": resolved_stop,
            "error": resolved_error,
            "branchId": branch_id,
            "headId": branch.head_id,
            "treeId": tree,
            "baseNode": base_node,
            "baseTree": base_tree,
            "filesChanged": files_changed,
            "externalFilesChanged": history.external_files_changed,
            "deliverables": deliverables,
            "verification": {
                "status": ver_status,
                "exitCode": ver_code,
                "locked": contract["locked"],
                "commands": list(commands),
                "checks": per_check,
            },
        }
        if session.turn_budget is not None:
            summary["budget"] = session.turn_budget.summary()
        return summary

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
        policy.validate_workspace(session.cwd, spill_dir=session.spill, store_root=session.store.store_root)
        store = session.store
        base = store.branch(session.branch_id)
        live = snapshots.capture(store.db, session.cwd, base_tree_id=base.tree_id,
                                 protected=policy.protected_for(session.cwd))
        entry = {**session.entry, "base_tree": live, "base_node": base.head_id}
        handle = lifecycle.SessionHandle(store, base.branch_id, entry, session.cwd, policy)
        recon_steps = _integer(params, "reconSteps", 0, 0)
        if session.milestones:
            session.milestones.reset_baseline(live, store.effects(base.branch_id).effect_id)
            race_plan = [{'index': i, 'role': 'candidate', 'strategy': s}
                         for i, s in enumerate(strategies, 1)]
            session.observe('parallel_start', 'race', len(strategies),
                            slices=race_plan, reconSteps=recon_steps)
        try:
            result = await lifecycle.run_race(handle, task, {**session.resolved, "no_mcp": not session.mcp_enabled},
                                              strategies=strategies,
                                              policy=policy, tools_factory=self._tool_factory(session, race=True),
                                              recon_steps=recon_steps,
                                              max_steps=_integer(params, "maxSteps", self.args.max_steps, 1),
                                              share_deps=_flag(params, "shareDeps", True),
                                              on_event=partial(self.event, session))
        finally:
            if handle.branch_id != base.branch_id:
                session.save(**entry)
                session.last_node_id = store.branch(session.branch_id).head_id
        session.last_stop_detail = "race"
        session.last_turn_error = result.error
        if session.milestones:
            await self._collect_deliverables(session)
            session.milestones.step, session.milestones.state = result.total_steps, result.state
            candidate_slices = [
                {
                    'index': i, 'branchId': c['branch_id'], 'role': 'candidate',
                    'strategy': strategies[i - 1] if i - 1 < len(strategies) else '',
                    'state': c['state'], 'steps': c['steps'], 'winner': c['winner'],
                    'admitted': bool(c['winner'] and result.materialized),
                    'verdict': ('winner' if (c['winner'] and result.materialized) else
                                'no_diff' if c['winner'] else 'withheld'),
                    'verification': c['verification'], 'filesChanged': c['files_changed'],
                    'error': c['error'],
                }
                for i, c in enumerate(result.candidates, 1)
            ]
            session.observe('parallel_finish', [r['state'] for r in result.candidates], result.materialized,
                            winnerBranch=result.winner_branch, slices=candidate_slices)
        return {"state": result.state, "winnerBranch": result.winner_branch, "branchId": result.branch_id,
                "treeId": result.tree_id, "verification": result.verification, "materialized": result.materialized,
                "filesChanged": result.files_changed, "candidates": result.candidates, "text": result.text,
                "error": result.error, "usage": _usage(result.telemetry.summary())}

    def _tool_factory(self, session, tools_factory=None, *, child=False, race=False):
        factory = tools_factory or self.tools_factory or Tools
        bus = getattr(session, 'mcp_bus', None)
        needs_approval = session.mode != 'bypass'
        if needs_approval:
            binding = (bus, session.dsbot, tuple(bus.clients.items()) if bus is not None else ())
            if getattr(session, 'approval_binding', binding) != binding:
                session.approvals.clear()
            session.approval_binding = binding

        def build(**kwargs):
            art_dir = getattr(session, 'artifact_dir', None)
            if not (child or race) and art_dir is not None and 'artifact_dir' not in kwargs and factory is Tools:
                kwargs = {**kwargs, 'artifact_dir': art_dir}
            base = factory(**kwargs)
            if not (child or race) and art_dir is not None and getattr(base, '_artifact_dir', None) is None:
                base._artifact_dir = art_dir
            authorizer = partial(self.authorize, session, tools=base, child=child, race=race) if needs_approval else None
            ask = partial(self.ask_host, session) if getattr(session, 'ask_host_enabled', False) else None
            return AcpTools(base=base, dsbot=session.dsbot, mcp_bus=bus, authorizer=authorizer,
                            ask_host=ask, trunk=not (child or race))

        return build

    def tools(self, session, tree, *, policy: ExecutionPolicy | None = None, tools_factory=None):
        factory = self._tool_factory(session, tools_factory)
        snapshot_only = session.mode == "read-only"
        return factory(db=session.store.db, workspace=None if snapshot_only else session.cwd,
                       snapshot_root=session.cwd if snapshot_only else None,
                       tree_id=tree, spill_dir=session.spill, permissions=session.resolved["permissions"],
                       verification_commands=session.resolved["verification_commands"],
                       policy=policy or session.policy or self.policy)

    async def review(self, session, params, model, *, on_delta=None):
        branch = session.store.branch(session.branch_id)
        task = (_required_str(params, "task") if "task" in params else
                lifecycle.last_user_task(session.store, branch.branch_id))
        baseline = _required_str(params, "baseTree") if "baseTree" in params else session.entry["base_tree"]
        steps = _integer(params, "maxSteps", min(self.args.max_steps, workflows.DEFAULT_REVIEW_MAX_STEPS), 1)
        return await workflows.blind_review(session.store, branch.head_id, task, model,
                                            reap.TrackedBatchRunner(4, session_id=session.sid, store_root=self.store_root),
                                            policy=session.policy, tools_factory=self.tools_factory,
                                            snapshot_root=session.cwd,
                                            verification_commands=session.resolved["verification_commands"],
                                            baseline_tree=baseline, spill_dir=session.spill, max_steps=steps,
                                            on_event=partial(self.event, session), on_delta=on_delta)

    async def review_result(self, session, params):
        active = threading.Event()
        active.set()
        event_loop = asyncio.get_running_loop()

        def emit_review_delta(kind: str, piece: str) -> None:
            if not active.is_set() or session.turn_request is None:
                return
            if kind == "reasoning":
                self.chunk(session.sid, "agent_thought_chunk", piece, role="review")

        def on_delta(kind: str, piece: str) -> None:
            if active.is_set():
                event_loop.call_soon_threadsafe(emit_review_delta, kind, piece)

        with closing(session.model(main=False)) as model:
            try:
                result = await self.review(session, params, model, on_delta=on_delta)
            finally:
                active.clear()
            session.last_stop_detail = f"review:{result.verdict.lower()}"
            session.last_turn_error = result.error
            if session.milestones:
                await self._collect_deliverables(session)
                session.milestones.step, session.milestones.state = result.steps, result.state
            return {"verdict": result.verdict, "reason": result.reason, "branchId": result.branch_id,
                    "steps": result.steps, "coverageComplete": result.coverage_complete,
                    "usage": _usage(model.telemetry.summary())}

    async def _collect_deliverables(self, session: _Session,
                                    baseline: dict[str, tuple[int, str]] | None = None) -> list[dict]:
        base = session.turn_artifact_baseline if baseline is None else baseline
        try:
            deliverables = await asyncio.to_thread(artifacts.collect_deliverables, session.artifact_dir, base)
        except Exception:
            logging.getLogger(__name__).debug("deliverable collection failed", exc_info=True)
            deliverables = []
        session.turn_deliverables = deliverables
        return deliverables

    async def _finalize_prompt(self, session: _Session, payload: dict,
                               baseline: dict[str, tuple[int, str]] | None,
                               turn_budget: budget.TurnBudget | None, *,
                               stop_detail: str | None = None) -> dict:
        if stop_detail is not None:
            session.last_stop_detail = stop_detail
        deliverables = await self._collect_deliverables(session, baseline)
        if session.desk_version >= 2:
            payload["_meta"] = {"steward": self.deliverable_summary(
                session, stop_detail=stop_detail, deliverables=deliverables)}
        elif turn_budget is not None:
            meta_steward: dict = {"budget": turn_budget.summary()}
            if session.last_stop_detail == "budget_reached":
                meta_steward["stopDetail"] = "budget_reached"
            payload["_meta"] = {"steward": meta_steward}
        return payload

    async def prompt(self, session: _Session, text: str, images: list[dict[str, str]], *,
                     turn_budget: budget.TurnBudget | None = None) -> dict:
        sid, store, branch_id = session.sid, session.store, session.branch_id
        branch = store.branch(branch_id)
        session.last_stop_detail = None
        session.last_turn_error = None
        try:
            baseline = await asyncio.to_thread(artifacts.snapshot_artifacts, session.artifact_dir)
        except Exception:
            logging.getLogger(__name__).debug("artifact baseline snapshot failed", exc_info=True)
            baseline = {}
        session.turn_artifact_baseline = baseline
        response: dict = {"stopReason": "end_turn"}
        command = text.strip() if not images else ""
        system_prompt = branch.system_prompt or DEFAULT_SYSTEM_PROMPT
        try:
            if command == "!undo":
                undo = self.undo(session, {})
                self.chunk(sid, "agent_message_chunk", f"Undid to {undo['undoneToNodeId']}; active branch {session.branch_id}."
                           if undo["changed"] else "No turn to undo.")
                if undo["changed"]:
                    self.info_update(session)
                return await self._finalize_prompt(session, response, baseline, turn_budget, stop_detail="undo")

            started = time.monotonic()
            resolved = session.resolved
            with budget.budget_scope(turn_budget), closing(session.model(main=command != "!review")) as model:
                telemetry = model.telemetry
                if command == "/compact":
                    effective = self.contract(session, {})
                    contract = VerificationContract(effective["baseline"], effective["commands"])
                    if context.maybe_fold(store, branch_id, branch.head_id, branch.tree_id, system_prompt,
                                          tools=self.tools(session, branch.tree_id), contract=contract, min_reclaim=1,
                                          reasoning_mode=model.reasoning_mode, low_water_bytes=model.soft_fold_low_tokens * 4,
                                          keep_tail=True, on_event=partial(self.event, session)):
                        self.usage_update(session, model, system_prompt, True)
                        session.save()
                        self.info_update(session)
                    else:
                        self.chunk(sid, "agent_message_chunk", "Nothing to compact.")
                    return await self._finalize_prompt(session, response, baseline, turn_budget, stop_detail="compact")
                active = threading.Event()
                active.set()
                event_loop = asyncio.get_running_loop()
                streamed: dict[int, list[str]] = {}
                session.active_model = model
                session.active_system_prompt = system_prompt

                def emit_delta(kind: str, piece: str, attempt: int) -> None:
                    if not active.is_set() or session.turn_request is None:
                        return
                    if kind == "reasoning":
                        self.chunk(sid, "agent_thought_chunk", piece,
                                   role="review" if command == "!review" else None)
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
                        session.last_stop_detail = f"review:{result.verdict.lower()}"
                        session.last_turn_error = result.error
                    else:
                        runner = reap.TrackedBatchRunner(4, session_id=session.sid, store_root=self.store_root)
                        result = await self.run_turn(session, text, images, branch, model, runner)
                        session.last_stop_detail = (
                            "budget_reached" if result.stop_reason == "budget_reached" else
                            result.stop_reason or ("end_turn" if result.state == "COMPLETE" else result.state.lower())
                        )
                        session.last_turn_error = result.error
                        session.last_node_id = store.branch(session.branch_id).head_id
                        message = result.text
                        for index, parts in streamed.items():
                            streamed_text = "".join(parts).strip()
                            if (index < len(telemetry.attempts) and telemetry.attempts[index].ok
                                    and message.strip() in (
                                        streamed_text, loop._split_lease_status(streamed_text)[0].strip())):
                                message = ""
                                break
                        if result.error:
                            message += ("\n\n" if result.text else "") + f"Error: {result.error}"
                finally:
                    active.clear()
                    session.active_model = None
                    session.active_system_prompt = None
                self.chunk(sid, "agent_message_chunk", message)
                self.usage_update(session, model, system_prompt)
                summary = telemetry.summary()
            session.save()
            self.info_update(session)
            lifecycle.append_run({"session_id": sid, "branch_id": branch_id, "cwd": str(session.cwd),
                                  "model": resolved["model"], "reasoning_effort": resolved["reasoning_effort"],
                                  "state": result.state, "steps": result.steps, "error": result.error,
                                  "elapsed_ms": (time.monotonic() - started) * 1000,
                                  "timings_ms": summary.get("timings_ms"), "scratch": summary.get("scratch"),
                                  "telemetry": summary}, self.store_root)
            return await self._finalize_prompt(
                session, {**response, "usage": _usage(summary)}, baseline, turn_budget)
        except Exception:
            await self._collect_deliverables(session, baseline)
            raise

    async def run_turn(self, session: _Session, text: str, images: list[dict[str, str]], branch, model, runner):
        with _telemetry.telemetry_scope(getattr(model, "telemetry", None)):
            return await self._run_turn_inner(session, text, images, branch, model, runner)

    async def _run_turn_inner(self, session: _Session, text: str, images: list[dict[str, str]], branch, model, runner):
        store, branch_id = session.store, session.branch_id
        read_only = is_read_only_permission(session.mode)
        policy = getattr(session, 'policy', None) or self.policy
        tree = snapshots.capture(store.db, session.cwd, base_tree_id=branch.tree_id,
                                 protected=policy.protected_for(session.cwd))
        if not read_only:
            session.save(base_node=branch.head_id, base_tree=tree)
        system_prompt = branch.system_prompt or DEFAULT_SYSTEM_PROMPT
        sources = ((session.dsbot, _DSBOT_NOTE), (getattr(session, 'mcp_bus', None) is not None, mcp.MCP_NOTE),
                   (getattr(session, 'ask_host_enabled', False), host.ASK_HOST_NOTE))
        notes = tuple(note for attached, note in sources if attached)
        messages = mcp.missing_context_notes(store, branch_id, system_prompt, notes)
        if branch.state in ("COMPLETE", "FAILED"):
            store.set_state(branch_id, "READY")
        messages.append({"role": "user", "content": text, **({"images": images} if images else {})})
        if read_only:
            messages[-1]['workspace_observation'] = True
        node_id = store.append_node(branch_id, messages, tree_id=tree)
        session.last_node_id = node_id
        tools = self.tools(session, tree, policy=policy)
        turn = worldline.SplitTurn(branch_id, explicit_split=getattr(self.args, 'split', False),
                                   max_worldlines=getattr(self.args, 'max_worldlines', 4),
                                   timeout=session.resolved.get('worldline_timeout'), allow_split=not read_only)

        def bind_children(view):
            turn.child_tools = self._tool_factory(session, child=True)
            turn.allow_probe = turn.max_worldlines >= 1 and (
                bool(view.read_roots or view.write_roots) or getattr(self.args, 'probe', False))

        def safe_point():
            if getattr(session, 'pending_epoch', None) and self._promote(session, model=model, system_prompt=system_prompt):
                view = self.tools(session, store.tree_id(branch_id))
                bind_children(view)
                return view

        bind_children(tools)
        if getattr(session, 'milestones', None):
            session.milestones.reset_baseline(tree, store.effects(branch_id).effect_id)
            session.observe('committed', store, branch_id, self.contract(session, {})['commands'])
        result = await loop.run_branch(store, branch_id, model, tools, runner, baseline_tree=tree,
                                       run_timeout=session.resolved.get('run_timeout'),
                                       max_steps=self.args.max_steps, default_system_prompt=system_prompt, turn=turn,
                                       on_event=partial(self.event, session), on_safe_point=safe_point)
        if getattr(session, 'milestones', None):
            session.milestones.step, session.milestones.state = result.steps, result.state
        return result

    def start_prompt(self, session: _Session, request: dict, blocks: list) -> None:
        if not isinstance(blocks, list):
            raise ValueError("prompt must be a list of content blocks")
        meta = _object(_object(request.get("params", {}), "_meta"), "steward")
        turn_budget = budget.parse_budget(meta.get("budget")) if "budget" in meta else None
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
        self.start(session, request, self.prompt(session, text, images, turn_budget=turn_budget),
                   steerable=steerable, turn_budget=turn_budget)

    def start(self, session, request, operation, *, steerable=False, turn_budget: budget.TurnBudget | None = None):
        session.turn_request = request
        session.steerable = steerable
        session.turn_id = uuid.uuid4().hex
        session.turn_artifact_baseline = None
        session.turn_deliverables = None
        session.turn_budget = turn_budget
        session.questions.clear()
        if session.milestones_enabled:
            session.milestones = host.MilestoneReducer(session.turn_id, partial(self._send_milestone, session),
                                                       session.store.tree_id(session.branch_id))
            session.observe('emit', 'turn.started', mode=session.mode,
                            maxSteps=request['params'].get('maxSteps', self.args.max_steps))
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
        prior = session.store.pending_inbox(session.branch_id) if supersedes else []
        inbox_id = session.store.enqueue_inbox(session.branch_id, text, supersedes=supersedes)
        if supersedes and prior:
            self.inbox_update(
                session, "superseded", [f"inbox-{m['id']}" for m in prior],
                pending_count=1, supersededBy=f"inbox-{inbox_id}")
        return {"outcome": "injected", "messageId": f"inbox-{inbox_id}"}

    def _clear_pending_inbox(self, session: _Session, *, reason: str) -> list[str]:
        cleared = session.store.clear_inbox(session.branch_id)
        ids = [f"inbox-{m['id']}" for m in cleared]
        if ids:
            self.inbox_update(session, "cleared", ids, pending_count=0, reason=reason)
        return ids

    def finish_prompt(self, session: _Session, task: asyncio.Task) -> None:
        request = session.turn_request
        session.turn = session.turn_request = None
        cancelled = task.cancelled() or session.preempting or request is None
        exc_obj = None if task.cancelled() else task.exception()
        if cancelled or exc_obj is not None:
            session.discard_pending()
        else:
            self._promote(session)
        if task.cancelled() and not session.preempting:
            session.interrupt()
        if not session.preempting:
            session.store.running_here.clear()
        if session.heartbeat is not None:
            session.flush_live(False)
        if reducer := session.milestones:
            state = 'INCOMPLETE' if cancelled else 'FAILED' if exc_obj else reducer.state or 'COMPLETE'
            reason = ('cancelled' if cancelled else
                      'budget_reached' if session.last_stop_detail == 'budget_reached' else
                      (reducer.reason or session.last_stop_detail or ('error' if state == 'FAILED' else 'end_turn')))
            err_text = str(exc_obj) if exc_obj is not None else session.last_turn_error
            summary = self.deliverable_summary(session, state=state, stop_detail=reason, error=err_text)
            ms_extra = dict(
                stopDetail=summary['stopDetail'], error=summary['error'],
                branchId=summary['branchId'], headId=summary['headId'], treeId=summary['treeId'],
                baseNode=summary['baseNode'], baseTree=summary['baseTree'],
                externalFilesChanged=summary['externalFilesChanged'],
                deliverables=summary['deliverables'],
                verificationDetail=summary['verification'],
            )
            if 'budget' in summary:
                ms_extra['budget'] = summary['budget']
            session.observe(
                'finish', session.store, session.branch_id, self.contract(session, {})['commands'], state, reason,
                **ms_extra,
            )
            session.milestones = None
        try:
            if not task.cancelled():
                result = task.result()
            else:
                result = {"stopReason": "cancelled"}
                if request is not None and request.get("method") == "session/prompt" and session.desk_version >= 2:
                    result["_meta"] = {"steward": self.deliverable_summary(
                        session, state="INCOMPLETE", stop_detail="cancelled")}
        except Exception as exc:
            self.fail(request or {}, exc)
        else:
            if request is not None:
                self.reply(request, result=result)

    def cancel(self, session: _Session) -> list[str]:
        session.discard_pending()
        if session.host_wait:
            session.host_wait.future.cancel()
            session.host_wait = None
        task = session.turn
        if task is not None and not task.cancelling() and task.cancel():
            recovered = [] if session.preempting else session.interrupt()
            try:
                if session.turn_request is not None:
                    cancel_res: dict = {"stopReason": "cancelled"}
                    if (session.turn_request.get("method") == "session/prompt"
                            and session.desk_version >= 2):
                        cancel_res["_meta"] = {"steward": self.deliverable_summary(
                            session, state="INCOMPLETE", stop_detail="cancelled")}
                    self.reply(session.turn_request, result=cancel_res)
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
        clear_inbox = _flag(params, "clearInbox", True)
        if undo:
            session.writable()
        root = session.store.session_id
        groups = reap.session_groups(reap._read(root, self.store_root), root, session.sid)
        running = set(session.store.running_here)
        present = {g['pgid'] for g in groups if reap._alive(g['pgid'], g['start_token'])}
        session.preempting = True
        try:
            cleared_inbox = self._clear_pending_inbox(session, reason="reap") if clear_inbox else []
            task = await self.stop_turn(session, grace)
            sweep = await _to_daemon_thread(partial(reap.sweep_session_children, session.sid, grace=grace,
                                                    store_root=self.store_root,
                                                    extra_groups=groups, stopped=task is None or task.done()))
            if session.mcp_bus is not None:
                await _to_daemon_thread(session.mcp_bus.stop_stdio)
                session.approvals.clear()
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
            history = session.store.effects(session.branch_id)
            recovery = {}
            if undo and fenced:
                try:
                    branch = session.store.branch(session.branch_id)
                    recovery = reap.undo_workspace(session.store, branch, session.entry, history,
                                                   policy=session.policy or self.policy)
                    session.last_node_id = session.store.branch(session.branch_id).head_id
                except (KeyError, OSError, RuntimeError, ValueError) as exc:
                    recovery['error'] = str(exc)  # A conflict does not undo the process fence.
            return dict(sessionId=session.sid, cancelled=task is not None, fenced=fenced,
                        recoveredBranches=sorted(recovered), changed=recovery.get('changed', False),
                        undone=recovery.get('undone', False), workspaceUndone=recovery.get('workspace_undone', False),
                        fullyUndone=recovery.get('fully_undone', False),
                        uncommittedWorkspaceChanges=recovery.get('uncommitted_workspace_changes', False),
                        externalEffects=len(history.operations), pendingEffects=len(history.pending),
                        clearedInbox=cleared_inbox,
                        killedPgids=sorted(set(sweep['killed_pgids']) | (present if fenced else set())),
                        killedEscapedPids=sweep['killed_escaped_pids'],
                        **({'error': recovery['error']} if 'error' in recovery else {}))
        finally:
            session.preempting = False

    async def close(self, session: _Session) -> None:
        task = await self.stop_turn(session, 2.0)
        session.approvals.clear()
        if session.mcp_bus is not None:
            await _to_daemon_thread(session.mcp_bus.close)
        sweep = await _to_daemon_thread(partial(reap.sweep_session_children, session.sid,
                                                store_root=self.store_root,
                                                stopped=task is None or task.done()))
        if not sweep['fenced']:
            raise RuntimeError('session did not stop')
        try:
            session.store.close()
        finally:
            self.sessions.pop(session.sid, None)

    def submit(self, request: dict) -> asyncio.Task | None:
        """Non-blocking JSON-RPC router: resolves client replies immediately and offloads slow work."""
        if (not isinstance(request, dict) or request.get("jsonrpc") != "2.0"
                or type(request.get("id")) not in (str, int, float, type(None))):
            self.fail({"id": None}, _RpcError(-32600, "Invalid request"))
            return None
        if "method" not in request and "id" in request:
            future = self.pending.pop(request["id"], None)
            if future is not None:
                if not future.done():
                    if "error" in request:
                        future.set_exception(ValueError(f"Client RPC failed: {request['error']}"))
                    else:
                        future.set_result(request.get("result"))
                return None
            if "result" in request or "error" in request:
                return None  # A reply can arrive after its prompt was cancelled.
        if not isinstance(request.get("method"), str):
            self.fail({"id": None}, _RpcError(-32600, "Invalid request"))
            return None
        method, params = request["method"], request.get("params", {})
        if not isinstance(params, dict):
            self.fail(request, ValueError("params must be an object"))
            return None
        sid_hint = params.get("sessionId") if isinstance(params.get("sessionId"), str) else None
        root_key = sid_hint.split(".", 1)[0] if sid_hint else None
        pending_op = self.session_ops.get(root_key) if root_key else None
        if pending_op is not None and not pending_op.done() and method not in (
                "_session/status", "_steward/status", "_steward/events", "_steward/trace",
                "_steward/telemetry", "session/list"):
            async def _after_pending() -> None:
                await asyncio.gather(pending_op, return_exceptions=True)
                if (inner := self._execute(request, method, params, track_session=False)) is not None:
                    await inner

            return self._track_task(_after_pending(), root_key=root_key)
        return self._execute(request, method, params, track_session=True)

    def _execute(self, request: dict, method: str, params: dict, *, track_session: bool) -> asyncio.Task | None:
        try:
            if method == "session/list":
                scanner = self._prepare_list_sessions(params)

                async def _run_list() -> None:
                    try:
                        self.reply(request, result=await asyncio.to_thread(scanner))
                    except Exception as exc:
                        self.fail(request, exc)

                return self._track_task(_run_list())

            if method == "_steward/events":
                self.reply(request, result=self.events(self.session(params), params))
                return None

            if method in ("_session/status", "_steward/status"):
                result, diff = self._prepare_status(self.session(params), params)
                if diff is None:
                    self.reply(request, result=result)
                    return None

                async def _run_status_diff() -> None:
                    try:
                        result.update(await asyncio.to_thread(diff))
                    except Exception as exc:
                        self.fail(request, exc)
                    else:
                        self.reply(request, result=result)

                return self._track_task(_run_status_diff())

            if method == "_steward/trace":
                worker = self._prepare_trace(self.session(params), params)

                async def _run_trace() -> None:
                    try:
                        self.reply(request, result=await asyncio.to_thread(worker))
                    except Exception as exc:
                        self.fail(request, exc)

                return self._track_task(_run_trace())

            if method == "_steward/telemetry":
                worker = self._prepare_telemetry(params)

                async def _run_telemetry() -> None:
                    try:
                        self.reply(request, result=await asyncio.to_thread(worker))
                    except Exception as exc:
                        self.fail(request, exc)

                return self._track_task(_run_telemetry())

            if method == "session/cancel":
                session = self.session(params)
                clear_inbox = _flag(params, "clearInbox", False)
                has_mcp = session.turn is not None and session.mcp_bus is not None and bool(session.mcp_bus.clients)
                has_wait = session.host_wait is not None
                active_task = session.turn
                self.cancel(session)
                if clear_inbox:
                    self._clear_pending_inbox(session, reason="cancel")
                if not has_mcp and not has_wait:
                    self.reply(request, result={})
                    return None

                async def _finish_cancel() -> None:
                    try:
                        if active_task is not None and not active_task.done():
                            grace = 2.0 if has_mcp else 0.5
                            await asyncio.wait((active_task,), timeout=grace)
                            if not active_task.done():
                                active_task.cancel()
                                await asyncio.wait((active_task,), timeout=1.0)
                        if has_mcp and session.mcp_bus is not None:
                            await _to_daemon_thread(session.mcp_bus.stop_stdio)
                            session.approvals.clear()
                    except Exception as exc:
                        self.fail(request, exc)
                    else:
                        self.reply(request, result={})

                return self._track_task(_finish_cancel(),
                                        root_key=session.store.session_id if track_session else None)

            if method == "_steward/reap":
                session = self.session(params)
                _integer(params, "graceMs", 500, 0)
                if _flag(params, "undo", False):
                    session.writable()
                _flag(params, "clearInbox", True)

                async def _run_reap() -> None:
                    try:
                        self.reply(request, result=await self.reap(session, params))
                    except Exception as exc:
                        self.fail(request, exc)

                return self._track_task(_run_reap(),
                                        root_key=session.store.session_id if track_session else None)

            if method == "session/close":
                session = self.session(params)
                self.cancel(session)

                async def _run_close() -> None:
                    try:
                        await self.close(session)
                    except Exception as exc:
                        self.fail(request, exc)
                    else:
                        self.reply(request, result={})

                return self._track_task(_run_close(),
                                        root_key=session.store.session_id if track_session else None)

            self._dispatch_sync(request, method, params)
            return None
        except Exception as exc:
            self.fail(request, exc)
            return None

    def _dispatch_sync(self, request: dict, method: str, params: dict) -> None:
        opened = None
        if method == "initialize":
            client = _object(_object(_object(params, 'clientCapabilities'), '_meta'), 'steward')
            desk = {key for key in ('askHost', 'milestones') if _flag(client, key, False)}
            if 'deskProtocolVersion' in client:
                ver = client['deskProtocolVersion']
                if type(ver) is not int or ver not in (1, 2):
                    raise ValueError('unsupported deskProtocolVersion; expected 1 or 2')
                desk_version = ver
            else:
                desk_version = 1 if desk else 0
            self.desk, self.desk_version = desk, desk_version
            result = {"protocolVersion": 1, "agentInfo": {"name": "steward", "version": VERSION},
                      "agentCapabilities": {"loadSession": True,
                                            "mcpCapabilities": {"http": True, "sse": False},
                                            "sessionCapabilities": {k: {} for k in ("list", "resume", "fork", "close")},
                                            "promptCapabilities": {"image": True},
                                            "_meta": {"steering": {"supported": True}, "steward": {
                                                'hotplug': True, 'deskProtocolVersion': DESK_PROTOCOL_VERSION,
                                                'writeDirs': True, 'foldTokens': True, 'softFoldTokens': True,
                                                'readOnlyExec': True,
                                                'askHost': True, 'milestones': True,
                                                'hostTools': True, 'packTools': True, 'events': True,
                                                'budget': True, 'artifacts': True,
                                                'runtime': {
                                                    'overlayReady': overlay.is_namespace_ready(),
                                                    'telemetryEnabled': _telemetry.is_enabled(),
                                                },
                                                "contractVersion": 1, "readMounts": True, "methods": _METHODS, "hostBridge": {
                                                    "server": "dsbot", "tools": [_DSBOT_LIST, _DSBOT_CALL]}}}}}
        elif method in ("session/new", "session/load", "session/resume", "session/fork"):
            opened, extra = self.open_session(params, method)
            result = {**self.configuration(opened), **extra}
            if method == "session/load":
                self.replay_history(opened)
        elif method == "_session/steering":
            result = self.steer(self.session(params), params)
        elif method in _METHODS:
            session = self.session(params)
            if method == "_steward/contract":
                result = self.contract(session, params)
            elif method == '_steward/reconfigure':
                result = self.reconfigure(session, params)
            else:
                session.idle()
                if method == "_steward/undo":
                    result = self.undo(session, params)
                else:
                    operation = (self.race(session, params) if method == "_steward/race" else
                                 self.review_result(session, params))
                    self.start(session, request, operation)
                    return
        elif method in ("session/prompt", "session/set_config_option", "session/set_mode", "session/set_model"):
            session = self.session(params)
            result = {}
            if method == "session/prompt":
                session.idle()
                self.start_prompt(session, request, params.get("prompt"))
                return
            if method == "session/set_config_option":
                result = self.configure(session, _required_str(params, "configId"),
                                        _required_str(params, "value"))
            elif method == "session/set_mode":
                self.configure(session, "mode", _required_str(params, "modeId"))
            else:
                self.configure(session, "model", _required_str(params, "modelId"))
        else:
            raise _RpcError(-32601, "Method not found")
        self.reply(request, result=result)
        if opened is not None:
            self.update(opened.sid, "available_commands_update", availableCommands=[
                {"name": "compact", "description": "Fold older context"}])
            if opened.desk_version >= 2:
                self.usage_update(opened)
            if method in ("session/fork", "session/resume") and opened.entry["title"]:
                self.info_update(opened)

    async def dispatch(self, request: dict) -> None:
        task = self.submit(request)
        if task is not None:
            await task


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
                reap.emergency_kill_session(sid, bridges=extra, store_root=server.store_root)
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
    with suppress(ValueError):
        overlay.ensure_namespace()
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
                server.submit(request)
    finally:
        watchdog = watchdog or _arm_eof_watchdog(server)
        try:
            if server.bg_tasks:
                await asyncio.gather(*list(server.bg_tasks), return_exceptions=True)
            await asyncio.gather(*(server.close(session) for session in list(server.sessions.values())))
        except BaseException:
            watchdog(failed=True)
            raise
        else:
            watchdog()
    return 0
