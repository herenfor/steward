"""Standard MCP client transports and fixed peripheral tools."""
from __future__ import annotations

import http.client
import json
import os
import re
import select
import signal
import subprocess
import threading
import time
import uuid
from collections import deque
from collections.abc import Sequence
from contextlib import suppress
from functools import partial
from urllib.request import Request

from agent_runtime.batch import TaskSpec

from . import __version__, artifacts, auth, config, logstream, media, packs, reap
from .llm import _ACTIVE_ABORT, _ACTIVE_ROLE, _AbortHandle, _ConnectionPool, _to_daemon_thread, ModelTransportError
from .paths import DeclaredTool, DeclaredToolPack, READ_FLAGS, absolute_parent
from .tools import (ApprovalRequest, BASH_HEAD_BYTES, BASH_TAIL_BYTES, Effect, Invocation, MAX_BASH_BYTES,
                    SENSITIVE_ENV_KEYS, Tools, Write, _SPILL_GREP_TIP, _ToolView, _definition, _opt_str, _req_str)

MCP_SCHEMA = "steward.mcp.v1"
MCP_CATALOG_PREFIX = "Active MCP servers: "
MCP_PROTOCOL_VERSION = "2025-06-18"
MCP_LIST = "mcp_list"
MCP_CALL = "mcp_call"
MCP_NOTE = (
    "Use mcp_list to inspect enabled MCP servers, search their tools or resources, and view a tool's input schema.\n"
    "Use mcp_call(server=..., tool=..., arguments=...) to invoke a tool or mcp_call(server=..., uri=...) to read a resource."
)
MCP_DEFINITIONS = (
    _definition(MCP_LIST, "List or search MCP tools or resources, or inspect a tool's input schema.", {
        "server": {"type": "string"}, "query": {"type": "string"}, "tool": {"type": "string"},
        "kind": {"type": "string", "enum": ["tools", "resources"]},
    }, []),
    _definition(MCP_CALL, "Invoke an MCP tool or read an MCP resource.", {
        "server": {"type": "string"}, "tool": {"type": "string"}, "arguments": {"type": "object"},
        "uri": {"type": "string"},
    }, ["server"]),
)
_SUPPORTED_VERSIONS = {MCP_PROTOCOL_VERSION, "2025-03-26", "2024-11-05"}
_NAME = re.compile(r"[A-Za-z0-9_.-]{1,64}")
_HEADER = re.compile(r"[!#$%&'*+.^_`|~0-9A-Za-z-]+")
_HOST_SERVER = "@host"
_PACK_SERVER_PREFIX = "@pack:"
_MAX_TOOL_ARGS_ENV_BYTES = 32768


def _declared_row(tool: DeclaredTool) -> dict:
    return {
        "name": tool.name,
        "description": tool.description,
        "inputSchema": tool.input_schema,
        "annotations": {"readOnlyHint": tool.read_only},
    }


def _string_map(value, field, *, acp=False) -> dict[str, str]:
    if acp and isinstance(value, list):
        if not all(isinstance(row, dict) and isinstance(row.get("name"), str)
                   and isinstance(row.get("value"), str) for row in value):
            raise ValueError(f"MCP {field} must contain name/value pairs")
        value = {row["name"]: row["value"] for row in value}
    if not isinstance(value, dict) or not all(isinstance(k, str) and isinstance(v, str) for k, v in value.items()):
        raise ValueError(f"MCP {field} must map strings to strings")
    return dict(value)


def validate_server(name: str, spec: dict) -> dict:
    if not isinstance(name, str) or not _NAME.fullmatch(name):
        raise ValueError("invalid MCP server name (expected 1–64 letters, digits, dots, underscores or hyphens)")
    if not isinstance(spec, dict):
        raise ValueError(f"MCP server {name} must be an object")
    # Stage 1 accepted URL-only declarations for HTTP OAuth resources.
    enabled = spec.get("enabled", True)
    transport = spec.get("transport", "http" if "url" in spec else None)
    if not isinstance(enabled, bool):
        raise ValueError(f"MCP server {name}: enabled must be a boolean")
    timeout = spec.get("timeout", 120)
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or not (1 <= timeout <= 1800):
        raise ValueError(f"MCP server {name}: timeout must be between 1 and 1800 seconds")
    result = dict(enabled=enabled, transport=transport, timeout=timeout)
    if transport == "http":
        url, headers = spec.get("url"), _string_map(spec.get("headers", {}), "headers")
        if any(not _HEADER.fullmatch(k) or re.search(r"[\x00-\x08\x0a-\x1f\x7f]|[^\x00-\xff]", v)
               for k, v in headers.items()):
            raise ValueError(f"MCP server {name}: invalid HTTP header")
        try:
            auth._transport_url(url)
            if "oauth" in spec:
                oauth = auth._declarative_metadata(spec["oauth"])
                if (oauth.get("credential_key", auth.mcp_key(name)) != auth.mcp_key(name)
                        or auth.canonical_resource_uri(oauth.get("resource", url)) != auth.canonical_resource_uri(url)):
                    raise auth.AuthError("credential key and resource must match the MCP server")
                result["oauth"] = oauth
        except auth.AuthError as exc:
            raise ValueError(f"MCP server {name}: {exc}") from None
        return result | dict(url=url, headers=headers)
    if transport == "stdio":
        command, args = spec.get("command"), spec.get("args", [])
        env = _string_map(spec.get("env", {}), "env")
        if not isinstance(command, str) or not command.strip() or "\0" in command:
            raise ValueError(f"MCP server {name}: command must be a non-empty string")
        if not isinstance(args, list) or not all(isinstance(arg, str) and "\0" not in arg for arg in args):
            raise ValueError(f"MCP server {name}: args must be a list of strings")
        if any(not k or "=" in k or "\0" in k + v for k, v in env.items()):
            raise ValueError(f"MCP server {name}: invalid environment variable")
        return result | dict(command=command, args=list(args), env=env)
    raise ValueError(f"MCP server {name}: transport must be http or stdio")


def validate_servers(servers: dict) -> dict[str, dict]:
    if not isinstance(servers, dict):
        raise ValueError("mcp_servers must be a JSON object")
    return {name: validate_server(name, spec) for name, spec in servers.items()}


def select_cli_servers(cfg, *, include: list[str] | None = None, no_mcp: bool = False) -> dict[str, dict]:
    if no_mcp:
        return {}
    servers = cfg.get("mcp_servers", {})
    if include:
        for name in include:
            if name not in servers:
                raise ValueError(f"unknown MCP server: {name}")
        return {name: servers[name] for name in include}
    return {name: spec for name, spec in servers.items() if spec.get("enabled", True)}


def parse_acp_servers(servers: list) -> dict[str, dict]:
    if not isinstance(servers, list):
        raise ValueError("mcpServers must be a list")
    result = {}
    for row in servers:
        if not isinstance(row, dict):
            raise ValueError("mcpServers must contain objects")
        name = row.get("name")
        transport = row.get("type", "http" if name == "dsbot" and "command" not in row else "stdio")
        if name == "dsbot" and transport == "http":
            continue
        if transport == "sse":
            raise ValueError("unsupported MCP transport: sse")
        spec = dict(row, transport=transport, enabled=True)
        if transport == "http":
            spec["headers"] = _string_map(row.get("headers", {}), "headers", acp=True)
        elif transport == "stdio":
            spec["env"] = _string_map(row.get("env", {}), "env", acp=True)
        validated = validate_server(name, spec)
        if name in result:
            raise ValueError(f"duplicate MCP server: {name}")
        result[name] = validated
    return result


class McpError(RuntimeError):
    pass


class _RpcError(McpError):
    def __init__(self, error):
        self.code = error.get("code")
        super().__init__(f"MCP RPC failed ({self.code}): {error.get('message', 'no message')}")


def _matching(payload, rpc_id):
    return (isinstance(payload, dict) and payload.get("jsonrpc") == "2.0"
            and type(payload.get("id")) is int and payload["id"] == rpc_id
            and ("result" in payload or "error" in payload))


class _McpAbort(_AbortHandle):
    cancelled = False

    def abort(self):
        self.cancelled = True
        super().abort()


def _check_abort():
    if getattr(_ACTIVE_ABORT.get(), "cancelled", False):
        raise McpError("MCP request cancelled")


async def _blocking(fn, /, *args, **kwargs):
    abort = _McpAbort()
    token = _ACTIVE_ABORT.set(abort)
    try:
        return await _to_daemon_thread(partial(fn, *args, **kwargs), on_cancel=abort.abort)
    finally:
        _ACTIVE_ABORT.reset(token)


class _Client:
    def __init__(self, name: str, timeout: float):
        self.name, self.timeout = name, timeout
        self._lock = threading.Lock()
        self._closed = self._initialized = False
        self._next_id = 0
        self._protocol = MCP_PROTOCOL_VERSION

    def _rpc(self, method, params, *, notification=False):
        _check_abort()
        message = dict(jsonrpc="2.0", method=method, params=params)
        if not notification:
            self._next_id += 1
            message["id"] = self._next_id
        reply = self._exchange(message)
        if notification:
            return {}
        if "error" in reply:
            raise _RpcError(reply["error"])
        result = reply["result"]
        if not isinstance(result, dict):
            raise McpError("invalid MCP result")
        return result

    def _initialize(self):
        if self._initialized:
            return
        self._protocol = MCP_PROTOCOL_VERSION
        info = self._rpc("initialize", {"protocolVersion": self._protocol, "capabilities": {},
                                       "clientInfo": {"name": "steward", "version": __version__}})
        if info.get("protocolVersion") not in _SUPPORTED_VERSIONS:
            raise McpError("unsupported MCP protocol version")
        self._protocol = info["protocolVersion"]
        self._rpc("notifications/initialized", {}, notification=True)
        self._initialized = True

    def _check_open(self):
        _check_abort()
        if self._closed:
            raise McpError("MCP client is closed")


class StdioMcpClient(_Client):
    def __init__(self, name: str, spec: dict, *, session_id: str | None = None, timeout: float | None = None, store_root=None):
        super().__init__(name, spec.get("timeout", 120) if timeout is None else timeout)
        self.spec, self.session_id = spec, session_id
        self.store_root = store_root
        self._proc = None
        self._drain = None
        self._buffer = bytearray()
        self._stderr = deque(maxlen=4)

    def _spawn(self):
        sid = self.session_id
        self._stderr = deque(maxlen=4)
        self._env_token = reap.new_runtime_token(sid, self.store_root) if sid is not None else ""
        env = {
            k: v for k, v in os.environ.items()
            if k not in SENSITIVE_ENV_KEYS and k not in ("AGENT_RUNTIME_TOKEN", artifacts.ARTIFACT_ENV)
        }
        env.update(self.spec.get("env", {}))
        if sid is not None:
            env["AGENT_RUNTIME_TOKEN"] = self._env_token
        try:
            proc = self._proc = subprocess.Popen(
                [self.spec["command"], *self.spec.get("args", [])], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                stderr=subprocess.PIPE, start_new_session=True, close_fds=True, env=env, bufsize=0)
        except OSError:
            raise McpError(f"could not start MCP server {self.name}") from None
        self._drain = None
        reap.register_process_group(sid, f"mcp:{self.name}", proc.pid, self._env_token, self.store_root)
        self._buffer.clear()
        self._drain = threading.Thread(target=self._drain_stderr, args=(proc.stderr, self._stderr), daemon=True)
        self._drain.start()
        os.set_blocking(proc.stdin.fileno(), False)

    @staticmethod
    def _drain_stderr(stream, tail):
        try:
            while chunk := stream.read(1024):
                tail.append(chunk)
        except (OSError, ValueError):
            pass  # Shutdown may close a pipe held open by a descendant.
        finally:
            stream.close()

    def _stderr_hint(self):
        text = b"".join(list(self._stderr)).decode("utf-8", errors="replace")
        text = re.sub(r"\x1b\[[0-?]*[ -/]*[@-~]", "", text)
        for secret in (*self.spec.get("env", {}).values(), *(os.environ.get(k, "") for k in SENSITIVE_ENV_KEYS)):
            if secret:
                text = text.replace(secret, "[redacted]")
        text = re.sub(r"(?i)(bearer\s+|(?:token|secret|password|api[_-]?key)\s*[=:]\s*)\S+", r"\1[redacted]", text)
        text = " ".join("".join(c if c.isprintable() else " " for c in text).split())[-240:]
        return f" (server stderr: {text})" if text else ""

    def _wait_fd(self, fd, deadline, *, write=False):
        while True:
            self._check_open()
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("MCP stdio request timed out")
            readable, writable, _ = select.select([] if write else [fd], [fd] if write else [], [], min(remaining, 0.1))
            if readable or writable:
                return

    def _exchange(self, message):
        proc = self._proc
        deadline = time.monotonic() + self.timeout
        data = memoryview(json.dumps(message).encode() + b"\n")
        fd = proc.stdin.fileno()
        while data:
            self._wait_fd(fd, deadline, write=True)
            try:
                data = data[os.write(fd, data):]
            except BlockingIOError:
                continue
        if "id" not in message:
            return None
        fd = proc.stdout.fileno()
        while True:
            self._check_open()
            if time.monotonic() >= deadline:
                raise TimeoutError("MCP stdio request timed out")
            if (end := self._buffer.find(b"\n")) >= 0:
                raw = self._buffer[:end]
                del self._buffer[:end + 1]
                payload = json.loads(raw)
                if _matching(payload, message["id"]):
                    return payload
                continue
            self._wait_fd(fd, deadline)
            if not (chunk := os.read(fd, 65536)):
                raise McpError(f"MCP server {self.name} closed stdout")
            self._buffer.extend(chunk)

    def request(self, method: str, params: dict) -> dict:
        with self._lock:
            self._check_open()
            try:
                if self._proc is None or self._proc.poll() is not None:
                    self._stop()
                    self._spawn()
                self._initialize()
                return self._rpc(method, params)
            except _RpcError as exc:
                if not self._initialized:
                    self._stop()
                    if hint := self._stderr_hint():
                        raise McpError(str(exc) + hint) from None
                raise
            except BaseException as exc:
                self._stop()
                hint = self._stderr_hint()
                if isinstance(exc, (OSError, ValueError)) and not isinstance(exc, TimeoutError):
                    raise McpError(f"MCP stdio exchange failed for {self.name}" + hint) from None
                if isinstance(exc, (McpError, TimeoutError)) and hint:
                    raise type(exc)(str(exc) + hint) from None
                raise

    def _stop(self):
        proc, self._proc = self._proc, None
        self._initialized = False
        if proc is None:
            return
        proc.stdin.close()
        exited = False
        try:
            for sig, delay in ((None, 0.3), (signal.SIGTERM, 0.5), (signal.SIGKILL, 1.0)):
                if sig is not None and proc.poll() is None:
                    with suppress(ProcessLookupError):
                        os.killpg(proc.pid, sig)
                try:
                    proc.wait(timeout=delay)
                    exited = True
                    break
                except subprocess.TimeoutExpired:
                    pass
            if self.session_id is not None:
                # A leader that exited on EOF can still have descendants, including setsid escapees.
                exited = reap.sweep_session_children(self.session_id, tokens={self._env_token},
                                                     stopped=exited, store_root=self.store_root)["fenced"]
        finally:
            if self._drain is not None:
                self._drain.join(timeout=0.2)
            proc.stdout.close()
            # Popen uses unbuffered pipes, so closing stderr cannot wait on a
            # buffered-reader lock if a descendant still holds the write end.
            proc.stderr.close()
            reap.unregister_process_group(self.session_id, self._env_token, escaped=not exited, store_root=self.store_root)

    def close(self):
        self._closed = True
        self.stop()

    def stop(self):
        with self._lock:
            self._stop()


class _HttpStatus(McpError):
    def __init__(self, status):
        self.status = status
        super().__init__(f"MCP HTTP status {status}")


class _SseReply(Exception):
    """Leave the pool without draining an indefinitely open SSE stream."""


def _read_sse(response, rpc_id):
    data = []
    for raw_line in response:
        _check_abort()
        line = raw_line.rstrip(b"\r\n")
        if line.startswith(b"data:"):
            data.append(line[5:].removeprefix(b" "))
        elif not line and data:
            payload = json.loads(b"\n".join(data))
            data.clear()
            if _matching(payload, rpc_id):
                return payload
    if data:
        payload = json.loads(b"\n".join(data))
        if _matching(payload, rpc_id):
            return payload
    raise McpError("MCP SSE stream ended without a matching reply")


class HttpMcpClient(_Client):
    def __init__(self, name: str, spec: dict, *, timeout: float | None = None):
        super().__init__(name, spec.get("timeout", 120) if timeout is None else timeout)
        self.url = spec["url"]
        auth._transport_url(self.url)
        self._headers = {k.lower(): v for k, v in spec.get("headers", {}).items()}
        self._pool = _ConnectionPool(60)
        self._session = None
        self._authorization = None
        self._auth_generation = None
        self._active = None

    def _build_request(self, method, message=None, *, authorization=None):
        headers = self._headers | {"content-type": "application/json", "accept": "application/json, text/event-stream",
                                   "mcp-protocol-version": self._protocol}
        for key in ("authorization", "mcp-session-id", "content-length", "transfer-encoding", "host"):
            headers.pop(key, None)
        if self._session is not None:
            headers["mcp-session-id"] = self._session
        req = Request(self.url, json.dumps(message).encode() if message is not None else None, headers, method=method)
        if authorization is not None:
            req.add_unredirected_header("Authorization", authorization)
        return req

    def _notify_cancelled(self, req_id, *, authorization=None):
        payload = {"jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": req_id}}
        req = self._build_request("POST", payload, authorization=authorization)
        token = _ACTIVE_ABORT.set(None)
        try:
            with suppress(Exception):
                with self._pool.response(req, 1.5, replayable=False):
                    pass
        finally:
            _ACTIVE_ABORT.reset(token)

    def _send(self, method, message=None, *, authorization=None, timeout=None):
        _check_abort()
        req = self._build_request(method, message, authorization=authorization)
        req_id = message.get("id") if isinstance(message, dict) else None
        try:
            replayable = not message or message['method'] != 'tools/call'
            with self._pool.response(req, self.timeout if timeout is None else timeout, replayable=replayable) as response:
                status = response.status
                if 300 <= status < 400:
                    raise McpError("MCP HTTP redirect refused")
                if not 200 <= status < 300:
                    raise _HttpStatus(status)
                if method == "DELETE":
                    return None
                if (session := response.headers.get("Mcp-Session-Id")) is not None:
                    if not re.fullmatch(r"[!-~]+", session):
                        raise McpError("invalid MCP session ID")
                    self._session = session
                if "id" not in message:
                    return None
                ctype = response.headers.get_content_type()
                if ctype == "text/event-stream":
                    reply = _read_sse(response, message["id"])
                    if not response.isclosed():
                        raise _SseReply(reply)
                    return reply
                if ctype == "application/json":
                    reply = json.load(response)
                    if _matching(reply, message["id"]):
                        return reply
                raise McpError("MCP HTTP response did not contain a matching reply")
        except _SseReply as done:
            return done.args[0]
        except BaseException as exc:
            if req_id is not None and (getattr(_ACTIVE_ABORT.get(), "cancelled", False) or isinstance(exc, TimeoutError)):
                self._notify_cancelled(req_id, authorization=authorization)
            if isinstance(exc, (OSError, ValueError, http.client.HTTPException, ModelTransportError)):
                raise McpError(f"MCP HTTP exchange failed for {self.name}") from None
            raise

    def _resolve_auth(self, *, retry=False):
        authorization = self._headers.get('authorization')
        if authorization is None:
            refresh = {}
            if retry and self._authorization:
                refresh = dict(force_refresh=True, rejected_token=self._authorization.removeprefix('Bearer '))
            try:
                token = auth.get_access_token(auth.mcp_key(self.name), resource=self.url, **refresh)
            except auth.AuthRequiredError:
                token = None
            except auth.AuthError:
                raise McpError(self._login_hint()) from None
            if token:
                authorization = f"Bearer {token}"
        try:
            stat = config.auth_path().stat()
            generation = stat.st_mtime_ns, stat.st_size
        except FileNotFoundError:
            generation = None
        if generation != self._auth_generation or authorization != self._authorization:
            self._session = None
            self._initialized = False
            self._auth_generation, self._authorization = generation, authorization

    def _login_hint(self):
        return f'MCP server {self.name} requires authentication; run steward mcp login {self.name}'

    def _exchange(self, message):
        return self._send('POST', message, authorization=self._authorization)

    def request(self, method: str, params: dict) -> dict:
        with self._lock:
            self._active = _ACTIVE_ABORT.get() or _McpAbort()
            token = _ACTIVE_ABORT.set(self._active)
            try:
                self._check_open()
                self._resolve_auth()
                retried_auth = retried_session = False
                while True:
                    try:
                        self._initialize()
                        return self._rpc(method, params)
                    except _HttpStatus as exc:
                        if exc.status == 401:
                            if retried_auth or 'authorization' in self._headers:
                                raise McpError(self._login_hint()) from None
                            # Also re-probe a previously empty vault: Desk may have just logged in.
                            self._resolve_auth(retry=True)
                            if self._authorization is None:
                                raise McpError(self._login_hint()) from None
                            retried_auth = True
                            continue
                        if exc.status != 404 or self._session is None:
                            raise
                        self._session = None
                        self._initialized = False
                        if retried_session or method == 'tools/call':
                            raise
                        retried_session = True
            finally:
                self._active = None
                _ACTIVE_ABORT.reset(token)

    def close(self):
        self._closed = True
        if (active := self._active) is not None:
            active.abort()
        try:
            if self._lock.acquire(timeout=0.3):
                try:
                    if self._session is not None:
                        with suppress(McpError):
                            self._send("DELETE", authorization=self._authorization, timeout=2)
                        self._session = None
                finally:
                    self._lock.release()
        finally:
            self._pool.close()


def _format_content(block, images=None):
    kind = block.get("type")
    mime = block.get('mimeType', '')
    if images is not None and isinstance(mime, str) and mime.startswith('image/'):
        data = block.get('data') if kind == 'image' else block.get('blob')
        if isinstance(data, str) and data:
            images.append((mime, data))
    if kind == "text" or "text" in block:
        return block.get("text", "")
    if kind == "resource":
        return _format_content(block.get("resource", {}), images)
    if kind in ("image", "audio"):
        return f"[{kind}: {block.get('mimeType', 'unknown')}]"
    if "uri" in block:
        uri = block["uri"]
        return f"[resource: {uri}{' (binary)' if 'blob' in block else ''}]"
    return ""


def _call_fields(tool, arguments, uri):
    if (tool is None) == (uri is None):
        raise ValueError("mcp_call requires exactly one of tool or uri")
    if not isinstance(tool if tool is not None else uri, str) or not (tool or uri).strip():
        raise ValueError("tool or uri must be a non-empty string")
    if arguments is not None and not isinstance(arguments, dict):
        raise ValueError("arguments must be an object")


class McpBus:
    def __init__(self, servers: dict[str, dict] | None = None, *, session_id: str | None = None, store_root=None,
                 tool_packs: Sequence[DeclaredToolPack] = (), host_tools: Sequence[DeclaredTool] = (),
                 host_caller=None):
        validated = validate_servers(servers or {})
        self.session_id = session_id
        self.store_root = store_root
        self.timeouts = {name: spec["timeout"] for name, spec in validated.items()}
        self.clients = {
            name: (
                StdioMcpClient(name, spec, session_id=session_id, timeout=spec["timeout"], store_root=store_root)
                if spec["transport"] == "stdio"
                else HttpMcpClient(name, spec, timeout=spec["timeout"])
            )
            for name, spec in validated.items()
        }
        self._tools: dict[str, dict[str, dict]] = {}
        self.host_tools: dict[str, DeclaredTool] = {}
        for descriptor in host_tools:
            if descriptor.name in self.host_tools:
                raise ValueError(f"duplicate host tool: {descriptor.name}")
            self.host_tools[descriptor.name] = descriptor
        self.host_caller = host_caller
        self.pack_providers: dict[str, tuple[DeclaredToolPack, dict[str, DeclaredTool]]] = {}
        for pack in tool_packs:
            if not pack.tools:
                continue
            key = f"{_PACK_SERVER_PREFIX}{pack.name}"
            if key in self.pack_providers:
                raise ValueError(f"duplicate tool pack provider: {key}")
            tools_map: dict[str, DeclaredTool] = {}
            for descriptor in pack.tools:
                if descriptor.name in tools_map:
                    raise ValueError(f"duplicate tool {descriptor.name} in {key}")
                tools_map[descriptor.name] = descriptor
            self.pack_providers[key] = (pack, tools_map)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def __bool__(self):
        return bool(self.clients or self.host_tools or self.pack_providers)

    def server_names(self) -> tuple[str, ...]:
        return tuple(sorted((
            *self.clients.keys(),
            *((_HOST_SERVER,) if self.host_tools else ()),
            *self.pack_providers.keys(),
        )))

    def _virtual_tools(self, server: str) -> dict[str, DeclaredTool] | None:
        if server == _HOST_SERVER and self.host_tools:
            return self.host_tools
        if server in self.pack_providers:
            return self.pack_providers[server][1]
        return None

    def is_virtual(self, server: str) -> bool:
        return self._virtual_tools(server) is not None

    def get_virtual_tool(self, server: str, tool: str) -> DeclaredTool:
        tools = self._virtual_tools(server)
        if tools is None:
            raise ValueError(f"unknown MCP server: {server}")
        if tool not in tools:
            raise ValueError(f"unknown tool {tool!r} on MCP server {server}")
        return tools[tool]

    def _client(self, server):
        if server not in self.clients:
            raise ValueError(f"unknown MCP server: {server}")
        return self.clients[server]

    def _entries(self, server, kind):
        if (vtools := self._virtual_tools(server)) is not None:
            if kind == "resources":
                raise ValueError(f"MCP server {server} does not support resources")
            return [_declared_row(d) for d in vtools.values()]
        client = self._client(server)
        params, rows = {}, []
        for _ in range(20):
            try:
                result = client.request(f"{kind}/list", params)
            except _RpcError as exc:
                if kind == "resources" and exc.code == -32601:
                    break
                raise
            rows.extend(result.get(kind, []))
            if not (cursor := result.get("nextCursor")):
                break
            params = {"cursor": cursor}
        if kind == "tools":
            self._tools[server] = {row["name"]: row for row in rows}
        return rows

    def list_entries(self, server=None, query=None, tool=None, kind="tools") -> str:
        if kind not in ("tools", "resources") or (kind == "resources" and tool is not None):
            raise ValueError("kind must be tools or resources; tool inspection requires kind=tools")
        all_servers = self.server_names()
        if server is None and not all_servers:
            return 'No MCP servers attached.'
        if server is not None and self.is_virtual(server) and kind == "resources":
            raise ValueError(f"MCP server {server} does not support resources")
        servers = (tuple(self.clients.keys()) if kind == "resources" else all_servers) if server is None else (server,)
        lines = []
        for name in servers:
            try:
                rows = self._entries(name, kind)
            except McpError as exc:
                if server is not None:
                    raise
                lines.append(f"Error: {name}: {exc}")
                continue
            matches = []
            for row in rows:
                label = row["name"] if kind == "tools" else row["uri"]
                if tool is not None:
                    if label == tool:
                        matches.append(json.dumps(row, ensure_ascii=False))
                    continue
                description = " ".join((row.get("description") or "").split())
                if not query or query.casefold() in f"{label} {row.get('name', '')} {description}".casefold():
                    matches.append(f"{label}: {description[:160]}" if description else label)
            if matches or not (query or tool):
                lines.append(f"{name}:\n" + ("\n".join(matches) or f"No {kind} available."))
        return "\n".join(lines) or f"No matching MCP {kind}."

    def virtual_tool_effect(self, server: str, tool: str, *, require_approval: bool = False) -> Effect:
        descriptor = self.get_virtual_tool(server, tool)
        writes = Write(0) if descriptor.read_only else Write.EXTERNAL
        if descriptor.read_only and not require_approval:
            return Effect(writes)
        operation = f"{server}/{tool}"
        return Effect(writes, approval=ApprovalRequest(f"mcp:{operation}", "fetch", operation, {"mcpServer": server}))

    def tool_effect(self, server: str, tool: str) -> Effect:
        if self.is_virtual(server):
            return self.virtual_tool_effect(server, tool)
        if server not in self._tools:
            self._entries(server, "tools")
        row = self._tools[server].get(tool, {})
        read_only = (row.get('annotations') or {}).get('readOnlyHint') is True
        meta = row.get('_meta') or {}
        approval = meta.get('steward/approval', (meta.get('steward') or {}).get('approval'))
        if approval is None:
            if read_only:
                return Effect()
            approval = {}
        if not isinstance(approval, dict):
            raise ValueError('invalid MCP approval metadata')
        operation = f'{server}/{tool}'
        scope = approval.get('scope', operation)
        title = approval.get('title') or f'mcp:{operation}'
        if not isinstance(title, str) or scope is not None and not isinstance(scope, str):
            raise ValueError('invalid MCP approval metadata')
        request = ApprovalRequest(title, 'fetch', scope, {'mcpServer': server})
        return Effect(Write(0) if read_only else Write.EXTERNAL, approval=request)

    def is_read_only_tool(self, server: str, tool: str) -> bool:
        return not self.tool_effect(server, tool).writes

    def call_raw(self, server: str, *, tool: str | None = None, arguments: dict | None = None,
                 uri: str | None = None) -> dict:
        """Keep the complete structured reply available to internal adapters."""
        _call_fields(tool, arguments, uri)
        if self.is_virtual(server):
            if uri is not None:
                raise ValueError(f"MCP server {server} does not support resources")
            raise McpError(f"virtual MCP server {server} requires McpTools dispatch")
        client = self._client(server)
        if tool is not None:
            return client.request("tools/call", {"name": tool, "arguments": arguments or {}})
        return client.request("resources/read", {"uri": uri})

    def call(self, server: str, *, tool: str | None = None, arguments: dict | None = None,
             uri: str | None = None, images=None) -> str:
        result = self.call_raw(server, tool=tool, arguments=arguments, uri=uri)
        blocks = result.get('content', result.get('contents', []))
        text = "\n".join(filter(None, (_format_content(block, images) for block in blocks)))
        return f"Error: {text}" if result.get("isError") is True else text

    def close(self):
        for client in self.clients.values():
            with suppress(Exception):
                client.close()

    def stop_stdio(self):
        for client in self.clients.values():
            if isinstance(client, StdioMcpClient):
                with suppress(Exception):
                    client.stop()


class _StreamCapture:
    """Bounded-RAM streaming capture for pack tool stdout/stderr."""

    def __init__(self, spill_dir, source: str):
        self.total = 0
        self._part = None
        self._log = None
        self._stream = None
        self._head = bytearray()
        self._tail = bytearray()
        if spill_dir is not None:
            label = re.sub(r"[^A-Za-z0-9_-]", "-", source).strip("-_")[:32] or "tool"
            stem = f"{label}-{uuid.uuid4().hex}"
            self._log = spill_dir / "logs" / f"{stem}.log"
            self._part = spill_dir / "work" / f"{stem}.part"
            with absolute_parent(self._part, create=True, mode=0o700) as (src_fd, name):
                fd = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=src_fd)
                self._stream = os.fdopen(fd, "wb")

    def write(self, data: bytes) -> None:
        self.total += len(data)
        if self._stream is not None:
            self._stream.write(data)
            return
        if len(self._head) < MAX_BASH_BYTES:
            self._head.extend(data[: MAX_BASH_BYTES - len(self._head)])
        if len(data) >= BASH_TAIL_BYTES:
            self._tail[:] = data[-BASH_TAIL_BYTES:]
        else:
            self._tail.extend(data)
            if len(self._tail) > BASH_TAIL_BYTES:
                del self._tail[: len(self._tail) - BASH_TAIL_BYTES]

    def close(self) -> None:
        if self._stream is not None:
            with suppress(OSError):
                self._stream.close()
            self._stream = None

    def cleanup(self) -> None:
        self.close()
        if self._part is not None:
            with suppress(OSError), absolute_parent(self._part) as (src_fd, name):
                os.unlink(name, dir_fd=src_fd)
            self._part = None

    def preview(self, max_bytes: int) -> str:
        self.close()
        if self.total == 0:
            self.cleanup()
            return ""
        if self._part is not None:
            with absolute_parent(self._part) as (src_fd, name):
                fd = os.open(name, READ_FLAGS, dir_fd=src_fd)
                with os.fdopen(fd, "rb") as reader:
                    text, truncated = logstream.bash_preview_stream(
                        reader, self._log, max_bytes=max_bytes,
                        head_bytes=BASH_HEAD_BYTES, tail_bytes=BASH_TAIL_BYTES, tip=_SPILL_GREP_TIP,
                    )
                if truncated:
                    with absolute_parent(self._log, create=True, mode=0o700) as (dst_fd, target):
                        os.replace(name, target, src_dir_fd=src_fd, dst_dir_fd=dst_fd)
                else:
                    with suppress(FileNotFoundError):
                        os.unlink(name, dir_fd=src_fd)
                self._part = None
            return text
        if self.total <= max_bytes:
            decoded = bytes(self._head).decode("utf-8", errors="replace")
            if len(decoded.encode("utf-8")) <= max_bytes:
                return decoded
        marker = "\n...[truncated]...\n"
        if len(marker) + 8 > max_bytes:
            marker = "..." if max_bytes >= 11 else ""
        room = max(0, max_bytes - len(marker.encode("utf-8")))
        head_n = min(BASH_HEAD_BYTES, room // 2)
        tail_n = room - head_n
        head_s = bytes(self._head[:head_n]).decode("utf-8", "ignore")
        tail_s = bytes(self._tail[-tail_n:]).decode("utf-8", "ignore") if tail_n else ""
        return head_s + marker + tail_s


class McpTools(_ToolView):
    """Compose peripherals around an ordinary tool view, without changing its constructor."""

    _peripherals = (MCP_LIST, MCP_CALL)

    def __init__(self, *, base=None, mcp_bus: McpBus | None = None, **kwargs):
        super().__init__(base if base is not None else Tools(**kwargs))
        self.mcp_bus = mcp_bus
        if mcp_bus is not None and self._wire_definitions is None:
            reserved = {d['function']['name'] for d in self._base.definitions()} & {MCP_LIST, MCP_CALL}
            if reserved:
                raise ValueError(f"custom tools define reserved MCP names {sorted(reserved)}")

    def resolve_call(self, name, arguments):
        if name in self._peripherals:
            return name, arguments
        return self._base.resolve_call(name, arguments)

    def _is_trunk(self) -> bool:
        return (getattr(self, "trunk", True)
                and not self.read_only_probe
                and _ACTIVE_ROLE.get() in (None, "trunk"))

    def _prepare_virtual_call(self, server: str, tool: str | None, payload, uri: str | None) -> tuple[DeclaredTool, dict]:
        if uri is not None:
            raise ValueError(f"MCP server {server} does not support resources")
        if not self._is_trunk():
            raise ValueError(f"{server} tools are trunk-only and unavailable in this context")
        descriptor = self.mcp_bus.get_virtual_tool(server, tool)
        validated = packs.validate_declared_arguments(descriptor, {} if payload is None else payload)
        if self.permissions == "read-only":
            if server.startswith(_PACK_SERVER_PREFIX):
                raise ValueError(f"{server} tools are unavailable in read-only mode")
            if not descriptor.read_only:
                raise ValueError(f"write tool {server}/{tool} is unavailable in read-only mode")
        return descriptor, validated

    async def resolve_effect(self, name, arguments):
        if self.mcp_bus is None or name not in (MCP_LIST, MCP_CALL):
            return await self._base.resolve_effect(name, arguments)
        if name == MCP_LIST:
            return Effect()
        server = _req_str(arguments, 'server', 'MCP server is required')
        tool = _opt_str(arguments, 'tool')
        uri, payload = _opt_str(arguments, 'uri'), arguments.get('arguments')
        _call_fields(tool, payload, uri)
        if self.mcp_bus.is_virtual(server):
            self._prepare_virtual_call(server, tool, payload, uri)
            return self.mcp_bus.virtual_tool_effect(
                server, tool,
                require_approval=server.startswith(_PACK_SERVER_PREFIX) and self.permissions == "read-only-exec",
            )
        if self.read_only_probe:
            return Effect()
        return await _blocking(self.mcp_bus.tool_effect, server, tool) if tool else Effect()

    def definitions(self) -> list[dict]:
        definitions = list(self._base.definitions())
        if self.mcp_bus is not None and self._wire_definitions is None:
            definitions.extend(MCP_DEFINITIONS)
        return definitions

    def extract_receipt(self, call, text):
        if call.name in self._peripherals:
            return None
        return self._base.extract_receipt(call, text)

    def mutates_state(self, name):
        if name in self._peripherals:
            return False
        return self._base.mutates_state(name)

    def is_exclusive(self, name):
        if name in self._peripherals:
            return False
        return self._base.is_exclusive(name)

    def _model_output(self, source, request, *args, **kwargs):
        try:
            text = request(*args, **kwargs)
        except McpError as exc:
            text = f"Error: {exc}"
        return self.spill_output(text, source=source)

    async def _attach_mcp_images(self, task_id: str, images: list[tuple[str, str]]) -> None:
        attachments = []
        for mime, data in images:
            try:
                preview = await _blocking(self.db.request, 'inspect_media', data_b64=data)
                attachments.append(media.attachment(preview))
            except ValueError:
                # Preserve unrecognized image formats; malformed base64 stays a text placeholder.
                with suppress(ValueError):
                    blob = await _blocking(self.db.request, 'put_blob', data_b64=data)
                    attachments.append(dict(mime_type=mime, blob_sha256=blob['sha256']))
        self.attach_media(task_id, attachments)

    async def _run_host_tool(self, bus: McpBus, descriptor: DeclaredTool, validated: dict, task_id: str) -> str:
        if bus.host_caller is None:
            return self.spill_output("Error: host tool caller is not configured", source=MCP_CALL)
        images: list[tuple[str, str]] = []
        try:
            result = await bus.host_caller(descriptor.name, validated, task_id, descriptor.timeout_ms)
            if isinstance(result, dict):
                blocks = result.get("content")
                if not isinstance(blocks, list) or any(not isinstance(b, dict) for b in blocks):
                    raise McpError(f"malformed host tool response for {descriptor.name}")
                if "isError" in result and not isinstance(result["isError"], bool):
                    raise McpError(f"malformed host tool response for {descriptor.name}: isError must be boolean")
                text = "\n".join(filter(None, (_format_content(block, images) for block in blocks)))
                if result.get("isError") is True:
                    text = f"Error: {text}"
            elif isinstance(result, str):
                text = result
            else:
                raise McpError(f"malformed host tool response for {descriptor.name}")
        except (McpError, ValueError) as exc:
            text = f"Error: {exc}"
        spilled = self.spill_output(text, source=MCP_CALL)
        if images and getattr(self, "db", None) is not None:
            await self._attach_mcp_images(task_id, images)
        return spilled

    def _run_pack_tool(self, bus: McpBus, pack: DeclaredToolPack, descriptor: DeclaredTool,
                       validated: dict, *, is_trunk: bool) -> str:
        source = f"pack-{pack.name}-{descriptor.name}"
        try:
            rel = packs.verify_pack_executable(pack.root, descriptor.executable or "")
        except (OSError, ValueError) as exc:
            return self.spill_output(f"Error: {exc}", source=source)
        env = self.subprocess_env()
        for key in SENSITIVE_ENV_KEYS:
            env.pop(key, None)
        env.pop(artifacts.ARTIFACT_ENV, None)
        env.pop("AGENT_RUNTIME_TOKEN", None)
        args_json = json.dumps(validated, ensure_ascii=False)
        env["STEWARD_PACK_ROOT"] = str(pack.root)
        env["STEWARD_WORKSPACE"] = str(self.workspace)
        env["STEWARD_TOOL_NAME"] = descriptor.name
        if len(args_json.encode("utf-8")) <= _MAX_TOOL_ARGS_ENV_BYTES:
            env["STEWARD_TOOL_ARGS"] = args_json
        else:
            env.pop("STEWARD_TOOL_ARGS", None)
        art_dir = (getattr(self, "_artifact_dir", None)
                   or getattr(getattr(self, "_base", None), "_artifact_dir", None)
                   or self.policy.artifact_dir)
        if self.writable and is_trunk and art_dir is not None:
            artifacts.ensure_artifact_dir(art_dir)
            env[artifacts.ARTIFACT_ENV] = str(art_dir)
        env_token = reap.new_runtime_token(bus.session_id, bus.store_root) if bus.session_id is not None else ""
        if bus.session_id is not None:
            env["AGENT_RUNTIME_TOKEN"] = env_token
        capture = _StreamCapture(self.spill_dir, source)
        try:
            try:
                proc = subprocess.Popen(
                    [str(pack.root / rel)],
                    cwd=str(self.workspace),
                    stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    start_new_session=True,
                    close_fds=True,
                    env=env,
                    bufsize=0,
                )
            except OSError as exc:
                return self.spill_output(f"Error: could not execute {pack.name}/{descriptor.name}: {exc}", source=source)
            pgid = proc.pid
            start_token = config.proc_start_token(pgid)
            registered = False
            timed_out = cancelled = False
            try:
                reap.register_process_group(bus.session_id, f"pack:{pack.name}/{descriptor.name}",
                                            pgid, env_token, bus.store_root)
                registered = bus.session_id is not None
                os.set_blocking(proc.stdin.fileno(), False)
                os.set_blocking(proc.stdout.fileno(), False)
                in_buf = memoryview((args_json + "\n").encode("utf-8"))
                in_fd: int | None = proc.stdin.fileno()
                out_fd: int | None = proc.stdout.fileno()
                deadline = time.monotonic() + descriptor.timeout_ms / 1000.0
                while in_fd is not None or out_fd is not None:
                    if getattr(_ACTIVE_ABORT.get(), "cancelled", False):
                        cancelled = True
                        break
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        timed_out = True
                        break
                    rlist = [out_fd] if out_fd is not None else []
                    wlist = [in_fd] if in_fd is not None else []
                    readable, writable, _ = select.select(rlist, wlist, [], min(remaining, 0.05))
                    if writable and in_fd is not None:
                        try:
                            written = os.write(in_fd, in_buf)
                            in_buf = in_buf[written:]
                            if not in_buf:
                                proc.stdin.close()
                                in_fd = None
                        except BlockingIOError:
                            pass
                        except OSError:
                            with suppress(OSError):
                                proc.stdin.close()
                            in_fd = None
                    if readable and out_fd is not None:
                        try:
                            data = os.read(out_fd, 65536)
                        except BlockingIOError:
                            data = None
                        except OSError:
                            data = b""
                        if data == b"":
                            proc.stdout.close()
                            out_fd = None
                        elif data:
                            capture.write(data)
                if not timed_out and not cancelled:
                    while proc.poll() is None:
                        if getattr(_ACTIVE_ABORT.get(), "cancelled", False):
                            cancelled = True
                            break
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            timed_out = True
                            break
                        with suppress(subprocess.TimeoutExpired):
                            proc.wait(timeout=min(remaining, 0.05))
            finally:
                with suppress(OSError):
                    proc.stdin.close()
                with suppress(OSError):
                    proc.stdout.close()
                exited = proc.poll() is not None
                now_token = None if not exited else config.proc_start_token(pgid)
                if not exited or now_token in (None, start_token):
                    with suppress(ProcessLookupError, OSError):
                        os.killpg(pgid, signal.SIGKILL)
                    if not exited:
                        with suppress(subprocess.TimeoutExpired):
                            proc.wait(timeout=1.0)
                        exited = proc.poll() is not None
                    wait_end = time.monotonic() + 1.0
                    while time.monotonic() < wait_end:
                        try:
                            os.killpg(pgid, 0)
                        except OSError:
                            break
                        time.sleep(0.01)
                fenced = exited
                swept = False
                if bus.session_id is not None and env_token:
                    try:
                        sweep = reap.sweep_session_children(
                            bus.session_id, grace=0.05, tokens={env_token},
                            stopped=exited, store_root=bus.store_root,
                        )
                        fenced = bool(sweep.get("fenced"))
                        swept = True
                    except (OSError, ValueError):
                        fenced = False
                if registered and not (swept and fenced):
                    reap.unregister_process_group(bus.session_id, env_token, escaped=not fenced, store_root=bus.store_root)
            if timed_out:
                rc = -1
                prefix = f"Error: pack tool {pack.name}/{descriptor.name} timed out after {descriptor.timeout_ms}ms\n"
            elif cancelled:
                rc = -1
                prefix = f"Error: pack tool {pack.name}/{descriptor.name} cancelled\n"
            else:
                rc = proc.returncode if proc.returncode is not None else -1
                prefix = f"Error: pack tool {pack.name}/{descriptor.name} exited with status {rc}\n" if rc != 0 else ""
            footer = f"\n[exit code: {rc}]" if capture.total else f"[exit code: {rc}]"
            body_budget = max(1, MAX_BASH_BYTES - len(prefix.encode()) - len(footer.encode()))
            body = capture.preview(body_budget) if capture.total else ""
            if body and not body.endswith("\n"):
                body += "\n"
            return f"{prefix}{body}[exit code: {rc}]"
        finally:
            capture.cleanup()

    def invocation(self, name: str, arguments: dict, task_id: str) -> Invocation:
        bus = self.mcp_bus
        if self.read_only_probe or bus is None or name not in (MCP_LIST, MCP_CALL):
            return self._base.invocation(name, arguments, task_id)
        if not isinstance(arguments, dict):
            raise ValueError("tool arguments must be an object")
        tool = _opt_str(arguments, "tool")
        if name == MCP_LIST:
            run = partial(_blocking, self._model_output, name, bus.list_entries,
                          _opt_str(arguments, "server"), _opt_str(arguments, "query"),
                          tool, _opt_str(arguments, "kind", "tools"))
            return Invocation(TaskSpec(task_id, run, 30), self._finish_task)
        server = _req_str(arguments, "server", "MCP server is required")
        uri, payload = _opt_str(arguments, "uri"), arguments.get("arguments")
        _call_fields(tool, payload, uri)
        if bus.is_virtual(server):
            descriptor, validated = self._prepare_virtual_call(server, tool, payload, uri)
            timeout_sec = descriptor.timeout_ms / 1000.0 + 5.0
            if server == _HOST_SERVER:
                run = partial(self._run_host_tool, bus, descriptor, validated, task_id)
                return Invocation(TaskSpec(task_id, run, timeout_sec), self._finish_task)
            if self.workspace is None:
                raise ValueError(f"{server} requires a physical workspace")
            pack, _ = bus.pack_providers[server]
            run = partial(_blocking, self._run_pack_tool, bus, pack, descriptor, validated,
                          is_trunk=self._is_trunk())
            return Invocation(TaskSpec(task_id, run, timeout_sec), self._finish_task)

        async def run():
            images = []
            text = await _blocking(self._model_output, name, bus.call, server, tool=tool,
                                   arguments=payload, uri=uri, images=images)
            await self._attach_mcp_images(task_id, images)
            return text

        server_timeout = bus.timeouts.get(server, 120)
        return Invocation(TaskSpec(task_id, run, server_timeout), self._finish_task)


def bind_tools(factory, bus: McpBus | None):
    if bus is None:
        return factory
    return lambda **kwargs: McpTools(base=(factory or Tools)(**kwargs), mcp_bus=bus)


def missing_context_notes(store, branch_id, system_prompt, notes) -> list[dict]:
    pending = [note for note in notes if note not in system_prompt]
    if not pending:
        return []
    visible = [m["content"] for m in store.projection(branch_id, default_system_prompt=system_prompt)
               if m["role"] == "context"]
    return [{"role": "context", "content": note} for note in pending if not any(note in text for text in visible)]



def run_peripheral_command(
    argv: list[str], *, timeout: float = 30.0, env: dict[str, str] | None = None
) -> tuple[int, str, str]:
    """Run a bounded peripheral CLI helper outside the agent tool surface."""
    try:
        res = subprocess.run(argv, capture_output=True, text=True, timeout=timeout, check=False, env=env)
        return res.returncode, res.stdout or "", res.stderr or ""
    except (OSError, subprocess.SubprocessError) as exc:
        return -1, "", str(exc)


def spawn_peripheral_worker(argv: list[str]):
    """Spawn a line-buffered peripheral stdio worker in its own process group."""
    return subprocess.Popen(
        argv,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        bufsize=1,
        start_new_session=True,
    )


def terminate_peripheral_worker(proc, grace: float = 1.5) -> None:
    """Terminate a peripheral stdio worker process group (SIGTERM -> grace -> SIGKILL)."""
    if proc is None or proc.poll() is not None:
        return
    try:
        os.killpg(proc.pid, signal.SIGTERM)
    except OSError:
        try:
            proc.terminate()
        except OSError:
            return
    try:
        proc.wait(timeout=grace)
        return
    except subprocess.TimeoutExpired:
        pass
    if proc.poll() is None:
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except OSError:
            try:
                proc.kill()
            except OSError:
                return
        try:
            proc.wait(timeout=1.0)
        except subprocess.TimeoutExpired:
            pass
