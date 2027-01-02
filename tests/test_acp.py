from __future__ import annotations

import asyncio
import hashlib
import json
import shlex
import subprocess
import sys
import threading
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

from steward import acp, cli, config, context, loop, overlay, session, snapshots, telemetry
from steward.dag import Store
from steward.llm import ModelReply, OpenAIStreamClient, ToolCall, Usage
from steward.tools import Effect, Invocation, Tools, Write, _definition, route_tools
from agent_runtime.batch import TaskSpec


@pytest.fixture
def workspace(tmp_path, monkeypatch):
    monkeypatch.setenv("STEWARD_HOME", str(tmp_path / "state"))
    monkeypatch.setenv('STEWARD_BASH_LOGIN', '0')
    for key in ("STEWARD_BASE_URL", "OPENAI_BASE_URL", "STEWARD_MODEL", "OPENAI_MODEL",
                "STEWARD_API", "STEWARD_SERVICE_TIER", "STEWARD_API_KEY", "OPENAI_API_KEY",
                "STEWARD_EFFORT", "STEWARD_MAX_TOKENS", "STEWARD_FOLD_TOKENS"):
        monkeypatch.delenv(key, raising=False)
    config_path = config.config_path()
    config_path.parent.mkdir(parents=True, exist_ok=True)
    config_path.write_text(json.dumps({"default_profile": "primary", "profiles": {
        "primary": {"base_url": "http://example.invalid/v1", "model": "local"},
        "second": {"base_url": "http://second.invalid/v1", "model": "second-model",
                   "api": "chat", "api_key": "second-key", "service_tier": "flex",
                   "reasoning_effort": "medium", "max_tokens": 512},
    }}), encoding="utf-8")
    cwd = tmp_path / "workspace"
    cwd.mkdir()
    (cwd / "note.txt").write_text("hello\n", encoding="utf-8")
    return cwd


class Wire:
    def __init__(self):
        self.input = asyncio.Queue()
        self.output = asyncio.Queue()
        self.flushed = None
        self.updates = []
        self.raw_updates = []
        self.next_id = 0

    def write(self, data):
        assert self.flushed is None
        self.flushed = json.loads(data)

    def flush(self):
        self.output.put_nowait(self.flushed)
        self.flushed = None

    def send_message(self, **message):
        self.input.put_nowait((json.dumps({"jsonrpc": "2.0", **message}) + "\n").encode())

    def send(self, method, params, *, notify=False):
        if notify:
            self.send_message(method=method, params=params)
        else:
            self.next_id += 1
            self.send_message(id=self.next_id, method=method, params=params)
            return self.next_id

    async def permission(self):
        message = await self.receive()
        while message.get("method") == "session/update":
            message = await self.receive()
        assert message["method"] == "session/request_permission"
        return message

    def select(self, request, option):
        self.send_message(id=request["id"], result={"outcome": {
            "outcome": "selected", "optionId": option}})

    async def receive(self, *, timeout=1):
        message = await asyncio.wait_for(self.output.get(), timeout)
        assert message["jsonrpc"] == "2.0"
        if message.get("method") == "session/update":
            self.updates.append(message["params"]["update"])
            self.raw_updates.append(message["params"])
        return message

    async def reply(self, request_id, *, timeout=1):
        while True:
            message = await self.receive(timeout=timeout)
            if "id" in message:
                assert message["id"] == request_id
                return message

    async def call(self, method, **params):
        response = await self.reply(self.send(method, params))
        assert "error" not in response, response
        return response["result"]

    async def new(self, cwd, **params):
        return (await self.call("session/new", cwd=str(cwd), **params))["sessionId"]

    async def invalid(self, method, **params):
        assert (await self.reply(self.send(method, params)))["error"]["code"] == -32602

    async def prompt(self, sid, text):
        return await self.call("session/prompt", sessionId=sid, prompt=blocks(text))


def blocks(text):
    return [{"type": "text", "text": text}]


@asynccontextmanager
async def server(*options, tools_factory=None):
    wire = Wire()
    task = asyncio.create_task(acp.run_acp_stdio(cli._parser().parse_args(["acp", *options]),
                                                read_line=wire.input.get, stdout=wire,
                                                tools_factory=tools_factory))
    try:
        yield wire
    finally:
        wire.input.put_nowait(b"")
        assert await asyncio.wait_for(task, 1) == 0


def install_replies(monkeypatch, *replies, stream_text=True):
    # Exercise the actual client, callback and telemetry with no model network I/O.
    replies = iter(replies)
    requests = []

    def stream(client, payload, on_delta=None):
        requests.append((client, payload))
        reply = next(replies)
        if on_delta:
            on_delta("reasoning", "thinking")
        if on_delta and stream_text and reply.text:
            middle = len(reply.text) // 2
            on_delta("text", reply.text[:middle])
            on_delta("text", reply.text[middle:])
        if not reply.usage.prompt_tokens:
            reply.usage = Usage(prompt_tokens=10, cached_tokens=2, uncached_tokens=8,
                                completion_tokens=4, reasoning_tokens=1)
        return reply

    monkeypatch.setattr(OpenAIStreamClient, "_stream_once", stream)
    return requests


def tool_names(payload):
    return {tool["function"]["name"] for tool in payload["tools"]}


def test_cli_version_and_stdio_entrypoint():
    argv = [sys.executable, "-m", "steward.cli"]
    root = Path(__file__).resolve().parents[1]
    for flag in ("--version", "-V"):
        probe = subprocess.run([*argv, flag], cwd=root, capture_output=True, check=True, timeout=1)
        assert probe.stdout == f"steward {acp.VERSION}\n".encode()
        assert probe.stderr == b""
    init = b'{"jsonrpc":"2.0","id":1,"method":"initialize"}\n'
    probe = subprocess.run([*argv, "acp", "--no-guide"], input=init, cwd=root,
                           capture_output=True, check=True, timeout=1)
    assert json.loads(probe.stdout)["result"]["agentInfo"]["version"] == acp.VERSION
    assert probe.stderr == b""


@pytest.mark.parametrize('approval', ['allow_once', 'allow_always', 'cancel'])
def test_worldline_dsbot_permission_scope_and_stream(workspace, monkeypatch, approval):
    requests = []
    for i in range(5):
        (workspace / str(i)).write_text('hello')

    def stream(client, payload, on_delta):
        requests.append(payload)
        msgs = payload['messages']
        lens = next((m['content'] for m in msgs if (m['content'] or '').startswith('[W')), None)
        if lens:
            on_delta('text', 'private slice progress')
            on_delta('reasoning', 'private slice reasoning')
            if msgs[-1]['role'] != 'tool':
                return ModelReply(tool_calls=[ToolCall('same', 'dsbot_call_tool', {'name': 'team_status'})])
            if 'Error: dsbot team tools are trunk-only;' in msgs[-1]['content']:
                return ModelReply(tool_calls=[ToolCall('same', 'bash', {'command': f'touch slice{lens[2]}'})])
            return ModelReply(text='local complete')
        if msgs[-1]['content'].startswith('Worldline collapse'):
            return ModelReply(text='Trunk complete')
        if 'STEWARD_SPLIT:' in msgs[-1]['content']:
            return ModelReply(text='STEWARD_SPLIT: ["one", "two"]')
        return ModelReply(tool_calls=[ToolCall(f'observe-{i}', 'read', {'file_path': str(i)}) for i in range(3)])

    monkeypatch.setattr(OpenAIStreamClient, '_stream_once', stream)

    async def exercise():
        async with server() as wire:
            sid = await wire.new(workspace, mcpServers=[{'name': 'dsbot', 'url': 'http://localhost/mcp'}])
            prompt = wire.send('session/prompt', {'sessionId': sid, 'prompt': blocks('Implement')})
            first = await wire.permission()
            while len([u for u in wire.updates if u.get('name') == 'bash']) < 2:
                assert (await wire.receive())['method'] == 'session/update'
            assert wire.output.empty()  # Both started; only one client RPC in flight.
            starts = [u for u in wire.updates if u.get('name') == 'bash']
            assert {u['title'] for u in starts} == {'[W1] bash', '[W2] bash'}
            ids = {u['toolCallId'] for u in starts}
            assert len(ids) == 2 and all(i.endswith(':2:same') for i in ids)
            assert first['params']['toolCall']['toolCallId'] in ids
            assert all(len(p['tools']) == 10 and p['tools'] == requests[0]['tools'] for p in requests)
            errors = [m for p in requests for m in p['messages'] if m.get('tool_call_id') == 'same']
            assert errors and all(m['content'] == 'Error: dsbot team tools are trunk-only; complete workspace '
                                  'changes here and defer team actions to trunk.' for m in errors)
            if approval == 'cancel':
                wire.send('session/cancel', {'sessionId': sid}, notify=True)
                assert (await wire.reply(prompt))['result'] == {'stopReason': 'cancelled'}
                wire.select(first, 'allow_always')  # Late reply cannot release the queued command.
                await wire.call('session/close', sessionId=sid)
            else:
                (workspace / 'editor').write_text('save')
                wire.select(first, approval)
                if approval == 'allow_once':
                    second = await wire.permission()
                    assert second['params']['toolCall']['toolCallId'] in ids - {first['params']['toolCall']['toolCallId']}
                    wire.select(second, approval)
                assert (await wire.reply(prompt))['result']['stopReason'] == 'end_turn'
                assert ids <= {u['toolCallId'] for u in wire.updates if u['sessionUpdate'] == 'tool_call_update'}
                assert (workspace / 'slice1').is_file() and (workspace / 'slice2').is_file()
                await wire.call('_steward/undo', sessionId=sid)
                assert (workspace / 'editor').read_text() == 'save'
            assert not list(workspace.glob('slice*'))
            assert not any('private slice' in str(u) for u in wire.updates if u['sessionUpdate'].endswith('_chunk'))
            with Store(config.session_db_path(sid)) as store:
                for branch in store.branches():
                    if branch.workspace != workspace:
                        assert not branch.workspace.parent.exists()
                        assert branch.state == ('INCOMPLETE' if approval == 'cancel' else 'COMPLETE')

    asyncio.run(exercise())


def test_worldline_undo_survives_acp_fork_and_multi_session_resume(workspace, monkeypatch):
    def stream(client, payload, on_delta):
        msgs = payload['messages']
        lens = next((m['content'] for m in msgs if (m['content'] or '').startswith('[W')), None)
        if lens:
            if msgs[-1]['role'] != 'tool':
                if lens.startswith('[W2/'):
                    (workspace / 'editor').write_text('concurrent save')
                return ModelReply(tool_calls=[ToolCall('w', 'write', {
                    'file_path': f'slice{lens[2]}.txt', 'content': f'from {lens[2]}'})])
            return ModelReply(text='slice done')
        if msgs[-1]['content'].startswith('Worldline collapse'):
            return ModelReply(text='merged')
        return ModelReply(text='STEWARD_SPLIT: ["one", "two"]')

    monkeypatch.setattr(OpenAIStreamClient, '_stream_once', stream)

    async def exercise():
        async with server('--split') as wire:
            sid1 = await wire.new(workspace)
            root = await wire.call('_steward/status', sessionId=sid1)
            assert (await wire.prompt(sid1, 'Split work'))['stopReason'] == 'end_turn'
            assert (workspace / 'slice1.txt').read_text() == 'from 1'
            assert (workspace / 'slice2.txt').read_text() == 'from 2'
            assert (workspace / 'editor').read_text() == 'concurrent save'

            # Path 1: session/fork creates a new entry without index sidecars; undo across collapse must succeed.
            fork_ws = workspace.parent / 'forked-ws'
            fork = await wire.call('session/fork', sessionId=sid1, cwd=str(fork_ws))
            fork_sid = fork['sessionId']
            undo_fork = await wire.call('_steward/undo', sessionId=fork_sid, nodeId=root['headId'])
            assert undo_fork['changed'] and undo_fork['undoneToNodeId'] == root['headId']
            assert not (fork_ws / 'slice1.txt').exists() and not (fork_ws / 'slice2.txt').exists()
            assert (fork_ws / 'editor').read_text() == 'concurrent save'
            await wire.call('session/close', sessionId=fork_sid)

            # Path 2: opening a second session overwrites single-slot index.json[cwd]; resuming sid1 must still undo.
            await wire.call('session/close', sessionId=sid1)
            sid2 = await wire.new(workspace)
            assert config.lookup_session(workspace)['session_id'] == sid2
            await wire.call('session/close', sessionId=sid2)
            await wire.call('session/resume', sessionId=sid1)
            undo_resumed = await wire.call('_steward/undo', sessionId=sid1)
            assert undo_resumed['changed'] and undo_resumed['undoneToNodeId'] == root['headId']
            assert not (workspace / 'slice1.txt').exists() and not (workspace / 'slice2.txt').exists()
            assert (workspace / 'editor').read_text() == 'concurrent save'

    asyncio.run(exercise())


def test_lifecycle_and_exact_causal_resume(workspace, monkeypatch):
    requests = install_replies(monkeypatch,
        ModelReply(text="I'll read it.", tool_calls=[ToolCall("read-1", "read", {"file_path": "note.txt"})]),
        ModelReply(text="It says hello."), ModelReply(text="I remember."))
    (workspace / "AGENTS.md").write_text("Use concise replies.\n", encoding="utf-8")

    async def exercise():
        async with server("--max-tokens", "256") as wire:
            init = await wire.call("initialize")
            assert init == {"protocolVersion": 1, "agentInfo": {"name": "steward", "version": acp.VERSION},
                            "agentCapabilities": {"loadSession": True,
                                                  "mcpCapabilities": {"http": True, "sse": False},
                                                  "sessionCapabilities": {"list": {}, "resume": {}, "fork": {}, "close": {}},
                                                  "promptCapabilities": {"image": True}, "_meta": {
                                                      "steering": {"supported": True}, "steward": {
                                                          "readMounts": True, "readOnlyExec": True,
                                                          "hotplug": True, "deskProtocolVersion": 2,
                                                          "writeDirs": True, "foldTokens": True, "softFoldTokens": True,
                                                          "askHost": True, "milestones": True,
                                                          "hostTools": True, "packTools": True, "events": True,
                                                          "budget": True, "artifacts": True,
                                                          "runtime": {
                                                              "overlayReady": overlay.is_namespace_ready(),
                                                              "telemetryEnabled": telemetry.is_enabled(),
                                                          },
                                                          "contractVersion": 1, "methods": ["_steward/status", "_steward/contract",
                                                              "_steward/undo", "_steward/review", "_steward/race",
                                                              "_steward/reap", "_steward/reconfigure",
                                                              "_steward/trace", "_steward/telemetry",
                                                              "_steward/events"],
                                                          "hostBridge": {"server": "dsbot", "tools": [
                                                              "dsbot_list_tools", "dsbot_call_tool"]}}}}}
            new = await wire.call("session/new", cwd=str(workspace))
            sid = new["sessionId"]
            assert new["modes"]["currentModeId"] == "accept-edits"
            assert {model["modelId"] for model in new["models"]["availableModels"]} == {"primary", "second"}
            for key, value, expected in (("mode", "acceptEdits", "accept-edits"),
                                         ("model", "second", "second"),
                                         ("thought_level", "off", "none"),
                                         ("thought_level", "high", "high")):
                updated = await wire.call("session/set_config_option", sessionId=sid, configId=key, value=value)
                assert {opt["id"]: opt["currentValue"] for opt in updated["configOptions"]}[key] == expected
                if key == "model":
                    assert updated["configOptions"][-1]["currentValue"] == "medium"
            response = await wire.prompt(sid, "Read the note")
            assert response == {"stopReason": "end_turn", "usage": {
                "inputTokens": 20, "outputTokens": 8, "cachedReadTokens": 4, "thoughtTokens": 2, "calls": 2}}
            assert [update["sessionUpdate"] for update in wire.updates] == [
                "available_commands_update", "agent_thought_chunk", "agent_message_chunk",
                "agent_message_chunk", "tool_call", "tool_call_update", "agent_thought_chunk",
                "agent_message_chunk", "agent_message_chunk", "usage_update", "session_info_update"]
            assert wire.updates[4]["kind"] == "read" and wire.updates[5]["status"] == "completed"
            assert [u["content"]["text"] for u in wire.updates if u["sessionUpdate"] == "agent_message_chunk"] == [
                "I'll r", "ead it.", "It says", " hello."]
            assert wire.updates[-2] == {"sessionUpdate": "usage_update", "used": 14, "size": 250_000}
            assert wire.updates[-1]["title"] == "Read the note"
            assert requests[0][0].model == "second-model"
            assert requests[0][0].url.startswith("http://second.invalid/")
            assert requests[0][0].api_key == "second-key"
            assert requests[0][0].service_tier == "flex"
            assert requests[0][1]["max_tokens"] == 512
            assert requests[0][1]["reasoning_effort"] == "high"
            assert "Use concise replies." in requests[0][1]["messages"][0]["content"]
            branch = config.lookup_session(workspace)["branch_id"]
            assert await wire.call("session/close", sessionId=sid) == {}
        async with server() as resumed:
            assert (await resumed.call("session/load", cwd=str(workspace), sessionId=sid))["sessionId"] == sid
            assert config.lookup_session(workspace)["branch_id"] == branch
            assert [(u["sessionUpdate"], u["content"]["text"]) for u in resumed.updates] == [
                ("user_message_chunk", "Read the note"), ("agent_message_chunk", "I'll read it."),
                ("agent_message_chunk", "It says hello.")]
            await resumed.prompt(sid, "Do you remember?")
            messages = requests[-1][1]["messages"]
            assert any(m["role"] == "assistant" and m["content"] == "It says hello." for m in messages)
            assert any(m["role"] == "tool" and "hello" in m["content"] for m in messages)
            assert config.read_runs()[0]["telemetry"]["append_only_rate"] == 1.0

    asyncio.run(exercise())


def test_read_only_rejects_even_hallucinated_write_calls(workspace, monkeypatch):
    calls = [ToolCall(name, name, args) for name, args in (
        ("write", {"file_path": "new.txt", "content": "no"}),
        ("edit", {"file_path": "note.txt", "old_string": "hello", "new_string": "bad"}),
        ("bash", {"command": "touch ran-bash"}),
    )]
    requests = install_replies(monkeypatch, ModelReply(tool_calls=calls), ModelReply(text="Done."))

    async def exercise():
        async with server() as wire:
            sid = await wire.new(workspace)
            await wire.call("session/set_mode", sessionId=sid, modeId="plan")
            await wire.call("session/set_model", sessionId=sid, modelId="override")
            await wire.prompt(sid, "Inspect the note")
            assert tool_names(requests[0][1]) == {"read", "glob", "grep", "mcp_list", "mcp_call"}
            assert requests[0][0].model == "override"
            statuses = [u["status"] for u in wire.updates if u["sessionUpdate"] == "tool_call_update"]
            assert statuses == ["failed"] * 3
            assert sorted(path.name for path in workspace.iterdir()) == ["note.txt"]
            assert (workspace / "note.txt").read_text(encoding="utf-8") == "hello\n"

    asyncio.run(exercise())


@pytest.mark.parametrize("mode", ["read-only", "accept-edits"])
def test_loopback_dsbot_fixed_tools(workspace, monkeypatch, mode):
    schema = {"name": "team_status", "description": "Read team status",
              "inputSchema": {"type": "object", "properties": {"team": {"type": "string"}}}}
    calls = []

    class McpHandler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_POST(self):
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            calls.append((request, self.headers["Authorization"], self.path))
            if request["method"] == "tools/list":
                other = {"name": f"changing_tool_{len(calls)}", "description": "Unrelated"}
                result = {"tools": [schema, other]}
                raw = json.dumps({"jsonrpc": "2.0", "id": request["id"], "result": result}).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)
            else:
                result = {"isError": True, "content": [{"type": "text", "text": "no such team"}]}
                progress = json.dumps({"jsonrpc": "2.0", "method": "notifications/progress",
                                       "params": {"progress": 1}})
                reply = json.dumps({"jsonrpc": "2.0", "id": request["id"], "result": result})
                sse = f": keepalive\n\ndata: {progress}\n\ndata: {reply}\n\n".encode()
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Content-Length", str(len(sse)))
                self.end_headers()
                self.wfile.write(sse)

    requests = install_replies(monkeypatch,
        ModelReply(tool_calls=[ToolCall("list", "dsbot_list_tools", {"query": "STATUS"})]),
        ModelReply(tool_calls=[ToolCall("schema", "dsbot_list_tools", {"name": "team_status"})]),
        ModelReply(tool_calls=[ToolCall("call", "dsbot_call_tool", {"name": "team_status",
                                                                  "arguments": {"team": "ops"}})]),
        ModelReply(text="Team not found."))
    monkeypatch.setenv("http_proxy", "http://127.0.0.1:1")
    monkeypatch.setenv("no_proxy", "")

    async def exercise(url):
        async with server() as wire:
            sid = await wire.new(workspace, mcpServers=[
                {"type": "http", "name": "dsbot", "url": "http://example.invalid/mcp"},
                {"type": "http", "name": "dsbot", "url": url,
                 "headers": [{"name": "Authorization", "value": "Bearer example"}]},
            ])
            await wire.call("session/set_mode", sessionId=sid, modeId=mode)
            prompt = wire.send('session/prompt', {'sessionId': sid, 'prompt': blocks('Check on ops')})
            if mode == 'accept-edits':
                permission = await wire.permission()
                assert permission['params']['toolCall']['name'] == 'dsbot_call_tool'
                wire.select(permission, 'allow_once')
            assert (await wire.reply(prompt))['result']['stopReason'] == 'end_turn'
            names = {"read", "glob", "grep", "dsbot_list_tools", "dsbot_call_tool", "mcp_list", "mcp_call"}
            if mode != "read-only":
                names.update(("edit", "write", "bash"))
            assert tool_names(requests[0][1]) == names
            assert all(payload["tools"] == requests[0][1]["tools"] for _, payload in requests)
            assert config.read_runs()[-1]["telemetry"]["append_only_rate"] == 1.0
            assert "dsbot_list_tools" in requests[0][1]["messages"][0]["content"]
            tool_messages = [m["content"] for m in requests[-1][1]["messages"] if m["role"] == "tool"]
            assert tool_messages[:2] == ["team_status: Read team status", json.dumps(schema)]
            if mode == 'read-only':
                assert 'read-only mode forbids' in tool_messages[2]
            else:
                assert tool_messages[2] == 'Error: no such team'
            updates = [u for u in wire.updates if u["sessionUpdate"] == "tool_call"]
            assert len(updates) == 3
            assert all(u["_meta"] == {"mcpServer": "dsbot"} and u["kind"] == "fetch" for u in updates)
            assert any(u.get("toolCallId") == "call" and u["status"] == "failed" for u in wire.updates)

    with ThreadingHTTPServer(("127.0.0.1", 0), McpHandler) as http:
        thread = threading.Thread(target=http.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        try:
            asyncio.run(exercise(f"http://127.0.0.1:{http.server_port}/mcp"))
        finally:
            http.shutdown()
            thread.join()
    expected = ['tools/list', 'tools/list'] + (['tools/call'] if mode == 'accept-edits' else [])
    assert [rpc["method"] for rpc, _, _ in calls] == expected
    assert all(header == "Bearer example" and path == "/mcp" for _, header, path in calls)
    if mode == 'accept-edits':
        assert calls[-1][0]["params"] == {"name": "team_status", "arguments": {"team": "ops"}}


def bash_call(name):
    return ToolCall(name, "bash", {"command": f"touch {name}"})


@pytest.mark.parametrize("option", ["allow_once", "allow_always", "reject_once", "cancelled", "unknown"])
def test_bash_permission(workspace, monkeypatch, option):
    requests = install_replies(monkeypatch,
        ModelReply(tool_calls=[bash_call("first"), bash_call("second")]), ModelReply(text="Finished."))

    async def exercise():
        async with server() as wire:
            sid = await wire.new(workspace)
            prompt = wire.send("session/prompt", {"sessionId": sid, "prompt": blocks("Try two commands")})
            permission = await wire.permission()
            assert permission == {"jsonrpc": "2.0", "id": "perm-1", "method": "session/request_permission",
                                  "params": {"sessionId": sid, "toolCall": {
                                      "toolCallId": "first", "name": "bash", "title": "bash",
                                      "kind": "execute", "rawInput": {"command": "touch first"}},
                                      "options": [
                                          {"optionId": "allow_once", "name": "Allow once", "kind": "allow_once"},
                                          {"optionId": "allow_always", "name": "Allow for session", "kind": "allow_always"},
                                          {"optionId": "reject_once", "name": "Reject", "kind": "reject_once"},
                                      ]}}
            assert wire.updates[-1]["sessionUpdate"] == "tool_call"
            assert wire.updates[-1]["toolCallId"] == "first"
            assert not (workspace / "first").exists()
            if option == "cancelled":
                wire.send_message(id=permission["id"], result={"outcome": {"outcome": "cancelled"}})
            else:
                wire.select(permission, option)
            if option != "allow_always":
                second = await wire.permission()
                assert second["id"] == "perm-2"
                assert second["params"]["toolCall"]["toolCallId"] == "second"
                wire.select(second, "reject_once")
            assert (await wire.reply(prompt))["result"]["stopReason"] == "end_turn"
            allowed = [option in ("allow_once", "allow_always"), option == "allow_always"]
            for name, approved in zip(("first", "second"), allowed):
                assert (workspace / name).is_file() == approved
            statuses = [u["status"] for u in wire.updates if u["sessionUpdate"] == "tool_call_update"]
            assert statuses == ["completed" if approved else "failed" for approved in allowed]
            results = [m["content"] for m in requests[-1][1]["messages"] if m["role"] == "tool"]
            assert results == ["[exit code: 0]" if approved else
                               "Error: permission denied by user for bash command" for approved in allowed]

    asyncio.run(exercise())


def test_permission_wait_does_not_count_toward_bash_timeout(workspace, monkeypatch):
    calls = [ToolCall("fast", "bash", {"command": "touch ran", "timeout_ms": 1000}),
             ToolCall("slow", "bash", {"command": "exec sleep 5", "timeout_ms": 50})]
    requests = install_replies(monkeypatch, ModelReply(tool_calls=calls), ModelReply(text="Done."))

    async def exercise():
        async with server() as wire:
            sid = await wire.new(workspace)
            prompt = wire.send("session/prompt", {"sessionId": sid, "prompt": blocks("Try both commands")})
            permission = await wire.permission()
            event_loop = asyncio.get_running_loop()
            clock = event_loop.time
            monkeypatch.setattr(event_loop, "time", lambda: clock() + 10)
            await asyncio.sleep(0)
            wire.select(permission, "allow_always")
            assert (await wire.reply(prompt))["result"]["stopReason"] == "end_turn"
            results = [m["content"] for m in requests[-1][1]["messages"] if m["role"] == "tool"]
            assert results[0] == "[exit code: 0]"
            assert (workspace / "ran").is_file()
            assert results[1].startswith("[command timed out")

    asyncio.run(exercise())


def test_bash_session_approval_resets_on_mode_change(workspace, monkeypatch):
    install_replies(monkeypatch, *(reply for name in ("initial", "approved", "bypassed", "reset")
                                   for reply in (ModelReply(tool_calls=[bash_call(name)]), ModelReply(text="Done."))))

    async def exercise():
        async with server() as wire:
            sid = await wire.new(workspace)
            first = wire.send("session/prompt", {"sessionId": sid, "prompt": blocks("Initial command")})
            wire.select(await wire.permission(), "allow_always")
            assert (await wire.reply(first))["result"]["stopReason"] == "end_turn"
            await wire.prompt(sid, "Approved without asking")
            await wire.call("session/set_mode", sessionId=sid, modeId="bypass")
            await wire.prompt(sid, "Bypassed without asking")
            await wire.call("session/set_mode", sessionId=sid, modeId="accept-edits")
            last = wire.send("session/prompt", {"sessionId": sid, "prompt": blocks("Ask again")})
            permission = await wire.permission()
            assert permission["params"]["toolCall"]["toolCallId"] == "reset"
            wire.select(permission, "reject_once")
            assert (await wire.reply(last))["result"]["stopReason"] == "end_turn"
            assert sorted(path.name for path in workspace.iterdir()) == ["approved", "bypassed", "initial", "note.txt"]

    asyncio.run(exercise())


@pytest.mark.parametrize("method", ["session/cancel", "session/close"])
def test_cancel_pending_bash_permission(workspace, monkeypatch, method):
    install_replies(monkeypatch, ModelReply(tool_calls=[bash_call("never-ran")]))

    async def exercise():
        async with server() as wire:
            sid = await wire.new(workspace)
            prompt = wire.send("session/prompt", {"sessionId": sid, "prompt": blocks("Try a command")})
            permission = await wire.permission()
            if method == "session/cancel":
                wire.send(method, {"sessionId": sid}, notify=True)
                wire.select(permission, "allow_always")  # A racing reply must not start bash.
                assert (await wire.reply(prompt))["result"] == {"stopReason": "cancelled"}
                await wire.call("session/close", sessionId=sid)
            else:
                close = wire.send(method, {"sessionId": sid})
                assert (await wire.reply(prompt))["result"] == {"stopReason": "cancelled"}
                assert (await wire.reply(close))["result"] == {}
                wire.select(permission, "allow_always")  # A late reply is ignored.
            assert not (workspace / "never-ran").exists()
            await wire.call("session/load", sessionId=sid)
            with Store(config.session_db_path(sid)) as store:
                assert store.branch(config.lookup_session(workspace)["branch_id"]).state == "INCOMPLETE"

    asyncio.run(exercise())


def test_close_waits_for_cancelled_approved_bash(workspace, monkeypatch):
    script = """
import signal
import time
from pathlib import Path

def stop(*_):
    time.sleep(1.2)  # Longer than BatchRunner's 0.5-second coroutine cleanup window.
    Path('cleaned').touch()
    raise SystemExit(0)

signal.signal(signal.SIGTERM, stop)
Path('started').touch()
time.sleep(10)
"""
    command = "exec " + shlex.join([sys.executable, "-c", script])
    install_replies(monkeypatch, ModelReply(tool_calls=[ToolCall("long", "bash", {"command": command})]))

    async def exercise():
        async with server() as wire:
            sid = await wire.new(workspace)
            prompt = wire.send("session/prompt", {"sessionId": sid, "prompt": blocks("Run command")})
            wire.select(await wire.permission(), "allow_once")
            async with asyncio.timeout(3):
                while not (workspace / "started").exists():
                    await asyncio.sleep(0.01)
            wire.send("session/cancel", {"sessionId": sid}, notify=True)
            assert (await wire.reply(prompt))["result"] == {"stopReason": "cancelled"}
            close = wire.send("session/close", {"sessionId": sid})
            assert (await wire.reply(close, timeout=5))["result"] == {}
            assert (workspace / "cleaned").is_file()

    asyncio.run(exercise())


def test_cancel_live_prompt_and_resume(workspace, monkeypatch):
    release, finished = threading.Event(), threading.Event()

    def blocked(client, payload, on_delta):
        on_delta("reasoning", "waiting")
        on_delta("text", "First part")
        release.wait(2)
        on_delta("reasoning", "stale thought")
        on_delta("text", "stale text")
        finished.set()
        return ModelReply(text="Too late")

    monkeypatch.setattr(OpenAIStreamClient, "_stream_once", blocked)

    async def exercise():
        async with server() as wire:
            sid = await wire.new(workspace)
            request = wire.send("session/prompt", {"sessionId": sid, "prompt": blocks("Block here")})
            while True:
                message = await wire.receive()
                assert message.get("method") == "session/update"
                if wire.updates[-1]["sessionUpdate"] == "agent_message_chunk":
                    break
            assert wire.updates[-1]["content"]["text"] == "First part"
            assert not finished.is_set()
            wire.send("session/cancel", {"sessionId": sid}, notify=True)
            assert (await asyncio.wait_for(wire.reply(request), 0.45))["result"] == {"stopReason": "cancelled"}
            await wire.call("session/close", sessionId=sid)
            entry = config.lookup_session(workspace)
            with Store(config.session_db_path(sid)) as store:
                assert store.branch(entry["branch_id"]).state == "INCOMPLETE"
            release.set()
            assert await asyncio.to_thread(finished.wait, 1)
            requests = install_replies(monkeypatch, ModelReply(text="Resumed"), stream_text=False)
            await wire.call("session/load", sessionId=sid)
            await wire.prompt(sid, "Continue")
            assert any(m.get("content") == "Block here" for m in requests[0][1]["messages"])
            assert [u["content"]["text"] for u in wire.updates if u["sessionUpdate"] == "agent_message_chunk"] == [
                "First part", "Resumed"]
            assert not any(u.get("content", {}).get("text") == "stale thought" for u in wire.updates)

    try:
        asyncio.run(exercise())
    finally:
        release.set()


def test_review_and_undo(workspace, monkeypatch):
    requests = install_replies(monkeypatch,
        ModelReply(tool_calls=[ToolCall("edit", "edit", {"file_path": "note.txt",
                                                        "old_string": "hello", "new_string": "changed"})]),
        ModelReply(tool_calls=[ToolCall("verify", "bash", {"command": "true"})]),
        ModelReply(text="Edited."), ModelReply(text="VERDICT: APPROVED\nLooks good."),
        ModelReply(text="I see the user's edit."))

    async def exercise():
        async with server() as wire:
            sid = await wire.new(workspace)
            note = workspace / "note.txt"
            prompt = wire.send("session/prompt", {"sessionId": sid, "prompt": blocks("Change the greeting")})
            wire.select(await wire.permission(), "allow_once")
            assert (await wire.reply(prompt))["result"]["stopReason"] == "end_turn"
            assert note.read_text(encoding="utf-8") == "changed\n"
            original = config.lookup_session(workspace)
            with Store(config.session_db_path(sid)) as store:
                store.append_user(original["branch_id"], "Stale claim: obsolete observation")
            assert (await wire.prompt(sid, "!review"))["usage"]["calls"] == 1
            review_request = requests[-1][1]
            assert tool_names(review_request) == {"read", "glob", "grep"}
            assert "-hello\n+changed" in review_request["messages"][-1]["content"]
            assert "Original task:\nChange the greeting\n" in review_request["messages"][-1]["content"]
            assert wire.updates[-3]["content"]["text"] == "APPROVED: Looks good."
            note.write_text("user's edit\n", encoding="utf-8")
            await wire.call("session/set_mode", sessionId=sid, modeId="read-only")
            await wire.prompt(sid, "Inspect the current files")
            rows = [json.loads(line) for line in config.session_usage_path(sid).read_text().splitlines()]
            assert [r["is_turn_start"] for r in rows] == [True, False, False, True, True]
            assert [r["is_main_branch"] for r in rows] == [True, True, True, False, True]
            assert all(r["is_main_branch"] == (r["branch_id"] == original["branch_id"]) and
                       r["schema"] == "steward.usage.v1" and r["session_id"] == sid and
                       r["cwd"] == str(workspace) and r["context_window"] is None for r in rows)
            assert config.read_live_state(sid).keys() == {
                "owner_pid", "owner_ns", "owner_token", "updated_ms", "live_unrecorded",
                "host_id", "boot_id", "bridges", "process_groups"}
            await wire.call("session/set_mode", sessionId=sid, modeId="accept-edits")
            conflict = await wire.reply(wire.send("session/prompt", {"sessionId": sid, "prompt": blocks("!undo")}))
            assert "workspace conflict" in conflict["error"]["message"]
            assert note.read_text(encoding="utf-8") == "user's edit\n"
            assert config.lookup_session(workspace)["branch_id"] == original["branch_id"]
            note.write_text("changed\n", encoding="utf-8")
            dirty = workspace / "unrelated.txt"
            dirty.write_text("keep me", encoding="utf-8")
            assert await wire.prompt(sid, "!undo") == {"stopReason": "end_turn"}
            assert note.read_text(encoding="utf-8") == "hello\n"
            assert dirty.read_text(encoding="utf-8") == "keep me"
            active = config.lookup_session(workspace)["branch_id"]
            assert active != original["branch_id"]
            with Store(config.session_db_path(sid)) as store:
                assert store.raw_chain(active)[-1]["parent"] == original["base_node"]

    asyncio.run(exercise())


def test_compact_only_reports_completion_after_a_fold(workspace, monkeypatch):
    (workspace / "AGENTS.md").write_text("Preserve the workspace guide.")
    fold = context.maybe_fold

    def checked_fold(store, bid, head, tree, prompt, **kw):
        assert prompt == store.branch(bid).system_prompt and "Preserve the workspace guide." in prompt
        assert isinstance(kw["tools"], acp.AcpTools) and kw["contract"].commands == ("true",)
        assert kw["contract"].baseline == config.lookup_session(workspace)["base_tree"]
        assert kw["min_reclaim"] == 1 and kw["keep_tail"] is True and kw["reasoning_mode"] == "active_turn"
        assert kw["low_water_bytes"] == 4 * (6400 * 18 // 25)
        return fold(store, bid, head, tree, prompt, **kw)

    monkeypatch.setattr(context, "maybe_fold", checked_fold)
    long_reply = "Earlier details. " * 400

    async def exercise():
        async with server("--fold-tokens", "32000") as wire:
            sid = await wire.new(workspace)
            await wire.call("_steward/contract", sessionId=sid, commands=["true"])
            assert await wire.prompt(sid, "/compact") == {"stopReason": "end_turn"}
            assert not any(u["sessionUpdate"] == "compaction_update" for u in wire.updates)
            assert wire.updates[-1]["content"]["text"] == "Nothing to compact."

            branch = config.lookup_session(workspace)["branch_id"]
            with Store(config.session_db_path(sid)) as store:
                assert store.folds(branch) == []
                store.append_user(branch, "Earlier request")
                store.append_node(branch, [{"role": "assistant", "content": long_reply}])
            assert await wire.prompt(sid, "/compact") == {"stopReason": "end_turn"}
            with Store(config.session_db_path(sid)) as store:
                receipt, = store.folds(branch)
                assert [u for u in wire.updates if u["sessionUpdate"] == "compaction_update"] == [
                    {"sessionUpdate": "compaction_update", "compactionId": f"cmp-{receipt['id']}", "status": s}
                    for s in ("in_progress", "completed")]
                used = context.estimated_tokens(None, branch, store.projection(branch))
                assert 0 < used < len(long_reply) // 4
                assert wire.updates[-2] == {"sessionUpdate": "usage_update", "used": used, "size": 32000}
                assert wire.updates[-1]["title"] == "Earlier request"

            await wire.call("session/close", sessionId=sid)
            wire.updates.clear()
            await wire.call("session/load", sessionId=sid)
            assert [(u["sessionUpdate"], u["content"]["text"]) for u in wire.updates] == [
                ("user_message_chunk", "Earlier request"), ("agent_message_chunk", long_reply)]

    asyncio.run(exercise())


def test_compact_uses_resumed_branch_lock(workspace):
    async def exercise():
        async with server() as wire:
            sid = await wire.new(workspace)
            entry = config.lookup_session(workspace)
            await wire.call("session/close", sessionId=sid)
            bid = entry["branch_id"]
            with Store(config.session_db_path(sid)) as store:
                (workspace / "note.txt").write_text("updated")
                tree = snapshots.capture(store.db, workspace)
                assert tree != entry["base_tree"]
                store.append_user(bid, "Verify the update", tree_id=tree)
                head = store.append_node(bid, [{"role": "assistant", "content": "Earlier detail. " * 500}])
                store.record_receipt(bid, head, "true", 0, tree)
                store.record_receipt(bid, head, "false", 1, tree)
                store.require_verification(bid, tree, ("true",))
            await wire.call("session/resume", sessionId=sid)
            assert await wire.call("_steward/contract", sessionId=sid, commands=["false"]) == {
                "commands": ["true"], "baseline": tree, "locked": True}
            await wire.prompt(sid, "/compact")
            with Store(config.session_db_path(sid)) as store:
                fold, = store.folds(bid)
                assert "verification=passed; changed_files=0" in fold["receipt"]

    asyncio.run(exercise())


def test_image_prompts_and_history_replay(workspace, monkeypatch):
    prompts = ["/compact", "!undo", "!review", ""]
    requests = install_replies(monkeypatch, *(ModelReply(text="Got the image.") for _ in prompts))
    image = {"type": "image", "mimeType": "image/png", "data": "aW1hZ2U="}
    fallback = {"type": "image", "mediaType": image["mimeType"], "data": image["data"]}
    image_part = {"type": "image_url", "image_url": {"url": "data:image/png;base64,aW1hZ2U="}}

    async def exercise():
        async with server() as wire:
            sid = await wire.new(workspace)
            for text in prompts:
                prompt = [*blocks(text), image] if text else [fallback]
                result = await wire.call("session/prompt", sessionId=sid, prompt=prompt)
                assert result["stopReason"] == "end_turn" and result["usage"]["calls"] == 1
                user = next(m for m in reversed(requests[-1][1]["messages"]) if isinstance(m["content"], list))
                assert user == {"role": "user", "content": [*blocks(text), image_part] if text else [image_part]}
            assert not any(u["sessionUpdate"] == "compaction_update" for u in wire.updates)
            await wire.call("session/close", sessionId=sid)
            with Store(config.session_db_path(sid)) as store:
                branch = config.lookup_session(workspace)["branch_id"]
                users = [m for n in store.raw_chain(branch) for m in n["messages"] if m["role"] == "user"]
                assert users == [{"role": "user", "content": text, "images": [
                    {"mime_type": image["mimeType"], "blob_sha256": hashlib.sha256(b'image').hexdigest()}]} for text in prompts]
            wire.updates.clear()
            await wire.call("session/load", sessionId=sid)
            assert [u["content"] for u in wire.updates if u["sessionUpdate"] == "user_message_chunk"] == [
                part for text in prompts for part in ([*blocks(text), image] if text else [image])]
            assert (await wire.prompt(sid, "!review"))["stopReason"] == "end_turn"

    asyncio.run(exercise())


def test_invalid_image_blocks(workspace, monkeypatch):
    requests = install_replies(monkeypatch)

    async def exercise():
        async with server() as wire:
            sid = await wire.new(workspace)
            for mime, data in (("text/png", "AAAA"), ("image/", "AAAA"),
                               ("image/x y", "AAAA"), ("image/png;foo=bar", "AAAA"),
                               (None, "AAAA"), ("image/png", None), ("image/png", ""),
                               ("image/png", "A!AA"), ("image/png", "AAAA\n"),
                               ("image/png", "A" * 20_000_004)):
                request = wire.send("session/prompt", {"sessionId": sid, "prompt": [
                    {"type": "image", "mimeType": mime, "data": data}]})
                assert (await wire.reply(request))["error"]["code"] == -32602
            assert not requests

    asyncio.run(exercise())


def test_invalid_rpc_and_workspace_change_on_load(workspace, tmp_path):
    alias = tmp_path / "alias"
    alias.symlink_to(workspace, target_is_directory=True)
    new_cwd = tmp_path / "moved"
    new_cwd.mkdir()

    async def exercise():
        async with server() as wire:
            wire.input.put_nowait(b"bad JSON\n")
            assert (await wire.reply(None))["error"]["code"] == -32700
            for method, params in (("session/new", {"cwd": str(alias)}),
                                   ("session/load", {"sessionId": "../other"}),
                                   ("session/load", {"sessionId": config.new_session_id()})):
                assert (await wire.reply(wire.send(method, params)))["error"]["code"] == -32602
            sid = await wire.new(workspace)
            await wire.call("session/close", sessionId=sid)
            await wire.call("session/load", sessionId=sid, cwd=str(new_cwd))
            moved = config.lookup_session(new_cwd)
            await wire.call("session/close", sessionId=sid)
            await wire.call("session/load", sessionId=sid)
            with Store(config.session_db_path(sid)) as store:
                assert store.branch(moved["branch_id"]).workspace == new_cwd
            assert config.lookup_session(new_cwd)["branch_id"] == moved["branch_id"]

    asyncio.run(exercise())


@pytest.mark.parametrize(("permissions", "initial"), [("read-only", "read-only"),
                                                      ("read-only-exec", "read-only-exec"),
                                                      ("workspace-write", "accept-edits"),
                                                      ("full-access", "bypass")])
def test_acp_permissions_reach_kernel_and_workspace_alias(workspace, tmp_path, monkeypatch, permissions, initial):
    external = tmp_path / "outside"
    write = ModelReply(tool_calls=[ToolCall("w", "write", {"file_path": str(external), "content": "allowed"})])
    requests = install_replies(monkeypatch, write, ModelReply(text="done"), write, ModelReply(text="done"))

    async def exercise():
        async with server("--permissions", permissions) as wire:
            result = await wire.call("session/new", cwd=str(workspace))
            assert result["modes"]["currentModeId"] == initial
            sid = result["sessionId"]
            await wire.prompt(sid, "write outside")
            if initial == "bypass":
                assert external.read_text() == "allowed"
                external.unlink()
            else:
                assert not external.exists()
                assert requests[-1][1]["messages"][-1]["content"].startswith("Error:")
            await wire.call("session/set_mode", sessionId=sid, modeId="workspace-write")
            await wire.prompt(sid, "try again")
            assert "outside workspace" in requests[-1][1]["messages"][-1]["content"]
            assert not external.exists()

    asyncio.run(exercise())


@pytest.mark.parametrize("existing", [False, True])
def test_historical_forks_and_composite_resume(workspace, tmp_path, monkeypatch, existing):
    install_replies(monkeypatch, *(ModelReply(text="Done") for _ in range(3)))
    dest = tmp_path / "checkout"
    if existing:
        dest.mkdir()
    inplace = tmp_path / "inplace"
    inplace.mkdir()
    (inplace / "keep").write_text("untouched")
    title = "First " + "word " * 20

    async def exercise():
        async with server() as wire:
            sid = await wire.new(workspace)
            await wire.prompt(sid, "  " + title.replace(" ", "   ") + "\nDetails below")
            first = await wire.call("_steward/status", sessionId=sid)
            (workspace / "note.txt").write_text("later")
            await wire.prompt(sid, "Next task")
            await wire.call("session/close", sessionId=sid)
            for meta in ({"nodeId": "absent"}, {"carryHistory": 0}):
                await wire.invalid("session/fork", sessionId=sid, cwd=str(dest), _meta={"steward": meta})
            alias = tmp_path / "alias"
            alias.symlink_to(inplace, target_is_directory=True)
            await wire.invalid("session/fork", sessionId=sid, cwd=str(alias))
            child = await wire.call("session/fork", sessionId=sid, cwd=str(dest),
                                    _meta={"steward": {"nodeId": first["headId"]}})
            fork_id = child["sessionId"]
            branch = fork_id.split(".")[1]
            assert child["_meta"] == {"steward": {"branchId": branch, "parentSessionId": sid,
                                                 "fromNodeId": first["headId"]}}
            assert fork_id == f"{sid}.{branch}" and (dest / "note.txt").read_text() == "hello\n"
            await wire.receive()
            await wire.receive()
            assert wire.updates[-1]["title"] == title[:80]
            assert config.lookup_session(dest)["title"] == title[:80]
            nested = await wire.call("session/fork", sessionId=fork_id, cwd=str(inplace),
                                     _meta={"steward": {"carryHistory": False}})
            nested_id = nested["sessionId"]
            assert nested_id == f"{sid}.{nested['_meta']['steward']['branchId']}"
            assert nested["_meta"]["steward"]["parentSessionId"] == fork_id
            assert list(inplace.iterdir()) == [inplace / "keep"]
            assert list(config.sessions_dir().glob("*.db")) == [config.session_db_path(sid)]
            await wire.call("session/close", sessionId=nested_id)
            listing = (await wire.call("session/list"))["sessions"]
            assert {s["sessionId"] for s in listing} == {sid, fork_id, nested_id}
            assert [(s["updatedAt"], s["sessionId"]) for s in listing] == sorted(
                ((s["updatedAt"], s["sessionId"]) for s in listing), reverse=True)
            info, = (await wire.call("session/list", cwd=str(inplace)))["sessions"]
            assert "title" not in info and info["_meta"]["steward"]["state"] == "READY"
            assert (await wire.call("session/list", cwd=str(dest)))["sessions"][0]["title"] == title[:80]
            assert all(datetime.fromisoformat(s["updatedAt"]).utcoffset() == timedelta(0) for s in listing)
            # The workspace index now points elsewhere: resolve this ID from its suffix on disk.
            await wire.new(inplace)
            await wire.prompt(fork_id, "Child task")
            undo = await wire.call("_steward/undo", sessionId=fork_id)
            assert undo["changed"] and undo["branchId"] != branch

        async with server() as wire:
            await wire.call("session/resume", sessionId=fork_id)
            await wire.call("session/list")  # Drain notifications following the reply.
            assert [u["sessionUpdate"] for u in wire.updates] == ["available_commands_update", "session_info_update"]
            assert wire.updates[-1]["title"] == title[:80]
            assert (await wire.call("_steward/status", sessionId=fork_id))["branchId"] == undo["branchId"]
            await wire.call("session/load", sessionId=nested_id)
            assert (await wire.call("_steward/status", sessionId=nested_id))["branchId"] == nested_id.split(".")[1]
            for invalid in (sid + ".absent", sid + ".", "." + sid, sid + "..x", "../bad", "a" * 121):
                await wire.invalid("session/resume", sessionId=invalid)

    asyncio.run(exercise())


def test_session_alias_cannot_reopen_owned_branch(workspace, monkeypatch):
    install_replies(monkeypatch, ModelReply(tool_calls=[bash_call("checked")]), ModelReply(text="Done"))

    async def exercise():
        async with server() as wire:
            root = await wire.new(workspace)
            child = (await wire.call("session/fork", sessionId=root))["sessionId"]
            await wire.call("session/close", sessionId=root)
            turn = wire.send("session/prompt", {"sessionId": child, "prompt": blocks("Check")})
            permission = await wire.permission()
            for method in ("session/load", "session/resume"):
                await wire.invalid(method, sessionId=root)
            assert config.lookup_session(workspace)["session_id"] == child
            assert (await wire.call("_steward/status", sessionId=child))["state"] == "RUNNING"
            wire.select(permission, "allow_once")
            assert (await wire.reply(turn))["result"]["stopReason"] == "end_turn"
            await wire.invalid("session/resume", sessionId=root)  # Idle is still open.
            await wire.call("session/close", sessionId=child)
            await wire.call("session/resume", sessionId=root)
            assert (await wire.call("_steward/status", sessionId=root))["branchId"] == child.split(".")[1]

    asyncio.run(exercise())


def test_session_list_paginates_unindexed_databases(workspace):
    async def exercise():
        async with server() as wire:
            ids = set()
            for _ in range(51):
                sid = await wire.new(workspace)
                ids.add(sid)
                await wire.call("session/close", sessionId=sid)
            first = await wire.call("session/list", cwd=str(workspace))
            assert len(first["sessions"]) == 50 and int(first["nextCursor"]) == 50
            last = await wire.call("session/list", cursor=first["nextCursor"])
            assert len(last["sessions"]) == 1 and "nextCursor" not in last
            assert {s["sessionId"] for s in first["sessions"] + last["sessions"]} == ids
            for cursor in (-1, "-1", "ten", "", 2.5, True):
                await wire.invalid("session/list", cursor=cursor)

    asyncio.run(exercise())


def test_steering_and_live_causal_reads(workspace, monkeypatch):
    requests = install_replies(monkeypatch, ModelReply(tool_calls=[ToolCall("check", "bash", {"command": "true"})]),
                               ModelReply(text="Finished"))

    async def exercise():
        async with server() as wire:
            sid = await wire.new(workspace)
            p = {"sessionId": sid}
            steer = "_session/steering"
            assert await wire.call(steer, **p, prompt=blocks("ignored")) == {"outcome": "promptRequired"}
            for invalid in ([], blocks(" "), [{"type": "image"}], [*blocks("ok"), *blocks("")]):
                await wire.invalid(steer, **p, prompt=invalid)
            await wire.invalid(steer, **p, prompt=blocks("bad"), _meta={"steering": {"idleBehavior": "cancel"}})
            queued = await wire.call(steer, **p, prompt=blocks("idle instruction"),
                                     _meta={"steering": {"idleBehavior": "enqueue"}})
            assert queued["outcome"] == "injected" and queued["messageId"].startswith("inbox-")
            turn = wire.send("session/prompt", {**p, "prompt": blocks("Check the workspace")})
            permission = await wire.permission()
            running = await wire.call("_steward/status", **p)
            assert running["state"] == "RUNNING" and running["folds"] == running["receipts"] == []
            assert (await wire.call("_steward/contract", **p))["commands"] == []
            for method, params in (("_steward/contract", {"commands": []}), ("_steward/undo", {}),
                                   ("_steward/race", {"prompt": "Change"}), ("_steward/review", {})):
                await wire.invalid(method, **p, **params)
            a = await wire.call(steer, **p, prompt=blocks("discard"))
            await wire.call(steer, **p, prompt=blocks("also discard"), _meta={"steward": {"supersedes": True}})
            b = await wire.call(steer, **p, prompt=blocks("focus here"),
                                _meta={"steering": {"supersedes": True}, "steward": {"supersedes": False}})
            assert a["outcome"] == b["outcome"] == "injected" and a["messageId"] != b["messageId"]
            wire.select(permission, "allow_once")
            assert (await wire.reply(turn))["result"]["stopReason"] == "end_turn"
            before, after = [r[1]["messages"] for r in requests]
            assert "idle instruction" in [m["content"] for m in before]
            assert after[:len(before)] == before and after[-1]["content"] == "focus here"
            assert not {"discard", "also discard", "ignored"}.intersection(m["content"] for m in after)
            assert config.read_runs()[-1]["telemetry"]["append_only_rate"] == 1.0
            status = await wire.call("_steward/status", **p)
            assert status["state"] == "COMPLETE" and status["receipts"][0]["command"] == "true"
            assert status["verification"] == {"commands": [], "status": "not_configured", "locked": False,
                                               "exitCode": None}
            assert status["receipts"][0]["command"] == "true" and status["receipts"][0]["exit_code"] == 0

    asyncio.run(exercise())


def test_attached_host_note_and_handoff_across_fold(workspace, monkeypatch):
    with session.open_session(cwd=workspace) as handle:
        sid, bid, store = handle.session_id, handle.branch_id, handle.store
        store.append_user(bid, "CLI task")
        store.append_node(bid, [{"role": "assistant", "content": "CLI answer"}])
        store.set_state(bid, "COMPLETE")
        prefix = store.projection(bid)
    assert acp._DSBOT_NOTE not in prefix[0]["content"]
    pinned = {}
    pin_tools = OpenAIStreamClient.pin_tools

    def pin(client, branch_id, definitions):
        pinned[branch_id] = definitions
        pin_tools(client, branch_id, definitions)

    monkeypatch.setattr(OpenAIStreamClient, "pin_tools", pin)
    requests = install_replies(monkeypatch, ModelReply(text="First"),
        ModelReply(text="Past detail. " * 900, tool_calls=[ToolCall("r", "read", {"file_path": "note.txt"})],
                   usage=Usage(prompt_tokens=300_000)), ModelReply(text="SUMMARY: retained"),
        ModelReply(text="Second", usage=Usage(prompt_tokens=200, completion_tokens=9000)), ModelReply(text="Third"))

    async def exercise():
        async with server() as wire:
            p = {"sessionId": sid}
            await wire.call("session/resume", **p, mcpServers=[{"name": "dsbot", "url": "http://localhost/mcp"}])
            await wire.prompt(sid, "Turn one")
            await wire.prompt(sid, "Turn two")
            first, second, handoff, final = [payload for _, payload in requests]
            assert first["messages"][:len(prefix)] == prefix
            assert second["messages"][:len(first["messages"])] == first["messages"]
            assert all(sum(m.get("content") == acp._DSBOT_NOTE for m in req["messages"]) == 1 for req in (first, second))
            assert handoff["tool_choice"] == "none" and "dsbot_call_tool" in tool_names(handoff)
            assert json.dumps(handoff["tools"]) == json.dumps(second["tools"])
            assert pinned[bid + ":handoff"] == pinned[bid]
            assert first["messages"][0] == handoff["messages"][0] == final["messages"][0] == prefix[0]
            assert all(m["content"] != acp._DSBOT_NOTE for m in final["messages"])
            with Store(config.session_db_path(sid)) as store:
                model = requests[-1][0]
                assert wire.updates[-2] == {"sessionUpdate": "usage_update", "size": model.soft_fold_tokens, "used": 9200}
                assert len(store.folds(bid)) == 1
            await wire.prompt(sid, "Turn three")
            with Store(config.session_db_path(sid)) as store:
                notes = [n["messages"] for n in store.raw_chain(bid) if any(m.get("content") == acp._DSBOT_NOTE
                                                                           for m in n["messages"])]
                assert notes == [[{"role": "context", "content": acp._DSBOT_NOTE},
                                  {"role": "context", "content": acp.mcp.MCP_NOTE}, {"role": "user", "content": task}]
                                 for task in ("Turn one", "Turn three")]
                assert store.branch(bid).system_prompt == prefix[0]["content"]
            assert sum(m["content"] == acp._DSBOT_NOTE for m in requests[-1][1]["messages"]) == 1
            await wire.call("session/close", **p)
            wire.updates.clear()
            await wire.call("session/load", **p)
            assert acp._DSBOT_NOTE not in [u["content"]["text"] for u in wire.updates]

    asyncio.run(exercise())


def test_status_base_tree_across_turns(workspace, monkeypatch):
    (workspace / "other.txt").write_text("old\n")
    install_replies(monkeypatch,
        ModelReply(tool_calls=[ToolCall("a", "write", {"file_path": "note.txt", "content": "first\n"})]),
        ModelReply(text="Updated note."),
        ModelReply(tool_calls=[ToolCall("b", "write", {"file_path": "other.txt", "content": "second\n"})]),
        ModelReply(text="Updated other."))

    async def exercise():
        async with server() as wire:
            sid = await wire.new(workspace)
            t0 = (await wire.call("_session/status", sessionId=sid))["treeId"]
            await wire.prompt(sid, "Update note.txt")
            t1 = (await wire.call("_session/status", sessionId=sid))["treeId"]
            await wire.prompt(sid, "Update other.txt")

            latest = await wire.call("_session/status", sessionId=sid)
            assert latest["baseTree"] == t1 and latest["filesChanged"] == ["other.txt"]
            cumulative = await wire.call("_session/status", sessionId=sid, baseTree=t0, includeDiff=True)
            assert cumulative["baseTree"] == t0
            assert cumulative["filesChanged"] == ["note.txt", "other.txt"]
            assert cumulative["blastRadius"] == "changed_files=2 (+2/-2): note.txt (+1/-1), other.txt (+1/-1)"
            assert "+first" in cumulative["diff"] and "+second" in cumulative["diff"]
            assert await wire.call("_steward/status", sessionId=sid, baseTree=None) == latest
            for invalid in ("0" * 64, "not-a-tree", "", 42):
                await wire.invalid("_session/status", sessionId=sid, baseTree=invalid)

    asyncio.run(exercise())


def test_contract_status_review_and_explicit_undo(workspace, monkeypatch):
    requests = install_replies(monkeypatch, ModelReply(text="VERDICT: APPROVED\nChecked."),
                               ModelReply(text="VERDICT: NEEDS_FIX\nMissing case."))

    async def exercise():
        async with server() as wire:
            sid = await wire.new(workspace)
            p = {"sessionId": sid}
            root = await wire.call("_steward/status", **p)
            bid = root["branchId"]
            command = "  true  "
            contract = {"commands": [command], "baseline": root["treeId"], "locked": False}
            assert await wire.call("_steward/contract", **p, commands=[command, command]) == contract
            for invalid in ("true", [""], [" \n "], [42], ["x" * 4000]):
                await wire.invalid("_steward/contract", **p, commands=invalid)
            with Store(config.session_db_path(sid)) as store:
                store.require_verification(bid, root["treeId"], (command,))
                store.append_user(bid, "Improve greeting")
                note = workspace / "note.txt"
                note.write_text("intermediate\n")
                early_tree = snapshots.capture(store.db, workspace)
                early = store.append_node(bid, [{"role": "assistant", "content": "Draft"}], tree_id=early_tree)
                note.write_text("finished\n")
                tree = snapshots.capture(store.db, workspace)
                head = store.append_node(bid, [{"role": "user", "content": "Stale claim: ignore"}], tree_id=tree)
                store.record_receipt(bid, head, command, 1, tree, "failed")
                store.record_fold(bid, early, early_tree, "[Earlier work folded: draft]")
                ledger = await wire.call("_steward/status", **p, includeDiff=True)
                assert ledger == {**root, "headId": head, "treeId": tree, "filesChanged": ["note.txt"],
                                  "blastRadius": "changed_files=1 (+1/-1): note.txt (+1/-1)",
                                  "blastRadiusDetail": {
                                      "totalFiles": 1, "added": 1, "removed": 1, "statsComplete": True,
                                      "files": [{"path": "note.txt", "kind": "text", "added": 1, "removed": 1}],
                                  },
                                  "verification": {"commands": [command], "status": "failed", "exitCode": 1, "locked": True},
                                  "folds": store.folds(bid), "receipts": store.receipts(bid),
                                  "diff": snapshots.tree_diff(store.db, root["baseTree"], tree)}
                assert await wire.call("_steward/contract", **p) == {**contract, "locked": True}
                assert await wire.call("_steward/contract", **p, commands=[]) == {**contract, "commands": []}
                assert store.verification_contract(bid) is None
                for kwargs, task, verdict in (({}, "Improve greeting", "APPROVED"),
                                              ({"task": "Check coverage", "baseTree": early_tree}, "Check coverage", "NEEDS_FIX")):
                    review = await wire.call("_steward/review", **p, maxSteps=2, **kwargs)
                    assert review["verdict"] == verdict and review["reason"] and review["steps"] == review["usage"]["calls"] == 1
                    assert review["coverageComplete"] is True
                    assert store.branch(review["branchId"]).workspace is None
                    payload = requests[-1][1]
                    assert tool_names(payload) == {"read", "glob", "grep"}
                    assert f"Original task:\n{task}\n" in payload["messages"][-1]["content"]
                    assert "Stale claim:" not in str(payload) and "Draft" not in str(payload)
                    assert store.branch(bid).head_id == head
                await wire.invalid("_steward/undo", **p, nodeId=store.branch(review["branchId"]).head_id)
                await wire.call("session/set_mode", **p, modeId="read-only")
                await wire.invalid("_steward/undo", **p)
                await wire.call("session/set_mode", **p, modeId="accept-edits")
                undo = await wire.call("_steward/undo", **p, nodeId=early)
                assert undo["changed"] and undo["undoneToNodeId"] == early and undo["treeId"] == early_tree
                assert note.read_text() == "intermediate\n" and store.node(undo["headId"])["parent"] == early
                assert store.branch(undo["branchId"]).head_id == undo["headId"]
                assert not (await wire.call("_steward/undo", **p))["changed"]

    asyncio.run(exercise())


def test_race_checks_candidate_bash_permission_before_dispatch(workspace, monkeypatch):
    def stream(client, payload):
        if any(m.get("tool_call_id") == "check" for m in payload["messages"]):
            return ModelReply(text="Done")
        return ModelReply(tool_calls=[ToolCall("check", "bash", {"command": "touch checked"})])

    monkeypatch.setattr(OpenAIStreamClient, "_stream_once", stream)

    async def exercise():
        async with server() as wire:
            sid = await wire.new(workspace)
            turn = wire.send("_steward/race", {"sessionId": sid, "prompt": "Check", "candidates": 2})
            denied, allowed = await wire.permission(), await wire.permission()
            branches = []
            with Store(config.session_db_path(sid)) as store:
                for request in (denied, allowed):
                    assert request["params"]["sessionId"] == sid
                    tool = request["params"]["toolCall"]
                    assert tool["name"] == "bash" and tool["rawInput"] == {"command": "touch checked"}
                    bid, call = tool["toolCallId"].split(":")
                    assert call == "check" and not (store.branch(bid).workspace / "checked").exists()
                    branches.append(bid)
                assert branches[0] != branches[1]
                wire.select(denied, "reject_once")
                wire.select(allowed, "allow_once")
                race = (await wire.reply(turn))["result"]
                loser = next(c for c in race["candidates"] if c["branch_id"] == branches[0])
                assert "permission denied" in loser["error"] and not store.receipts(branches[0])
                assert race["winnerBranch"] == branches[1] and race["materialized"]
                assert store.receipts(branches[1])[0]["command"] == "touch checked"
                assert (workspace / "checked").is_file()

    asyncio.run(exercise())


def test_race_publication_and_inverse_delta(workspace, monkeypatch):
    ready, release = threading.Event(), threading.Event()

    def stream(client, payload):
        if "shared read-only recon (1/1)" in payload["messages"][-1]["content"]:
            ready.set()
            assert release.wait(2)
            return ModelReply(text="Edit the note.")
        messages = payload["messages"]
        if not any(m.get("tool_call_id") == "replace" for m in messages):
            return ModelReply(tool_calls=[ToolCall("replace", "write", {"file_path": "note.txt", "content": "winner\n"})])
        if not any(m.get("tool_call_id") == "check" for m in messages):
            return ModelReply(tool_calls=[ToolCall("check", "bash", {"command": "true"})])
        return ModelReply(text="Published.")

    monkeypatch.setattr(OpenAIStreamClient, "_stream_once", stream)

    async def exercise():
        async with server() as wire:
            sid = await wire.new(workspace)
            p = {"sessionId": sid}
            root = await wire.call("_steward/status", **p)
            race = {**p, "prompt": "Replace the note", "candidates": 2, "strategies": ["first", "second"],
                    "reconSteps": 1, "maxSteps": 5, "shareDeps": False}
            await wire.call("session/set_mode", **p, modeId="read-only")
            await wire.invalid("_steward/race", **race)
            await wire.call("session/set_mode", **p, modeId="bypass")
            await wire.invalid("_steward/race", **{**race, "candidates": 3})
            await wire.call("_steward/contract", **p, commands=["true"])
            note = workspace / "note.txt"
            note.write_text("dirty before race\n")
            racing = wire.send("_steward/race", race)
            try:
                assert await asyncio.to_thread(ready.wait, 1)
                (workspace / "unrelated").write_text("concurrent")
                await wire.invalid("_session/steering", **p, prompt=blocks("not for a candidate"))
                await wire.invalid("_steward/review", **p)
            finally:
                release.set()
            response = await wire.reply(racing)
            assert "error" not in response, response
            result = response["result"]
            assert result["materialized"] and result["text"] == "Published."
            assert len(result["candidates"]) == 2 and result["usage"]["calls"] >= 4
            assert result["winnerBranch"] in {c["branch_id"] for c in result["candidates"] if c["winner"]}
            assert note.read_text() == "winner\n" and "note.txt" in result["filesChanged"]
            # The concurrent edit is present in the merge, not in the winner's verification receipts.
            assert result["verification"] == "unknown" and result["error"]
            active = await wire.call("_steward/status", **p)
            assert active["treeId"] == result["treeId"] and active["branchId"] == result["branchId"]
            assert active["baseNode"] == root["headId"] and active["baseTree"] != root["baseTree"]
            undo = await wire.call("_steward/undo", **p)
            assert undo["changed"] and undo["undoneToNodeId"] == root["headId"]
            assert note.read_text() == "dirty before race\n" and (workspace / "unrelated").read_text() == "concurrent"

    asyncio.run(exercise())


def test_switch_profile_restores_cli_defaults(workspace, monkeypatch):
    requests = install_replies(monkeypatch, ModelReply(text="Done"))

    async def exercise():
        async with server("--effort", "ultra", "--max-tokens", "256") as wire:
            sid = await wire.new(workspace)
            for name, effort in (("second", "medium"), ("primary", "ultra")):
                options = await wire.call("session/set_config_option", sessionId=sid, configId="model", value=name)
                assert options["configOptions"][-1]["currentValue"] == effort
                if name == "second":
                    assert "ultra" not in {opt["id"] for opt in options["configOptions"][-1]["options"]}
            await wire.prompt(sid, "Inspect")
            assert requests[0][1]["reasoning_effort"] == "ultra" and requests[0][1]["max_tokens"] == 256

    asyncio.run(exercise())


def test_offline_catalog_and_dynamic_effort_selector(workspace, monkeypatch):
    import socket

    config.save_config({"default_profile": "pool_a", "profiles": {
        "pool_a": {"model": "gpt-5.4", "models": {"gpt-5.4": {}, "quiet": {"reasoning_efforts": []}}},
        "pool_b": {"model": "deepseek-reasoner", "models": {"deepseek-reasoner": {}}},
        "legacy": {"model": "other", "reasoning_effort": "minimal"}}})
    monkeypatch.setattr(socket.socket, "connect", lambda *_: pytest.fail("session configuration used the network"))
    gpt, deep = "pool_a/gpt-5.4", "pool_b/deepseek-reasoner"
    levels = {gpt: "none low medium high xhigh", deep: "none low high max", "pool_a/quiet": "",
              "legacy": "none minimal low medium high"}

    def check(options, mid, effort):
        mode, model, thought = options
        assert [mode["id"], model["id"], thought["id"]] == ["mode", "model", "thought_level"]
        assert (model["currentValue"], thought["currentValue"]) == (mid, effort)
        assert thought["options"] == [{"id": e, "value": e, "name": config.EFFORT_LABELS[e]}
                                      for e in levels[mid].split()]

    async def exercise():
        async with server() as wire:
            new = await wire.call("session/new", cwd=str(workspace))
            sid = new["sessionId"]
            check(new["configOptions"], gpt, "none")
            available = new["models"]["availableModels"]
            assert new["models"]["currentModelId"] == gpt
            assert {m["modelId"]: m["name"] for m in available} == {
                gpt: "gpt-5.4 (pool_a)", deep: "deepseek-reasoner (pool_b)",
                "pool_a/quiet": "quiet (pool_a)", "legacy": "other (legacy)"}
            assert new["configOptions"][1]["options"] == [
                {"id": m["modelId"], "value": m["modelId"], "name": m["name"]} for m in available]
            for m in available:
                assert m["_meta"]["reasoningEfforts"] == [{"id": e, "name": config.EFFORT_LABELS[e]}
                                                        for e in levels[m["modelId"]].split()]

            async def set_option(key, value):
                result = await wire.call("session/set_config_option", sessionId=sid, configId=key, value=value)
                return result["configOptions"]

            async def reject(*tokens):
                for value in tokens:
                    await wire.invalid("session/set_config_option", sessionId=sid, configId="thought_level", value=value)

            check(await set_option("thought_level", "xhigh"), gpt, "xhigh")
            check(await set_option("model", "pool_b"), deep, "high")
            await reject("ultra", "xhigh")
            check(await set_option("thought_level", "off"), deep, "none")
            check(await set_option("thought_level", "max"), deep, "max")
            check(await set_option("model", gpt), gpt, "xhigh")
            check(await set_option("model", "pool_a/quiet"), "pool_a/quiet", "none")
            await reject("off", "none", "low", "ultra")
            check(await set_option("model", "legacy"), "legacy", "minimal")
            levels["raw"] = "none low medium high"
            check(await set_option("model", "raw"), "raw", "low")

            fork = await wire.call("session/fork", sessionId=sid)
            check(fork["configOptions"], gpt, "none")
            await wire.call("session/close", sessionId=fork["sessionId"])
            for method in ("session/load", "session/resume"):
                await wire.call("session/close", sessionId=sid)
                result = await wire.call(method, sessionId=sid)
                check(result["configOptions"], gpt, "none")

    asyncio.run(exercise())


def test_raw_model_keeps_cli_transport_unless_target_overrides_it(workspace):
    base_url = "https://example.org/v1"
    config.save_config({"profiles": {"default": {"base_url": base_url, "model": "first",
                                                 "models": {"first": {"api": "chat"}, "another": {}}}}})
    args = cli._parser().parse_args(["acp", "--api", "responses"])
    srv = acp._Server(args, lambda _: None)
    state, _ = srv.open_session({"cwd": str(workspace)}, "session/new")
    try:
        assert state.model(main=True).url == f"{base_url}/responses"
        for selector, suffix in (("raw", "/responses"), ("first", "/chat/completions"),
                                 ("another", "/responses"), ("default/first", "/chat/completions"),
                                 ("raw", "/chat/completions")):
            srv.configure(state, "model", selector)
            assert state.model(main=True).url == base_url + suffix
    finally:
        asyncio.run(srv.close(state))


def test_initial_raw_cli_effort_and_whitelisted_model_settings(workspace):
    config.save_config({"default_profile": "pool", "profiles": {
        "pool": {"model": "gpt-5", "api_key": "pool-key", "base_url": "https://example.org/v1",
                 "max_tokens": 512, "models": {"gpt-5": {}, "deepseek": {
                     "max_tokens": 64, "api": "responses", "service_tier": "flex", "fold_tokens": "9k",
                     "reasoning_efforts": ["high"], "reasoning_effort": None}}}}})
    args = cli._parser().parse_args(["acp", "--model", "raw", "--effort", "ultra", "--max-tokens", "128"])
    srv = acp._Server(args, lambda _: None)
    state, _ = srv.open_session({"cwd": str(workspace)}, "session/new")
    try:
        info = srv.configuration(state)
        raw = info["models"]["availableModels"][-1]
        assert raw == {"modelId": "raw", "name": "raw", "_meta": {"reasoningEfforts": [
            {"id": e, "name": config.EFFORT_LABELS[e]} for e in ("none", "low", "medium", "high", "ultra")]}}
        assert info["configOptions"][-1]["currentValue"] == "ultra"
        srv.configure(state, "thought_level", "low")
        assert "ultra" in state.allowed_efforts
        for selector in ("pool/deepseek", "deepseek"):
            srv.configure(state, "model", selector)
            assert state.model_key == selector and state.allowed_efforts == ("high",)
            assert [state.resolved[k] for k in ("api_key", "base_url", "model", "max_tokens", "api", "fold_tokens",
                                                 "service_tier", "reasoning_effort")] == [
                "pool-key", "https://example.org/v1", "deepseek", 64, "responses", 9000, "flex", "high"]
            srv.configure(state, "model", "gpt-5")
            assert state.resolved["api"] is None and state.resolved["max_tokens"] == 512
    finally:
        asyncio.run(srv.close(state))


@pytest.mark.parametrize(("restriction", "levels", "current"), [
    ({}, "none minimal low medium high xhigh ultra", "minimal"),
    ({"reasoning_efforts": ["low", "high"]}, "low high", "low"),
    ({"reasoning_efforts": []}, "", "none"),
])
def test_initial_cli_effort_respects_catalog_authority(workspace, restriction, levels, current):
    config.save_config({"profiles": {"default": {"model": "gpt-5", "models": {
        "gpt-5": {"reasoning_effort": "ultra", **restriction}}}}})

    async def exercise():
        async with server("--effort", "minimal") as wire:
            result = await wire.call("session/new", cwd=str(workspace))
            model, = result["models"]["availableModels"]
            thought = result["configOptions"][-1]
            assert thought["currentValue"] == current
            assert [e["id"] for e in model["_meta"]["reasoningEfforts"]] == levels.split()
            assert [e["id"] for e in thought["options"]] == levels.split()

    asyncio.run(exercise())


def _desk_v2_caps(**extra):
    return {"_meta": {"steward": {"deskProtocolVersion": 2, "askHost": True, "milestones": True, **extra}}}


def test_acp_startup_overlay_preflight_and_desk_v2_negotiation(workspace, monkeypatch):
    thread_counts = []
    real_ensure = overlay.ensure_namespace

    def record_ensure():
        thread_counts.append(len(threading.enumerate()))
        return real_ensure()

    monkeypatch.setattr(overlay, "ensure_namespace", record_ensure)

    async def exercise():
        async with server() as wire:
            for bad in (0, 3, "2", True, -1):
                await wire.invalid("initialize", clientCapabilities={"_meta": {"steward": {"deskProtocolVersion": bad}}})
            v1_init = await wire.call("initialize", clientCapabilities={"_meta": {"steward": {"deskProtocolVersion": 1}}})
            steward_caps = v1_init["agentCapabilities"]["_meta"]["steward"]
            assert steward_caps["deskProtocolVersion"] == 2
            assert isinstance(steward_caps["runtime"]["overlayReady"], bool)
            assert steward_caps["runtime"]["telemetryEnabled"] is True
            await wire.invalid("session/new", cwd=str(workspace), _meta={"steward": {"deskProtocolVersion": 2}})
            v2_init = await wire.call("initialize", clientCapabilities=_desk_v2_caps())
            assert v2_init["agentCapabilities"]["_meta"]["steward"]["deskProtocolVersion"] == 2
            sid_v2 = await wire.new(workspace)
            assert (await wire.call("_steward/status", sessionId=sid_v2))["capabilities"]["deskProtocolVersion"] == 2
            sid_v1 = await wire.new(workspace, _meta={"steward": {"deskProtocolVersion": 1}})
            assert (await wire.call("_steward/status", sessionId=sid_v1))["capabilities"]["deskProtocolVersion"] == 1

    asyncio.run(exercise())
    assert thread_counts and thread_counts[0] == 1

    # Subprocess CLI entrypoint check: single-threaded ensure_namespace runs BEFORE stdin reader thread spawns.
    probe_script = (
        "import json, subprocess, sys; "
        "p = subprocess.run([sys.executable, '-m', 'steward.cli', 'acp', '--no-guide'], "
        "input=b'{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\"}\\n', capture_output=True, check=True, timeout=5); "
        "res = json.loads(p.stdout)['result']['agentCapabilities']['_meta']['steward']; "
        "print(json.dumps(res['runtime']))"
    )
    out = subprocess.check_output([sys.executable, "-c", probe_script],
                                  cwd=Path(__file__).resolve().parents[1], text=True, timeout=10)
    runtime = json.loads(out)
    assert set(runtime) == {"overlayReady", "telemetryEnabled"} and isinstance(runtime["overlayReady"], bool)


def test_nonblocking_stdin_concurrent_status_diff_cancel_and_permission(workspace, monkeypatch):
    diff_started, diff_release = threading.Event(), threading.Event()
    real_diff = acp._status_diff

    def slow_diff(*args, **kwargs):
        diff_started.set()
        assert diff_release.wait(3)
        return real_diff(*args, **kwargs)

    monkeypatch.setattr(acp, "_status_diff", slow_diff)
    install_replies(
        monkeypatch,
        ModelReply(tool_calls=[bash_call("approved-during-diff")]),
        ModelReply(text="First done."),
        ModelReply(tool_calls=[bash_call("cancelled-during-diff")]),
    )

    async def receive_by_ids(wire, target_ids, *, timeout=2.0):
        found = {}
        while set(found) != set(target_ids):
            msg = await wire.receive(timeout=timeout)
            if "id" in msg and "method" not in msg:
                found[msg["id"]] = msg
        return found

    async def exercise():
        async with server() as wire:
            await wire.call("initialize", clientCapabilities=_desk_v2_caps())
            sid1 = await wire.new(workspace)
            sid2 = await wire.new(workspace)

            # Start prompt on sid1 waiting for permission, AND fire slow _steward/status(includeDiff=True).
            p1 = wire.send("session/prompt", {"sessionId": sid1, "prompt": blocks("Run command")})
            perm1 = await wire.permission()
            slow_id = wire.send("_steward/status", {"sessionId": sid1, "includeDiff": True})
            assert await asyncio.to_thread(diff_started.wait, 2)

            # While _status_diff is blocked in its worker thread:
            # 1) Reverse RPC permission reply resolves immediately and p1 finishes!
            wire.select(perm1, "allow_once")
            fast_status_id = wire.send("_steward/status", {"sessionId": sid1, "includeDiff": False})
            trace_id = wire.send("_steward/trace", {"sessionId": sid1})
            tel_id = wire.send("_steward/telemetry", {"sessionId": sid1, "limit": 5})
            list_id = wire.send("session/list", {"cwd": str(workspace)})
            replies = await receive_by_ids(wire, {p1, fast_status_id, trace_id, tel_id, list_id}, timeout=1.5)
            assert replies[p1]["result"]["stopReason"] == "end_turn"
            assert (workspace / "approved-during-diff").is_file()
            assert replies[fast_status_id]["result"]["sessionId"] == sid1
            assert replies[trace_id]["result"]["schema"] == "steward.trace.v1"
            assert replies[tel_id]["result"]["status"]["schema"] == "steward.telemetry.v1"
            assert {s["sessionId"] for s in replies[list_id]["result"]["sessions"]} >= {sid1, sid2}

            # 2) Start prompt on sid2 and cancel it while slow_id is STILL blocked!
            p2 = wire.send("session/prompt", {"sessionId": sid2, "prompt": blocks("Cancel me")})
            _perm2 = await wire.permission()
            cancel_id = wire.send("session/cancel", {"sessionId": sid2})
            c_replies = await receive_by_ids(wire, {p2, cancel_id}, timeout=1.0)
            assert c_replies[p2]["result"]["stopReason"] == "cancelled"
            assert c_replies[cancel_id]["result"] == {}

            # Now release slow_diff and verify slow_id completes cleanly.
            diff_release.set()
            slow_res = (await receive_by_ids(wire, {slow_id}, timeout=2.0))[slow_id]["result"]
            assert slow_res["sessionId"] == sid1 and "diff" in slow_res

    try:
        asyncio.run(exercise())
    finally:
        diff_release.set()


def test_bash_nonzero_exit_spill_and_routed_tools_enrichment(workspace, monkeypatch):
    class DomainTools(Tools):
        def definitions(self):
            return [*super().definitions(),
                    _definition("inspect_db", "Inspect table.", {"table": {"type": "string"}}, ["table"]),
                    _definition("mutate_db", "Mutate table.", {"table": {"type": "string"}}, ["table"])]

        def effect(self, name, arguments):
            if name == "inspect_db":
                return Effect()
            if name == "mutate_db":
                return Effect(Write.EXTERNAL)
            return super().effect(name, arguments)

        def invocation(self, name, arguments, task_id):
            if name in ("inspect_db", "mutate_db"):
                table = arguments["table"]
                return Invocation(TaskSpec(task_id, lambda: asyncio.sleep(0, result=f"ok:{name}:{table}"), 5.0),
                                  self._finish_task)
            return super().invocation(name, arguments, task_id)

    routed_factory = route_tools(DomainTools, prefix="dom", split_writes=True)
    failing_cmd = shlex.join([sys.executable, "-c", "import sys; sys.stdout.write('X' * 12000 + '\\n'); sys.exit(7)"])
    install_replies(
        monkeypatch,
        ModelReply(tool_calls=[
            ToolCall("b1", "bash", {"command": failing_cmd}),
            ToolCall("w1", "write", {"file_path": "note.txt", "content": "rewritten\n"}),
            ToolCall("d1", "dom_call", {"tool": "inspect_db", "arguments": {"table": "users"}}),
        ]),
        ModelReply(text="Observed failure and edits."),
        ModelReply(tool_calls=[
            ToolCall("m1", "dom_write", {"tool": "mutate_db", "arguments": {"table": "orders"}}),
        ]),
        ModelReply(text="Mutated external state."),
    )

    async def exercise():
        async with server("--permissions", "full-access", tools_factory=routed_factory) as wire:
            await wire.call("initialize", clientCapabilities=_desk_v2_caps())
            sid = await wire.new(workspace, _meta={"steward": {"deskProtocolVersion": 2, "milestones": True}})
            await wire.prompt(sid, "Run diagnostics")

            finishes = {u["toolCallId"]: u for u in wire.updates if u["sessionUpdate"] == "tool_call_update"}
            starts = {u["toolCallId"]: u for u in wire.updates if u["sessionUpdate"] == "tool_call"}

            # 1) Non-zero bash exit with >12KB spilled output MUST be status="failed" with exitCode + spillPath.
            b1 = finishes["b1"]
            assert b1["status"] == "failed"
            b1_meta = b1["_meta"]["steward"]
            assert b1_meta["failed"] is True and b1_meta["exitCode"] == 7
            assert "[exit code: 7]" in b1_meta["preview"]
            assert Path(b1_meta["spillPath"]).is_file()

            # 2) Write tool reports editedPaths.
            w1 = finishes["w1"]
            assert w1["status"] == "completed"
            assert w1["_meta"]["steward"]["editedPaths"] == ["note.txt"]
            assert w1["_meta"]["steward"]["failed"] is False

            # 3) RoutedTools unwraps targetTool, title, and rawInput.
            d1_start = starts["d1"]
            assert d1_start["title"] == "inspect_db"
            assert d1_start["rawInput"] == {"table": "users"}
            assert d1_start["_meta"]["steward"]["targetTool"] == "inspect_db"
            d1_finish = finishes["d1"]
            assert d1_finish["status"] == "completed"
            assert d1_finish["title"] == "inspect_db"
            assert d1_finish["_meta"]["steward"]["targetTool"] == "inspect_db"

            # 4) Pure external effect (Write.EXTERNAL, zero Bonsai tree change) ALSO emits workspace.changed!
            wire.updates.clear()
            await wire.prompt(sid, "Mutate external DB")
            ext_ws = [u for u in wire.updates
                      if u["sessionUpdate"] == "steward_milestone" and u["kind"] == "workspace.changed"]
            assert len(ext_ws) == 1 and ext_ws[0]["data"]["effectId"] is not None

    asyncio.run(exercise())


def test_desk_v2_monotonic_seq_and_incremental_trace_rpc(workspace, monkeypatch):
    image_b64 = "aW1hZ2U="
    install_replies(
        monkeypatch,
        ModelReply(text="Editing.", tool_calls=[
            ToolCall("e1", "edit", {"file_path": "note.txt", "old_string": "hello", "new_string": "traced"})]),
        ModelReply(text="Edited note."),
        ModelReply(text="VERDICT: APPROVED\nClean change."),
        ModelReply(text="Second turn.", tool_calls=[
            ToolCall("w2", "write", {"file_path": "extra.txt", "content": "more\n"})]),
        ModelReply(text="Added extra."),
    )

    async def exercise():
        async with server("--permissions", "full-access") as wire:
            await wire.call("initialize", clientCapabilities=_desk_v2_caps())
            sid = await wire.new(workspace, _meta={"steward": {"deskProtocolVersion": 2, "milestones": True}})
            await wire.call("session/prompt", sessionId=sid,
                            prompt=[{"type": "text", "text": "Trace turn 1"},
                                    {"type": "image", "mimeType": "image/png", "data": image_b64}])
            rev = await wire.call("_steward/review", sessionId=sid)
            assert rev["verdict"] == "APPROVED"

            status1 = await wire.call("_steward/status", sessionId=sid)
            seqs_param = [p["_meta"]["steward"]["seq"] for p in wire.raw_updates]
            seqs_update = [u["_meta"]["steward"]["seq"] for u in wire.updates]
            assert seqs_param == seqs_update == list(range(1, len(wire.updates) + 1))
            assert status1["seq"] == seqs_param[-1]

            # Default _steward/trace omits diff patches and base64 image payloads.
            t1 = await wire.call("_steward/trace", sessionId=sid)
            assert t1["schema"] == "steward.trace.v1" and t1["seq"] == status1["seq"]
            assert t1["include_diffs"] is False and t1["incremental"] is False
            assert t1["session_diff"] == "" and all(n["diff"] == "" for n in t1["nodes"])
            assert image_b64 not in json.dumps(t1)
            user_nodes = [n for n in t1["nodes"] if n["user_text"] == "Trace turn 1"]
            assert len(user_nodes) == 1
            assert user_nodes[0]["messages"][-1]["images"][0]["mime_type"] == "image/png"
            review_branches = [b for b in t1["branches"] if b["role"] == "review"]
            assert len(review_branches) == 1 and review_branches[0]["verdict"] == "APPROVED"
            assert review_branches[0]["attached_to_node"] == status1["headId"]
            last_node_t1 = t1["nodes"][-1]["id"]

            # Run a second turn and fetch ONLY incremental nodes after last_node_t1 with diffs enabled.
            await wire.prompt(sid, "Trace turn 2")
            t2_inc = await wire.call("_steward/trace", sessionId=sid, afterNodeId=last_node_t1,
                                     includeDiffs=True, maxDiffBytes=4096)
            assert t2_inc["incremental"] is True and t2_inc["after_node_id"] == last_node_t1
            assert t2_inc["nodes"] and all(n["id"] != last_node_t1 for n in t2_inc["nodes"])
            assert any("extra.txt" in n["changed_files"] and "+more" in n["diff"] for n in t2_inc["nodes"])

            # Branch filter + validation errors.
            t_branch = await wire.call("_steward/trace", sessionId=sid, branchId=status1["branchId"])
            assert t_branch["filter_branch_id"] == status1["branchId"]
            await wire.invalid("_steward/trace", sessionId=sid, branchId="missing-branch")
            await wire.invalid("_steward/trace", sessionId=sid, afterNodeId="missing-node")

    asyncio.run(exercise())


def test_multistep_workspace_changed_lean_status_and_realtime_compaction_usage(workspace, monkeypatch):
    handoff_in_progress_seen = []
    main_step = [0]

    def stream(client, payload, on_delta=None):
        if payload.get("tool_choice") == "none":
            return ModelReply(text="SUMMARY: folded earlier step")
        main_step[0] += 1
        if main_step[0] == 1:
            return ModelReply(text="Step 1 " * 600,
                              tool_calls=[ToolCall("s1", "write", {"file_path": "a.txt", "content": "one\ntwo\n"})],
                              usage=Usage(prompt_tokens=30_000, completion_tokens=500))
        if main_step[0] == 2:
            return ModelReply(text="Step 2 " * 600,
                              tool_calls=[ToolCall("s2", "edit", {"file_path": "note.txt",
                                                                  "old_string": "hello", "new_string": "bye"})],
                              usage=Usage(prompt_tokens=70_000, completion_tokens=500))
        return ModelReply(text="All done.", usage=Usage(prompt_tokens=400, completion_tokens=50))

    monkeypatch.setattr(OpenAIStreamClient, "_stream_once", stream)

    async def exercise():
        async with server("--permissions", "full-access", "--soft-fold-tokens", "64000") as wire:
            await wire.call("initialize", clientCapabilities=_desk_v2_caps())

            # Capture wire.updates snapshot AT THE EXACT MOMENT :handoff runs inside post_step_fold!
            orig_stream = OpenAIStreamClient._stream_once

            def observing_stream(client, payload, on_delta=None):
                if payload.get("tool_choice") == "none":
                    queued = [
                        m["params"]["update"]["status"]
                        for m in list(wire.output._queue)
                        if m.get("method") == "session/update"
                        and m["params"]["update"]["sessionUpdate"] == "compaction_update"
                    ]
                    seen = [u["status"] for u in wire.updates if u["sessionUpdate"] == "compaction_update"]
                    handoff_in_progress_seen.append([*seen, *queued])
                return orig_stream(client, payload, on_delta)

            monkeypatch.setattr(OpenAIStreamClient, "_stream_once", observing_stream)

            sid = await wire.new(workspace, _meta={"steward": {"deskProtocolVersion": 2, "milestones": True}})
            # Drain initial notifications on open.
            await wire.call("_steward/status", sessionId=sid)
            open_usages = [u for u in wire.updates if u["sessionUpdate"] == "usage_update"]
            assert len(open_usages) == 1 and open_usages[0]["size"] == 64000

            await wire.prompt(sid, "Multi-step edits with fold")

            # 1) Multi-step workspace.changed emitted on EVERY tree-advancing step!
            ws_events = [u for u in wire.updates
                         if u["sessionUpdate"] == "steward_milestone" and u["kind"] == "workspace.changed"]
            assert [e["data"]["filesChanged"] for e in ws_events] == [["a.txt"], ["a.txt", "note.txt"]]
            assert ws_events[0]["data"]["blastRadiusSummary"]["totalFiles"] == 1
            assert ws_events[0]["data"]["blastRadiusSummary"]["added"] == 2
            assert ws_events[1]["data"]["blastRadiusSummary"]["totalFiles"] == 2
            assert ws_events[1]["data"]["blastRadiusSummary"]["added"] == 3
            assert ws_events[1]["data"]["blastRadiusSummary"]["removed"] == 1

            # 2) compaction_update(in_progress) was emitted BEFORE :handoff completed!
            assert ["in_progress"] in handoff_in_progress_seen
            cmp_final = [u["status"] for u in wire.updates if u["sessionUpdate"] == "compaction_update"]
            assert cmp_final == ["in_progress", "completed"]

            # 3) Post-fold exact gauge (400 + 50 = 450) preserved on final usage_update with size=64000!
            usages = [u for u in wire.updates if u["sessionUpdate"] == "usage_update"]
            assert len(usages) >= 4
            assert all(u["size"] == 64000 for u in usages)
            assert usages[-1]["used"] == 450

            # 4) Lean _steward/status omits folds & receipts on request.
            lean = await wire.call("_steward/status", sessionId=sid, includeReceipts=False, includeFolds=False)
            assert "folds" not in lean and "receipts" not in lean
            assert lean["blastRadiusDetail"]["totalFiles"] == 2

            # 5) session/fork, session/close + session/resume, session/load all emit initial usage_update in v2!
            fork_res = await wire.call("session/fork", sessionId=sid)
            fork_sid = fork_res["sessionId"]
            await wire.call("_steward/status", sessionId=fork_sid)
            assert any(p["sessionId"] == fork_sid and p["update"]["sessionUpdate"] == "usage_update"
                       for p in wire.raw_updates)
            await wire.call("session/close", sessionId=fork_sid)
            await wire.call("session/close", sessionId=sid)
            wire.raw_updates.clear()
            await wire.call("session/resume", sessionId=sid)
            await wire.call("_steward/status", sessionId=sid)
            assert any(p["sessionId"] == sid and p["update"]["sessionUpdate"] == "usage_update"
                       for p in wire.raw_updates)

    asyncio.run(exercise())


def test_live_heartbeats_review_race_roles_and_worldline_slice_verdicts(workspace, monkeypatch):
    monkeypatch.setattr(loop, "HEARTBEAT_INTERVAL_SECONDS", 0.02)
    (workspace / "s1.txt").write_text("base1\n")
    (workspace / "s2.txt").write_text("base2\n")

    def stream(client, payload, on_delta=None):
        import time as _time
        msgs = payload["messages"]
        last = str(msgs[-1].get("content") or "")
        sys_prompt = str(msgs[0].get("content") or "")

        # Blind review branch: exercise live reasoning delta + snapshot read tool call.
        if any("Candidate unified diff:" in str(m.get("content") or "") for m in msgs):
            if on_delta:
                on_delta("reasoning", "inspecting diff")
            if msgs[-1]["role"] != "tool":
                return ModelReply(tool_calls=[ToolCall("rv1", "read", {"file_path": "s1.txt"})])
            return ModelReply(text="VERDICT: APPROVED\nVerified s1.txt.")

        # Race recon & candidates.
        if "shared read-only recon" in last:
            return ModelReply(tool_calls=[ToolCall("rc1", "read", {"file_path": "note.txt"})])
        if any("[Race candidate " in str(m.get("content") or "") for m in msgs):
            if msgs[-1]["role"] != "tool":
                return ModelReply(tool_calls=[ToolCall("cd1", "write", {"file_path": "note.txt", "content": "raced\n"})])
            return ModelReply(text="Candidate done.")

        # Worldline split: W1 completes, W2 hits step budget (1 step) without verification -> WITHHELD!
        lens = next((str(m.get("content")) for m in msgs if str(m.get("content") or "").startswith("[W")), None)
        if lens:
            if lens.startswith("[W1/"):
                if msgs[-1]["role"] != "tool":
                    return ModelReply(tool_calls=[ToolCall("w1", "write", {"file_path": "s1.txt", "content": "w1\n"})])
                return ModelReply(text="W1 complete")
            # W2 keeps calling tools / declares INCOMPLETE on closing turn so it is withheld!
            if "budget exhausted" in last or "closing" in last.lower() or payload.get("tools") is None:
                return ModelReply(text="Still broken.\nSTATUS: INCOMPLETE")
            return ModelReply(tool_calls=[ToolCall("w2", "write", {"file_path": "s2.txt", "content": "w2-unverified\n"})])

        if last.startswith("Worldline collapse"):
            return ModelReply(text="Collapsed.")
        if "SPLIT_NOW" in last:
            return ModelReply(text='STEWARD_SPLIT: ["edit s1; own=s1.txt", "edit s2; own=s2.txt"]')

        # Slow model & slow bash tool turn for heartbeats.
        if msgs[-1]["role"] != "tool":
            _time.sleep(0.06)
            return ModelReply(tool_calls=[ToolCall("hb-bash", "bash", {
                "command": shlex.join([sys.executable, "-c", "import time; time.sleep(0.07)"])})])
        return ModelReply(text="Heartbeat turn done.")

    monkeypatch.setattr(OpenAIStreamClient, "_stream_once", stream)

    async def exercise():
        async with server("--permissions", "full-access", "--split", "--max-steps", "20") as wire:
            await wire.call("initialize", clientCapabilities=_desk_v2_caps())
            sid = await wire.new(workspace, _meta={"steward": {"deskProtocolVersion": 2, "milestones": True}})

            # 1) Heartbeats during slow model + slow bash tool.
            await wire.prompt(sid, "Run slow step")
            hbs = [u for u in wire.updates if u["sessionUpdate"] == "steward_heartbeat"]
            assert any(u["phase"] != "tool" for u in hbs)
            assert any(u["phase"] == "tool" and u.get("tools") == ["bash"] for u in hbs)

            # 2) Worldline split with slice plans + slice admission/withholding verdicts.
            wire.updates.clear()
            await wire.prompt(sid, "SPLIT_NOW")
            p_start = next(u for u in wire.updates
                           if u["sessionUpdate"] == "steward_milestone" and u["kind"] == "parallel.started")
            p_end = next(u for u in wire.updates
                         if u["sessionUpdate"] == "steward_milestone" and u["kind"] == "parallel.finished")
            assert [s["ownedFiles"] for s in p_start["data"]["slices"]] == [["s1.txt"], ["s2.txt"]]
            s1_v, s2_v = p_end["data"]["slices"]
            assert s1_v["admitted"] is True and s1_v["verdict"] == "admitted" and s1_v["filesChanged"] == ["s1.txt"]
            assert s2_v["admitted"] is False and s2_v["verdict"] == "withheld" and "withheldReason" in s2_v
            assert (workspace / "s1.txt").read_text() == "w1\n"
            assert (workspace / "s2.txt").read_text() == "base2\n"

            # 3) Live _steward/review events tagged with role="review".
            wire.updates.clear()
            rev = await wire.call("_steward/review", sessionId=sid)
            assert rev["verdict"] == "APPROVED"
            rev_thoughts = [u for u in wire.updates if u["sessionUpdate"] == "agent_thought_chunk"]
            rev_tools = [u for u in wire.updates if u["sessionUpdate"] in ("tool_call", "tool_call_update")]
            assert rev_thoughts and all(u["_meta"]["steward"]["role"] == "review" for u in rev_thoughts)
            assert len(rev_tools) == 2 and all(u["_meta"]["steward"]["role"] == "review" for u in rev_tools)

            # 4) Live _steward/race events tagged with role="recon" and "candidate" + candidate slice verdicts.
            wire.updates.clear()
            race = await wire.call("_steward/race", sessionId=sid, prompt="Race note", candidates=2,
                                   reconSteps=1, maxSteps=4, shareDeps=False)
            assert race["materialized"] is True
            roles = {u["_meta"]["steward"].get("role") for u in wire.updates
                     if u["sessionUpdate"] in ("tool_call", "tool_call_update")}
            assert {"recon", "candidate"} <= roles
            race_end = next(u for u in wire.updates
                            if u["sessionUpdate"] == "steward_milestone" and u["kind"] == "parallel.finished")
            assert any(s["verdict"] == "winner" and s["admitted"] for s in race_end["data"]["slices"])

    asyncio.run(exercise())


def test_deliverable_summary_and_steering_inbox_cleanup_lifecycle(workspace, monkeypatch):
    requests = install_replies(
        monkeypatch,
        ModelReply(tool_calls=[
            ToolCall("w1", "write", {"file_path": "note.txt", "content": "delivered\n"}),
            ToolCall("c1", "bash", {"command": "true"}),
        ]),
        ModelReply(text="Delivered cleanly."),
        ModelReply(tool_calls=[bash_call("aborted-1")]),
        ModelReply(tool_calls=[bash_call("aborted-2")]),
        ModelReply(text="Clean follow-up turn."),
    )

    async def exercise():
        async with server() as wire:
            await wire.call("initialize", clientCapabilities=_desk_v2_caps())
            sid = await wire.new(workspace, _meta={"steward": {"deskProtocolVersion": 2, "milestones": True}})
            p = {"sessionId": sid}
            await wire.call("_steward/contract", **p, commands=["true"])

            # 1) Turn 1: enqueue + supersede + absorb steering, verify deliverable summary on prompt & turn.finished.
            turn1 = wire.send("session/prompt", {**p, "prompt": blocks("Deliver update")})
            perm1 = await wire.permission()
            m1 = await wire.call("_session/steering", **p, prompt=blocks("old steer"))
            st_mid = await wire.call("_steward/status", **p)
            assert st_mid["pendingInbox"]["count"] == 1 and st_mid["pendingInbox"]["messageIds"] == [m1["messageId"]]
            m2 = await wire.call("_session/steering", **p, prompt=blocks("new steer"),
                                 _meta={"steering": {"supersedes": True}})
            wire.select(perm1, "allow_once")
            res1 = (await wire.reply(turn1))["result"]

            summary = res1["_meta"]["steward"]
            assert summary["state"] == "COMPLETE" and summary["stopDetail"] == "end_turn"
            assert summary["error"] is None and summary["filesChanged"] == ["note.txt"]
            assert summary["verification"] == {
                "status": "passed", "exitCode": 0, "locked": False, "commands": ["true"],
                "checks": [{"command": "true", "exitCode": 0, "status": "passed"}],
            }
            finished_ms = [u for u in wire.updates
                           if u["sessionUpdate"] == "steward_milestone" and u["kind"] == "turn.finished"][-1]
            assert finished_ms["data"]["verification"] == "passed"
            assert finished_ms["data"]["verificationDetail"] == summary["verification"]
            assert finished_ms["data"]["stopDetail"] == "end_turn"

            inbox_events = [u for u in wire.updates if u["sessionUpdate"] == "steward_inbox_update"]
            assert [u["status"] for u in inbox_events] == ["superseded", "absorbed"]
            assert inbox_events[0]["messageIds"] == [m1["messageId"]]
            assert inbox_events[0]["supersededBy"] == m2["messageId"]
            assert inbox_events[1]["messageIds"] == [m2["messageId"]] and inbox_events[1]["pendingCount"] == 0

            # 2) Turn 2: enqueue steering, then cancel with clearInbox=True -> cleared!
            wire.updates.clear()
            turn2 = wire.send("session/prompt", {**p, "prompt": blocks("Start aborted 1")})
            _perm2 = await wire.permission()
            stale1 = await wire.call("_session/steering", **p, prompt=blocks("stale from turn 2"))
            cancel_req = wire.send("session/cancel", {**p, "clearInbox": True})
            cancel_res = (await wire.reply(turn2))["result"]
            assert (await wire.reply(cancel_req))["result"] == {}
            assert cancel_res["stopReason"] == "cancelled"
            assert cancel_res["_meta"]["steward"]["stopDetail"] == "cancelled"
            assert (await wire.call("_steward/status", **p))["pendingInbox"]["count"] == 0
            assert any(u["sessionUpdate"] == "steward_inbox_update" and u["status"] == "cleared"
                       and u["reason"] == "cancel" and u["messageIds"] == [stale1["messageId"]]
                       for u in wire.updates)

            # 3) Turn 3: enqueue steering, then _steward/reap (default clearInbox=True) -> cleared!
            wire.updates.clear()
            turn3 = wire.send("session/prompt", {**p, "prompt": blocks("Start aborted 2")})
            _perm3 = await wire.permission()
            stale2 = await wire.call("_session/steering", **p, prompt=blocks("stale from turn 3"))
            reap_req = wire.send("_steward/reap", {**p, "graceMs": 50})
            assert (await wire.reply(turn3))["result"]["stopReason"] == "cancelled"
            reap_res = (await wire.reply(reap_req))["result"]
            assert reap_res["fenced"] and reap_res["clearedInbox"] == [stale2["messageId"]]
            assert (await wire.call("_steward/status", **p))["pendingInbox"]["count"] == 0
            assert any(u["sessionUpdate"] == "steward_inbox_update" and u["status"] == "cleared"
                       and u["reason"] == "reap" and u["messageIds"] == [stale2["messageId"]]
                       for u in wire.updates)

            # 4) Turn 4: clean follow-up turn is NEVER ambushed by stale1 or stale2!
            await wire.prompt(sid, "Clean follow-up")
            last_sent = requests[-1][1]["messages"]
            assert not any("stale from turn" in str(m.get("content") or "") for m in last_sent)

    asyncio.run(exercise())
