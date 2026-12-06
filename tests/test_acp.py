from __future__ import annotations

import asyncio
import json
import shlex
import subprocess
import sys
import threading
from contextlib import asynccontextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

from steward import acp, cli, config
from steward.dag import Store
from steward.llm import ModelReply, ToolCall, Usage


@pytest.fixture
def workspace(tmp_path, monkeypatch):
    monkeypatch.setenv("STEWARD_HOME", str(tmp_path / "state"))
    for key in ("STEWARD_BASE_URL", "OPENAI_BASE_URL", "STEWARD_MODEL", "OPENAI_MODEL",
                "STEWARD_API", "STEWARD_SERVICE_TIER", "STEWARD_API_KEY", "OPENAI_API_KEY",
                "STEWARD_EFFORT", "STEWARD_MAX_TOKENS", "STEWARD_FOLD_TOKENS"):
        monkeypatch.delenv(key, raising=False)
    config_path = config.config_path()
    config_path.parent.mkdir(parents=True, exist_ok=True)
    config_path.write_text(json.dumps({"default_profile": "primary", "profiles": {
        "primary": {"base_url": "http://example.invalid/v1", "model": "local"},
        "second": {"base_url": "http://second.invalid/v1", "model": "second-model",
                   "api": "chat", "api_key": "second-key", "service_tier": "flex"},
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

    async def prompt(self, sid, text):
        return await self.call("session/prompt", sessionId=sid, prompt=blocks(text))


def blocks(text):
    return [{"type": "text", "text": text}]


@asynccontextmanager
async def server(*options):
    wire = Wire()
    task = asyncio.create_task(acp.run_acp_stdio(cli._parser().parse_args(["acp", *options]),
                                                read_line=wire.input.get, stdout=wire))
    try:
        yield wire
    finally:
        wire.input.put_nowait(b"")
        assert await asyncio.wait_for(task, 1) == 0


def install_replies(monkeypatch, *replies, stream_text=True):
    # Exercise the actual client, callback and telemetry with no model network I/O.
    replies = iter(replies)
    requests = []

    def stream(client, payload, on_delta):
        requests.append((client, payload))
        reply = next(replies)
        on_delta("reasoning", "thinking")
        if stream_text and reply.text:
            middle = len(reply.text) // 2
            on_delta("text", reply.text[:middle])
            on_delta("text", reply.text[middle:])
        reply.usage = Usage(prompt_tokens=10, cached_tokens=2, uncached_tokens=8,
                            completion_tokens=4, reasoning_tokens=1)
        return reply

    monkeypatch.setattr(acp.OpenAIStreamClient, "_stream_once", stream)
    return requests


def tool_names(payload):
    return {tool["function"]["name"] for tool in payload["tools"]}


def test_cli_version_and_stdio_entrypoint():
    argv = [sys.executable, "-m", "steward.cli"]
    root = Path(__file__).resolve().parents[1]
    for flag in ("--version", "-V"):
        probe = subprocess.run([*argv, flag], cwd=root, capture_output=True, check=True, timeout=1)
        assert probe.stdout == b"steward 2.0.0\n"
        assert probe.stderr == b""
    init = b'{"jsonrpc":"2.0","id":1,"method":"initialize"}\n'
    probe = subprocess.run([*argv, "acp", "--no-guide"], input=init, cwd=root,
                           capture_output=True, check=True, timeout=1)
    assert json.loads(probe.stdout)["result"]["agentInfo"]["version"] == "2.0.0"
    assert probe.stderr == b""


def test_lifecycle_and_exact_causal_resume(workspace, monkeypatch):
    requests = install_replies(monkeypatch,
        ModelReply(text="I'll read it.", tool_calls=[ToolCall("read-1", "read", {"file_path": "note.txt"})]),
        ModelReply(text="It says hello."), ModelReply(text="I remember."))
    (workspace / "AGENTS.md").write_text("Use concise replies.\n", encoding="utf-8")

    async def exercise():
        async with server("--max-tokens", "256") as wire:
            init = await wire.call("initialize")
            assert init == {"protocolVersion": 1, "agentInfo": {"name": "steward", "version": "2.0.0"},
                            "agentCapabilities": {"loadSession": True,
                                                  "mcpCapabilities": {"http": True, "sse": False},
                                                  "sessionCapabilities": {"close": {}},
                                                  "promptCapabilities": {"image": True}}}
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
            response = await wire.prompt(sid, "Read the note")
            assert response == {"stopReason": "end_turn", "usage": {
                "inputTokens": 20, "outputTokens": 8, "cachedReadTokens": 4, "thoughtTokens": 2, "calls": 2}}
            assert [update["sessionUpdate"] for update in wire.updates] == [
                "available_commands_update", "agent_thought_chunk", "agent_message_chunk",
                "agent_message_chunk", "tool_call", "tool_call_update", "agent_thought_chunk",
                "agent_message_chunk", "agent_message_chunk", "usage_update"]
            assert wire.updates[4]["kind"] == "read" and wire.updates[5]["status"] == "completed"
            assert [u["content"]["text"] for u in wire.updates if u["sessionUpdate"] == "agent_message_chunk"] == [
                "I'll r", "ead it.", "It says", " hello."]
            assert wire.updates[-1]["used"] == 14
            assert requests[0][0].model == "second-model"
            assert requests[0][0].url.startswith("http://second.invalid/")
            assert requests[0][0].api_key == "second-key"
            assert requests[0][0].service_tier == "flex"
            assert requests[0][1]["max_tokens"] == 256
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
            assert tool_names(requests[0][1]) == {"read", "glob", "grep"}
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
            await wire.prompt(sid, "Check on ops")
            names = {"read", "glob", "grep", "dsbot_list_tools", "dsbot_call_tool"}
            if mode != "read-only":
                names.update(("edit", "write", "bash"))
            assert tool_names(requests[0][1]) == names
            assert all(payload["tools"] == requests[0][1]["tools"] for _, payload in requests)
            assert config.read_runs()[-1]["telemetry"]["append_only_rate"] == 1.0
            assert "dsbot_list_tools" in requests[0][1]["messages"][0]["content"]
            tool_messages = [m["content"] for m in requests[-1][1]["messages"] if m["role"] == "tool"]
            assert tool_messages == ["team_status: Read team status", json.dumps(schema), "Error: no such team"]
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
    assert [rpc["method"] for rpc, _, _ in calls] == ["tools/list", "tools/list", "tools/call"]
    assert all(header == "Bearer example" and path == "/mcp" for _, header, path in calls)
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

    monkeypatch.setattr(acp.OpenAIStreamClient, "_stream_once", blocked)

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
            assert (await wire.prompt(sid, "!review"))["usage"]["calls"] == 1
            review_request = requests[-1][1]
            assert tool_names(review_request) == {"read", "glob", "grep"}
            assert "-hello\n+changed" in review_request["messages"][-1]["content"]
            assert wire.updates[-2]["content"]["text"] == "APPROVED: Looks good."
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
                "owner_pid", "owner_ns", "owner_token", "updated_ms", "live_unrecorded"}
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
    monkeypatch.setattr(acp.loop, "FOLD_HIGH_WATER_BYTES", 4_000)
    monkeypatch.setattr(acp.loop, "FOLD_MIN_RECLAIM_BYTES", 1_000)
    long_reply = "Earlier details. " * 400

    async def exercise():
        async with server() as wire:
            sid = await wire.new(workspace)
            assert await wire.prompt(sid, "/compact") == {"stopReason": "end_turn"}
            assert not any(u["sessionUpdate"] == "compaction_update" for u in wire.updates)
            assert wire.updates[-1]["content"]["text"] == "Nothing to compact."

            branch = config.lookup_session(workspace)["branch_id"]
            with Store(config.session_db_path(sid)) as store:
                assert store.folds(branch) == []
                store.append_user(branch, "Earlier request")
                store.append_node(branch, [{"role": "assistant", "content": long_reply}])
            assert await wire.prompt(sid, "/compact") == {"stopReason": "end_turn"}
            assert [u["status"] for u in wire.updates if u["sessionUpdate"] == "compaction_update"] == [
                "started", "completed"]
            with Store(config.session_db_path(sid)) as store:
                assert len(store.folds(branch)) == 1

            await wire.call("session/close", sessionId=sid)
            wire.updates.clear()
            await wire.call("session/load", sessionId=sid)
            assert [(u["sessionUpdate"], u["content"]["text"]) for u in wire.updates] == [
                ("user_message_chunk", "Earlier request"), ("agent_message_chunk", long_reply)]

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
                    {"mime_type": image["mimeType"], "data": image["data"]}]} for text in prompts]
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
