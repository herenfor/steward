"""Focused tests for MCP per-server timeouts and HTTP cancellation notices."""
from __future__ import annotations

import asyncio
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from steward import config, mcp, session


def test_validate_server_timeout_and_bus_wiring(tmp_path, monkeypatch):
    monkeypatch.setenv("STEWARD_HOME", str(tmp_path / "home"))
    ws = tmp_path / "ws"
    ws.mkdir()

    http_default = mcp.validate_server("h0", {"transport": "http", "url": "http://127.0.0.1:8080/mcp"})
    stdio_custom = mcp.validate_server("s1", {"transport": "stdio", "command": "python3", "timeout": 360})
    http_custom = mcp.validate_server("h1", {"transport": "http", "url": "http://127.0.0.1:8080/mcp", "timeout": 45.5})
    assert http_default["timeout"] == 120
    assert stdio_custom["timeout"] == 360
    assert http_custom["timeout"] == 45.5

    for bad in (True, False, 0, -5, 1801, "30", None, float("nan")):
        with pytest.raises(ValueError, match="timeout"):
            mcp.validate_server("bad", {"transport": "stdio", "command": "python3", "timeout": bad})

    servers = {
        "slow_stdio": {"transport": "stdio", "command": "python3", "timeout": 360},
        "slow_http": {"transport": "http", "url": "http://127.0.0.1:8080/mcp", "timeout": 240},
        "default_http": {"transport": "http", "url": "http://127.0.0.1:8080/mcp"},
    }
    with session.open_session(cwd=ws) as handle, mcp.McpBus(servers) as bus:
        assert bus.timeouts == {"slow_stdio": 360, "slow_http": 240, "default_http": 120}
        assert bus.clients["slow_stdio"].timeout == 360
        assert bus.clients["slow_http"].timeout == 240
        assert bus.clients["default_http"].timeout == 120
        tools = mcp.McpTools(db=handle.store.db, workspace=ws, spill_dir=config.session_spill_dir(handle.session_id), mcp_bus=bus)
        assert tools.invocation("mcp_call", {"server": "slow_stdio", "tool": "run"}, "t1").spec.timeout == 360
        assert tools.invocation("mcp_call", {"server": "slow_http", "tool": "run"}, "t2").spec.timeout == 240
        assert tools.invocation("mcp_call", {"server": "default_http", "tool": "run"}, "t3").spec.timeout == 120
        assert tools.invocation("mcp_list", {"server": "slow_http"}, "t4").spec.timeout == 30


def test_http_cancel_sends_notifications_cancelled():
    started, cancelled_seen = threading.Event(), threading.Event()
    recorded: list[tuple[dict, str | None, str | None]] = []

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *args):
            return

        def _reply(self, status, body=b"", sid=None):
            self.send_response(status)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Content-Type", "application/json")
            if sid:
                self.send_header("Mcp-Session-Id", sid)
            self.end_headers()
            self.wfile.write(body)

        def do_DELETE(self):
            self._reply(204)

        def do_POST(self):
            msg = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            method = msg["method"]
            if method == "initialize":
                payload = {"jsonrpc": "2.0", "id": msg["id"], "result": {"protocolVersion": "2025-06-18"}}
                self._reply(200, json.dumps(payload).encode(), sid="sess-42")
            elif method == "notifications/initialized":
                self._reply(202)
            elif method == "notifications/cancelled":
                recorded.append((msg, self.headers.get("Mcp-Session-Id"), self.headers.get("Authorization")))
                cancelled_seen.set()
                self._reply(202)
            elif method == "tools/call":
                started.set()
                cancelled_seen.wait(timeout=3.0)
                self.close_connection = True

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as srv:
        url = f"http://127.0.0.1:{srv.server_port}/mcp"
        t = threading.Thread(target=srv.serve_forever, args=(0.01,), daemon=True)
        t.start()
        try:
            spec = {"transport": "http", "url": url, "timeout": 360, "headers": {"Authorization": "Bearer tok-1"}}
            with mcp.McpBus({"remote": spec}) as bus:
                async def exercise():
                    task = asyncio.create_task(mcp._blocking(bus.call, "remote", tool="slow"))
                    assert await asyncio.to_thread(started.wait, 2.0)
                    task.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await task
                    assert await asyncio.to_thread(cancelled_seen.wait, 2.0)

                asyncio.run(exercise())
        finally:
            srv.shutdown()
            t.join(timeout=2.0)

    assert len(recorded) == 1
    msg, sid, authz = recorded[0]
    assert msg == {"jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": 2}}
    assert sid == "sess-42" and authz == "Bearer tok-1"
