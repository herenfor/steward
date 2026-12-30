"""Focused tests for MCP per-server timeouts and HTTP cancellation notices."""
from __future__ import annotations

import asyncio
from contextlib import contextmanager
import json
import os
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from steward import config, mcp, mcp_server, session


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


def _wait_marker_pids(marker, count: int = 2, timeout: float = 3.0) -> list[int]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if marker.exists():
            parts = marker.read_text(encoding="utf-8").split()
            if len(parts) >= count:
                return [int(p) for p in parts[:count]]
        time.sleep(0.02)
    raise AssertionError(f"timed out waiting for {count} pids in {marker}")


def _wait_pids_dead(pids: list[int], timeout: float = 3.0) -> None:
    deadline = time.monotonic() + timeout
    for pid in pids:
        while time.monotonic() < deadline:
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                break
            time.sleep(0.02)
        with pytest.raises(ProcessLookupError):
            os.kill(pid, 0)


@contextmanager
def _stdio_mcp_harness():
    r_in, w_in = os.pipe()
    r_out, w_out = os.pipe()

    def _run():
        with os.fdopen(r_in, "rb") as sin, os.fdopen(w_out, "wb") as sout:
            mcp_server.serve_stdio(sin, sout)

    srv_thread = threading.Thread(target=_run, daemon=True)
    srv_thread.start()
    writer = os.fdopen(w_in, "wb")
    reader = os.fdopen(r_out, "rb")

    def send(payload: dict) -> None:
        writer.write((json.dumps(payload) + "\n").encode("utf-8"))
        writer.flush()

    def read_until_id(req_id: int) -> tuple[dict, list[dict]]:
        notifications: list[dict] = []
        while True:
            raw = reader.readline()
            assert raw, f"MCP server closed stdout before replying to id={req_id}"
            msg = json.loads(raw.decode("utf-8"))
            if msg.get("id") == req_id:
                return msg, notifications
            notifications.append(msg)

    try:
        yield send, read_until_id, writer, srv_thread
    finally:
        if not writer.closed:
            writer.close()
        srv_thread.join(timeout=5.0)
        if not reader.closed:
            reader.close()


def test_mcp_server_max_steps_and_schema_parity(tmp_path):
    assert mcp_server.DEFAULT_MCP_WAIT_SECONDS == 110
    tools_by_name = {t["name"]: t for t in mcp_server.MCP_SERVER_TOOLS}

    run_props = tools_by_name["steward_run"]["inputSchema"]["properties"]
    assert run_props["max_steps"]["type"] == "integer"
    assert run_props["wait_seconds"]["type"] == "integer"
    assert "--split" in run_props["max_steps"]["description"]

    race_props = tools_by_name["steward_race"]["inputSchema"]["properties"]
    assert race_props["max_steps"]["type"] == "integer"
    assert race_props["wait_seconds"]["type"] == "integer"

    manage_props = tools_by_name["steward_manage"]["inputSchema"]["properties"]
    assert manage_props["action"]["enum"] == ["status", "diff", "undo", "doctor", "wait", "cancel"]
    assert manage_props["job_id"]["type"] == "string"
    assert manage_props["wait_seconds"]["type"] == "integer"

    argv_run, is_jsonl = mcp_server._build_cli_argv(
        "steward_run", {"prompt": "refactor", "cwd": str(tmp_path), "max_steps": 240, "timeout_seconds": 600}
    )
    assert is_jsonl is True
    assert argv_run[argv_run.index("--max-steps") + 1] == "240"
    assert argv_run[argv_run.index("--run-timeout") + 1] == "600"

    argv_race, is_jsonl_race = mcp_server._build_cli_argv(
        "steward_race",
        {"prompt": "fix", "cwd": str(tmp_path), "checks": ["pytest -q"], "max_steps": 180},
    )
    assert is_jsonl_race is True
    assert argv_race[argv_race.index("--max-steps") + 1] == "180"

    for ignored in (None, 0, -5, True, False):
        a_run, _ = mcp_server._build_cli_argv("steward_run", {"prompt": "x", "cwd": str(tmp_path), "max_steps": ignored})
        assert "--max-steps" not in a_run
        a_race, _ = mcp_server._build_cli_argv(
            "steward_race", {"prompt": "x", "cwd": str(tmp_path), "checks": ["true"], "max_steps": ignored}
        )
        assert "--max-steps" not in a_race

    assert mcp_server._parse_wait_seconds({}) == 110.0
    assert mcp_server._parse_wait_seconds({"wait_seconds": True}) == 110.0
    assert mcp_server._parse_wait_seconds({"wait_seconds": 0}) == 1.0
    assert mcp_server._parse_wait_seconds({"wait_seconds": -9}) == 1.0
    assert mcp_server._parse_wait_seconds({"wait_seconds": 9999}) == 1800.0
    with pytest.raises(ValueError, match="wait_seconds"):
        mcp_server._parse_wait_seconds({"wait_seconds": "fast"})


def test_mcp_server_windowed_running_wait_progress_and_completion(tmp_path, monkeypatch):
    ws = tmp_path / "ws"
    ws.mkdir()
    gate = tmp_path / "release.gate"
    pid_file = tmp_path / "worker.pid"
    worker = tmp_path / "fake_worker.py"
    worker.write_text(
        "import json, os, pathlib, sys, time\n"
        f"pathlib.Path({str(pid_file)!r}).write_text(str(os.getpid()))\n"
        "print(json.dumps({'schema': 'steward.event.v1', 'type': 'session.started', 'session_id': 'sess_win_1'}), flush=True)\n"
        "print(json.dumps({'schema': 'steward.event.v1', 'type': 'step.started', 'step': 1}), flush=True)\n"
        f"gate = pathlib.Path({str(gate)!r})\n"
        "while not gate.exists():\n"
        "    time.sleep(0.03)\n"
        "print(json.dumps({'schema': 'steward.event.v1', 'type': 'tool.started', 'step': 2, 'name': 'edit'}), flush=True)\n"
        "print(json.dumps({'schema': 'steward.result.v1', 'state': 'COMPLETE', 'session_id': 'sess_win_1', 'verified': True, 'files_changed': ['app.py'], 'text': 'Refactor finished.'}), flush=True)\n",
        encoding="utf-8",
    )

    monkeypatch.setattr(mcp_server, "_build_cli_argv", lambda name, args: ([sys.executable, "-u", str(worker)], True))

    with _stdio_mcp_harness() as (send, read_until_id, _writer, _thread):
        send({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "steward_run",
                "arguments": {"prompt": "big refactor", "cwd": str(ws), "wait_seconds": 1},
                "_meta": {"progressToken": "pt_1"},
            },
        })
        reply1, notes1 = read_until_id(1)
        assert reply1["result"]["isError"] is False
        handle = json.loads(reply1["result"]["content"][0]["text"])
        assert handle["schema"] == "steward.mcp.job.v1"
        assert handle["state"] == "RUNNING"
        assert handle["tool"] == "steward_run"
        assert handle["cwd"] == str(ws)
        assert handle["session_id"] == "sess_win_1"
        assert handle["latest_progress"] == "step 1: thinking..."
        assert handle["elapsed_seconds"] >= 0.8
        job_id = handle["job_id"]
        assert f"steward_manage(action='wait', job_id='{job_id}')" in handle["next_action"]
        assert any(
            n.get("method") == "notifications/progress"
            and n["params"]["progressToken"] == "pt_1"
            and "step 1: thinking..." in n["params"]["message"]
            for n in notes1
        )

        # A stale notifications/cancelled for the already-returned req_id=1 must NOT kill the live job.
        worker_pid = int(pid_file.read_text(encoding="utf-8"))
        send({"jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": 1}})
        time.sleep(0.1)
        os.kill(worker_pid, 0)

        # Release the worker shortly after steward_manage(action='wait') attaches.
        def _release():
            time.sleep(0.15)
            gate.write_text("go", encoding="utf-8")

        threading.Thread(target=_release, daemon=True).start()
        send({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "steward_manage",
                "arguments": {"action": "wait", "job_id": job_id, "wait_seconds": 10},
                "_meta": {"progressToken": "pt_2"},
            },
        })
        reply2, notes2 = read_until_id(2)
        assert reply2["result"]["isError"] is False
        final_text = reply2["result"]["content"][0]["text"]
        assert "Refactor finished." in final_text
        assert "sess_win_1" in final_text
        assert "app.py" in final_text
        assert any(
            n.get("method") == "notifications/progress"
            and n["params"]["progressToken"] == "pt_2"
            and "step 2: running edit" in n["params"]["message"]
            for n in notes2
        )

        # Once collected, waiting on the same job_id fails cleanly.
        send({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {"name": "steward_manage", "arguments": {"action": "wait", "job_id": job_id}},
        })
        reply3, _ = read_until_id(3)
        assert reply3["result"]["isError"] is True

        # Fast-path completion within wait_seconds returns final output directly (gate already exists).
        send({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {
                "name": "steward_run",
                "arguments": {"prompt": "fast task", "cwd": str(ws), "wait_seconds": 10},
            },
        })
        reply4, _ = read_until_id(4)
        assert reply4["result"]["isError"] is False
        assert "Refactor finished." in reply4["result"]["content"][0]["text"]


def test_mcp_server_same_cwd_attach_uncollected_wait_and_cancel(tmp_path, monkeypatch):
    ws = tmp_path / "ws"
    ws.mkdir()
    marker = tmp_path / "pids.txt"
    gate = tmp_path / "finish.gate"
    sleeper = tmp_path / "sleeper.py"
    sleeper.write_text(
        "import json, os, pathlib, subprocess, sys, time\n"
        "child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'])\n"
        f"pathlib.Path({str(marker)!r}).write_text(f'{{os.getpid()}} {{child.pid}}')\n"
        "print(json.dumps({'schema': 'steward.event.v1', 'type': 'step.started', 'step': 1}), flush=True)\n"
        f"gate = pathlib.Path({str(gate)!r})\n"
        "while not gate.exists():\n"
        "    time.sleep(0.05)\n"
        "child.terminate()\n"
        "child.wait()\n"
        "print(json.dumps({'schema': 'steward.result.v1', 'state': 'COMPLETE', 'session_id': 's_cwd', 'verified': True, 'files_changed': [], 'text': 'Collected by cwd.'}), flush=True)\n",
        encoding="utf-8",
    )

    spawn_count = 0
    real_spawn = mcp.spawn_peripheral_worker

    def counted_spawn(argv):
        nonlocal spawn_count
        spawn_count += 1
        return real_spawn(argv)

    monkeypatch.setattr(mcp, "spawn_peripheral_worker", counted_spawn)
    monkeypatch.setattr(mcp_server, "_build_cli_argv", lambda name, args: ([sys.executable, "-u", str(sleeper)], True))

    with _stdio_mcp_harness() as (send, read_until_id, _writer, _thread):
        send({
            "jsonrpc": "2.0",
            "id": 10,
            "method": "tools/call",
            "params": {"name": "steward_run", "arguments": {"prompt": "one", "cwd": str(ws), "wait_seconds": 1}},
        })
        r10, _ = read_until_id(10)
        h1 = json.loads(r10["result"]["content"][0]["text"])
        assert h1["state"] == "RUNNING"
        assert spawn_count == 1

        # Second call on same normalized cwd must attach instead of spawning a colliding worker.
        send({
            "jsonrpc": "2.0",
            "id": 11,
            "method": "tools/call",
            "params": {
                "name": "steward_race",
                "arguments": {"prompt": "two", "cwd": f"{ws}{os.sep}.", "checks": ["true"], "wait_seconds": 1},
            },
        })
        r11, _ = read_until_id(11)
        h2 = json.loads(r11["result"]["content"][0]["text"])
        assert h2["state"] == "RUNNING"
        assert h2["job_id"] == h1["job_id"]
        assert spawn_count == 1

        # Let job finish while detached, then collect via steward_manage(action='wait', cwd=...).
        pids = _wait_marker_pids(marker, 2)
        gate.write_text("done", encoding="utf-8")
        _wait_pids_dead(pids, timeout=3.0)

        send({
            "jsonrpc": "2.0",
            "id": 12,
            "method": "tools/call",
            "params": {"name": "steward_manage", "arguments": {"action": "wait", "cwd": f"{ws}{os.sep}"}},
        })
        r12, _ = read_until_id(12)
        assert r12["result"]["isError"] is False
        assert "Collected by cwd." in r12["result"]["content"][0]["text"]

        # Start a new job now that prior one finished, then cancel it via steward_manage(action='cancel').
        gate.unlink()
        marker.unlink()
        send({
            "jsonrpc": "2.0",
            "id": 13,
            "method": "tools/call",
            "params": {"name": "steward_run", "arguments": {"prompt": "cancel me", "cwd": str(ws), "wait_seconds": 1}},
        })
        r13, _ = read_until_id(13)
        h3 = json.loads(r13["result"]["content"][0]["text"])
        assert h3["state"] == "RUNNING"
        assert spawn_count == 2
        pids_cancel = _wait_marker_pids(marker, 2)

        send({
            "jsonrpc": "2.0",
            "id": 14,
            "method": "tools/call",
            "params": {"name": "steward_manage", "arguments": {"action": "cancel", "job_id": h3["job_id"]}},
        })
        r14, _ = read_until_id(14)
        assert r14["result"]["isError"] is False
        cancelled = json.loads(r14["result"]["content"][0]["text"])
        assert cancelled == {"schema": "steward.mcp.job.v1", "state": "CANCELLED", "job_id": h3["job_id"]}
        _wait_pids_dead(pids_cancel)


def test_mcp_server_cancel_during_wait_and_eof_teardown_of_detached_jobs(tmp_path, monkeypatch):
    ws1 = tmp_path / "ws1"
    ws2 = tmp_path / "ws2"
    ws1.mkdir()
    ws2.mkdir()
    marker1 = tmp_path / "pids1.txt"
    marker2 = tmp_path / "pids2.txt"

    def _make_sleeper(marker_path):
        script = (
            "import os, pathlib, subprocess, sys, time; "
            "c = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)']); "
            f"pathlib.Path({str(marker_path)!r}).write_text(f'{{os.getpid()}} {{c.pid}}'); "
            "time.sleep(60)"
        )
        return [sys.executable, "-u", "-c", script], True

    def fake_argv(name, args):
        target = marker1 if os.path.samefile(args["cwd"], ws1) else marker2
        return _make_sleeper(target)

    monkeypatch.setattr(mcp_server, "_build_cli_argv", fake_argv)

    with _stdio_mcp_harness() as (send, read_until_id, writer, srv_thread):
        # 1. Start job 1 -> RUNNING -> enter wait -> cancel via notifications/cancelled.
        send({
            "jsonrpc": "2.0",
            "id": 20,
            "method": "tools/call",
            "params": {"name": "steward_run", "arguments": {"prompt": "job1", "cwd": str(ws1), "wait_seconds": 1}},
        })
        r20, _ = read_until_id(20)
        h1 = json.loads(r20["result"]["content"][0]["text"])
        assert h1["state"] == "RUNNING"
        pids1 = _wait_marker_pids(marker1, 2)

        send({
            "jsonrpc": "2.0",
            "id": 21,
            "method": "tools/call",
            "params": {"name": "steward_manage", "arguments": {"action": "wait", "job_id": h1["job_id"], "wait_seconds": 30}},
        })
        time.sleep(0.15)
        send({"jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": 21}})
        r21, _ = read_until_id(21)
        assert r21["result"]["isError"] is True
        assert json.loads(r21["result"]["content"][0]["text"])["state"] == "CANCELLED"
        _wait_pids_dead(pids1)

        # 2. Start job 2 -> RUNNING -> leave detached -> close stdin EOF -> job + grandchild must be killed.
        send({
            "jsonrpc": "2.0",
            "id": 22,
            "method": "tools/call",
            "params": {"name": "steward_run", "arguments": {"prompt": "job2", "cwd": str(ws2), "wait_seconds": 1}},
        })
        r22, _ = read_until_id(22)
        h2 = json.loads(r22["result"]["content"][0]["text"])
        assert h2["state"] == "RUNNING"
        pids2 = _wait_marker_pids(marker2, 2)
        os.kill(pids2[0], 0)  # Still alive while detached

        writer.close()
        srv_thread.join(timeout=5.0)
        assert not srv_thread.is_alive()
        _wait_pids_dead(pids2)


def test_mcp_server_windowed_error_and_turn_completed_fallback(tmp_path, monkeypatch):
    ws = tmp_path / "ws"
    ws.mkdir()
    mode = {"which": "jsonl_events"}

    def fake_argv(name, args):
        if mode["which"] == "jsonl_events":
            script = (
                "import json; "
                "print(json.dumps({'schema': 'steward.event.v1', 'type': 'session.started', 'session_id': 's_evt'}), flush=True); "
                "print(json.dumps({'schema': 'steward.event.v1', 'type': 'turn.completed', 'session_id': 's_evt', 'state': 'COMPLETE', 'steps': 3, 'files_changed': ['foo.py']}), flush=True)"
            )
            return [sys.executable, "-u", "-c", script], True
        script = "import sys, time; time.sleep(1.3); print('worker boom', file=sys.stderr, flush=True); sys.exit(1)"
        return [sys.executable, "-u", "-c", script], True

    monkeypatch.setattr(mcp_server, "_build_cli_argv", fake_argv)

    with _stdio_mcp_harness() as (send, read_until_id, _writer, _thread):
        # 1. Real CLI --output jsonl event-only stream ending in turn.completed.
        send({
            "jsonrpc": "2.0",
            "id": 30,
            "method": "tools/call",
            "params": {"name": "steward_run", "arguments": {"prompt": "ok", "cwd": str(ws), "wait_seconds": 5}},
        })
        r30, _ = read_until_id(30)
        assert r30["result"]["isError"] is False
        header = json.loads(r30["result"]["content"][0]["text"].splitlines()[0])
        assert header["state"] == "COMPLETE"
        assert header["session_id"] == "s_evt"
        assert header["files_changed"] == ["foo.py"]

        # 2. Non-zero exit collected across windowed RUNNING -> wait propagates isError=True.
        mode["which"] = "fail"
        send({
            "jsonrpc": "2.0",
            "id": 31,
            "method": "tools/call",
            "params": {"name": "steward_run", "arguments": {"prompt": "fail", "cwd": str(ws), "wait_seconds": 1}},
        })
        r31, _ = read_until_id(31)
        h = json.loads(r31["result"]["content"][0]["text"])
        assert h["state"] == "RUNNING"

        send({
            "jsonrpc": "2.0",
            "id": 32,
            "method": "tools/call",
            "params": {"name": "steward_manage", "arguments": {"action": "wait", "job_id": h["job_id"], "wait_seconds": 5}},
        })
        r32, _ = read_until_id(32)
        assert r32["result"]["isError"] is True
        assert "worker boom" in r32["result"]["content"][0]["text"]
