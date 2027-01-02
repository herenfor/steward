"""Declarative pack tools, argument validation, virtual MCP providers, and execution isolation."""
from __future__ import annotations

import asyncio
import json
import os
import signal
import sys
import time
from pathlib import Path

import pytest

from steward import artifacts, llm, mcp, packs, reap
from steward.paths import DeclaredTool, DeclaredToolPack, ExecutionPolicy
from steward.tools import DEFAULT_SYSTEM_PROMPT, MAX_BASH_BYTES, SENSITIVE_ENV_KEYS, TOOL_NAMES, Tools, Write


def _make_script(path: Path, body: str, mode: int = 0o755) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(f"#!{sys.executable}\n{body}", encoding="utf-8")
    path.chmod(mode)
    return path


def _make_tool_pack(root: Path, *, name: str = "toy-pack", tools: list[dict] | None = None) -> Path:
    root.mkdir(parents=True, exist_ok=True)
    _make_script(
        root / "tools/echo.py",
        """import json, os, sys
payload = json.loads(sys.stdin.read())
art = os.environ.get("STEWARD_ARTIFACT_DIR")
if art and payload.get("write_artifact"):
    Path = __import__("pathlib").Path
    (Path(art) / "out.txt").write_text("artifact-data", encoding="utf-8")
out = {
    "payload": payload,
    "cwd": os.getcwd(),
    "pack_root": os.environ.get("STEWARD_PACK_ROOT"),
    "workspace": os.environ.get("STEWARD_WORKSPACE"),
    "tool_name": os.environ.get("STEWARD_TOOL_NAME"),
    "has_tool_args": "STEWARD_TOOL_ARGS" in os.environ,
    "artifact_dir": art,
    "sensitive_present": [k for k in ("OPENAI_API_KEY", "STEWARD_API_KEY") if k in os.environ],
}
print(json.dumps(out), flush=True)
if payload.get("stderr"):
    print(payload["stderr"], file=sys.stderr)
if payload.get("big"):
    print("X" * 12000)
raise SystemExit(int(payload.get("exit_code", 0)))
""",
    )
    _make_script(
        root / "tools/hang.py",
        """import json, os, subprocess, sys, time
payload = json.loads(sys.stdin.read())
child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
if marker := payload.get("marker"):
    open(marker, "w", encoding="utf-8").write(f"{os.getpid()},{child.pid}")
time.sleep(60)
""",
    )
    manifest = {
        "schema": packs.PACK_SCHEMA,
        "name": name,
        "version": "1.0.0",
        "tools": tools if tools is not None else [
            {
                "name": "inspect",
                "description": "Read-only inspection tool",
                "exec": "tools/echo.py",
                "readOnly": True,
                "timeoutMs": 5000,
                "inputSchema": {
                    "type": "object",
                    "title": "InspectArgs",
                    "properties": {
                        "mode": {"type": "string", "enum": ["fast", "full"], "default": "fast"},
                        "count": {"type": "integer", "minimum": 0},
                        "scale": {"type": "number"},
                        "flag": {"type": "boolean"},
                        "items": {"type": "array"},
                        "meta": {"type": "object"},
                        "stderr": {"type": "string"},
                        "big": {"type": "boolean"},
                        "exit_code": {"type": "integer"},
                        "blob": {"type": "string"},
                        "write_artifact": {"type": "boolean"},
                    },
                    "required": ["mode"],
                    "additionalProperties": False,
                },
            },
            {
                "name": "mutate",
                "description": "Mutating pack action",
                "exec": "tools/echo.py",
                "readOnly": False,
                "timeoutMs": 5000,
                "inputSchema": {"type": "object"},
            },
            {
                "name": "hang",
                "description": "Sleeps to test timeout and cancellation",
                "exec": "tools/hang.py",
                "readOnly": True,
                "timeoutMs": 250,
                "inputSchema": {"type": "object"},
            },
        ],
    }
    (root / "pack.json").write_text(json.dumps(manifest), encoding="utf-8")
    return root


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False


def test_parse_declared_tools_and_argument_validation(tmp_path):
    pack = tmp_path / "p"
    exe = _make_script(pack / "bin/run.py", "print('ok')\n")
    non_exec = _make_script(pack / "bin/plain.py", "print('no')\n", mode=0o644)
    link = pack / "bin/link.py"
    link.symlink_to(exe)

    parsed = packs.parse_declared_tools([{
        "name": "tool_1.a-b",
        "description": "Valid tool",
        "exec": "./bin/run.py",
        "readOnly": True,
        "timeoutMs": 1500,
        "inputSchema": {
            "type": "object",
            "title": "Args",
            "properties": {
                "s": {"type": "string", "enum": ["a", "b"]},
                "i": {"type": "integer", "enum": [1, 2], "minimum": 1},
                "n": {"type": "number", "default": 1.5},
                "b": {"type": "boolean"},
                "a": {"type": "array"},
                "o": {"type": "object"},
            },
            "required": ["s"],
            "additionalProperties": False,
        },
    }], require_exec=True, pack_root=pack)
    assert len(parsed) == 1
    tool = parsed[0]
    assert tool.executable == "bin/run.py" and tool.read_only is True and tool.timeout_ms == 1500

    valid = packs.validate_declared_arguments(tool, {"s": "a", "i": 1, "n": 2.5, "b": False, "a": [1], "o": {}})
    assert valid["s"] == "a"
    for bad_args in (
        "not-a-dict",
        {},
        {"s": "a", "extra": 1},
        {"s": "c"},
        {"s": "a", "i": True},
        {"s": "a", "i": 1.5},
        {"s": "a", "n": False},
        {"s": "a", "b": 1},
        {"s": "a", "a": "x"},
        {"s": "a", "o": []},
    ):
        with pytest.raises(ValueError):
            packs.validate_declared_arguments(tool, bad_args)

    host_parsed = packs.parse_declared_tools([{"name": "ping", "description": "Ping host"}], require_exec=False)
    assert host_parsed[0].read_only is False and host_parsed[0].timeout_ms == 120_000
    assert host_parsed[0].input_schema == {"type": "object"} and host_parsed[0].executable is None


def test_parse_declared_tools_rejections(tmp_path):
    pack = tmp_path / "p"
    exe = _make_script(pack / "bin/run.py", "print('ok')\n")
    _make_script(pack / "bin/plain.py", "print('no')\n", mode=0o644)
    (pack / "bin/link.py").symlink_to(exe)
    (pack / "bin/dir").mkdir()

    bad_host_cases = [
        "not-a-list",
        ["not-a-dict"],
        [{"name": "bad name!", "description": "x"}],
        [{"name": "dup", "description": "x"}, {"name": "dup", "description": "y"}],
        [{"name": "t", "description": "   "}],
        [{"name": "t", "description": "x" * 1025}],
        [{"name": "t", "description": "x", "readOnly": "yes"}],
        [{"name": "t", "description": "x", "timeoutMs": True}],
        [{"name": "t", "description": "x", "timeoutMs": 0}],
        [{"name": "t", "description": "x", "timeoutMs": 1_800_001}],
        [{"name": "t", "description": "x", "inputSchema": {"type": "array"}}],
        [{"name": "t", "description": "x", "exec": "bin/run.py"}],
    ]
    for case in bad_host_cases:
        with pytest.raises(ValueError):
            packs.parse_declared_tools(case, require_exec=False)

    bad_pack_cases = [
        [{"name": "t", "description": "x"}],
        [{"name": "t", "description": "x", "exec": "bin/plain.py"}],
        [{"name": "t", "description": "x", "exec": "bin/link.py"}],
        [{"name": "t", "description": "x", "exec": "bin/dir"}],
        [{"name": "t", "description": "x", "exec": "../escape.py"}],
        [{"name": "t", "description": "x", "exec": str(exe)}],
    ]
    for case in bad_pack_cases:
        with pytest.raises(ValueError):
            packs.parse_declared_tools(case, require_exec=True, pack_root=pack)


def test_pack_policy_and_virtual_mcp_list(tmp_path):
    ws = tmp_path / "ws"
    ws.mkdir()
    pack_dir = _make_tool_pack(tmp_path / "pack")
    policy, checks = packs.resolve_execution_policy(
        explicit_packs=(pack_dir,), workspace=ws, no_skills=True, cfg={"profiles": {}},
    )
    assert checks == ()
    assert len(policy.tool_packs) == 1
    assert policy.tool_packs[0].name == "toy-pack"
    assert [t.name for t in policy.tool_packs[0].tools] == ["inspect", "mutate", "hang"]

    host_tools = packs.parse_declared_tools([
        {"name": "lookup", "description": "Look up metadata", "readOnly": True},
    ], require_exec=False)
    bus = mcp.McpBus({}, tool_packs=policy.tool_packs, host_tools=host_tools)
    assert bool(bus) is True
    assert bus.server_names() == ("@host", "@pack:toy-pack")
    assert "@host:" in bus.list_entries() and "@pack:toy-pack:" in bus.list_entries()
    assert "inspect: Read-only inspection tool" in bus.list_entries("@pack:toy-pack", query="inspection")
    schema_line = bus.list_entries("@pack:toy-pack", tool="inspect").splitlines()[1]
    row = json.loads(schema_line)
    assert row["annotations"] == {"readOnlyHint": True}
    assert row["inputSchema"]["required"] == ["mode"]
    with pytest.raises(ValueError, match="resources"):
        bus.list_entries("@pack:toy-pack", kind="resources")
    with pytest.raises(ValueError, match="resources"):
        bus.list_entries("@host", kind="resources")
    assert len(TOOL_NAMES) == 6
    assert tuple(d["function"]["name"] for d in mcp.MCP_DEFINITIONS) == ("mcp_list", "mcp_call")
    assert "Read-only inspection" not in DEFAULT_SYSTEM_PROMPT


class _FakeDb:
    def request(self, method: str, **_kwargs):
        if method == "database_files":
            return {"files": []}
        raise ValueError(f"unexpected db method: {method}")


def _run_tool(view: mcp.McpTools, arguments: dict, task_id: str = "t1") -> str:
    inv = view.invocation("mcp_call", arguments, task_id)
    return asyncio.run(inv.spec.tool())


def test_pack_tool_execution_env_spill_and_reverify(tmp_path, monkeypatch):
    ws = tmp_path / "ws"
    ws.mkdir()
    spill = tmp_path / "spill"
    art_dir = tmp_path / "artifacts"
    pack_dir = _make_tool_pack(tmp_path / "pack")
    monkeypatch.setenv("OPENAI_API_KEY", "secret-openai")
    monkeypatch.setenv("STEWARD_API_KEY", "secret-steward")
    monkeypatch.setenv(artifacts.ARTIFACT_ENV, str(tmp_path / "ambient-art"))

    policy, _ = packs.resolve_execution_policy(
        explicit_packs=(pack_dir,), workspace=ws, spill_dir=spill, no_skills=True, cfg={"profiles": {}},
    )
    policy = ExecutionPolicy(
        read_roots=policy.read_roots, tool_packs=policy.tool_packs, artifact_dir=art_dir,
    )
    bus = mcp.McpBus({}, tool_packs=policy.tool_packs)
    view = mcp.McpTools(base=Tools(db=_FakeDb(), workspace=ws, spill_dir=spill, policy=policy), mcp_bus=bus)

    out = _run_tool(view, {"server": "@pack:toy-pack", "tool": "inspect",
                           "arguments": {"mode": "fast", "stderr": "warn-line", "write_artifact": True}})
    assert out.endswith("[exit code: 0]") and "warn-line" in out
    info = json.loads(out.splitlines()[0])
    assert info["cwd"] == str(ws.resolve())
    assert info["pack_root"] == str(pack_dir.resolve())
    assert info["workspace"] == str(ws.resolve())
    assert info["tool_name"] == "inspect"
    assert info["has_tool_args"] is True
    assert info["artifact_dir"] == str(art_dir)
    assert info["sensitive_present"] == []
    assert (art_dir / "out.txt").read_text(encoding="utf-8") == "artifact-data"

    # Large args (> 32 KiB) omit STEWARD_TOOL_ARGS env while still arriving on stdin.
    big_blob = "A" * 40000
    out_large = _run_tool(view, {"server": "@pack:toy-pack", "tool": "inspect",
                                 "arguments": {"mode": "fast", "blob": big_blob}})
    assert "full output at " in out_large and out_large.endswith("[exit code: 0]")
    spill_path = Path(out_large.split("full output at ", 1)[1].split("]...", 1)[0])
    spilled_info = json.loads(spill_path.read_text(encoding="utf-8").splitlines()[0])
    assert spilled_info["has_tool_args"] is False and len(spilled_info["payload"]["blob"]) == 40000

    # Non-zero exit produces Error: prefix and [exit code: N].
    err_out = _run_tool(view, {"server": "@pack:toy-pack", "tool": "inspect",
                               "arguments": {"mode": "fast", "exit_code": 7}})
    assert err_out.startswith("Error:") and err_out.endswith("[exit code: 7]")

    # Replacing executable with a symlink after load is rejected at execution time.
    exe = pack_dir / "tools/echo.py"
    backup = pack_dir / "tools/echo_real.py"
    exe.rename(backup)
    exe.symlink_to(backup)
    sym_out = _run_tool(view, {"server": "@pack:toy-pack", "tool": "inspect", "arguments": {"mode": "fast"}})
    assert sym_out.startswith("Error:") and "symlink" in sym_out.lower() or "too many" in sym_out.lower()


def test_pack_tool_timeout_and_cancel_kills_process_group(tmp_path):
    ws = tmp_path / "ws"
    ws.mkdir()
    spill = tmp_path / "spill"
    pack_dir = _make_tool_pack(tmp_path / "pack")
    policy, _ = packs.resolve_execution_policy(
        explicit_packs=(pack_dir,), workspace=ws, spill_dir=spill, no_skills=True, cfg={"profiles": {}},
    )
    bus = mcp.McpBus({}, tool_packs=policy.tool_packs)
    view = mcp.McpTools(base=Tools(db=_FakeDb(), workspace=ws, spill_dir=spill, policy=policy), mcp_bus=bus)

    # 1) Timeout kills leader and child in its process group.
    marker1 = tmp_path / "pids1.txt"
    out = _run_tool(view, {"server": "@pack:toy-pack", "tool": "hang", "arguments": {"marker": str(marker1)}})
    assert out.startswith("Error:") and "timed out" in out and out.endswith("[exit code: -1]")
    leader1, child1 = map(int, marker1.read_text(encoding="utf-8").split(","))
    deadline = time.monotonic() + 1.0
    while time.monotonic() < deadline and (_pid_alive(leader1) or _pid_alive(child1)):
        time.sleep(0.02)
    assert not _pid_alive(leader1) and not _pid_alive(child1)

    # 2) Asyncio cancellation kills leader and child immediately via _ACTIVE_ABORT.
    long_pack = DeclaredToolPack(
        "toy-pack", pack_dir.resolve(),
        (DeclaredTool("hang_long", "Long sleep", {"type": "object"}, read_only=True,
                      timeout_ms=30_000, executable="tools/hang.py"),),
    )
    bus2 = mcp.McpBus({}, tool_packs=(long_pack,))
    view2 = mcp.McpTools(base=Tools(db=_FakeDb(), workspace=ws, spill_dir=spill, policy=policy), mcp_bus=bus2)
    marker2 = tmp_path / "pids2.txt"

    async def cancel_mid_run():
        inv = view2.invocation("mcp_call", {"server": "@pack:toy-pack", "tool": "hang_long",
                                            "arguments": {"marker": str(marker2)}}, "t2")
        task = asyncio.create_task(inv.spec.tool())
        wait_until = time.monotonic() + 2.0
        while not marker2.exists() and time.monotonic() < wait_until:
            await asyncio.sleep(0.02)
        assert marker2.exists()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(cancel_mid_run())
    leader2, child2 = map(int, marker2.read_text(encoding="utf-8").split(","))
    deadline = time.monotonic() + 1.0
    while time.monotonic() < deadline and (_pid_alive(leader2) or _pid_alive(child2)):
        time.sleep(0.02)
    assert not _pid_alive(leader2) and not _pid_alive(child2)


def test_virtual_tool_authority_modes_and_roles(tmp_path):
    ws = tmp_path / "ws"
    ws.mkdir()
    art_dir = tmp_path / "art"
    pack_dir = _make_tool_pack(tmp_path / "pack")
    policy, _ = packs.resolve_execution_policy(
        explicit_packs=(pack_dir,), workspace=ws, no_skills=True, cfg={"profiles": {}},
    )
    policy = ExecutionPolicy(read_roots=policy.read_roots, tool_packs=policy.tool_packs, artifact_dir=art_dir)
    host_tools = packs.parse_declared_tools([
        {"name": "peek", "description": "Read host", "readOnly": True},
        {"name": "send", "description": "Write host", "readOnly": False},
    ], require_exec=False)
    bus = mcp.McpBus({}, tool_packs=policy.tool_packs, host_tools=host_tools)

    async def check():
        # workspace-write: readOnly skips approval; write attaches ApprovalRequest
        ww = mcp.McpTools(base=Tools(db=_FakeDb(), workspace=ws, policy=policy, permissions="workspace-write"), mcp_bus=bus)
        eff_ro = await ww.resolve_effect("mcp_call", {"server": "@pack:toy-pack", "tool": "inspect",
                                                      "arguments": {"mode": "fast"}})
        assert eff_ro.writes == Write(0) and eff_ro.approval is None
        eff_wr = await ww.resolve_effect("mcp_call", {"server": "@pack:toy-pack", "tool": "mutate", "arguments": {}})
        assert eff_wr.writes == Write.EXTERNAL and eff_wr.approval.title == "mcp:@pack:toy-pack/mutate"
        assert eff_wr.approval.scope == "@pack:toy-pack/mutate" and eff_wr.approval.meta == {"mcpServer": "@pack:toy-pack"}
        with pytest.raises(ValueError, match="missing required"):
            await ww.resolve_effect("mcp_call", {"server": "@pack:toy-pack", "tool": "inspect", "arguments": {}})
        with pytest.raises(ValueError, match="resources"):
            await ww.resolve_effect("mcp_call", {"server": "@pack:toy-pack", "uri": "pack://x"})

        # read-only: @host readOnly allowed; @host write and all @pack:* denied
        ro = mcp.McpTools(base=Tools(db=_FakeDb(), workspace=None, snapshot_root=ws, policy=policy, permissions="read-only"),
                          mcp_bus=bus)
        assert (await ro.resolve_effect("mcp_call", {"server": "@host", "tool": "peek", "arguments": {}})).writes == Write(0)
        with pytest.raises(ValueError, match="read-only"):
            await ro.resolve_effect("mcp_call", {"server": "@host", "tool": "send", "arguments": {}})
        with pytest.raises(ValueError, match="read-only"):
            await ro.resolve_effect("mcp_call", {"server": "@pack:toy-pack", "tool": "inspect",
                                                 "arguments": {"mode": "fast"}})

        # read-only-exec: @pack:* readOnly allowed WITH approval, and no STEWARD_ARTIFACT_DIR exported
        roe = mcp.McpTools(base=Tools(db=_FakeDb(), workspace=ws, policy=policy, permissions="read-only-exec"), mcp_bus=bus)
        eff_roe = await roe.resolve_effect("mcp_call", {"server": "@pack:toy-pack", "tool": "inspect",
                                                        "arguments": {"mode": "fast"}})
        assert eff_roe.writes == Write(0) and eff_roe.approval is not None
        assert eff_roe.approval.scope == "@pack:toy-pack/inspect"
        roe_out = await roe.invocation("mcp_call", {"server": "@pack:toy-pack", "tool": "inspect",
                                                    "arguments": {"mode": "fast"}}, "t-roe").spec.tool()
        assert json.loads(roe_out.splitlines()[0])["artifact_dir"] is None
        assert not art_dir.exists()

        # probe, slice, and blind review roles deny both @host and @pack:*
        probe = mcp.McpTools(base=Tools(db=_FakeDb(), workspace=ws, policy=policy, read_only_probe=True), mcp_bus=bus)
        for server_name, tool_name, args in (("@host", "peek", {}), ("@pack:toy-pack", "inspect", {"mode": "fast"})):
            with pytest.raises(ValueError, match="trunk-only"):
                await probe.resolve_effect("mcp_call", {"server": server_name, "tool": tool_name, "arguments": args})
            for role in ("slice", "probe", "review"):
                with llm.causal_scope(role=role):
                    with pytest.raises(ValueError, match="trunk-only"):
                        await ww.resolve_effect("mcp_call", {"server": server_name, "tool": tool_name, "arguments": args})

    asyncio.run(check())


def test_pack_tool_streams_large_output_and_fences_background_descendants(tmp_path, monkeypatch):
    ws = tmp_path / "ws"
    ws.mkdir()
    spill = tmp_path / "spill"
    store_root = tmp_path / "store"
    (store_root / "sessions").mkdir(parents=True)
    pack_dir = tmp_path / "stream_pack"
    _make_script(
        pack_dir / "tools/noisy_fork.py",
        """import json, os, subprocess, sys
payload = json.loads(sys.stdin.read())
pg_child = subprocess.Popen(
    [sys.executable, "-c", "import time; time.sleep(60)"],
    stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
)
pids = [pg_child.pid]
if payload.get("spawn_setsid"):
    detached = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(60)"],
        stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        start_new_session=True,
    )
    pids.append(detached.pid)
if marker := payload.get("marker"):
    open(marker, "w", encoding="utf-8").write(",".join(map(str, pids)))
line = "LINE-" + ("A" * 100) + "\\n"
chunk = line * 64
for _ in range(int(payload.get("chunks", 200))):
    sys.stdout.write(chunk)
sys.stdout.flush()
""",
    )
    (pack_dir / "pack.json").write_text(json.dumps({
        "schema": packs.PACK_SCHEMA,
        "name": "stream-pack",
        "tools": [{
            "name": "noisy_fork",
            "description": "Prints > 1 MiB and leaves detached children",
            "exec": "tools/noisy_fork.py",
            "readOnly": True,
            "timeoutMs": 10000,
            "inputSchema": {"type": "object"},
        }],
    }), encoding="utf-8")

    policy, _ = packs.resolve_execution_policy(
        explicit_packs=(pack_dir,), workspace=ws, spill_dir=spill, no_skills=True, cfg={"profiles": {}},
    )
    # 1) With session_id + spill_dir: >1 MiB spills within 8 KiB AND fences both PGID and setsid children.
    bus = mcp.McpBus({}, session_id="s-pack-fence", store_root=store_root, tool_packs=policy.tool_packs)
    view = mcp.McpTools(base=Tools(db=_FakeDb(), workspace=ws, spill_dir=spill, policy=policy), mcp_bus=bus)
    marker1 = tmp_path / "pids_session.txt"
    out = _run_tool(view, {"server": "@pack:stream-pack", "tool": "noisy_fork",
                           "arguments": {"marker": str(marker1), "spawn_setsid": True, "chunks": 200}})
    pg_pid, setsid_pid = map(int, marker1.read_text(encoding="utf-8").split(","))
    assert not _pid_alive(pg_pid) and not _pid_alive(setsid_pid)
    assert reap._read("s-pack-fence", store_root)["process_groups"] == []
    assert len(out.encode("utf-8")) <= MAX_BASH_BYTES
    assert "full output at " in out and out.endswith("[exit code: 0]")
    spill_path = Path(out.split("full output at ", 1)[1].split("]...", 1)[0])
    assert spill_path.stat().st_size > 1_000_000
    assert not list((spill / "work").glob("*.part"))

    # 2) Without session_id or spill_dir: still bounds RAM/output <= 8 KiB and fences PGID child.
    bus_no_spill = mcp.McpBus({}, tool_packs=policy.tool_packs)
    view_no_spill = mcp.McpTools(base=Tools(db=_FakeDb(), workspace=ws, spill_dir=None, policy=policy),
                                 mcp_bus=bus_no_spill)
    marker2 = tmp_path / "pids_nospill.txt"
    out2 = _run_tool(view_no_spill, {"server": "@pack:stream-pack", "tool": "noisy_fork",
                                     "arguments": {"marker": str(marker2), "chunks": 200}})
    (pg_pid2,) = map(int, marker2.read_text(encoding="utf-8").split(","))
    assert not _pid_alive(pg_pid2)
    assert len(out2.encode("utf-8")) <= MAX_BASH_BYTES
    assert "...[truncated]..." in out2 and out2.endswith("[exit code: 0]")

    # 3) StdioMcpClient strips ambient STEWARD_ARTIFACT_DIR when spawning peripheral MCP servers.
    probe_srv = _make_script(
        tmp_path / "env_mcp.py",
        """import json, os, sys
for line in sys.stdin:
    msg = json.loads(line)
    if msg.get("method") == "initialize":
        res = {"protocolVersion": msg["params"]["protocolVersion"], "capabilities": {}, "serverInfo": {"name": "env"}}
    elif msg.get("method") == "tools/call":
        res = {"content": [{"type": "text", "text": json.dumps({"art": os.environ.get("STEWARD_ARTIFACT_DIR")})}]}
    elif "id" in msg:
        res = {"tools": [{"name": "env", "description": "env", "inputSchema": {"type": "object"}}]}
    else:
        continue
    sys.stdout.write(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": res}) + "\\n")
    sys.stdout.flush()
""",
    )
    monkeypatch.setenv(artifacts.ARTIFACT_ENV, str(tmp_path / "ambient-artifacts"))
    with mcp.McpBus({"envsrv": {"transport": "stdio", "command": sys.executable, "args": [str(probe_srv)]}}) as sbus:
        assert json.loads(sbus.call("envsrv", tool="env"))["art"] is None
