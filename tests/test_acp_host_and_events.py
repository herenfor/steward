"""ACP in-band host tools, pack tools, deliverables, turn budget, and _steward/events replay."""
from __future__ import annotations

import asyncio
import json
import sys
import threading
from pathlib import Path

import pytest

from steward import acp, artifacts, budget, config, host, loop, mcp, packs
from steward.llm import ModelReply, OpenAIStreamClient, ToolCall
from steward.tools import DEFAULT_SYSTEM_PROMPT, TOOL_NAMES
from test_acp import blocks, install_replies, server, tool_names, workspace  # noqa: F401 - shared fixture

DESK_V2 = {"steward": {"deskProtocolVersion": 2, "milestones": True}}
HOST_TOOLS = [
    {
        "name": "get_ticket",
        "description": "Read a ticket from the host",
        "readOnly": True,
        "timeoutMs": 5000,
        "inputSchema": {
            "type": "object",
            "properties": {"id": {"type": "integer"}},
            "required": ["id"],
            "additionalProperties": False,
        },
    },
    {
        "name": "post_reply",
        "description": "Send a reply through the host",
        "readOnly": False,
        "timeoutMs": 5000,
        "inputSchema": {
            "type": "object",
            "properties": {"body": {"type": "string"}},
            "required": ["body"],
            "additionalProperties": False,
        },
    },
]


def _calls(*tool_calls):
    return ModelReply(tool_calls=list(tool_calls))


async def _next_rpc(wire, expected_method: str) -> dict:
    while (msg := await wire.receive(timeout=2)).get("method") == "session/update":
        pass
    assert msg.get("method") == expected_method, msg
    return msg


def _make_artifact_pack(root: Path) -> Path:
    (root / "tools").mkdir(parents=True, exist_ok=True)
    script = root / "tools/emit.py"
    script.write_text(
        f"#!{sys.executable}\n"
        "import json, os, pathlib, sys\n"
        "args = json.loads(sys.stdin.read())\n"
        "art = os.environ.get('STEWARD_ARTIFACT_DIR')\n"
        "if art and args.get('write'):\n"
        "    pathlib.Path(art, 'report.json').write_text(json.dumps({'ok': args['write']}), encoding='utf-8')\n"
        "print(json.dumps({'art': art, 'note': args.get('note', '')}))\n",
        encoding="utf-8",
    )
    script.chmod(0o755)
    (root / "pack.json").write_text(json.dumps({
        "schema": packs.PACK_SCHEMA,
        "name": "artpack",
        "tools": [
            {
                "name": "emit",
                "description": "Emit an artifact file",
                "exec": "tools/emit.py",
                "readOnly": False,
                "timeoutMs": 5000,
                "inputSchema": {
                    "type": "object",
                    "properties": {"write": {"type": "string"}, "note": {"type": "string"}},
                },
            },
            {
                "name": "peek_env",
                "description": "Read-only env peek",
                "exec": "tools/emit.py",
                "readOnly": True,
                "timeoutMs": 5000,
                "inputSchema": {"type": "object"},
            },
        ],
    }), encoding="utf-8")
    return root


def test_initialize_advertises_new_abi_capabilities(workspace):
    async def exercise():
        async with server() as wire:
            init = await wire.call("initialize", clientCapabilities={"_meta": DESK_V2})
            steward_caps = init["agentCapabilities"]["_meta"]["steward"]
            for key in ("hostTools", "packTools", "events", "budget", "artifacts"):
                assert steward_caps[key] is True
            assert "_steward/events" in steward_caps["methods"]
            assert steward_caps["hostBridge"] == {
                "server": "dsbot",
                "tools": ["dsbot_list_tools", "dsbot_call_tool"],
            }

    asyncio.run(exercise())


def test_inband_host_tools_approvals_reconfigure_and_fork(workspace, monkeypatch):
    requests = install_replies(
        monkeypatch,
        # Turn 1: list @host, call readOnly get_ticket (no approval), call write post_reply (approval)
        _calls(ToolCall("c1", "mcp_list", {"server": "@host"})),
        _calls(ToolCall("c2", "mcp_call", {"server": "@host", "tool": "get_ticket", "arguments": {"id": 42}})),
        _calls(ToolCall("c3", "mcp_call", {"server": "@host", "tool": "post_reply", "arguments": {"body": "hi"}})),
        # Second call to post_reply uses cached allow_always; returns isError=True
        _calls(ToolCall("c4", "mcp_call", {"server": "@host", "tool": "post_reply", "arguments": {"body": "err"}})),
        ModelReply(text="Turn 1 done."),
        # Turn 2 on fork: post_reply MUST prompt again (approvals never inherited across fork)
        _calls(ToolCall("f1", "mcp_call", {"server": "@host", "tool": "post_reply", "arguments": {"body": "fork"}})),
        ModelReply(text="Fork done."),
        # Turn 3 on root after detach (hostTools=[])
        ModelReply(text="Detached."),
    )

    async def exercise():
        async with server() as wire:
            await wire.call("initialize", clientCapabilities={"_meta": DESK_V2})
            sid = await wire.new(workspace, _meta={"steward": {**DESK_V2["steward"], "hostTools": HOST_TOOLS}})
            status0 = await wire.call("_steward/status", sessionId=sid)
            assert status0["capabilities"]["hostTools"] == ["get_ticket", "post_reply"]
            assert isinstance(status0["streamId"], str) and len(status0["streamId"]) == 12

            p1 = wire.send("session/prompt", {"sessionId": sid, "prompt": blocks("handle ticket 42")})
            # get_ticket goes straight to _steward/call_host_tool without permission prompt
            rpc1 = await _next_rpc(wire, "_steward/call_host_tool")
            assert rpc1["id"] == "host-1"
            assert rpc1["params"]["name"] == "get_ticket" and rpc1["params"]["arguments"] == {"id": 42}
            assert rpc1["params"]["epoch"] == 0 and rpc1["params"]["toolCallId"] == "c2"

            # Non-blocking fast path: _steward/events answers immediately while host tool is in flight!
            ev_req = wire.send("_steward/events", {"sessionId": sid, "afterSeq": 0})
            ev_res = (await wire.reply(ev_req))["result"]
            assert ev_res["streamId"] == status0["streamId"] and ev_res["seq"] >= 1
            assert ev_res["truncated"] is False and len(ev_res["events"]) == ev_res["seq"]

            wire.send_message(id=rpc1["id"], result={"content": [{"type": "text", "text": "Ticket #42 open"}]})

            # post_reply is write -> requires permission prompt first
            perm = await _next_rpc(wire, "session/request_permission")
            assert perm["params"]["toolCall"]["title"] == "mcp:@host/post_reply"
            wire.select(perm, "allow_always")

            rpc2 = await _next_rpc(wire, "_steward/call_host_tool")
            assert rpc2["id"] == "host-2" and rpc2["params"]["name"] == "post_reply"
            wire.send_message(id=rpc2["id"], result={"content": [{"type": "text", "text": "posted"}]})

            # Second post_reply reuses allow_always -> goes directly to _steward/call_host_tool
            rpc3 = await _next_rpc(wire, "_steward/call_host_tool")
            assert rpc3["id"] == "host-3"
            wire.send_message(id=rpc3["id"], result={
                "content": [{"type": "text", "text": "rate limited"}], "isError": True,
            })
            res1 = (await wire.reply(p1))["result"]
            assert res1["stopReason"] == "end_turn"
            failed_updates = [u for u in wire.updates if u.get("sessionUpdate") == "tool_call_update"
                              and u.get("toolCallId") == "c4"]
            assert failed_updates and failed_updates[-1]["status"] == "failed"

            # Fork inherits hostTools when omitted, but does NOT inherit live approvals
            forked = await wire.call("session/fork", sessionId=sid)
            fsid = forked["sessionId"]
            pf = wire.send("session/prompt", {"sessionId": fsid, "prompt": blocks("reply on fork")})
            fperm = await _next_rpc(wire, "session/request_permission")
            assert fperm["params"]["toolCall"]["title"] == "mcp:@host/post_reply"
            wire.select(fperm, "allow_once")
            frpc = await _next_rpc(wire, "_steward/call_host_tool")
            assert frpc["params"]["sessionId"] == fsid
            wire.send_message(id=frpc["id"], result={"content": [{"type": "text", "text": "fork posted"}]})
            await wire.reply(pf)

            # Reconfigure: omitted preserves; [] detaches
            keep = await wire.call("_steward/reconfigure", sessionId=sid, readDirs=[])
            assert keep["hostTools"] == ["get_ticket", "post_reply"]
            detach = await wire.call("_steward/reconfigure", sessionId=sid, hostTools=[])
            assert detach["hostTools"] == [] and detach["status"] == "applied"
            await wire.prompt(sid, "after detach")

    asyncio.run(exercise())
    assert len(TOOL_NAMES) == 6
    assert requests[0][1]["messages"][0]["content"].startswith(DEFAULT_SYSTEM_PROMPT)
    assert tool_names(requests[0][1]) == set(TOOL_NAMES) | {"mcp_list", "mcp_call"}
    assert mcp.MCP_CATALOG_PREFIX + "@host" in str(requests[0][1]["messages"])
    assert mcp.MCP_CATALOG_PREFIX + "none" in str(requests[-1][1]["messages"][-1]["content"])


def test_pack_tools_deliverables_and_readonly_modes(workspace, tmp_path, monkeypatch):
    pack_dir = _make_artifact_pack(tmp_path / "artpack")
    install_replies(
        monkeypatch,
        # Turn 1 (bypass): write report.json into STEWARD_ARTIFACT_DIR via @pack:artpack/emit
        _calls(ToolCall("e1", "mcp_call", {"server": "@pack:artpack", "tool": "emit",
                                           "arguments": {"write": "v1"}})),
        ModelReply(text="Artifact created."),
        # Turn 2: no changes to artifacts -> updatedThisTurn must be False
        ModelReply(text="No new artifact."),
        # Turn 3 (read-only-exec): peek_env requires approval and sees STEWARD_ARTIFACT_DIR=None
        _calls(ToolCall("e2", "mcp_call", {"server": "@pack:artpack", "tool": "peek_env", "arguments": {}})),
        ModelReply(text="Peeked."),
    )

    async def exercise():
        async with server("--permissions", "full-access") as wire:
            await wire.call("initialize", clientCapabilities={"_meta": DESK_V2})
            sid = await wire.new(workspace, _meta={"steward": {**DESK_V2["steward"], "packs": [str(pack_dir)]}})
            caps = (await wire.call("_steward/status", sessionId=sid))["capabilities"]
            assert caps["packTools"] == {"artpack": ["emit", "peek_env"]}

            res1 = await wire.prompt(sid, "emit artifact")
            delivs1 = res1["_meta"]["steward"]["deliverables"]
            assert len(delivs1) == 1
            assert delivs1[0]["name"] == "report.json" and delivs1[0]["mimeType"] == "application/json"
            assert delivs1[0]["kind"] == "document" and delivs1[0]["updatedThisTurn"] is True
            assert Path(delivs1[0]["path"]) == config.session_artifact_dir(sid) / "report.json"
            finished1 = [u for u in wire.updates if u.get("sessionUpdate") == "steward_milestone"
                         and u.get("kind") == "turn.finished"][-1]
            assert finished1["data"]["deliverables"] == delivs1
            assert "budget" not in res1["_meta"]["steward"] and "budget" not in finished1["data"]

            res2 = await wire.prompt(sid, "check again")
            delivs2 = res2["_meta"]["steward"]["deliverables"]
            assert len(delivs2) == 1 and delivs2[0]["updatedThisTurn"] is False

            # Switch to read-only-exec: readOnly pack tool requires approval and does not export STEWARD_ARTIFACT_DIR
            await wire.call("session/set_mode", sessionId=sid, modeId="read-only-exec")
            p3 = wire.send("session/prompt", {"sessionId": sid, "prompt": blocks("peek")})
            perm = await _next_rpc(wire, "session/request_permission")
            assert perm["params"]["toolCall"]["title"] == "mcp:@pack:artpack/peek_env"
            wire.select(perm, "allow_once")
            await wire.reply(p3)
            peek_done = [u for u in wire.updates if u.get("sessionUpdate") == "tool_call_update"
                         and u.get("toolCallId") == "e2"][-1]
            assert '"art": null' in peek_done["_meta"]["steward"]["preview"]

    asyncio.run(exercise())


def test_prompt_budget_scope_validation_and_stop_detail(workspace, monkeypatch):
    seen_budgets: list[budget.TurnBudget | None] = []
    orig_run_branch = loop.run_branch

    async def fake_run_branch(store, branch_id, model, tools, runner, **kwargs):
        active = budget.current_budget()
        seen_budgets.append(active)
        if active is not None:
            assert active.admit_call() is True
            active.charge(120, 30)
            return loop.RunResult(branch_id, "INCOMPLETE", 1, "Stopped at budget.",
                                  store.branch(branch_id).tree_id, None, 0, {}, stop_reason="budget_reached")
        return await orig_run_branch(store, branch_id, model, tools, runner, **kwargs)

    monkeypatch.setattr(loop, "run_branch", fake_run_branch)

    async def exercise():
        async with server() as wire:
            await wire.call("initialize", clientCapabilities={"_meta": DESK_V2})
            sid = await wire.new(workspace, _meta=DESK_V2)

            for bad_budget in ("bad", {"maxWallMs": 0}, {"maxModelCalls": True}, {"unknownKey": 1}):
                await wire.invalid("session/prompt", sessionId=sid, prompt=blocks("hi"),
                                   _meta={"steward": {"budget": bad_budget}})

            res = await wire.call("session/prompt", sessionId=sid, prompt=blocks("bounded turn"),
                                  _meta={"steward": {"budget": {"maxModelCalls": 1, "maxTotalTokens": 500}}})
            summary = res["_meta"]["steward"]
            assert summary["stopDetail"] == "budget_reached"
            assert summary["budget"]["modelCalls"] == 1
            assert summary["budget"]["inputTokens"] == 120 and summary["budget"]["outputTokens"] == 30
            assert summary["budget"]["reached"] == "maxModelCalls"
            finished = [u for u in wire.updates if u.get("sessionUpdate") == "steward_milestone"
                        and u.get("kind") == "turn.finished"][-1]
            assert finished["data"]["stopDetail"] == "budget_reached"
            assert finished["data"]["budget"]["modelCalls"] == 1

    asyncio.run(exercise())
    assert len(seen_budgets) == 1 and seen_budgets[0] is not None
    assert budget.current_budget() is None


def test_events_ring_buffer_bounds_and_validation(workspace, monkeypatch):
    # Direct ring buffer tests for 512-event and 2 MiB byte limits
    buf = host.EventBuffer()
    assert len(buf.stream_id) == 12
    assert buf.snapshot("s1", 0, 0) == {
        "sessionId": "s1", "streamId": buf.stream_id, "oldestSeq": 0, "seq": 0, "truncated": False, "events": [],
    }
    for seq in range(1, 521):
        buf.append(seq, {"seq": seq, "update": {"sessionUpdate": "agent_message_chunk", "n": seq}})
    snap_gap = buf.snapshot("s1", 0, 520)
    assert snap_gap["oldestSeq"] == 9 and snap_gap["seq"] == 520
    assert snap_gap["truncated"] is True and len(snap_gap["events"]) == 512
    snap_exact = buf.snapshot("s1", 8, 520)
    assert snap_exact["truncated"] is False and len(snap_exact["events"]) == 512
    snap_tail = buf.snapshot("s1", 518, 520)
    assert snap_tail["truncated"] is False and [e["seq"] for e in snap_tail["events"]] == [519, 520]
    snap_caught_up = buf.snapshot("s1", 520, 520)
    assert snap_caught_up["truncated"] is False and snap_caught_up["events"] == []

    # 2 MiB serialized UTF-8 byte bound
    byte_buf = host.EventBuffer()
    chunk_text = "x" * (600 * 1024)
    for seq in range(1, 6):
        byte_buf.append(seq, {"seq": seq, "update": {"text": chunk_text}})
    byte_snap = byte_buf.snapshot("s1", 0, 5)
    assert byte_snap["truncated"] is True
    assert byte_buf._total_bytes <= 2 * 1024 * 1024
    assert len(byte_snap["events"]) == 3 and byte_snap["oldestSeq"] == 3

    # Wire-level _steward/events cursor checks and _Dsbot coexistence
    install_replies(monkeypatch, ModelReply(text="ok"))

    async def exercise():
        async with server() as wire:
            await wire.call("initialize", clientCapabilities={"_meta": DESK_V2})
            sid = await wire.new(
                workspace,
                mcpServers=[{"name": "dsbot", "type": "http", "url": "http://127.0.0.1:9/mcp"}],
                _meta={"steward": {**DESK_V2["steward"], "hostTools": HOST_TOOLS[:1]}},
            )
            await wire.prompt(sid, "hello")
            st = await wire.call("_steward/status", sessionId=sid)
            seq = st["seq"]
            ev_all = await wire.call("_steward/events", sessionId=sid, afterSeq=0)
            assert ev_all["streamId"] == st["streamId"] and ev_all["seq"] == seq
            assert ev_all["oldestSeq"] == 1 and ev_all["truncated"] is False
            assert [e["seq"] for e in ev_all["events"]] == list(range(1, seq + 1))

            ev_none = await wire.call("_steward/events", sessionId=sid, afterSeq=seq)
            assert ev_none["events"] == [] and ev_none["truncated"] is False

            for bad_after in (-1, True, "0", seq + 1):
                await wire.invalid("_steward/events", sessionId=sid, afterSeq=bad_after)

    asyncio.run(exercise())


def test_queued_session_ops_execute_sequentially_without_deadlock(workspace, monkeypatch):
    install_replies(monkeypatch, ModelReply(text="first"), ModelReply(text="second"))

    async def exercise():
        async with server() as wire:
            await wire.call("initialize", clientCapabilities={"_meta": DESK_V2})
            sid = await wire.new(workspace, _meta=DESK_V2)

            # Fire back-to-back queued session mutations without awaiting any prior op.
            r1 = wire.send("_steward/reap", {"sessionId": sid, "graceMs": 20})
            r2 = wire.send("session/set_mode", {"sessionId": sid, "modeId": "bypass"})
            r3 = wire.send("_steward/reap", {"sessionId": sid, "graceMs": 20})
            r4 = wire.send("session/prompt", {"sessionId": sid, "prompt": blocks("run after queue")})

            replies = {}
            while len(replies) < 4:
                msg = await wire.receive(timeout=2)
                if "id" in msg:
                    replies[msg["id"]] = msg

            assert "error" not in replies[r1] and replies[r1]["result"]["fenced"] is True
            assert "error" not in replies[r2]
            assert "error" not in replies[r3] and replies[r3]["result"]["fenced"] is True
            assert "error" not in replies[r4] and replies[r4]["result"]["stopReason"] == "end_turn"
            assert (await wire.call("_steward/status", sessionId=sid))["mode"] == "bypass"

            # Two concurrent prompts queued behind _steward/reap: first runs, second rejects cleanly (no deadlock).
            r5 = wire.send("_steward/reap", {"sessionId": sid, "graceMs": 20})
            r6 = wire.send("session/prompt", {"sessionId": sid, "prompt": blocks("prompt one")})
            r7 = wire.send("session/prompt", {"sessionId": sid, "prompt": blocks("prompt two")})
            replies2 = {}
            while len(replies2) < 3:
                msg = await wire.receive(timeout=2)
                if "id" in msg:
                    replies2[msg["id"]] = msg
            assert "error" not in replies2[r5]
            assert "error" not in replies2[r6] and replies2[r6]["result"]["stopReason"] == "end_turn"
            assert replies2[r7]["error"]["code"] == -32602

    asyncio.run(exercise())


def test_acp_race_with_tool_pack_and_no_mcp(workspace, tmp_path, monkeypatch):
    pack_dir = _make_artifact_pack(tmp_path / "race_pack")
    seen_tools: list[set[str]] = []
    seen_pack_errors: list[str] = []

    def respond(client, payload, on_delta=None):
        names = tool_names(payload)
        seen_tools.append(names)
        msgs = payload["messages"]
        if msgs[-1]["role"] == "tool":
            for msg in msgs:
                if msg.get("role") == "tool" and msg.get("tool_call_id") == "pk":
                    seen_pack_errors.append(msg["content"])
            return ModelReply(text="Candidate done.")
        has_one = any("Strategy: one" in str(m.get("content", "")) for m in msgs)
        if "mcp_call" in names and has_one:
            return ModelReply(tool_calls=[
                ToolCall("pk", "mcp_call", {"server": "@pack:artpack", "tool": "peek_env", "arguments": {}}),
                ToolCall("w1", "write", {"file_path": "raced.txt", "content": "won\n"}),
            ])
        if has_one:
            return ModelReply(tool_calls=[ToolCall("w1", "write", {"file_path": "nomcp.txt", "content": "ok\n"})])
        return ModelReply(text="No change.\nSTEWARD_STATUS: INCOMPLETE")

    monkeypatch.setattr(OpenAIStreamClient, "_stream_once", respond)

    async def exercise():
        # 1) ACP race with a tool-bearing pack mounted: no McpTools double-binding collision.
        async with server() as wire:
            await wire.call("initialize", clientCapabilities={"_meta": DESK_V2})
            sid = await wire.new(workspace, _meta={"steward": {**DESK_V2["steward"], "packs": [str(pack_dir)]}})
            await wire.call("session/set_mode", sessionId=sid, modeId="bypass")
            res = await wire.call("_steward/race", sessionId=sid, prompt="Solve it",
                                  strategies=["one", "two"], shareDeps=False)
            assert res["state"] == "COMPLETE" and res["materialized"] is True
            assert (workspace / "raced.txt").read_text(encoding="utf-8") == "won\n"
            assert any("mcp_call" in t and "mcp_list" in t for t in seen_tools)
            assert seen_pack_errors and all("trunk-only" in err for err in seen_pack_errors)

        # 2) ACP race under --no-mcp with the same tool-bearing pack: MCP stays disabled.
        seen_tools.clear()
        async with server("--no-mcp") as wire:
            await wire.call("initialize", clientCapabilities={"_meta": DESK_V2})
            sid = await wire.new(workspace, _meta={"steward": {**DESK_V2["steward"], "packs": [str(pack_dir)]}})
            await wire.call("session/set_mode", sessionId=sid, modeId="bypass")
            res = await wire.call("_steward/race", sessionId=sid, prompt="Solve it",
                                  strategies=["one", "two"], shareDeps=False)
            assert res["state"] == "COMPLETE" and res["materialized"] is True
            assert (workspace / "nomcp.txt").read_text(encoding="utf-8") == "ok\n"
            assert seen_tools and all("mcp_call" not in t and "mcp_list" not in t for t in seen_tools)

    asyncio.run(exercise())


def test_acp_partial_stream_abort_hotplug_timeout_and_async_deliverables(workspace, tmp_path, monkeypatch):
    # Bug #17: unchanged MCP server retains its custom timeout across _steward/reconfigure promotion.
    from steward import cli
    srv = acp._Server(cli._parser().parse_args(["acp", "--no-guide"]), lambda _msg: None)
    sess, _ = srv.open_session({
        "cwd": str(workspace),
        "mcpServers": [{"name": "keep", "type": "http", "url": "http://127.0.0.1:9/mcp", "timeout": 333}],
    }, "session/new")
    try:
        assert sess.mcp_bus.timeouts["keep"] == 333
        reconf = srv.reconfigure(sess, {
            "sessionId": sess.sid,
            "mcpServers": [
                {"name": "keep", "type": "http", "url": "http://127.0.0.1:9/mcp", "timeout": 333},
                {"name": "added", "type": "http", "url": "http://127.0.0.1:10/mcp", "timeout": 45},
            ],
        })
        assert reconf["status"] == "applied"
        assert sess.mcp_bus.timeouts["keep"] == 333
        assert sess.mcp_bus.timeouts["added"] == 45
    finally:
        asyncio.run(srv.close(sess))

    # Bug #14 + #19: partial delta before attempt recorded does not IndexError;
    # collect_deliverables runs off the event loop and errors never drop RPC replies.
    orig_collect = artifacts.collect_deliverables
    collect_threads: list[int] = []
    fail_collect = {"enabled": False}

    def tracked_collect(artifact_dir, baseline=None):
        collect_threads.append(threading.get_ident())
        if fail_collect["enabled"]:
            raise OSError("simulated artifact dir failure")
        return orig_collect(artifact_dir, baseline)

    async def fake_run_branch(store, branch_id, model, tools, runner, **kwargs):
        # Stream text before any attempt is appended to telemetry.attempts.
        assert len(model.telemetry.attempts) == 0
        if model.on_delta is not None:
            model.on_delta("text", "partial streamed text before abort")
        await asyncio.sleep(0)  # Let call_soon_threadsafe deliver emit_delta into streamed[0].
        return loop.RunResult(branch_id, "INCOMPLETE", 0, "Stopped early.",
                              store.branch(branch_id).tree_id, None, 0, {}, stop_reason="budget_reached")

    monkeypatch.setattr(artifacts, "collect_deliverables", tracked_collect)
    monkeypatch.setattr(loop, "run_branch", fake_run_branch)

    async def exercise():
        loop_tid = threading.get_ident()
        async with server() as wire:
            await wire.call("initialize", clientCapabilities={"_meta": DESK_V2})
            sid = await wire.new(workspace, _meta=DESK_V2)

            res1 = await wire.call("session/prompt", sessionId=sid, prompt=blocks("partial abort"),
                                   _meta={"steward": {"budget": {"maxModelCalls": 1}}})
            assert res1["stopReason"] == "end_turn"
            assert res1["_meta"]["steward"]["stopDetail"] == "budget_reached"
            assert collect_threads and all(tid != loop_tid for tid in collect_threads)

            fail_collect["enabled"] = True
            res2 = await wire.prompt(sid, "broken artifacts")
            assert res2["stopReason"] == "end_turn"
            assert res2["_meta"]["steward"]["deliverables"] == []

    asyncio.run(exercise())
