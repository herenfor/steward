"""Unit tests for per-turn TurnBudget guardrails, deliverables, and CLI plumbing."""
from __future__ import annotations

import asyncio
from contextlib import contextmanager
import json
import time
from dataclasses import replace
from pathlib import Path

import pytest

from agent_runtime.batch import BatchRunner
from steward import artifacts, budget, cli, config, llm, loop, mcp, session, workflows, worldline
from steward.dag import Store
from steward.llm import ModelReply, OpenAIStreamClient, ToolCall, Usage
from steward.paths import DeclaredTool, DeclaredToolPack, ExecutionPolicy
from steward.tools import Tools


@contextmanager
def _make_store(tmp_path: Path, *, checks: tuple[str, ...] = ()):
    ws = tmp_path / "ws"
    ws.mkdir(parents=True, exist_ok=True)
    (ws / "seed.txt").write_text("seed\n")
    with Store(tmp_path / "state.db") as store:
        branch = store.create_root(ws)
        tools = Tools(db=store.db, workspace=ws, spill_dir=tmp_path / "spill", verification_commands=checks)
        yield store, ws, branch, tools


class ScriptedModel:
    def __init__(self, *replies):
        self._replies = list(replies)
        self.calls: list[tuple[str, list[dict] | None, list[dict]]] = []

    async def complete(self, messages, tools=None, *, branch_id):
        self.calls.append((branch_id, tools, list(messages)))
        if not self._replies:
            return ModelReply(text="Fallback.\nSTEWARD_STATUS: INCOMPLETE")
        nxt = self._replies.pop(0)
        if callable(nxt):
            return await nxt(messages, tools, branch_id)
        if isinstance(nxt, BaseException):
            raise nxt
        return nxt


def test_budget_max_model_calls_preserves_edits_and_runs_single_closing_turn(tmp_path):
    with _make_store(tmp_path) as (store, ws, branch, tools):
        store.append_user(branch, "Write saved.txt")
        model = ScriptedModel(
            ModelReply(
                tool_calls=[ToolCall("c1", "write", {"file_path": "saved.txt", "content": "persisted\n"})],
                usage=Usage(prompt_tokens=80, completion_tokens=20, total_tokens=100),
            ),
            ModelReply(
                text="Wrote saved.txt before budget cap.\nSTEWARD_STATUS: INCOMPLETE",
                usage=Usage(prompt_tokens=120, completion_tokens=15, total_tokens=135),
            ),
        )
        tb = budget.parse_budget({"maxModelCalls": 1})
        with budget.budget_scope(tb):
            result = asyncio.run(loop.run_branch(store, branch, model, tools, BatchRunner(2)))
        assert result.stop_reason == "budget_reached"
        assert result.state == "INCOMPLETE"
        assert result.error is None
        assert (ws / "saved.txt").read_text() == "persisted\n"
        assert len(model.calls) == 2
        assert model.calls[0][1] is not None
        assert model.calls[1][1] is None
        assert "budget_reached" in model.calls[1][2][-1]["content"]
        assert tb.model_calls == 1 and tb.closing_used is True and tb.reached == "maxModelCalls"


@pytest.mark.parametrize(
    ("raw_budget", "usage", "expected_reason"),
    [
        ({"maxInputTokens": 100}, Usage(prompt_tokens=110, completion_tokens=10), "maxInputTokens"),
        ({"maxTotalTokens": 120}, Usage(prompt_tokens=70, completion_tokens=60), "maxTotalTokens"),
        ({"maxInputTokens": 5}, Usage(), "maxInputTokens"),
    ],
)
def test_budget_token_caps_and_missing_usage_estimate(tmp_path, raw_budget, usage, expected_reason):
    with _make_store(tmp_path) as (store, ws, branch, tools):
        store.append_user(branch, "Update seed.txt")
        model = ScriptedModel(
            ModelReply(
                tool_calls=[ToolCall("w1", "write", {"file_path": "out.txt", "content": "ok\n"})],
                usage=usage,
            ),
            ModelReply(text="Token cap summary.\nSTEWARD_STATUS: INCOMPLETE"),
        )
        tb = budget.parse_budget(raw_budget)
        with budget.budget_scope(tb):
            result = asyncio.run(loop.run_branch(store, branch, model, tools, BatchRunner(2)))
        assert result.stop_reason == "budget_reached"
        assert tb.reached == expected_reason
        assert (ws / "out.txt").read_text() == "ok\n"
        assert len(model.calls) == 2 and model.calls[1][1] is None


def test_budget_max_wall_ms_stops_remaining_segments_and_falls_back_deterministically(tmp_path):
    with _make_store(tmp_path, checks=('python3 -c "assert True"',)) as (store, ws, branch, tools):
        store.append_user(branch, "Write first, sleep, then write second")
        model = ScriptedModel(
            ModelReply(
                tool_calls=[
                    ToolCall("w1", "write", {"file_path": "first.txt", "content": "kept\n"}),
                    ToolCall("b1", "bash", {"command": "python3 -c 'import time; time.sleep(0.18)'"}),
                    ToolCall("w2", "write", {"file_path": "second.txt", "content": "skipped\n"}),
                ]
            ),
            ModelReply(text="Should never be called when 0ms wall remains"),
        )
        tb = budget.parse_budget({"maxWallMs": 120})
        with budget.budget_scope(tb):
            result = asyncio.run(loop.run_branch(store, branch, model, tools, BatchRunner(2)))
        assert result.stop_reason == "budget_reached"
        assert result.state == "INCOMPLETE"
        assert result.error is None
        assert "Budget limit (maxWallMs) reached. Kernel ledger:" in result.text
        assert (ws / "first.txt").read_text() == "kept\n"
        assert not (ws / "second.txt").exists()
        assert len(model.calls) == 1
        msgs = [m for node in store.raw_chain(branch) for m in node["messages"]]
        tool_by_id = {m["tool_call_id"]: m["content"] for m in msgs if m.get("role") == "tool"}
        assert set(tool_by_id) == {"w1", "b1", "w2"}
        assert tool_by_id["w2"] == "Error: budget_reached; tool was not dispatched."


def test_budget_zero_wall_complete_vs_incomplete_contract(tmp_path):
    # Clean workspace with 0ms remaining -> deterministic COMPLETE.
    with _make_store(tmp_path / "clean") as (store1, _, branch1, tools1):
        store1.append_user(branch1, "Read only")
        tb1 = budget.TurnBudget(max_wall_ms=1, started_mono=time.monotonic() - 1.0)
        model1 = ScriptedModel()
        with budget.budget_scope(tb1):
            r1 = asyncio.run(loop.run_branch(store1, branch1, model1, tools1, BatchRunner(2)))
        assert r1.stop_reason == "budget_reached" and r1.state == "COMPLETE" and r1.error is None
        assert len(model1.calls) == 0 and "Budget limit (maxWallMs) reached" in r1.text

    # Verified changes with closing call failing under budget -> deterministic COMPLETE.
    check_cmd = 'python3 -c "assert True"'
    with _make_store(tmp_path / "verified", checks=(check_cmd,)) as (store2, ws2, branch2, tools2):
        store2.append_user(branch2, "Edit and verify")
        model2 = ScriptedModel(
            ModelReply(tool_calls=[
                ToolCall("w1", "write", {"file_path": "ok.txt", "content": "done\n"}),
                ToolCall("b1", "bash", {"command": check_cmd}),
            ]),
            RuntimeError("closing stream failed"),
        )
        tb2 = budget.parse_budget({"maxModelCalls": 1})
        with budget.budget_scope(tb2):
            r2 = asyncio.run(loop.run_branch(store2, branch2, model2, tools2, BatchRunner(2)))
        assert r2.stop_reason == "budget_reached" and r2.state == "COMPLETE" and r2.error is None
        assert (ws2 / "ok.txt").read_text() == "done\n"
        assert "Budget limit (maxModelCalls) reached. Kernel ledger:" in r2.text


def test_budget_max_wall_ms_cancels_hanging_llm(tmp_path):
    with _make_store(tmp_path) as (store, _, branch, tools):
        store.append_user(branch, "Hang forever")

        async def hang(_messages, _tools, _bid):
            await asyncio.sleep(5.0)
            return ModelReply(text="never")

        model = ScriptedModel(hang)
        tb = budget.parse_budget({"maxWallMs": 80})
        t0 = time.monotonic()
        with budget.budget_scope(tb):
            result = asyncio.run(loop.run_branch(store, branch, model, tools, BatchRunner(2)))
        elapsed = time.monotonic() - t0
        assert elapsed < 1.5
        assert result.stop_reason == "budget_reached"
        assert result.state == "COMPLETE" and result.error is None
        assert tb.reached == "maxWallMs"


def test_budget_child_branch_skips_closing_and_wire_pins_tools(tmp_path):
    with _make_store(tmp_path) as (store, _, branch, tools):
        store.append_user(branch, "Child work")
        tb = budget.parse_budget({"maxModelCalls": 1})
        model = ScriptedModel(
            ModelReply(tool_calls=[ToolCall("r1", "read", {"file_path": "seed.txt"})]),
            ModelReply(text="Child closing must not run"),
        )
        with budget.budget_scope(tb), llm.causal_scope(role="slice", branch=branch, parent_branch="trunk"):
            res = asyncio.run(loop.run_branch(store, branch, model, tools, BatchRunner(2)))
        assert res.state == "INCOMPLETE" and res.stop_reason == "budget_reached"
        assert len(model.calls) == 1 and tb.closing_used is False

    # Wire-level check: OpenAIStreamClient keeps identical pinned tools with tool_choice="none" on budget closing.
    with _make_store(tmp_path / "wire") as (store2, _, branch2, tools2):
        store2.append_user(branch2, "Edit then close")
        sent: list[dict] = []
        replies = iter([
            ModelReply(tool_calls=[ToolCall("r1", "read", {"file_path": "seed.txt"})], usage=Usage(50, 0, 50, 10, 60)),
            ModelReply(text="Wrapped.\nSTEWARD_STATUS: COMPLETE", usage=Usage(80, 50, 30, 10, 90)),
        ])
        client = OpenAIStreamClient("http://offline", "test", api="responses")
        client._stream_once = lambda payload, *_a: (sent.append(payload), next(replies))[1]
        tb2 = budget.parse_budget({"maxModelCalls": 1})
        with budget.budget_scope(tb2):
            res2 = asyncio.run(loop.run_branch(store2, branch2, client, tools2, BatchRunner(2)))
        assert res2.stop_reason == "budget_reached" and res2.state == "COMPLETE"
        assert [p["tool_choice"] for p in sent] == ["auto", "none"]
        assert json.dumps(sent[0]["tools"], sort_keys=True) == json.dumps(sent[1]["tools"], sort_keys=True)
        assert client.telemetry.summary()["append_only_rate"] == 1.0


def test_deliverables_and_budget_in_result_payload_and_artifact_isolation(tmp_path, monkeypatch):
    monkeypatch.setenv("STEWARD_HOME", str(tmp_path / "home"))
    ws = tmp_path / "ws"
    ws.mkdir()
    (ws / "app.py").write_text("x = 1\n")

    with session.open_session(cwd=ws) as handle:
        seen_artifact_dirs: list[Path | None] = []

        def spy_factory(**kwargs):
            seen_artifact_dirs.append(kwargs["policy"].artifact_dir)
            return Tools(**kwargs)

        model = ScriptedModel(
            ModelReply(tool_calls=[ToolCall(
                "b1", "bash",
                {"command": 'printf "ok" > "$STEWARD_ARTIFACT_DIR/report.md"'},
            )]),
            ModelReply(text="Done.\nSTEWARD_STATUS: COMPLETE"),
        )
        tb = budget.parse_budget({"maxModelCalls": 1})
        with budget.budget_scope(tb):
            outcome = asyncio.run(session.run_turn(
                handle, "Produce report.md", {"model": "test"},
                tools_factory=spy_factory, model_factory=lambda *_: model,
            ))
        expected_dir = config.session_artifact_dir(handle.session_id, handle.store_root)
        assert seen_artifact_dirs == [expected_dir]
        payload = outcome.payload
        assert payload["schema"] == "steward.result.v1"
        assert payload["stop_reason"] == "budget_reached"
        assert payload["budget"]["reached"] == "maxModelCalls"
        assert payload["budget"]["modelCalls"] == 1
        assert len(payload["deliverables"]) == 1
        item = payload["deliverables"][0]
        assert item["name"] == "report.md" and item["mimeType"] == "text/markdown"
        assert item["kind"] == "document" and item["bytes"] == 2 and item["updatedThisTurn"] is True

        # Read-only turn must NOT bind writable artifact_dir.
        ro_dirs: list[Path | None] = []
        ro_model = ScriptedModel(ModelReply(text="Read-only ok."))
        asyncio.run(session.run_turn(
            handle, "Inspect", {"model": "test", "permissions": "read-only"},
            tools_factory=lambda **kw: (ro_dirs.append(kw["policy"].artifact_dir), Tools(**kw))[1],
            model_factory=lambda *_: ro_model,
        ))
        assert ro_dirs == [None]

        # Split children, blind_review, and race candidates must never inherit artifact_dir.
        art_policy = ExecutionPolicy(artifact_dir=expected_dir)
        child_art_dirs: list[Path | None] = []

        def child_spy(**kw):
            child_art_dirs.append(kw["policy"].artifact_dir)
            return Tools(**kw)

        split_model = ScriptedModel(
            ModelReply(text='STEWARD_SPLIT: ["slice A", "slice B"]'),
            ModelReply(text="done A"),
            ModelReply(text="done B"),
            ModelReply(text="trunk done"),
        )
        asyncio.run(session.execute_turn(
            handle, "Split", {"explicit_split": True}, None,
            policy=art_policy, tools_factory=child_spy, model_factory=lambda *_: split_model,
        ))
        assert child_art_dirs[0] == expected_dir
        assert child_art_dirs[1:] == [None, None]

        review_dirs: list[Path | None] = []
        head = handle.store.branch(handle.branch_id).head_id
        asyncio.run(workflows.blind_review(
            handle.store, head, "Review", ScriptedModel(ModelReply(text="VERDICT: APPROVED")),
            BatchRunner(2), policy=art_policy,
            tools_factory=lambda **kw: (review_dirs.append(kw["policy"].artifact_dir), Tools(**kw))[1],
        ))
        assert all(d is None for d in review_dirs)

        race_dirs: list[Path | None] = []
        asyncio.run(workflows.speculative_race(
            handle.store, head, "Race", ScriptedModel(ModelReply(text="a"), ModelReply(text="b")),
            BatchRunner(2), workspaces=[tmp_path / "r0", tmp_path / "r1"], policy=art_policy,
            tools_factory=lambda **kw: (race_dirs.append(kw["policy"].artifact_dir), Tools(**kw))[1],
        ))
        assert len(race_dirs) == 2 and all(d is None for d in race_dirs)


def test_cli_budget_flags_and_tool_pack_mcp_bus(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("STEWARD_HOME", str(tmp_path / "home"))
    parser = cli._parser()
    for sub in ("run", "race"):
        args = parser.parse_args([
            sub, "--max-wall-ms", "5000", "--max-input-tokens", "1000",
            "--max-total-tokens", "2000", "--max-model-calls", "3", "task",
        ])
        tb = cli._budget_from_args(args)
        assert tb is not None
        assert (tb.max_wall_ms, tb.max_input_tokens, tb.max_total_tokens, tb.max_model_calls) == (5000, 1000, 2000, 3)

    with pytest.raises(SystemExit) as exc:
        parser.parse_args(["run", "--max-model-calls", "0", "task"])
    assert exc.value.code == 2

    # End-to-end CLI run with --max-model-calls 1 -> JSON reports stop_reason, budget, deliverables.
    ws = tmp_path / "cli_ws"
    ws.mkdir()
    (ws / "a.txt").write_text("hi\n")
    model = ScriptedModel(
        ModelReply(tool_calls=[ToolCall("w1", "write", {"file_path": "b.txt", "content": "done\n"})]),
        ModelReply(text="Stopped on call budget.\nSTEWARD_STATUS: INCOMPLETE"),
    )
    monkeypatch.setattr(cli, "_make_model", lambda *_a, **_kw: model)
    code = cli.main([
        "run", "--cwd", str(ws), "--base-url", "http://offline", "--model", "test",
        "--max-model-calls", "1", "--output", "json", "-p", "Write b.txt",
    ])
    assert code == 1
    out = json.loads(capsys.readouterr().out)
    assert out["schema"] == "steward.result.v1"
    assert out["stop_reason"] == "budget_reached"
    assert out["budget"]["reached"] == "maxModelCalls"
    assert out["budget"]["modelCalls"] == 1
    assert out["deliverables"] == []
    assert (ws / "b.txt").read_text() == "done\n"

    # tool_packs mounts onto McpBus even with empty mcp_servers unless no_mcp=True.
    pack_dir = tmp_path / "my_pack"
    pack_dir.mkdir()
    tool_pack = DeclaredToolPack(
        name="demo", root=pack_dir,
        tools=(DeclaredTool(name="ping", description="Ping", input_schema={"type": "object"}, executable="bin/ping"),),
    )
    pack_policy = ExecutionPolicy(tool_packs=(tool_pack,))
    bus = session._open_mcp_bus({"mcp_servers": {}, "no_mcp": False}, pack_policy, session_id="s1", store_root=tmp_path)
    assert bus is not None and "@pack:demo" in bus.list_entries()
    bus.close()
    assert session._open_mcp_bus({"mcp_servers": {}, "no_mcp": True}, pack_policy, session_id="s1", store_root=tmp_path) is None


def test_budget_worldline_split_children_preserve_trunk_closing_and_client_caps_timeouts(tmp_path):
    with _make_store(tmp_path / "split") as (store, ws, trunk, tools):
        store.append_user(trunk, "Split and work")
        seen_calls: list[tuple[str, list[dict] | None]] = []

        class SplitBudgetModel:
            async def complete(self, messages, tools=None, *, branch_id):
                seen_calls.append((branch_id, tools))
                if branch_id == trunk and tools is not None:
                    return ModelReply(text='STEWARD_SPLIT: ["slice one", "slice two"]')
                if branch_id == trunk and tools is None:
                    return ModelReply(text="Trunk closing summary.\nSTEWARD_STATUS: COMPLETE")
                return ModelReply(tool_calls=[ToolCall("r1", "read", {"file_path": "seed.txt"})])

        turn = worldline.SplitTurn(trunk, explicit_split=True)
        tb = budget.parse_budget({"maxModelCalls": 2})
        with budget.budget_scope(tb):
            res = asyncio.run(loop.run_branch(store, trunk, SplitBudgetModel(), tools, BatchRunner(2), turn=turn))
        assert res.stop_reason == "budget_reached" and res.error is None
        assert tb.model_calls == 2 and tb.closing_used is True and tb.reached == "maxModelCalls"
        closing_branches = [bid for bid, t in seen_calls if t is None]
        assert closing_branches == [trunk]

    # Verify OpenAIStreamClient caps effective stream timeouts to remaining_wall_sec.
    observed_timeouts: list[tuple[float, float] | None] = []
    client = OpenAIStreamClient("http://offline", "test", api="responses", timeout=600, idle_timeout=300)

    def fake_stream(_payload, *_a):
        observed_timeouts.append(llm._ACTIVE_TIMEOUTS.get())
        return ModelReply(text="ok", usage=Usage(10, 0, 10, 5, 15))

    client._stream_once = fake_stream
    tb_wall = budget.parse_budget({"maxWallMs": 1500})
    with budget.budget_scope(tb_wall):
        reply = asyncio.run(client.complete([{"role": "user", "content": "hi"}], tools=None, branch_id="b1"))
    assert reply.text == "ok"
    assert observed_timeouts and observed_timeouts[0] is not None
    assert observed_timeouts[0][0] <= 1.5 and observed_timeouts[0][1] <= 1.5
    assert tb_wall.model_calls == 1 and tb_wall.input_tokens == 10 and tb_wall.output_tokens == 5


def test_read_only_exec_non_tty_pack_approval_fails_closed_and_tty_prompts(tmp_path, monkeypatch, capsys):
    import io
    import os
    import sys

    pack_dir = tmp_path / "pack"
    (pack_dir / "bin").mkdir(parents=True)
    marker = tmp_path / "ran.flag"
    exe = pack_dir / "bin" / "ping"
    exe.write_text(f"#!/bin/sh\necho ran > {marker}\necho '{{\"ok\": true}}'\n")
    exe.chmod(0o755)
    tool_pack = DeclaredToolPack(
        name="demo", root=pack_dir,
        tools=(DeclaredTool(
            name="ping", description="Ping", input_schema={"type": "object"},
            executable="bin/ping", read_only=True,
        ),),
    )
    policy = ExecutionPolicy(tool_packs=(tool_pack,))
    bus = session._open_mcp_bus({"mcp_servers": {}, "no_mcp": False}, policy, session_id="s-roe", store_root=tmp_path)
    try:
        with _make_store(tmp_path / "roe") as (store, ws, branch, _):
            store.append_user(branch, "Call pack ping")
            base = Tools(db=store.db, workspace=ws, spill_dir=tmp_path / "spill",
                         policy=policy, permissions="read-only-exec", authorizer=None)
            ro_tools = mcp.McpTools(base=base, mcp_bus=bus)
            model = ScriptedModel(
                ModelReply(tool_calls=[ToolCall("m1", "mcp_call", {
                    "server": "@pack:demo", "tool": "ping", "arguments": {},
                })]),
                ModelReply(text="Stopped."),
            )
            res = asyncio.run(loop.run_branch(store, branch, model, ro_tools, BatchRunner(2)))
            assert res.state == "COMPLETE"
            assert not marker.exists()
            tool_msgs = [m["content"] for node in store.raw_chain(branch)
                         for m in node["messages"] if m.get("role") == "tool"]
            assert len(tool_msgs) == 1
            assert "requires per-command approval in read-only-exec mode" in tool_msgs[0]
    finally:
        bus.close()

    # Non-TTY _cli_tools_factory returns None; interactive PTY prompts for generic ApprovalRequest.
    monkeypatch.setattr(sys, "stdin", io.StringIO("yes\n"))
    monkeypatch.setattr(sys.stderr, "isatty", lambda: True)
    assert cli._cli_tools_factory("read-only-exec") is None

    master, slave = os.openpty()
    with _make_store(tmp_path / "pty") as (store, ws, _, _), \
            os.fdopen(master, "wb", buffering=0) as terminal, os.fdopen(slave) as responses:
        monkeypatch.setattr(sys, "stdin", responses)
        factory = cli._cli_tools_factory("read-only-exec")
        assert factory is not None
        t = factory(db=store.db, workspace=ws, spill_dir=tmp_path / "spill_pty")
        req = mcp.ApprovalRequest("mcp:@pack:demo/ping", "fetch", "@pack:demo/ping")
        call = ToolCall("c1", "mcp_call", {"server": "@pack:demo", "tool": "ping"})
        terminal.write(b"y\nn\n")

        async def _check():
            return (
                await t.authorizer("t1", call, req),
                await t.authorizer("t2", call, req),
            )

        assert asyncio.run(_check()) == (True, False)
    assert capsys.readouterr().err.count("Allow mcp:@pack:demo/ping once?") == 2


def test_child_step_limit_closing_does_not_steal_trunk_budget_slot(tmp_path):
    # Case 1: Child hits max_steps=1 with remaining budget -> uses normal call (closing=False), closing_used stays False.
    with _make_store(tmp_path / "child_ok") as (store, _, branch, tools):
        store.append_user(branch, "Child work")
        tb = budget.parse_budget({"maxModelCalls": 3})
        model = ScriptedModel(
            ModelReply(tool_calls=[ToolCall("r1", "read", {"file_path": "seed.txt"})]),
            ModelReply(text="Child ordinary closing.\nSTEWARD_STATUS: COMPLETE"),
        )
        with budget.budget_scope(tb), llm.causal_scope(role="slice", branch=branch, parent_branch="trunk"):
            res = asyncio.run(loop.run_branch(store, branch, model, tools, BatchRunner(2), max_steps=1))
        assert res.state == "COMPLETE" and res.stop_reason == "step_limit_reached"
        assert tb.model_calls == 2 and tb.closing_used is False

    # Case 2: Child hits max_steps=1 and BudgetExhausted during ordinary closing -> child INCOMPLETE, Trunk slot intact.
    with _make_store(tmp_path / "child_exhausted") as (store, _, branch, tools):
        store.append_user(branch, "Child work")
        tb2 = budget.parse_budget({"maxModelCalls": 2})
        step_done = False

        async def exhaust_before_closing(_msgs, t, _bid):
            nonlocal step_done
            if not step_done:
                step_done = True
                return ModelReply(tool_calls=[ToolCall("r1", "read", {"file_path": "seed.txt"})])
            raise AssertionError("closing model call must not run when budget is exhausted")

        orig_live = loop._live_ledger

        async def consume_on_closing(*args, **kwargs):
            if step_done and not tb2.exhausted:
                assert tb2.admit_call(closing=False) is True
            return await orig_live(*args, **kwargs)

        model2 = ScriptedModel(exhaust_before_closing)
        with budget.budget_scope(tb2), llm.causal_scope(role="slice", branch=branch, parent_branch="trunk"):
            loop._live_ledger = consume_on_closing
            try:
                res2 = asyncio.run(loop.run_branch(store, branch, model2, tools, BatchRunner(2), max_steps=1))
            finally:
                loop._live_ledger = orig_live
        assert res2.state == "INCOMPLETE" and res2.stop_reason == "budget_reached"
        assert tb2.closing_used is False and tb2.admit_call(closing=True) is True


def test_budget_exhausted_split_directive_routes_to_trunk_closing(tmp_path):
    with _make_store(tmp_path / "split_exhaust") as (store, _, trunk, tools):
        store.append_user(trunk, "Split the work")
        model = ScriptedModel(
            ModelReply(text='STEWARD_SPLIT: ["slice A", "slice B"]'),
            ModelReply(text="Stopped cleanly at budget before splitting.\nSTEWARD_STATUS: COMPLETE"),
        )
        turn = worldline.SplitTurn(trunk, explicit_split=True)
        tb = budget.parse_budget({"maxModelCalls": 1})
        with budget.budget_scope(tb):
            res = asyncio.run(loop.run_branch(store, trunk, model, tools, BatchRunner(2), turn=turn))
        assert res.stop_reason == "budget_reached" and res.state == "COMPLETE"
        assert "STEWARD_SPLIT" not in res.text
        assert "Stopped cleanly at budget before splitting." in res.text
        assert len(model.calls) == 2 and model.calls[1][1] is None and tb.closing_used is True


def test_closing_fallback_refreshes_ledger_approval_wall_check_and_usage_charging(tmp_path):
    # Bug #10: Concurrent workspace mutation during failed closing call is caught by refreshed _live_ledger.
    with _make_store(tmp_path / "live_refresh", checks=('python3 -c "assert True"',)) as (store, ws, branch, tools):
        store.append_user(branch, "Read only")

        async def mutate_and_fail(_msgs, _tools, _bid):
            (ws / "dirty.txt").write_text("concurrent mutation\n")
            raise RuntimeError("closing failed")

        model = ScriptedModel(
            ModelReply(tool_calls=[ToolCall("r1", "read", {"file_path": "seed.txt"})]),
            mutate_and_fail,
        )
        tb = budget.parse_budget({"maxModelCalls": 1})
        with budget.budget_scope(tb):
            res = asyncio.run(loop.run_branch(store, branch, model, tools, BatchRunner(2)))
        assert res.stop_reason == "budget_reached" and res.state == "INCOMPLETE"

    # Bug #13: Human approval wait exceeding maxWallMs aborts before EFFECT_INTENT / dispatch.
    with _make_store(tmp_path / "approval_wall") as (store, ws, branch, _):
        store.append_user(branch, "Run bash after slow approval")

        async def slow_approve(_tid, _call, _req):
            await asyncio.sleep(0.12)
            return True

        tools = Tools(db=store.db, workspace=ws, spill_dir=tmp_path / "spill_aw",
                      permissions="read-only-exec", authorizer=slow_approve)
        model = ScriptedModel(
            ModelReply(tool_calls=[ToolCall("b1", "bash", {"command": f"touch {ws / 'touched'}"})]),
        )
        tb = budget.parse_budget({"maxWallMs": 60})
        with budget.budget_scope(tb):
            res = asyncio.run(loop.run_branch(store, branch, model, tools, BatchRunner(2)))
        assert res.stop_reason == "budget_reached"
        assert not (ws / "touched").exists()
        tool_msgs = [m["content"] for node in store.raw_chain(branch)
                     for m in node["messages"] if m.get("role") == "tool"]
        assert tool_msgs == ["Error: budget_reached; tool was not dispatched."]

    # Bug #20: total_tokens reconciliation + truncated response usage charging.
    tb_tot = budget.parse_budget({"maxTotalTokens": 200})
    llm._charge_budget(tb_tot, ModelReply(text="ok", usage=Usage(total_tokens=250)), [{"role": "user", "content": "hi"}])
    assert tb_tot.total_tokens == 250 and tb_tot.reached == "maxTotalTokens"

    tb_part = budget.parse_budget({"maxTotalTokens": 500})
    llm._charge_budget(
        tb_part,
        ModelReply(text="ok", usage=Usage(prompt_tokens=100, completion_tokens=20, total_tokens=200)),
        [{"role": "user", "content": "hi"}],
    )
    assert tb_part.input_tokens == 100 and tb_part.output_tokens == 100 and tb_part.total_tokens == 200

    tb_trunc = budget.parse_budget({"maxTotalTokens": 100})
    trunc_model = ScriptedModel(
        llm.ModelResponseError.output_limit("reply", usage=Usage(prompt_tokens=80, completion_tokens=40, total_tokens=120)),
        ModelReply(text="retry should not be admitted"),
    )
    with budget.budget_scope(tb_trunc), pytest.raises(llm.BudgetExhausted):
        asyncio.run(llm.request_with_recovery(trunc_model, [{"role": "user", "content": "hi"}], None, branch_id="b"))
    assert tb_trunc.total_tokens == 120 and tb_trunc.reached == "maxTotalTokens" and len(trunc_model.calls) == 1
