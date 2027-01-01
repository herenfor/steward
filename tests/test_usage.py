"""Per-request accounting: transport observations vs. session-owned JSONL files."""
import asyncio
import json
import os
import stat
import time
from concurrent.futures import ThreadPoolExecutor

import pytest

from steward import cli, config, session
from steward.llm import ModelReply, OpenAIStreamClient, RequestRecord, Telemetry, ToolCall, Usage, _ACTIVE_REQUEST


@pytest.fixture(autouse=True)
def home(tmp_path, monkeypatch):
    monkeypatch.setenv("STEWARD_HOME", str(tmp_path / "home"))


@pytest.fixture
def workspace(tmp_path):
    ws = tmp_path / "workspace"
    ws.mkdir()
    return ws


def rows_for(sid, cwd, window):
    rows = [json.loads(line) for line in config.session_usage_path(sid).read_text().splitlines()]
    assert rows
    assert len({row["request_id"] for row in rows}) == len(rows)
    for row in rows:
        assert row.keys() == {
            "schema", "ts_ms", "request_id", "session_id", "branch_id", "cwd", "model", "api",
            "service_tier", "reasoning_effort", "prompt_tokens", "uncached_tokens", "cached_tokens",
            "cache_write_tokens", "completion_tokens", "reasoning_tokens", "duration_ms", "context_window",
            "is_main_branch", "is_turn_start",
        }
        assert row["schema"] == "steward.usage.v1"
        assert row["session_id"] == sid and row["cwd"] == str(cwd)
        assert row["context_window"] == window
        assert row["request_id"] and row["ts_ms"] > 0 and row["duration_ms"] >= 0
    return rows


def test_append_usage_path_modes_sanitization_and_short_write(tmp_path, monkeypatch):
    # Don't resolve via config first: count opens during cold state setup too.
    path = tmp_path / "home/state/telemetry/usage/abc-1.jsonl"
    assert not path.parent.exists()
    real_open, real_write = os.open, os.write
    opens, writes = [], []

    def observe_open(path, flags, mode):
        opens.append((path, flags, mode))
        return real_open(path, flags, mode)

    def short_first_write(fd, data):
        writes.append(bytes(data))
        return real_write(fd, data[:3] if len(writes) == 1 else data)

    monkeypatch.setattr(os, "open", observe_open)
    monkeypatch.setattr(os, "write", short_first_write)
    config.append_usage("abc-1", {"nested": [{"Api_Key": "secret", "name": "résumé\n"}], "TOKEN": "secret"})
    config.append_usage("abc-1", {"n": 2})
    first = '{"nested":[{"name":"résumé\\n"}]}\n'.encode()
    second = b'{"n":2}\n'
    assert opens == [(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)] * 2
    assert writes == [first, first[3:], second]
    assert config.session_usage_path("abc-1") == path
    assert stat.S_IMODE(path.parent.stat().st_mode) == 0o700
    assert path.read_bytes() == first + second
    assert stat.S_IMODE(path.stat().st_mode) == 0o600


def test_append_usage_rejects_invalid_inputs(tmp_path):
    for sid in (None, "", "../escape", "a/b", "a" * 121):
        with pytest.raises(ValueError, match="invalid session id"):
            config.append_usage(sid, {})
    with pytest.raises(ValueError, match="JSON object"):
        config.append_usage("ok", [])
    assert not list(tmp_path.rglob("*.jsonl"))


@pytest.mark.parametrize(("payload", "expected"), [
    ({"cache_creation_input_tokens": 8}, 8), ({"cache_write_tokens": 7}, 7),
    ({"input_tokens_details": {"cache_creation_tokens": 6}}, 6),
    ({"prompt_tokens_details": {"cache_write_tokens": 5}}, 5),
    ({"input_tokens_details": 11, "cache_write_tokens": -1}, 0),
])
def test_cache_write_tokens(payload, expected):
    assert Usage.from_payload(payload).cache_write_tokens == expected


def test_observe_complete_record_outside_lock(monkeypatch):
    observed, request_ids = [], []

    def observe(record):
        # Don't assert in the callback: observer exceptions are intentionally ignored.
        if not telemetry._lock.locked():
            observed.append((record, telemetry.last_record(record.branch_id)))
        raise RuntimeError("observer failed")

    telemetry = Telemetry(on_record=observe)
    client = OpenAIStreamClient("http://offline", "configured", telemetry=telemetry)
    reply = ModelReply(text="ok", model="served", ttft_ms=1.25, usage=Usage(cache_write_tokens=17))

    def stream(payload):
        request_ids.append(_ACTIVE_REQUEST.get())
        return reply

    monkeypatch.setattr(client, "_stream_once", stream)
    before = int(time.time() * 1000)
    assert asyncio.run(client.complete([], branch_id="a")) is reply
    record, = telemetry.records
    assert observed == [(record, record)]
    assert request_ids == [record.request_id] and record.request_id
    assert before <= record.ts_ms <= int(time.time() * 1000)
    assert (record.model, record.ttft_ms, record.cache_write_tokens) == ("served", 1.25, 17)


def test_bare_transport_and_telemetry_do_not_touch_disk(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("HOME", str(tmp_path))
    client = OpenAIStreamClient("http://offline", "model")
    monkeypatch.setattr(client, "_stream_once", lambda payload: ModelReply(text="ok"))
    asyncio.run(client.complete([], branch_id="a"))
    Telemetry().observe("a", [], client.telemetry.records[0])
    assert not list(tmp_path.iterdir())


def test_sink_waits_for_first_main_record_and_ignores_io_failure(monkeypatch):
    rows = []
    monkeypatch.setattr(config, "append_usage", lambda sid, row, root: rows.append(row))
    emit = session.make_usage_sink("s", "/ws", {"model": "default"}, main_branch_id="main")
    side = RequestRecord("side", 1, 0, 1, 0, 0, 1)
    main = RequestRecord("main", 4, 1, 3, 2, 1.234567, 1)
    emit(side)
    with ThreadPoolExecutor(max_workers=4) as workers:
        list(workers.map(emit, [main] * 12))
    assert [row["is_turn_start"] for row in rows] == [False, True] + [False] * 11
    assert all(row["model"] == "default" and row["ts_ms"] > 0 for row in rows)
    assert rows[1]["duration_ms"] == 1.235

    def fail(*args):
        raise OSError("read-only ledger")

    monkeypatch.setattr(config, "append_usage", fail)
    emit(main)


def test_run_review_repair_fold_and_standalone_review(workspace, monkeypatch, capsys):
    # Two high-occupancy author calls: the verified write triggers a fold handoff.
    usage = Usage(300_010, 10, 300_000, 20, 300_030, 3, 9)
    replies = iter([
        ModelReply(text="Work log " * 500, usage=usage, tool_calls=[ToolCall(
            "write", "write", {"file_path": "app.txt", "content": "one"})]),
        ModelReply(usage=Usage(prompt_tokens=360_810), tool_calls=[ToolCall("check", "bash", {"command": "test -s app.txt"})]),
        ModelReply(text="SUMMARY: app.txt was written and checked"),
        ModelReply(text="Authored."), ModelReply(text="VERDICT: NEEDS_FIX\nUse two."),
        ModelReply(text="Repaired."),
    ])
    monkeypatch.setattr(OpenAIStreamClient, "_stream_once", lambda *args: next(replies))
    assert cli.main(["run", "write the app", "--review", "--cwd", str(workspace), "--base-url", "http://offline",
                     "--model", "author", "--effort", "high", "--service-tier", "flex", "--api", "chat",
                     "--fold-tokens", "475k", "--soft-fold-tokens", "360800", "--output", "json"]) == 0
    result = json.loads(capsys.readouterr().out)
    sid, main, review = result["session_id"], result["branch_id"], result["review"]["branch_id"]
    assert review and review != main
    rows = rows_for(sid, workspace, 475_000)
    assert [r["branch_id"] for r in rows] == [main, main, f"{main}:handoff", main, review, main]
    assert [r["is_main_branch"] for r in rows] == [True, True, False, True, False, True]
    assert [r["is_turn_start"] for r in rows] == [True] + [False] * 5
    assert [rows[0][k] for k in ("model", "reasoning_effort", "api", "service_tier", "prompt_tokens",
                                 "uncached_tokens", "cached_tokens", "cache_write_tokens",
                                 "completion_tokens", "reasoning_tokens")] == [
        "author", "high", "chat", "flex", 300_010, 300_000, 10, 9, 20, 3]
    live = config.read_live_state(sid)
    assert live.keys() == {"owner_pid", "owner_ns", "owner_token", "live_unrecorded", "live_steps",
                           "live_telemetry", "updated_ms", "host_id", "boot_id", "bridges", "process_groups"}
    assert live["live_telemetry"].keys() == {
        "calls", "attempts", "failed_attempts", "retries", "last_error", "prompt_tokens", "cached_tokens",
        "uncached_tokens", "cache_hit_rate", "append_only_rate", "completion_tokens", "reasoning_tokens",
        "service_tier", "in_flight",
    }

    # An older entry may lack workspace (use the branch) or sid (no ledger).
    monkeypatch.setattr(OpenAIStreamClient, "_stream_once", lambda *args: ModelReply(text="VERDICT: APPROVED"))
    resolved = {"base_url": "http://offline", "model": "reviewer", "fold_tokens": 475_000}
    with session.open_existing(cwd=workspace) as handle:
        entry = dict(handle.entry)
        del entry["workspace"]
        verdict = asyncio.run(session.review_in_store(handle.store, main, entry, resolved))
        del entry["session_id"]
        assert asyncio.run(session.review_in_store(handle.store, main, entry, resolved)).verdict == "APPROVED"
    *previous, standalone = rows_for(sid, workspace, 475_000)
    assert previous == rows
    assert standalone["branch_id"] == verdict.branch_id
    assert not standalone["is_main_branch"] and standalone["is_turn_start"]
    assert list(config.usage_dir().iterdir()) == [config.session_usage_path(sid)]


def test_race_reports_recon_and_both_candidates_as_side_branches(workspace, monkeypatch):
    monkeypatch.setattr(OpenAIStreamClient, "_stream_once", lambda *args: ModelReply(text="No edits."))
    with session.open_session(cwd=workspace) as handle:
        outcome = asyncio.run(session.run_race(handle, "inspect", {"model": "m", "base_url": "http://offline"},
                                              strategies=["a", "b"], recon_steps=1))
        rows = rows_for(handle.session_id, workspace, None)
    assert rows[0]["branch_id"] == outcome.recon_branch
    assert {r["branch_id"] for r in rows[1:]} == {c["branch_id"] for c in outcome.candidates}
    assert [r["is_turn_start"] for r in rows] == [True, False, False]
    assert not any(r["is_main_branch"] for r in rows)


def test_repl_binds_current_configuration_per_turn(workspace, monkeypatch):
    inputs = iter(["inspect", "/model new-model", "/effort high", "follow up", "/exit"])
    monkeypatch.setattr("builtins.input", lambda _: next(inputs))
    replies = iter([ModelReply(tool_calls=[ToolCall("files", "glob", {"pattern": "*"})], usage=Usage(prompt_tokens=7)),
                    ModelReply(text="done", usage=Usage(prompt_tokens=9)),
                    ModelReply(text="done again", usage=Usage(prompt_tokens=5))])
    ledgers = []

    def stream(client, *args):
        ledgers.append(client.telemetry)
        return next(replies)

    monkeypatch.setattr(OpenAIStreamClient, "_stream_once", stream)
    args = cli._parser().parse_args(["--cwd", str(workspace), "--base-url", "http://offline", "--model", "old",
                                     "--effort", "low", "--fold-tokens", "64k"])
    assert cli._cmd_repl(args) == 0
    entry = config.lookup_session(workspace)
    rows = rows_for(entry["session_id"], workspace, 64_000)
    assert [r["is_turn_start"] for r in rows] == [True, False, True]
    assert all(r["is_main_branch"] and r["branch_id"] == entry["branch_id"] for r in rows)
    assert [(r["model"], r["reasoning_effort"]) for r in rows] == [("old", "low")] * 2 + [("new-model", "high")]
    assert all(t.on_record is None for t in ledgers)
    assert [(r['telemetry']['calls'], r['telemetry']['prompt_tokens']) for r in config.read_runs()] == [(2, 16), (1, 5)]


def test_usage_store_override_pinning_and_model_canonicalization(tmp_path, monkeypatch):
    identity = tmp_path / "identity"
    hot = tmp_path / "hot"
    monkeypatch.setenv("STEWARD_HOME", str(identity))
    monkeypatch.setenv("STEWARD_STORE_DIR", str(hot))

    sink = session.make_usage_sink("mir-1", "/ws", {"model": "auto/gpt-6.3-astra", "fold_tokens": 200_000},
                                   main_branch_id="b1", store_root=hot)
    # Changing env after sink creation must not switch telemetry or store domains.
    monkeypatch.setenv("STEWARD_HOME", str(tmp_path / "other-identity"))
    monkeypatch.setenv("STEWARD_STORE_DIR", str(tmp_path / "other-hot"))
    rec = RequestRecord(
        branch_id="b1", prompt_tokens=100, cached_tokens=80, uncached_tokens=20, completion_tokens=10,
        elapsed_ms=12.5, attempts=1, finish_reason="stop", text_chars=2, tool_calls=0,
        reasoning_chars=0, reasoning_effort="max", reasoning_tokens=5, api="responses",
        service_tier="default", request_id="req-mir-1", ts_ms=1700000000000, model="auto/gpt-6.3-astra",
    )
    sink(rec)

    canonical = identity / "state/telemetry/usage/mir-1.jsonl"
    assert canonical.is_file()
    assert not (hot / "usage").exists() and not (hot / "telemetry").exists()
    assert stat.S_IMODE(canonical.parent.stat().st_mode) == 0o700
    assert stat.S_IMODE(canonical.stat().st_mode) == 0o600
    assert not (identity / "state/sessions").exists()
    assert not (tmp_path / "other-identity").exists()
    row = json.loads(canonical.read_text())
    assert row["model"] == "gpt-6.3-astra"


def test_telemetry_toggle_off_on_cli_errors_timings_clear_and_migration(workspace, tmp_path, monkeypatch, capsys):
    from steward import telemetry as tel_mod
    from steward.llm import AttemptRecord

    state_root = tmp_path / "home/state"
    # 1. Seed pre-v2.15 legacy runs.jsonl and usage/*.jsonl and verify lossless migration
    (state_root / "usage").mkdir(parents=True, exist_ok=True)
    (state_root / "runs.jsonl").write_text('{"session_id":"old-1","state":"COMPLETE","steps":2,"telemetry":{"prompt_tokens":50,"cached_tokens":40,"completion_tokens":10}}\n')
    (state_root / "usage/old-1.jsonl").write_text('{"schema":"steward.usage.v1","request_id":"r-old","prompt_tokens":50}\n')

    assert cli.main(["telemetry", "migrate", "--output", "json"]) == 0
    mig = json.loads(capsys.readouterr().out)
    assert mig["migrated_runs"] is True and mig["migrated_usage_files"] == 1
    assert not (state_root / "runs.jsonl").exists() and not (state_root / "usage").exists()
    assert (state_root / "telemetry/runs.jsonl").is_file()
    assert (state_root / "telemetry/usage/old-1.jsonl").is_file()

    # 2. Disable telemetry persistently via CLI -> zero new usage/runs/errors written during a turn
    assert cli.main(["telemetry", "off", "--output", "json"]) == 0
    off_rep = json.loads(capsys.readouterr().out)
    assert off_rep["enabled"] is False and off_rep["source"] == "config"
    assert cli.main(["telemetry", "clear", "--yes", "--output", "json"]) == 0
    clr = json.loads(capsys.readouterr().out)
    assert clr["removed_files"] == 2

    monkeypatch.setattr(OpenAIStreamClient, "_stream_once", lambda *_: ModelReply(
        text="done", usage=Usage(prompt_tokens=20, completion_tokens=5)))
    assert cli.main(["run", "quiet task", "--cwd", str(workspace), "--base-url", "http://offline",
                     "--model", "m", "--output", "json"]) == 0
    run_out = json.loads(capsys.readouterr().out)
    assert not (state_root / "telemetry/runs.jsonl").exists()
    assert not list((state_root / "telemetry/usage").glob("*.jsonl"))
    assert config.read_live_state(run_out["session_id"])["live_unrecorded"] is False

    # 3. Re-enable and verify sub-phase timings + diagnostic error recording
    assert cli.main(["telemetry", "on", "--output", "json"]) == 0
    capsys.readouterr()
    attempts = [0]

    def flaky_stream(client, *args):
        attempts[0] += 1
        if attempts[0] == 1:
            client.telemetry.observe_attempt(AttemptRecord(
                branch_id="main", attempt=1, ok=False, elapsed_ms=15.0,
                http_status=502, error_type="ModelHTTPError", error="upstream 502", retryable=True))
        if attempts[0] == 1:
            return ModelReply(usage=Usage(prompt_tokens=30, completion_tokens=4),
                              tool_calls=[ToolCall("c1", "bash", {"command": "true"})])
        return ModelReply(text="ok", usage=Usage(prompt_tokens=40, cached_tokens=30, completion_tokens=6))

    monkeypatch.setattr(OpenAIStreamClient, "_stream_once", flaky_stream)
    assert cli.main(["run", "timed task", "--cwd", str(workspace), "--base-url", "http://offline",
                     "--model", "m", "--output", "json"]) == 0
    capsys.readouterr()
    last_run = tel_mod.read_runs()[-1]
    assert last_run["timings_ms"]["tool_exec_ms"] >= 0 and last_run["timings_ms"]["snapshot_ms"] > 0
    assert cli.main(["telemetry", "errors", "--limit", "5", "--output", "json"]) == 0
    err_rep = json.loads(capsys.readouterr().out)
    assert err_rep["count"] == 1 and err_rep["errors"][0]["http_status"] == 502
