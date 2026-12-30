"""Phase 16 deterministic tests: xhigh stream resilience, worldline soft deadline, and pool failover."""
from __future__ import annotations

import asyncio
import json
from io import BytesIO
from types import SimpleNamespace

import pytest
from agent_runtime.batch import BatchRunner

from steward import acp, cli, config, context, llm, loop, session, tools as tools_mod, workflows, worldline
from steward.dag import Store
from steward.llm import ModelHTTPError, ModelReply, ModelTransportError, OpenAIStreamClient, ToolCall
from steward.tools import Tools


def _wire(obj) -> bytes:
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode()


def _sse_lines(delta: float, event: dict) -> list[tuple[float, bytes]]:
    return [(delta, b"data: " + _wire(event) + b"\n"), (0.0, b"\n")]


@pytest.mark.parametrize(
    ("effort", "expected_total", "expected_idle"),
    [
        (None, 900.0, 240.0),
        ("minimal", 900.0, 240.0),
        ("low", 900.0, 240.0),
        ("medium", 900.0, 240.0),
        ("high", 1500.0, 360.0),
        ("xhigh", 2400.0, 600.0),
        ("max", 2400.0, 600.0),
        ("ultra", 2400.0, 600.0),
    ],
)
def test_effort_tiered_stream_and_worldline_timeouts(effort, expected_total, expected_idle):
    client = OpenAIStreamClient("http://example.invalid", "test-model", reasoning_effort=effort)
    assert (client.timeout, client.idle_timeout) == (expected_total, expected_idle)
    assert worldline.default_worldline_timeout(effort) == expected_total


def test_with_effort_propagates_timeouts_into_socket_timeout(monkeypatch):
    base = OpenAIStreamClient("http://example.invalid", "test-model", reasoning_effort="medium")
    xhigh = base.with_effort("xhigh")
    assert (xhigh.timeout, xhigh.idle_timeout) == (2400.0, 600.0)
    assert (base.timeout, base.idle_timeout) == (900.0, 240.0)

    seen_timeouts: list[float] = []

    class FakeResp:
        status = 200
        headers = {"Content-Type": "application/json"}

        def read(self):
            return _wire({"choices": [{"message": {"content": "ok"}, "finish_reason": "stop"}]})

    class FakePool:
        def response(self, request, timeout):
            seen_timeouts.append(timeout)
            from contextlib import nullcontext
            return nullcontext(FakeResp())

        def close(self):
            pass

    monkeypatch.setattr(base, "_pool", FakePool())
    reply_med = asyncio.run(base.complete([{"role": "user", "content": "hi"}], branch_id="b1"))
    reply_xhigh = asyncio.run(xhigh.complete([{"role": "user", "content": "hi"}], branch_id="b2"))
    assert reply_med.text == "ok" and reply_xhigh.text == "ok"
    assert seen_timeouts == [240.0, 600.0]


def test_timeout_config_env_cli_and_acp_overrides(monkeypatch):
    cfg = {
        "default_profile": "p1",
        "timeout": 1111,
        "idle_timeout": 222,
        "worldline_timeout": 1333,
        "run_timeout": 2400,
        "profiles": {
            "p1": {"base_url": "http://127.0.0.1:8000/v1", "model": "m1"},
            "p2": {
                "base_url": "http://127.0.0.1:8000/v1",
                "model": "m2",
                "timeout": 1800,
                "idle_timeout": 420,
                "worldline_timeout": 1900,
            },
        },
    }
    r1 = config.resolve_profile(cfg, None, {})
    assert r1['run_timeout'] == 2400
    assert (r1["timeout"], r1["idle_timeout"], r1["worldline_timeout"]) == (1111.0, 222.0, 1333.0)

    r2 = config.resolve_profile(cfg, "p2", {})
    assert (r2["timeout"], r2["idle_timeout"], r2["worldline_timeout"]) == (1800.0, 420.0, 1900.0)

    monkeypatch.setenv("STEWARD_TIMEOUT", "1400")
    monkeypatch.setenv("STEWARD_IDLE_TIMEOUT", "350")
    monkeypatch.setenv("STEWARD_WORLDLINE_TIMEOUT", "2100")
    monkeypatch.setenv("STEWARD_RUN_TIMEOUT", "3100")
    monkeypatch.setenv("STEWARD_SOFT_FOLD_TOKENS", "330k")
    r_env = config.resolve_profile(cfg, None, {})
    assert (r_env['run_timeout'], r_env['soft_fold_tokens']) == (3100, 330_000)
    assert (r_env["timeout"], r_env["idle_timeout"], r_env["worldline_timeout"]) == (1400.0, 350.0, 2100.0)

    # CLI flags parse on both `run` and `acp`
    parser = cli._parser()
    run_args = parser.parse_args(["run", "--timeout", "1600", "--idle-timeout", "480", "--worldline-timeout", "2200", "go"])
    acp_args = parser.parse_args(["acp", "--timeout", "1700", "--idle-timeout", "500", "--worldline-timeout", "2300",
                                  "--run-timeout", "2700"])
    assert (run_args.timeout, run_args.idle_timeout, run_args.worldline_timeout) == (1600.0, 480.0, 2200.0)
    assert (acp_args.timeout, acp_args.idle_timeout, acp_args.worldline_timeout) == (1700.0, 500.0, 2300.0)
    leading = ["--timeout", "30", "--idle-timeout", "15", "--worldline-timeout", "60"]
    args = parser.parse_args([*leading, "run", "go"])
    assert (args.timeout, args.idle_timeout, args.worldline_timeout) == (30, 15, 60)
    assert parser.parse_args([*leading, "acp", "--timeout", "40"]).timeout == 40

    cfg["profiles"]["p1"]["models"] = {"m1": {}, "fast": {"timeout": 20, "idle_timeout": 5, "worldline_timeout": 90,
                                                         "run_timeout": 200, "soft_fold_tokens": "150k"}}
    monkeypatch.setattr(config, "load_config", lambda: cfg)
    args = parser.parse_args(['run', '--run-timeout', '150', '--fold-tokens', '800k', '--soft-fold-tokens', '400k', 'go'])
    resolved = cli._resolved_for_run(args)
    model = session.make_model(resolved, llm.Telemetry())
    assert (resolved['run_timeout'], model.hard_context_tokens, model.soft_fold_tokens) == (150, 776_000, 400_000)
    server = acp._Server(acp_args, lambda _: None)
    active = SimpleNamespace(resolved=r1, cli_api=None)
    for selector, expected in [("fast", (20, 5, 90, 200)), ("m1", (1700, 500, 2300, 2700)),
                               ("p2", (1800, 420, 1900, 2700)), ("p1/fast", (20, 5, 90, 200))]:
        server._switch_model(active, selector)
        assert tuple(active.resolved[key] for key in config.TIMEOUT_FIELDS) == expected
    assert active.resolved['soft_fold_tokens'] == 150_000

    # Explicit overrides propagate into OpenAIStreamClient & win over effort tiering
    r_cli = config.resolve_profile(cfg, "p2", {"timeout": 1600.0, "idle_timeout": 480.0, "worldline_timeout": 2200.0, "effort": "xhigh"})
    client = session.make_model(r_cli, llm.Telemetry())
    try:
        assert (client.timeout, client.idle_timeout) == (1600.0, 480.0)
        assert (client.with_effort("medium").timeout, client.with_effort("medium").idle_timeout) == (1600.0, 480.0)
    finally:
        client.close()


@pytest.mark.parametrize("next_status", [None, 503, 402])
def test_long_wait_timeout_caps_retries_at_one(monkeypatch, next_status):
    clock = [1000.0]

    def fake_monotonic():
        return clock[0]

    async def no_sleep(_):
        return None

    monkeypatch.setattr(llm.time, "monotonic", fake_monotonic)
    monkeypatch.setattr(llm.asyncio, "sleep", no_sleep)

    client = OpenAIStreamClient("http://localhost", "test-model", max_retries=5, retry_backoff=0.0)
    calls = 0

    def slow_stall(_payload):
        nonlocal calls
        calls += 1
        if calls > 1 and next_status:
            raise ModelHTTPError("busy", status=next_status, retryable=True)
        clock[0] += 180.0
        raise ModelTransportError("model stream stalled: no content activity", retryable=True, timed_out=True)

    client._stream_once = slow_stall
    with pytest.raises(ModelTransportError, match="busy" if next_status else "stalled"):
        asyncio.run(client.complete([{"role": "user", "content": "think hard"}], branch_id="b1"))
    # Initial attempt + at most 1 retry = 2 total attempts (never 6!)
    assert calls == 2


def test_responses_lifecycle_events_refresh_activity_while_keepalive_does_not(monkeypatch):
    clock = [0.0]
    monkeypatch.setattr(llm.time, "monotonic", lambda: clock[0])

    class SteppedStream:
        def __init__(self, steps):
            self._steps = iter(steps)

        def __iter__(self):
            return self

        def __next__(self):
            delta, raw = next(self._steps)
            clock[0] += delta
            return raw

    client = OpenAIStreamClient("http://example.invalid", "test-model", api="responses", timeout=100.0, idle_timeout=10.0)

    # Lifecycle events arriving every 6s (< 10s idle_timeout) keep the stream alive across 24s total.
    live_stream = SteppedStream([
        *_sse_lines(6.0, {"type": "response.created", "response": {"id": "r1"}}),
        *_sse_lines(6.0, {"type": "response.in_progress", "response": {"id": "r1"}}),
        *_sse_lines(6.0, {"type": "response.reasoning_summary_part.added", "part": {"type": "summary_text"}}),
        *_sse_lines(6.0, {"type": "response.content_part.added", "part": {"type": "output_text"}}),
        *_sse_lines(4.0, {"type": "response.output_text.delta", "delta": "done"}),
        *_sse_lines(1.0, {"type": "response.completed", "response": {"status": "completed", "output": []}}),
    ])
    reply = client._parse_responses_sse(live_stream, None)
    assert reply.text == "done"

    # Pure `: keepalive` comments do NOT refresh activity -> still fails past idle_timeout=10s.
    clock[0] = 0.0
    dead_stream = SteppedStream([
        (6.0, b": keepalive\n"),
        (6.0, b": keepalive\n"),
    ])
    with pytest.raises(ModelTransportError, match="stalled") as exc_info:
        client._parse_responses_sse(dead_stream, None)
    assert exc_info.value.timed_out is True


def test_encrypted_content_400_survives_folding_without_suppressing_new_items():
    client = OpenAIStreamClient("http://example.invalid", "test-model", api="responses")
    old_rs = {"type": "reasoning", "id": "rs_old", "summary": [], "encrypted_content": "pool_a_blob"}
    new_rs = {"type": "reasoning", "id": "rs_new", "summary": [], "encrypted_content": "pool_b_blob"}
    sent_inputs: list[list[dict]] = []

    def stream(payload):
        sent_inputs.append(payload["input"])
        if len(sent_inputs) == 1:
            raise ModelHTTPError("cannot decrypt encrypted_content rs_old", status=400, retryable=False)
        if len(sent_inputs) == 2:
            return client._parse_responses_json(_wire({
                "output": [new_rs, {"type": "message", "role": "assistant", "status": "completed",
                                    "content": [{"type": "output_text", "text": "step1 ok", "annotations": []}]}]
            }))
        return ModelReply(text="step2 ok")

    client._stream_once = stream
    msgs = [{"role": "user", "content": "start"}] * 10 + [
        {"role": "assistant", "content": "old reply", "response_model": "test-model", "response_items": [old_rs]},
        {"role": "user", "content": "continue"},
    ]
    r1 = asyncio.run(client.complete(msgs, branch_id="branch-a"))
    assert r1.text == "step1 ok"
    assert not r1.prefix_reproducible
    assert old_rs in sent_inputs[0]
    assert old_rs not in sent_inputs[1]

    # A fold replaces the old prefix but retains the rejected item in its hot tail.
    msgs2 = [
        {"role": "context", "content": "fold receipt"}, *msgs[-2:],
        {"role": "assistant", "content": "step1 ok", "response_model": "test-model", "response_items": r1.response_items},
        {"role": "user", "content": "next"},
    ]
    r2 = asyncio.run(client.complete(msgs2, branch_id="branch-a"))
    assert r2.text == "step2 ok"
    # Once persisted on the branch (and inherited by children), subsequent clean steps are prefix-reproducible.
    assert r2.prefix_reproducible
    assert len(sent_inputs) == 3
    assert old_rs not in sent_inputs[2]
    assert new_rs in sent_inputs[2]

    grown = msgs2 + [{"role": "user", "content": "more"}] * len(msgs)
    assert asyncio.run(client.complete(grown, branch_id="branch-a")).prefix_reproducible
    assert old_rs not in sent_inputs[-1] and new_rs in sent_inputs[-1]
    assert asyncio.run(client.complete(msgs2[-2:], branch_id="branch-a")).prefix_reproducible
    assert new_rs in sent_inputs[-1]

    r_other = asyncio.run(client.complete(msgs, branch_id="branch-b"))
    assert r_other.prefix_reproducible and old_rs in sent_inputs[-1]


@pytest.mark.parametrize("fork", ["handoff", "split", "probe", "race", "recon"])
def test_rejected_items_follow_branch_history(tmp_path, fork):
    ws = tmp_path / "repo"
    ws.mkdir()
    client = OpenAIStreamClient("http://example.invalid", "m", api="responses")
    model = client.with_effort("high")
    old = {"type": "reasoning", "encrypted_content": "old"}
    fresh = {"type": "reasoning", "encrypted_content": "fresh"}
    sent = []

    def stream(payload):
        sent.append((llm._ACTIVE_BRANCH.get(), payload["input"]))
        if len(sent) == 1:
            raise ModelHTTPError("cannot decrypt", status=400, retryable=False)
        return ModelReply(text="done")

    client._stream_once = stream
    with Store(tmp_path / "s.db") as store:
        trunk = store.create_root(ws)
        tree = store.tree_id(trunk)
        store.append_user(trunk, "task")
        store.append_node(trunk, [{"role": "assistant", "response_model": "m", "response_items": [old]}])
        asyncio.run(model.complete(store.projection(trunk), branch_id=trunk))
        node = store.append_node(trunk, [{"role": "assistant", "response_model": "m", "response_items": [fresh]}])
        tools = Tools(db=store.db, workspace=ws, tree_id=tree, spill_dir=tmp_path / "spill")
        runner = BatchRunner(2)
        if fork == "handoff":
            asyncio.run(context._fold_handoff(store, trunk, tree, model, store.projection(trunk)))
        elif fork in ("split", "probe"):
            turn = worldline.SplitTurn(trunk)
            coordinate = turn.coordinate if fork == "split" else turn.coordinate_probe
            asyncio.run(coordinate(store, model, tools, runner, [{"role": "assistant", "content": "fork"}],
                                   ["one", "two"], 20, None, None))
        else:
            asyncio.run(workflows.speculative_race(store, node, "task", model, runner,
                                                   workspaces=[tmp_path / "a", tmp_path / "b"],
                                                   recon_steps=int(fork == "recon")))
        assert len(sent[2:]) == {"handoff": 1, "recon": 3}.get(fork, 2)
        for child, items in sent[2:]:
            assert old not in items and fresh in items
            assert client._rejected_response_items[child] is not client._rejected_response_items[trunk]


def test_worldline_split_succeeds_on_subsequent_step_after_pool_switch(tmp_path):
    ws = tmp_path / "repo"
    ws.mkdir()
    (ws / "a.txt").write_text("hi\n")
    client = OpenAIStreamClient("http://example.invalid", "m", api="responses")
    old = {"type": "reasoning", "id": "rs_old", "summary": [], "encrypted_content": "pool_a"}
    fresh = {"type": "reasoning", "id": "rs_fresh", "summary": [], "encrypted_content": "pool_b"}
    trunk_inputs: list[list[dict]] = []
    child_inputs: list[list[dict]] = []

    def stream(payload):
        if llm._ACTIVE_BRANCH.get() != trunk:
            child_inputs.append(payload["input"])
            return ModelReply(text="slice ok")
        trunk_inputs.append(payload["input"])
        n = len(trunk_inputs)
        if n == 1:
            return client._parse_responses_json(_wire({"output": [
                old, {"type": "function_call", "call_id": "c1", "name": "read",
                      "arguments": json.dumps({"file_path": "a.txt"})}]}))
        if n == 2:
            raise ModelHTTPError("cannot decrypt encrypted_content", status=400, retryable=False)
        if n == 3:
            return client._parse_responses_json(_wire({"output": [
                fresh, {"type": "function_call", "call_id": "c2", "name": "glob",
                        "arguments": json.dumps({"pattern": "*"})}]}))
        if n == 4:
            return ModelReply(text='STEWARD_SPLIT: ["one", "two"]')
        return ModelReply(text="trunk done")

    client._stream_once = stream
    with Store(tmp_path / "s.db") as store:
        trunk = store.create_root(ws, "sys")
        store.append_user(trunk, "task")
        tools = Tools(db=store.db, workspace=ws, tree_id=store.tree_id(trunk), spill_dir=tmp_path / "spill")
        res = asyncio.run(loop.run_branch(
            store, trunk, client, tools, BatchRunner(2), turn=worldline.SplitTurn(trunk, explicit_split=True),
        ))
        assert (res.state, res.text, len(store.branches())) == ("COMPLETE", "trunk done", 3)
        split_input = trunk_inputs[3]
        assert old not in split_input and fresh in split_input
        assert len(child_inputs) == 2
        for ci in child_inputs:
            assert _wire(ci[:len(split_input)]) == _wire(split_input)


def test_static_api_key_redacted_from_http_error_and_telemetry(monkeypatch):
    key = "secret-test-api-key"
    client = OpenAIStreamClient("http://example.invalid", "m", api_key=key)
    response = BytesIO(f"invalid Bearer {key}".encode())
    response.status, response.headers = 401, {}
    monkeypatch.setattr(client._pool, "response", lambda *_: response)
    with pytest.raises(ModelHTTPError, match=r"Bearer \[redacted\]") as exc:
        asyncio.run(client.complete([]))
    assert key not in str(exc.value) and key not in client.telemetry.attempts[-1].error


def test_retry_after_honored_up_to_120s_decoupled_from_exponential_cap(monkeypatch):
    slept: list[float] = []

    async def record_sleep(delay):
        slept.append(delay)

    monkeypatch.setattr(llm.asyncio, "sleep", record_sleep)
    client = OpenAIStreamClient("http://example.invalid", "test-model", max_retries=5, retry_backoff=1.0, retry_max_backoff=16.0)
    errors = [
        ModelHTTPError("rate limited", status=429, retryable=True, retry_after=45.0),
        ModelHTTPError("rate limited", status=429, retryable=True, retry_after=300.0),
        ModelHTTPError("transient", status=503, retryable=True),
        ModelHTTPError("transient", status=503, retryable=True),
        ModelHTTPError("transient", status=503, retryable=True),
    ]

    def stream(_payload):
        if errors:
            raise errors.pop(0)
        return ModelReply(text="ok")

    client._stream_once = stream
    reply = asyncio.run(client.complete([{"role": "user", "content": "hi"}], branch_id="b1"))
    assert reply.text == "ok"
    # Explicit Retry-After honored (45s) and capped at 120s (300 -> 120), while exponential backoff caps at 16s.
    assert slept == [45.0, 120.0, 4.0, 8.0, 16.0]


@pytest.mark.parametrize(
    ("status", "body"),
    [
        (402, "payment required: quota exhausted"),
        (403, "error: insufficient_quota on upstream slot"),
        (429, "quota_exceeded for account"),
    ],
)
def test_loopback_gateway_quota_pool_retry_bounded_and_remote_fails_fast(monkeypatch, status, body):
    async def no_sleep(_):
        return None

    monkeypatch.setattr(llm.asyncio, "sleep", no_sleep)

    # Loopback gateway retries up to 2 times (succeeds on 3rd attempt).
    local = OpenAIStreamClient("http://127.0.0.1:8045/v1", "test-model", retry_backoff=0.1)
    attempts = 0

    def local_stream(_payload):
        nonlocal attempts
        attempts += 1
        if attempts <= 2:
            raise ModelHTTPError(f"model HTTP {status}: {body}", status=status, retryable=True)
        return ModelReply(text="switched account")

    local._stream_once = local_stream
    assert asyncio.run(local.complete([{"role": "user", "content": "hi"}], branch_id="b1")).text == "switched account"
    assert attempts == 3

    # Loopback gateway stops after 2 retries (3 total attempts) if quota stays exhausted.
    attempts = 0

    def always_exhausted(_payload):
        nonlocal attempts
        attempts += 1
        raise ModelHTTPError(f"model HTTP {status}: {body}", status=status, retryable=True)

    local._stream_once = always_exhausted
    with pytest.raises(ModelHTTPError):
        asyncio.run(local.complete([{"role": "user", "content": "hi"}], branch_id="b1"))
    assert attempts == 3

    # Remote non-loopback endpoint does NOT pool-retry quota errors (fails on attempt 1).
    remote = OpenAIStreamClient("https://api.example.invalid/v1", "test-model", retry_backoff=0.1)
    remote_attempts = 0

    def remote_stream(_payload):
        nonlocal remote_attempts
        remote_attempts += 1
        raise ModelHTTPError(f"model HTTP {status}: {body}", status=status, retryable=False)

    remote._stream_once = remote_stream
    with pytest.raises(ModelHTTPError):
        asyncio.run(remote.complete([{"role": "user", "content": "hi"}], branch_id="b1"))
    assert remote_attempts == 1


def test_trunk_time_budget_pauses_for_host_and_wraps_once(tmp_path, monkeypatch):
    ws = tmp_path / 'ws'
    ws.mkdir()
    clock = SimpleNamespace(now=100)
    monkeypatch.setattr(loop, 'time', SimpleNamespace(monotonic=lambda: clock.now, time=loop.time.time))
    ticks = iter([280, 285, 290, 292])  # Includes 100s waiting for the host during step one.
    requests = []

    async def complete(messages, tools, branch_id):
        requests.append(messages)
        if not tools:
            assert 'time_limit_approaching' in messages[-1]['content']
            return ModelReply(text='Done.\nSTEWARD_STATUS: COMPLETE')
        clock.now = next(ticks)
        return ModelReply(tool_calls=[ToolCall(str(clock.now), 'glob', {'pattern': str(clock.now)})])

    with Store(tmp_path / 's.db') as store:
        trunk = store.create_root(ws)
        store.append_user(trunk, 'inspect')
        tools = Tools(db=store.db, workspace=ws)

        def on_event(event):
            if event['type'] == 'tool.finished':
                tools.host_wait_seconds = 100

        result = asyncio.run(loop.run_branch(store, trunk, SimpleNamespace(complete=complete), tools, BatchRunner(1),
                                             run_timeout=100, on_event=on_event))
        assert (result.steps, result.state, result.error) == (4, 'COMPLETE', None)
        hint = {'role': 'context', 'content': context.BUDGET_WRAP_UP_HINT}
        assert [messages.count(hint) for messages in requests] == [0, 0, 1, 1, 1]


def test_tool_heartbeat_spans_only_the_running_segment(tmp_path, monkeypatch):
    monkeypatch.setattr(loop, 'HEARTBEAT_INTERVAL_SECONDS', 0.001)
    events = []
    pulse = asyncio.Event()

    def emit(event):
        if event['type'] == 'tool.heartbeat':
            events.append(event)
            if len(events) == 2:
                pulse.set()

    async def run(specs):
        await asyncio.wait_for(pulse.wait(), 1)
        return await BatchRunner(2).run(specs)

    async def exercise():
        with Store(tmp_path / 's.db') as store:
            branch = store.create_root(None)
            tools = Tools(db=store.db, workspace=None, tree_id=store.tree_id(branch))
            calls = [ToolCall('g', 'glob', {'pattern': '*'}), ToolCall('r', 'read', {'file_path': 'x'})]
            await loop._execute_segments(store, branch, tools.tree_id, tools, SimpleNamespace(run=run), calls, branch, emit)
            assert len(events) >= 2 and events[1]['elapsed_ms'] > events[0]['elapsed_ms'] > 0
            assert all(e['branch_id'] == branch and e['tools'] == ['glob', 'read'] for e in events)
            count = len(events)
            await asyncio.sleep(0.005)
            assert len(events) == count

    asyncio.run(exercise())


def test_soft_deadline_during_lease_renewal(tmp_path, monkeypatch):
    monkeypatch.setattr(loop, "EXPLORE_LEASE_STEPS", 1)
    clock = SimpleNamespace(monotonic=lambda: 0, time=loop.time.time)
    monkeypatch.setattr(loop, "time", clock)
    ws = tmp_path / "repo"
    ws.mkdir()

    class Model:
        async def complete(self, messages, tools=None, *, branch_id):
            if tools:
                return ModelReply(tool_calls=[ToolCall("g", "glob", {"pattern": "*"})])
            if "lease checkpoint" in messages[-1]["content"]:
                clock.monotonic = lambda: 10
                return ModelReply(text="Continue.\nSTEWARD_STATUS: RENEW")
            assert "time_limit_approaching" in messages[-1]["content"]
            return ModelReply(text="Done.\nSTEWARD_STATUS: COMPLETE")

    with Store(tmp_path / "s.db") as store:
        trunk = store.create_root(ws)
        store.append_user(trunk, "inspect")
        tools = Tools(db=store.db, workspace=ws, tree_id=store.tree_id(trunk), spill_dir=tmp_path / "spill")
        result = asyncio.run(loop.run_branch(store, trunk, Model(), tools, BatchRunner(1), soft_deadline=10))
        assert (result.steps, result.state, result.error) == (1, "COMPLETE", None)


def test_worldline_soft_closing_and_hard_timeout_admission(tmp_path, monkeypatch):
    monkeypatch.setenv("STEWARD_BASH_LOGIN", "0")
    # Expire the soft deadline after step one without changing asyncio's hard timeout clock.
    monkeypatch.setattr(worldline, "time", SimpleNamespace(monotonic=lambda: 0))
    ws = tmp_path / "repo"
    ws.mkdir()
    (ws / "base.txt").write_text("".join(f"line {i}\n" for i in range(1, 12)))
    db = tmp_path / "session.db"
    spill = tmp_path / "spill"
    with Store(db) as store:
        trunk = store.create_root(ws, "system")
        store.append_user(trunk, "Split task")
        tools = Tools(db=store.db, workspace=ws, tree_id=store.tree_id(trunk), spill_dir=spill)

        events: list[dict] = []

        def child_tools(**kwargs):
            name = kwargs["workspace"].name
            if name in ("w3", "w4"):
                kwargs["verification_commands"] = (f"test -s {name}",)
            return Tools(**kwargs)

        class TimeoutModel:
            async def complete(self, messages, tools=None, *, branch_id):
                if branch_id == trunk:
                    if any(e["type"] == "worldline.collapse" for e in events):
                        return ModelReply(text="trunk done")
                    return ModelReply(text='STEWARD_SPLIT: ["soft", "echo", "verified", "stale"]')
                name = store.branch(branch_id).workspace.name
                if tools is None:
                    assert "time_limit_approaching" in messages[-1]["content"]
                    if name == "w1":
                        return ModelReply(text="Done.\nSTEWARD_STATUS: COMPLETE")
                    await asyncio.Future()
                command = "echo ok" if name == "w2" else f"test -s {name}"
                calls = [ToolCall("w", "write", {"file_path": name, "content": "initial"}),
                         ToolCall("b", "bash", {"command": command})]
                if name == "w4":
                    calls.append(ToolCall("w2", "write", {"file_path": name, "content": "changed"}))
                return ModelReply(tool_calls=calls)

        turn = worldline.SplitTurn(trunk, explicit_split=True, timeout=0.6, child_tools=child_tools)
        outcome = asyncio.run(loop.run_branch(
            store, trunk, TimeoutModel(), tools, BatchRunner(2), turn=turn, on_event=events.append,
        ))
        assert outcome.state == "COMPLETE"
        collapse_msg = next(
            m["content"] for m in store.projection(trunk)
            if m["role"] == "context" and worldline.COLLAPSE_NOTE in m["content"]
        )
        assert any(e.get("slice") == 1 and e.get("state") == "COMPLETE" for e in events)
        assert "W1 Admitted: soft" in collapse_msg
        assert "W2 WITHHELD (INCOMPLETE" in collapse_msg and "'echo ok' exit=0 (on final snapshot)" in collapse_msg
        assert "W3 Admitted (timed out after verified local receipt)" in collapse_msg
        assert "W4 WITHHELD (INCOMPLETE" in collapse_msg and "'test -s w4' exit=0 (on earlier snapshot)" in collapse_msg
        assert "branch=" not in collapse_msg and "tree=" not in collapse_msg
        assert {p.name for p in ws.iterdir()} == {"base.txt", "w1", "w3"}


def test_bash_default_timeout_and_package_install_guidance(tmp_path):
    assert tools_mod.DEFAULT_BASH_TIMEOUT_MS == 300_000
    assert tools_mod.MAX_BASH_TIMEOUT_MS == 1_800_000
    ws = tmp_path / "ws"
    ws.mkdir()
    with Store(tmp_path / "s.db") as store:
        trunk = store.create_root(ws, "sys")
        t = Tools(db=store.db, workspace=ws, tree_id=store.tree_id(trunk), spill_dir=tmp_path / "spill")
        bash_def = next(d for d in t.definitions() if d["function"]["name"] == "bash")
        desc = bash_def["function"]["description"]
        timeout_prop = bash_def["function"]["parameters"]["properties"]["timeout_ms"]
        assert timeout_prop["default"] == 300_000
        for pkg in ("uv", "pip", "npm", "pnpm", "cargo"):
            assert pkg in desc
        inv = t._bash_invocation({"command": "echo ok"}, "t1")
        assert inv.spec.timeout == pytest.approx(300.0)


def test_mid_stream_drop_and_heavy_prompt_5xx_cap_retries_at_one(monkeypatch):
    clock = [1000.0]
    monkeypatch.setattr(llm.time, "monotonic", lambda: clock[0])

    async def no_sleep(_):
        return None

    monkeypatch.setattr(llm.asyncio, "sleep", no_sleep)

    # 1. Mid-reply SSE TLS drop (timed_out=False, ttft_ms set / >=30s) caps at 1 retry (2 attempts, never 6).
    client = OpenAIStreamClient("http://127.0.0.1:3425/v1", "auto/gpt-6.3-astra", api="responses", max_retries=5)
    calls = 0

    def mid_reply_drop(_payload):
        nonlocal calls
        calls += 1
        clock[0] += 45.0
        raise ModelTransportError(
            "provider error: neartoken: connection lost mid-reply (local error: tls: bad record MAC)",
            retryable=True,
            ttft_ms=1200.0,
            timed_out=False,
        )

    client._stream_once = mid_reply_drop
    with pytest.raises(ModelTransportError, match="bad record MAC"):
        asyncio.run(client.complete([{"role": "user", "content": "analyze"}], branch_id="b-mid"))
    assert calls == 2
    assert all(a.mid_stream is True for a in client.telemetry.attempts)

    # 2. Heavy context (>=64K gauge or >=256KB prompt) caps HTTP 502 retries at 1, while HTTP 429 still retries fully.
    heavy_client = OpenAIStreamClient("http://127.0.0.1:3425/v1", "auto/gpt-6.3-astra", max_retries=5)
    heavy_msg = [{"role": "user", "content": "x" * 270_000}]
    calls_502 = 0

    def gateway_502(_payload):
        nonlocal calls_502
        calls_502 += 1
        raise ModelHTTPError("model HTTP 502: Bad Gateway", status=502, retryable=True)

    heavy_client._stream_once = gateway_502
    with pytest.raises(ModelHTTPError, match="502"):
        asyncio.run(heavy_client.complete(heavy_msg, branch_id="b-heavy"))
    assert calls_502 == 2

    # Pre-execution HTTP 429 rate-limit (unbilled) on a heavy prompt still gets full retry budget.
    calls_429 = 0

    def rate_limited(_payload):
        nonlocal calls_429
        calls_429 += 1
        if calls_429 <= 4:
            raise ModelHTTPError("model HTTP 429: rate limited", status=429, retryable=True)
        return ModelReply(text="recovered after 429")

    heavy_client._stream_once = rate_limited
    reply = asyncio.run(heavy_client.complete(heavy_msg, branch_id="b-heavy-429"))
    assert reply.text == "recovered after 429"
    assert calls_429 == 5


def test_worldline_step_limit_verified_rescue_and_scope_guard(tmp_path, monkeypatch):
    monkeypatch.setenv("STEWARD_BASH_LOGIN", "0")
    ws = tmp_path / "repo"
    ws.mkdir()
    (ws / "base.txt").write_text("".join(f"line {i}\n" for i in range(1, 12)))
    with Store(tmp_path / "session.db") as store:
        trunk = store.create_root(ws, "system")
        store.append_user(trunk, "Split task with local slice checks")
        tools = Tools(db=store.db, workspace=ws, tree_id=store.tree_id(trunk), spill_dir=tmp_path / "spill")
        tasks = [
            "Rescued slice (kernel-rejected COMPLETE); own=+pkg; check=test -s pkg/w1.txt",
            "Rescued slice (explicit INCOMPLETE); own=+w2.txt; check=test -s w2.txt",
            "Stale check slice; own=+w3.txt; check=test -s w3.txt",
            "Out of scope slice; own=+w4.txt; check=test -s w4.txt",
            "No check slice; own=+w5.txt",
            "Failing check slice; own=+w6.txt; check=test -f missing.txt",
        ]
        child_steps: dict[str, int] = {}

        class StepLimitModel:
            async def complete(self, messages, tools=None, *, branch_id):
                if branch_id == trunk:
                    if any(worldline.COLLAPSE_NOTE in (m.get("content") or "") for m in messages):
                        return ModelReply(text="trunk done")
                    return ModelReply(text="STEWARD_SPLIT: " + json.dumps(tasks))
                name = store.branch(branch_id).workspace.name
                if tools is None:
                    assert "step_limit_reached" in messages[-1]["content"]
                    # W1 attempts COMPLETE after an unrelated non-zero command on the same tree
                    # (kernel forces INCOMPLETE), while W2 explicitly declares INCOMPLETE.
                    # Both are rescued via their passing `; check=` receipts on final snapshots.
                    if name == "w1":
                        return ModelReply(text="Core work done.\nSTEWARD_STATUS: COMPLETE")
                    return ModelReply(text="Ran out of steps.\nSTEWARD_STATUS: INCOMPLETE")
                n = child_steps.get(name, 0) + 1
                child_steps[name] = n
                if n < 6:
                    return ModelReply(tool_calls=[ToolCall(f"r{n}", "read", {"file_path": "base.txt", "offset": n, "limit": 1})])
                if name == "w1":
                    return ModelReply(tool_calls=[
                        ToolCall("w", "write", {"file_path": "pkg/w1.txt", "content": "verified\n"}),
                        ToolCall("c", "bash", {"command": "test -s pkg/w1.txt"}),
                        ToolCall("noise", "bash", {"command": "false"}),
                    ])
                if name == "w2":
                    return ModelReply(tool_calls=[
                        ToolCall("w", "write", {"file_path": "w2.txt", "content": "rescued\n"}),
                        ToolCall("c", "bash", {"command": "test -s w2.txt"}),
                    ])
                if name == "w3":
                    return ModelReply(tool_calls=[
                        ToolCall("w", "write", {"file_path": "w3.txt", "content": "v1\n"}),
                        ToolCall("c", "bash", {"command": "test -s w3.txt"}),
                        ToolCall("w2", "write", {"file_path": "w3.txt", "content": "v2\n"}),
                    ])
                if name == "w4":
                    return ModelReply(tool_calls=[
                        ToolCall("w", "write", {"file_path": "w4.txt", "content": "ok\n"}),
                        ToolCall("rogue", "write", {"file_path": "rogue.txt", "content": "oops\n"}),
                        ToolCall("c", "bash", {"command": "test -s w4.txt"}),
                    ])
                if name == "w5":
                    return ModelReply(tool_calls=[
                        ToolCall("w", "write", {"file_path": "w5.txt", "content": "unverified\n"}),
                        ToolCall("c", "bash", {"command": "echo ok"}),
                    ])
                return ModelReply(tool_calls=[
                    ToolCall("w", "write", {"file_path": "w6.txt", "content": "failed\n"}),
                    ToolCall("c", "bash", {"command": "test -f missing.txt"}),
                ])

        turn = worldline.SplitTurn(trunk, explicit_split=True, max_worldlines=6)
        # max_steps=43 -> step 1 leaves remaining=42 -> (42 - 6) // 6 = 6 steps per slice.
        outcome = asyncio.run(loop.run_branch(
            store, trunk, StepLimitModel(), tools, BatchRunner(2), max_steps=43, turn=turn,
        ))
        assert outcome.state == "COMPLETE", outcome.error
        collapse_msg = next(
            m["content"] for m in store.projection(trunk)
            if m["role"] == "context" and worldline.COLLAPSE_NOTE in m["content"]
        )
        assert "W1 Admitted (step limit reached after verified local receipt)" in collapse_msg
        assert "W2 Admitted (step limit reached after verified local receipt)" in collapse_msg
        assert "W3 WITHHELD (INCOMPLETE" in collapse_msg and "on earlier snapshot" in collapse_msg
        assert "W4 WITHHELD (INCOMPLETE" in collapse_msg and "'rogue.txt'" in collapse_msg
        assert "W5 WITHHELD (INCOMPLETE" in collapse_msg
        assert "W6 WITHHELD (INCOMPLETE" in collapse_msg and "exit=1" in collapse_msg
        assert (ws / "pkg" / "w1.txt").read_text() == "verified\n"
        assert (ws / "w2.txt").read_text() == "rescued\n"
        assert not (ws / "w3.txt").exists()
        assert not (ws / "w4.txt").exists() and not (ws / "rogue.txt").exists()
        assert not (ws / "w5.txt").exists()
        assert not (ws / "w6.txt").exists()
