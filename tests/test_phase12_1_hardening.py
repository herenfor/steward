"""Phase 12.1 field-hardening regressions: active-turn KV cache, diskless snapshot_root, pure mount notes."""
import asyncio
from copy import deepcopy
import json

import pytest

from agent_runtime.batch import BatchRunner
from steward import context, loop, packs, snapshots, workflows, worldline
from steward.dag import Store
from steward.llm import ModelReply, OpenAIStreamClient, RequestRecord, ToolCall, _ACTIVE_BRANCH
from steward.paths import ReadMount
from steward.tools import DEFAULT_SYSTEM_PROMPT, Tools
from test_acp import server, workspace  # noqa: F401 - pytest fixture


def _run(coro):
    return asyncio.run(coro)


class _WireModel(OpenAIStreamClient):
    """Offline active_turn Chat client recording every wire payload."""

    def __init__(self, *outcomes, reasoning_mode="active_turn", soft_fold=None, hard_fold=None):
        super().__init__("http://offline", "test", api="chat", reasoning_mode=reasoning_mode)
        self._outcomes = iter(outcomes)
        self.payloads: list[tuple[str | None, dict]] = []
        self._soft_fold = soft_fold
        self._hard_fold = hard_fold

    @property
    def soft_fold_tokens(self):
        return self._soft_fold if self._soft_fold is not None else super().soft_fold_tokens

    @property
    def hard_context_tokens(self):
        return self._hard_fold if self._hard_fold is not None else super().hard_context_tokens

    def _stream_once(self, payload):
        self.payloads.append((_ACTIVE_BRANCH.get(), deepcopy(payload)))
        outcome = next(self._outcomes)
        return outcome(self, payload) if callable(outcome) else outcome


def _truncated(content="partial", *, with_tool=False):
    msg = {"content": content}
    if with_tool:
        msg["tool_calls"] = [{"index": 0, "id": "p", "function": {"name": "write", "arguments": '{"file_path":'}}]
    raw = json.dumps({"choices": [{"message": msg, "finish_reason": "length"}]}).encode()
    return lambda client, _payload: client._parse_nonstream(raw)


def _make_pack(tmp_path):
    root = tmp_path / "ref-pack"
    root.mkdir()
    (root / "pack.json").write_text(json.dumps({
        "schema": "steward.pack.v1", "name": "ref-pack", "version": "1", "index": "llms.txt",
    }))
    (root / "llms.txt").write_text("Guide index\n")
    return root


# ---------------------------------------------------------------------------
# Issue A: active_turn reasoning_content & KV cache preservation
# ---------------------------------------------------------------------------

def test_active_turn_unverified_correction_preserves_reasoning_and_prefix(tmp_path):
    ws = tmp_path / "ws"
    ws.mkdir()
    (ws / "app.py").write_text("x = 1\n")
    model = _WireModel(
        ModelReply(reasoning="inspect and update x",
                   tool_calls=[ToolCall("e1", "edit", {"file_path": "app.py", "old_string": "x = 1", "new_string": "x = 2"})]),
        ModelReply(text="All done.", reasoning="premature finish"),
        ModelReply(reasoning="run verification", tool_calls=[ToolCall("b1", "bash", {"command": "true"})]),
        ModelReply(text="Verified and done."),
    )
    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(ws)
        store.append_user(branch, "Update x to 2.")
        tools = Tools(db=store.db, workspace=ws, spill_dir=tmp_path / "spill", verification_commands=("true",))
        res = _run(loop.run_branch(store, branch, model, tools, BatchRunner(2), max_steps=6))
        assert res.state == "COMPLETE"

    # Payloads: [0]=step1, [1]=step2 (premature finish), [2]=correction retry, [3]=step3 (final).
    assert len(model.payloads) == 4
    pre_corr = model.payloads[1][1]["messages"]
    corr = model.payloads[2][1]["messages"]
    assert corr[:len(pre_corr)] == pre_corr
    assistant_e1 = next(m for m in corr if m.get("role") == "assistant" and m.get("tool_calls"))
    assert assistant_e1["reasoning_content"] == "inspect and update x"
    assert corr[-1]["role"] == "user" and "true" in corr[-1]["content"]
    assert model.telemetry.records[2].append_only is True
    assert model.telemetry.records[2].prefix_ratio == 1.0


def test_active_turn_output_limit_retry_preserves_reasoning_across_tool_closing_and_handoff(tmp_path):
    ws = tmp_path / "ws"
    ws.mkdir()
    (ws / "a.txt").write_text("hello\n" * 40)
    # 1) Tool step hits output_limit twice -> retry 1 & 2 preserve prior reasoning_content and wire prefix.
    # 2) Budget ends -> _closing_turn hits output_limit once -> retry STILL preserves prior reasoning_content.
    model = _WireModel(
        ModelReply(reasoning="step1-reason", tool_calls=[ToolCall("r1", "read", {"file_path": "a.txt"})]),
        _truncated("cut1", with_tool=True),
        _truncated("cut2", with_tool=True),
        ModelReply(reasoning="step2-reason", tool_calls=[ToolCall("r2", "read", {"file_path": "a.txt", "offset": 1, "limit": 5})]),
        _truncated("closing-cut"),
        ModelReply(text="Final report.\n\nSTEWARD_STATUS: COMPLETE"),
    )
    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(ws)
        store.append_user(branch, "Inspect a.txt.")
        tools = Tools(db=store.db, workspace=ws, spill_dir=tmp_path / "spill")
        res = _run(loop.run_branch(store, branch, model, tools, BatchRunner(2), max_steps=2))
        assert res.state == "COMPLETE"

    assert len(model.payloads) == 6
    s2_a0, s2_a1, s2_a2 = [model.payloads[i][1]["messages"] for i in (1, 2, 3)]
    assert s2_a1[:len(s2_a0)] == s2_a0
    assert s2_a2[:len(s2_a1)] == s2_a1
    for req in (s2_a0, s2_a1, s2_a2):
        a1 = next(m for m in req if m.get("role") == "assistant" and m.get("tool_calls"))
        assert a1["reasoning_content"] == "step1-reason"
    close_a0, close_a1 = model.payloads[4][1]["messages"], model.payloads[5][1]["messages"]
    assert close_a1[:len(close_a0)] == close_a0
    for req in (close_a0, close_a1):
        reasoned = [m.get("reasoning_content") for m in req if m.get("role") == "assistant" and m.get("tool_calls")]
        assert reasoned == ["step1-reason", "step2-reason"]

    # 3) post_step_fold :handoff hits output_limit once -> retry STILL preserves active-turn reasoning_content.
    hmodel = _WireModel(
        ModelReply(reasoning="fold-step-reason", tool_calls=[ToolCall("r1", "read", {"file_path": "a.txt"})]),
        _truncated("handoff-cut"),
        ModelReply(text="SUMMARY: Read a.txt."),
        soft_fold=50, hard_fold=5000,
    )
    with Store(tmp_path / "h.db") as store:
        branch = store.create_root(ws)
        store.append_user(branch, "Inspect a.txt.")
        tools = Tools(db=store.db, workspace=ws, spill_dir=tmp_path / "spill2")
        hmodel.telemetry.observe(branch, [{"role": "user", "content": "Inspect a.txt."}],
                                 RequestRecord(branch, 200, 0, 200, 0, 0, 1))
        step_res = _run(loop.step(store, branch, hmodel, tools, BatchRunner(2)))
        assert step_res.folded
    assert len(hmodel.payloads) == 3
    h0, h1 = hmodel.payloads[1][1]["messages"], hmodel.payloads[2][1]["messages"]
    assert h1[:len(h0)] == h0
    for req in (h0, h1):
        a1 = next(m for m in req if m.get("role") == "assistant" and m.get("tool_calls"))
        assert a1["reasoning_content"] == "fold-step-reason"


def test_active_turn_stale_claim_preserves_reasoning_while_steering_starts_user_turn(tmp_path):
    ws = tmp_path / "ws"
    ws.mkdir()
    (ws / "a.txt").write_text("v1\n")
    (ws / "b.txt").write_text("b1\n")
    model = _WireModel(
        ModelReply(reasoning="read-a-reason", tool_calls=[ToolCall("r1", "read", {"file_path": "a.txt"})]),
        ModelReply(reasoning="edit-b-reason",
                   tool_calls=[ToolCall("e1", "edit", {"file_path": "b.txt", "old_string": "b1", "new_string": "b2"})]),
        ModelReply(reasoning="recheck-reason", tool_calls=[ToolCall("r2", "read", {"file_path": "a.txt"})]),
        ModelReply(text="Handled steering."),
    )
    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(ws)
        store.append_user(branch, "Check a.txt.")
        tools = Tools(db=store.db, workspace=ws, spill_dir=tmp_path / "spill")
        _run(loop.step(store, branch, model, tools, BatchRunner(2)))
        store.record_claim(branch, "a.txt holds v1", ["a.txt"])
        # External change to a.txt is captured during the next edit to b.txt, queuing a Stale claim reminder.
        (ws / "a.txt").write_text("v2\n")
        _run(loop.step(store, branch, model, tools, BatchRunner(2)))
        _run(loop.step(store, branch, model, tools, BatchRunner(2)))

        # Stale claim must be stored as role="context", keeping prior reasoning_content intact.
        proj = store.projection(branch)
        stale_msg = next(m for m in proj if "Stale claim: a.txt holds v1" in str(m.get("content", "")))
        assert stale_msg["role"] == "context"
        req2, req3 = model.payloads[1][1]["messages"], model.payloads[2][1]["messages"]
        assert req3[:len(req2)] == req2
        reasoned = [m.get("reasoning_content") for m in req3 if m.get("role") == "assistant" and m.get("tool_calls")]
        assert reasoned == ["read-a-reason", "edit-b-reason"]
        assert model.telemetry.records[2].append_only is True

        # Genuine user steering still commits role="user" as a real turn boundary.
        store.enqueue_inbox(branch, "Now inspect b.txt instead.")
        _run(loop.step(store, branch, model, tools, BatchRunner(2)))
        steering_msg = next(m for m in store.projection(branch) if m.get("content") == "Now inspect b.txt instead.")
        assert steering_msg["role"] == "user"


# ---------------------------------------------------------------------------
# Issue B: diskless snapshot_root lexical normalization & zero live-disk reads
# ---------------------------------------------------------------------------

def test_diskless_snapshot_root_lexical_mapping_and_isolation(tmp_path):
    ws = tmp_path / "ws"
    (ws / "src").mkdir(parents=True)
    (ws / "src/a.py").write_text("TOKEN = 'snapshot_v1'\n")
    (ws / "root.txt").write_text("root_v1\n")
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "secret.txt").write_text("secret\n")
    mount_dir = tmp_path / "mount"
    mount_dir.mkdir()
    (mount_dir / "doc.md").write_text("mount doc\n")
    spill = tmp_path / "spill"
    spill.mkdir()
    (spill / 'logs').mkdir()
    log = spill / 'logs' / ('bash-' + '0' * 32 + '.log')
    log.write_text("spill line\n")

    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(ws)
        tree_id = store.tree_id(branch)
        # Mutate live disk AFTER snapshot capture: diskless view MUST never read live disk.
        (ws / "src/a.py").write_text("TOKEN = 'DIRTY_LIVE_DISK'\n")
        (ws / "dirty_only.py").write_text("DIRTY = True\n")

        tools = Tools(db=store.db, workspace=None, tree_id=tree_id, snapshot_root=ws,
                      read_roots=[ReadMount.directory(mount_dir)], spill_dir=spill, permissions="read-only")
        # 1) read / read_cache_key normalize absolute workspace paths to identical snapshot-relative paths.
        assert "1: TOKEN = 'snapshot_v1'" in tools._read({"file_path": str(ws / "src/a.py")})
        assert "1: TOKEN = 'snapshot_v1'" in tools._read({"file_path": str(ws / "src/../src/a.py")})
        assert tools.read_cache_key("src/a.py") == tools.read_cache_key(str(ws / "src/a.py")) == "src/a.py"
        with pytest.raises(FileNotFoundError):
            tools._read({"file_path": str(ws / "dirty_only.py")})

        # 2) glob & grep map workspace root -> "." and subdir -> relative prefix, strictly against snapshot.
        assert _run(tools._search("glob", {"path": str(ws), "pattern": "**/*.py"})) == "src/a.py"
        assert _run(tools._search("glob", {"pattern": f"{ws}/src/*.py"})) == "src/a.py"
        grep_root = _run(tools._search("grep", {"pattern": "snapshot_v1", "path": str(ws)}))
        assert "src/a.py:1: TOKEN = 'snapshot_v1'" in grep_root
        assert _run(tools._search("grep", {"pattern": "DIRTY_LIVE_DISK", "path": str(ws)})) == "(no matches)"
        assert "src/a.py:1:" in _run(tools._search("grep", {"pattern": "snapshot_v1", "path": str(ws / "src")}))

        # 3) Precedence: spill_dir and read_roots still resolve normally.
        assert "1: spill line" in tools._read({"file_path": str(log)})
        assert tools.read_cache_key(str(log)) is None
        assert "1: mount doc" in tools._read({"file_path": str(mount_dir / "doc.md")})
        assert tools.read_cache_key(str(mount_dir / "doc.md")) == str((mount_dir / "doc.md").resolve())

        # 4) Escapes and unmounted host paths remain hard-rejected.
        for bad in (
            str(ws / "../outside/secret.txt"),
            f"{ws}/../{ws.name}/src/a.py",
            str(outside / "secret.txt"),
            "../outside/secret.txt",
        ):
            with pytest.raises(ValueError, match="snapshot-relative"):
                tools._read({"file_path": bad})

        # 5) Without snapshot_root, absolute paths remain rejected.
        plain = Tools(db=store.db, workspace=None, tree_id=tree_id, spill_dir=spill, permissions="read-only")
        with pytest.raises(ValueError, match="snapshot-relative"):
            plain._read({"file_path": str(ws / "src/a.py")})


def test_diskless_workflows_and_probe_accept_workspace_absolute_paths(tmp_path, workspace, monkeypatch):
    ws = workspace
    (ws / "src").mkdir(parents=True)
    (ws / "src/a.py").write_text("VAL = 1\n")
    abs_a = str((ws / "src/a.py").resolve())
    abs_ws = str(ws.resolve())

    with Store(tmp_path / "s.db") as store:
        trunk = store.create_root(ws)
        base_tree = store.tree_id(trunk)
        (ws / "src/a.py").write_text("VAL = 2\n")
        cand_tree = snapshots.capture(store.db, ws, base_tree_id=base_tree)
        cand_head = store.append_node(trunk, [{"role": "assistant", "content": "updated"}], tree_id=cand_tree)
        # Mutate live disk to VAL = 999 after capture; every diskless view must observe VAL = 2, never 999!
        (ws / "src/a.py").write_text("VAL = 999\n")

        # 1) blind_review
        rev_seen = []

        def rev_reply(_c, payload):
            last = payload["messages"][-1]
            if last.get("tool_call_id") == "r1":
                rev_seen.append(last["content"])
                return ModelReply(text="VERDICT: APPROVED — snapshot verified")
            return ModelReply(tool_calls=[ToolCall("r1", "read", {"file_path": abs_a})])

        rev = _run(workflows.blind_review(
            store, cand_head, f"Check {abs_a}", _WireModel(rev_reply, rev_reply), BatchRunner(2),
            baseline_tree=base_tree, spill_dir=tmp_path / "spill",
        ))
        assert rev.verdict == "APPROVED" and "VAL = 2" in rev_seen[0] and "999" not in rev_seen[0]

        # 2) workflows.run_probe
        probe_seen = []

        def probe_reply(_c, payload):
            last = payload["messages"][-1]
            if last.get("tool_call_id") == "p1":
                probe_seen.append(last["content"])
                return ModelReply(text="Confirmed VAL = 2.")
            return ModelReply(tool_calls=[ToolCall("p1", "read", {"file_path": abs_a})])

        pr = _run(workflows.run_probe(
            store, cand_head, f"Inspect {abs_a}", _WireModel(probe_reply, probe_reply), BatchRunner(2),
            source_branch=trunk, spill_dir=tmp_path / "spill",
        ))
        assert pr.state == "COMPLETE" and "VAL = 2" in probe_seen[0] and "999" not in probe_seen[0]

        # 3) speculative_race shared recon
        recon_seen = []

        def recon_reply(_c, payload):
            last = payload["messages"][-1]
            if last.get("tool_call_id") == "rc1":
                recon_seen.append(last["content"])
                return ModelReply(text="Recon done.")
            return ModelReply(tool_calls=[ToolCall("rc1", "read", {"file_path": abs_a})])

        _run(workflows._run_shared_recon(
            store, cand_head, f"Inspect {abs_a}", _WireModel(recon_reply, recon_reply), BatchRunner(2),
            source_branch=trunk, base_tree=cand_tree, max_steps=2, spill=tmp_path / "spill", env=None,
            verification_commands=(), default_system_prompt=DEFAULT_SYSTEM_PROMPT, on_event=None,
        ))
        assert "VAL = 2" in recon_seen[0] and "999" not in recon_seen[0]

        # 4) STEWARD_PROBE worldline child
        wl_seen = []

        def wl_reply(_c, payload):
            msgs = payload["messages"]
            last = msgs[-1]
            text = last.get("content", "")
            if last.get("tool_call_id") == "w2":
                by_id = {m.get("tool_call_id"): m.get("content", "") for m in msgs if m.get("role") == "tool"}
                wl_seen.append((by_id["w1"], by_id["w2"]))
                return ModelReply(text="Probe saw VAL = 2.")
            if text.startswith("[P1/1]"):
                return ModelReply(tool_calls=[
                    ToolCall("w1", "read", {"file_path": abs_a}),
                    ToolCall("w2", "glob", {"path": abs_ws, "pattern": "**/*.py"}),
                ])
            if text.startswith(worldline.PROBE_COLLAPSE_NOTE):
                return ModelReply(text="Trunk complete.")
            return ModelReply(text=f'STEWARD_PROBE: ["Read {abs_a}"]')

        tools = Tools(db=store.db, workspace=None, tree_id=cand_tree, snapshot_root=ws,
                      spill_dir=tmp_path / "spill", permissions="read-only")
        store.append_user(trunk, f"Research {abs_a}", tree_id=cand_tree)
        turn = worldline.SplitTurn(trunk, allow_split=False, allow_probe=True, max_worldlines=2)
        res = _run(loop.run_branch(store, trunk, _WireModel(wl_reply, wl_reply, wl_reply, wl_reply),
                                   tools, BatchRunner(2), max_steps=12, turn=turn))
        assert res.state == "COMPLETE"
        assert "VAL = 2" in wl_seen[0][0] and "999" not in wl_seen[0][0] and wl_seen[0][1] == "src/a.py"

    # 5) ACP read-only session
    acp_seen = []
    (ws / "src/a.py").write_text("VAL = 7\n")

    def acp_stream(_client, payload, on_delta=None):
        last = payload["messages"][-1]
        if last.get("tool_call_id") == "a1":
            acp_seen.append(last["content"])
            return ModelReply(text="Read-only verified.")
        # Mutate disk mid-turn after prompt captured snapshot VAL = 7.
        (ws / "src/a.py").write_text("VAL = 888\n")
        return ModelReply(tool_calls=[ToolCall("a1", "read", {"file_path": abs_a})])

    monkeypatch.setattr(OpenAIStreamClient, "_stream_once", acp_stream)

    async def run_acp_ro():
        async with server("--permissions", "read-only") as wire:
            sid = await wire.new(ws)
            await wire.prompt(sid, f"Inspect {abs_a}")

    _run(run_acp_ro())
    assert "VAL = 7" in acp_seen[0] and "888" not in acp_seen[0]


# ---------------------------------------------------------------------------
# Issue C: pure ExecutionPolicy.context_notes & branch-aware probe composition
# ---------------------------------------------------------------------------

def test_execution_policy_mount_note_omits_probe_in_non_probe_workflows(tmp_path):
    ws = tmp_path / "ws"
    ws.mkdir()
    (ws / "a.txt").write_text("v1\n")
    pack = _make_pack(tmp_path)
    policy, _ = packs.resolve_execution_policy(explicit_packs=[pack], workspace=ws)
    assert len(policy.context_notes) == 1
    assert policy.context_notes[0].startswith(packs.MOUNT_NOTE_PREFIX)
    assert "STEWARD_PROBE:" not in policy.context_notes[0]

    with Store(tmp_path / "s.db") as store:
        trunk = store.create_root(ws)
        base_tree = store.tree_id(trunk)
        (ws / "a.txt").write_text("v2\n")
        cand_tree = snapshots.capture(store.db, ws, base_tree_id=base_tree)
        cand_head = store.append_node(trunk, [{"role": "assistant", "content": "edit"}], tree_id=cand_tree)

        # 1) blind_review
        m_rev = _WireModel(ModelReply(text="VERDICT: APPROVED — ok"))
        _run(workflows.blind_review(store, cand_head, "Check", m_rev, BatchRunner(2),
                                    baseline_tree=base_tree, policy=policy, spill_dir=tmp_path / "spill"))
        rev_blob = json.dumps(m_rev.payloads[0][1]["messages"])
        assert packs.MOUNT_NOTE_PREFIX in rev_blob and "STEWARD_PROBE:" not in rev_blob

        # 2) workflows.run_probe
        m_probe = _WireModel(ModelReply(text="Done."))
        _run(workflows.run_probe(store, cand_head, "Look up ref", m_probe, BatchRunner(2),
                                 source_branch=trunk, policy=policy, spill_dir=tmp_path / "spill"))
        probe_blob = json.dumps(m_probe.payloads[0][1]["messages"])
        assert packs.MOUNT_NOTE_PREFIX in probe_blob and "STEWARD_PROBE:" not in probe_blob

        # 3) speculative_race (recon + 2 candidates)
        race_ws = [tmp_path / "c0", tmp_path / "c1"]
        m_race = _WireModel(
            ModelReply(tool_calls=[ToolCall("r", "read", {"file_path": "a.txt"})]),
            ModelReply(text="c0 done"),
            ModelReply(text="c1 done"),
        )
        _run(workflows.speculative_race(
            store, cand_head, "Fix a.txt", m_race, BatchRunner(2),
            workspaces=race_ws, source_branch=trunk, policy=policy,
            max_steps=2, recon_steps=1, spill_dir=tmp_path / "spill",
        ))
        assert len(m_race.payloads) == 3
        for _, payload in m_race.payloads:
            blob = json.dumps(payload["messages"])
            assert packs.MOUNT_NOTE_PREFIX in blob and "STEWARD_PROBE:" not in blob

        # 4) Trunk with probe disabled (turn=None, e.g. --max-worldlines 0)
        m_plain = _WireModel(ModelReply(text="Done."))
        store.append_user(trunk, "Inspect.")
        tools = Tools(db=store.db, workspace=ws, spill_dir=tmp_path / "spill", **policy.tool_options())
        _run(loop.run_branch(store, trunk, m_plain, tools, BatchRunner(2), max_steps=2, turn=None))
        plain_blob = json.dumps(m_plain.payloads[0][1]["messages"])
        assert packs.MOUNT_NOTE_PREFIX in plain_blob and "STEWARD_PROBE:" not in plain_blob


def test_probe_trunk_composes_single_paragraph_and_child_preserves_byte0_prefix(tmp_path):
    ws = tmp_path / "ws"
    ws.mkdir()
    (ws / "a.txt").write_text("hello\n")
    pack = _make_pack(tmp_path)
    policy, _ = packs.resolve_execution_policy(explicit_packs=[pack], workspace=ws)
    expected_combined = f"{policy.context_notes[0]} {worldline.PROBE_CONTEXT_NOTE}"

    model = _WireModel(
        ModelReply(text='STEWARD_PROBE: ["Check index"]'),
        ModelReply(text="Index says Guide index."),
        ModelReply(text="Trunk done."),
    )
    with Store(tmp_path / "s.db") as store:
        trunk = store.create_root(ws)
        store.append_user(trunk, "Research the guide.")
        tools = Tools(db=store.db, workspace=ws, spill_dir=tmp_path / "spill", **policy.tool_options())
        turn = worldline.SplitTurn(trunk, allow_split=False, allow_probe=True, max_worldlines=2)
        res = _run(loop.run_branch(store, trunk, model, tools, BatchRunner(2), max_steps=12, turn=turn))
        assert res.state == "COMPLETE"

    assert len(model.payloads) == 3
    trunk_req = model.payloads[0][1]["messages"]
    child_req = model.payloads[1][1]["messages"]
    # Trunk sees single-paragraph mount+probe block (no split across \n\n).
    context_blocks = [b for m in trunk_req if m["role"] == "user" for b in m["content"].split("\n\n")]
    assert context_blocks.count(expected_combined) == 1
    assert worldline.PROBE_CONTEXT_NOTE not in context_blocks
    # Child inherits trunk's exact Byte-0 prefix without re-emitting a duplicate pure mount note.
    assert child_req[:len(trunk_req)] == trunk_req
    assert child_req[-1]["content"].startswith("[P1/1]")
    assert model.telemetry.summary()["append_only_rate"] == 1.0
