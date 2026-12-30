"""Fast offline acceptance tests for the Steward v2 microkernel.

Covers the six items in the blueprint's section 4.2:
tools/CRLF/symlinks/bash spill/barriers, Bonsai deltas and fork rollback,
anchored-claim staleness and inbox, high-water folding with pinned receipts,
diskless blind review plus fork repair, and SSE parsing/telemetry.
"""
from __future__ import annotations

import asyncio
import inspect
import json
import os
import re
import shutil
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

from agent_runtime.batch import BatchRunner, TaskSpec
from steward import Store, Tools, context, snapshots
from steward.context import NOGIT_NOTE
from steward.llm import (
    ModelReply,
    ModelResponseError,
    ModelTransportError,
    OpenAIStreamClient,
    RequestRecord,
    Telemetry,
    ToolCall,
    Usage,
    VALID_REASONING_EFFORTS,
    _clean_messages,
)
from steward.loop import _fold_receipt, _maybe_fold, _serialized_bytes, run_branch, step
from steward.tools import (
    DEFAULT_SYSTEM_PROMPT, MAX_GREP_FILE_BYTES, MAX_GREP_MATCHES, Invocation, _required_literals,
)
from steward.workflows import (
    REVIEW_SYSTEM_PROMPT,
    _review_receipt_summary,
    _run_shared_recon,
    blind_review,
    run_probe,
    run_turn_inplace,
    solve_with_review,
    speculative_race,
)


def _run(coro):
    return asyncio.run(coro)


def _call(tools: Tools, name: str, arguments: dict, task_id: str = "t") -> str:
    invocation = tools.invocation(name, arguments, task_id)
    report = _run(BatchRunner(2).run([invocation.spec]))
    return invocation.finish(report.records[0])


class ScriptedModel:
    def __init__(self, replies: list[ModelReply]) -> None:
        self.replies = list(replies)
        self.calls: list[list[dict]] = []

    async def complete(self, messages, tools=None, *, branch_id=None):
        self.calls.append(messages)
        if not self.replies:
            raise AssertionError("scripted model ran out of replies")
        return self.replies.pop(0)


class RecordingTools(Tools):
    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.order: list[str] = []

    def invocation(self, name, arguments, task_id):
        async def run():
            self.order.append(name)
            return f"{name} ok"

        return Invocation(TaskSpec(task_id, run, 1.0), lambda record: str(record.result))


class CountingRunner(BatchRunner):
    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.calls: list[list[str]] = []

    async def run(self, specs):
        self.calls.append([spec.task_id for spec in specs])
        return await super().run(specs)


# ---------------------------------------------------------------------------
# 1. Six plain-text tools, CRLF, symlinks, bash head/tail spill, barriers
# ---------------------------------------------------------------------------

def test_tools_plain_text_crlf_symlink_bash_and_barriers(tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / "a.txt").write_text("alpha\nbeta\n")
    (workspace / "crlf.txt").write_bytes(b"one\r\ntwo\r\n")
    outside = tmp_path / "outside.txt"
    outside.write_text("secret\n")
    (workspace / "link.txt").symlink_to(outside)

    with Store(tmp_path / "s.db") as store:
        root_branch = store.create_root(workspace)
        tools = Tools(db=store.db, workspace=workspace, spill_dir=tmp_path / "spill")

        text = _call(tools, "read", {"file_path": "a.txt"})
        assert isinstance(text, str) and text.startswith("1: alpha")
        assert "(End of file - total 2 lines)" in text
        assert not text.lstrip().startswith("{")

        assert _call(tools, "glob", {"pattern": "*"}) == "a.txt\ncrlf.txt"
        assert _call(tools, "grep", {"pattern": "beta"}) == "a.txt:2: beta"
        assert _call(tools, "write", {"file_path": "z.txt", "content": "z\n"}) == "Wrote z.txt (1 lines)"
        edited = _call(tools, "edit", {"file_path": "crlf.txt", "old_string": "two",
                                       "new_string": "TWO"})
        assert edited.startswith("Updated crlf.txt (lines 2-2):")
        assert "2: TWO" in edited
        assert (workspace / "crlf.txt").read_bytes() == b"one\r\nTWO\r\n"

        assert "1: secret" in _call(tools, "read", {"file_path": "link.txt"})
        assert "symlink" in _call(tools, "write", {"file_path": "link.txt", "content": "x"})

        command = "python3 -c \"print('H' * 40000); print('TAIL-MARKER')\""
        bash = _call(tools, "bash", {"command": command, "timeout_ms": 10_000})
        assert "truncated" in bash and "full output at" in bash
        assert bash.endswith("[exit code: 0]")
        spill_match = re.search(r"full output at (.*?)\]", bash)
        assert spill_match is not None
        spill_path = Path(spill_match.group(1))
        assert spill_path.stat().st_size > 40_000
        head = _call(tools, "read", {"file_path": str(spill_path), "offset": 1, "limit": 1})
        assert head.startswith("1: HHHH")

        barrier_workspace = tmp_path / "barrier"
        barrier_branch = store.fork(store.branch(root_branch).head_id,
                                    workspace=barrier_workspace, carry_history=True)
        store.append_user(barrier_branch, "segment the calls")
        recording = RecordingTools(db=store.db, workspace=barrier_workspace,
                                   spill_dir=tmp_path / "spill")
        runner = CountingRunner(4)
        calls = [
            ToolCall("c1", "read", {"file_path": "a.txt"}),
            ToolCall("c2", "read", {"file_path": "crlf.txt"}),
            ToolCall("c3", "edit", {"file_path": "a.txt", "old_string": "alpha", "new_string": "ALPHA"}),
            ToolCall("c4", "bash", {"command": "true"}),
            ToolCall("c5", "read", {"file_path": "a.txt"}),
        ]
        model = ScriptedModel([ModelReply(tool_calls=calls), ModelReply(text="done")])
        result = _run(run_branch(store, barrier_branch, model, recording, runner, max_steps=2))
        assert result.state == "COMPLETE"
        assert recording.order[:2] == ["read", "read"]
        assert recording.order[2:] == ["edit", "bash", "read"]
        assert [len(call) for call in runner.calls] == [2, 1, 1, 1]


# ---------------------------------------------------------------------------
# 2. Bonsai deltas, diskless reads and synchronized fork rollback
# ---------------------------------------------------------------------------

def test_bonsai_delta_and_fork_rollback(tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    for index in range(40):
        (workspace / f"f{index}.txt").write_text(f"v1-{index}\n")

    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(workspace)
        store.append_user(branch, "the original task")
        task_node = store.branch(branch).head_id
        first_tree = store.tree_id(branch)

        (workspace / "f0.txt").write_text("v2\n")
        second_tree = snapshots.capture(store.db, workspace, base_tree_id=first_tree)
        store.append_node(branch, [{"role": "assistant", "content": "changed"}],
                          tree_id=second_tree)

        stats = snapshots.tree_stats(store.db)
        assert stats["keyframes"] >= 1 and stats["deltas"] >= 1
        assert stats["delta_bytes"] < stats["keyframe_bytes"]
        assert snapshots.read_text(store.db, first_tree, "f0.txt") == "v1-0\n"
        assert snapshots.read_text(store.db, second_tree, "f0.txt") == "v2\n"
        assert snapshots.changed_files(store.db, first_tree, second_tree) == ["f0.txt"]
        diff = snapshots.tree_diff(store.db, first_tree, second_tree)
        assert "--- base/f0.txt" in diff and "+++ head/f0.txt" in diff
        assert "-v1-0" in diff and "+v2" in diff

        sparse = tmp_path / "sparse"
        assert snapshots.materialize(store.db, second_tree, sparse, paths=["f1.txt"]) == ["f1.txt"]
        assert (sparse / "f1.txt").read_text() == "v1-1\n"
        assert not (sparse / "f0.txt").exists()

        fork_workspace = tmp_path / "fork"
        forked = store.fork(task_node, workspace=fork_workspace, carry_history=True)
        assert (fork_workspace / "f0.txt").read_text() == "v1-0\n"
        assert store.tree_id(forked) == first_tree
        projection = store.projection(forked)
        assert any(message.get("content") == "the original task" for message in projection)
        assert not any(message.get("content") == "changed" for message in projection)


@pytest.mark.skipif(os.name != "posix", reason="POSIX filename bytes")
def test_capture_tolerates_unrepresentable_names_and_keeps_source_targets(tmp_path):
    ws = tmp_path / "ws"
    (ws / "src/target").mkdir(parents=True)
    for path in ("src/target/x86.rs", "target", "node_modules", ".venv", "a:b", "snap:1.txt",
                 "trailing ", "back\\slash", os.fsdecode(b"bad-\xff"), ".steward-tmp-1"):
        (ws / path).write_bytes(b"data")
    with Store(tmp_path / "state.db") as store:
        kept = [".venv", "a:b", "node_modules", "snap:1.txt", "src/target/x86.rs"]
        base = snapshots.capture(store.db, ws)
        assert snapshots.list_files(store.db, base) == kept + ["target"]
        (ws / "target").unlink()
        (ws / "target").mkdir()
        (ws / "target/bin").touch()
        (ws / "target/keep").touch()
        assert snapshots.list_files(store.db, snapshots.capture(store.db, ws)) == kept
        (ws / ".stewardignore").write_text("!target/keep\n!.steward-tmp-*\n")
        tree = snapshots.capture(store.db, ws, base_tree_id=base)
        assert snapshots.list_files(store.db, tree) == [".stewardignore", *kept, "target/keep"]


@pytest.mark.parametrize("in_place", [False, True])
def test_fork_explicit_source_at_shared_prefix(tmp_path, in_place):
    with Store(tmp_path / "state.db") as store:
        author = store.create_root(None, system_prompt="author")
        prefix = store.append_user(author, "shared task")
        other = store.fork(prefix, system_prompt="other")
        for branch in [author, other]:
            store.record_fold(branch, prefix, None, branch)
            store.record_receipt(branch, prefix, branch, 0, None)
        tail = store.append_user(author, "author only")
        store.record_fold(author, tail, None, "after prefix")
        store.record_receipt(author, tail, "after prefix", 0, None)
        fork = store.fork_in_place if in_place else store.fork
        child = fork(prefix, tmp_path if in_place else tmp_path / "child", source_branch=author)
        assert store.branch(child).system_prompt == "author"
        assert [f["receipt"] for f in store.folds(child)] == [author]
        assert [r["command"] for r in store.receipts(child)] == [author]
        with pytest.raises(ValueError, match="not an ancestor"):
            fork(tail, tmp_path, source_branch=other)
        with pytest.raises(ValueError, match="not an ancestor"):
            store.record_fold(author, prefix, None, "backwards")


def test_rust_kernel_bridge_integration(tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    lines = [f"line {index:03}\n" for index in range(1, 101)]
    (workspace / "a.txt").write_text("".join(lines), encoding="utf-8")

    with Store(tmp_path / "s.db") as store:
        assert store.db.ping()["service"] == "steward-kernel"
        branch = store.create_root(workspace)
        base_tree = store.tree_id(branch)
        store.set_state(branch, "COMPLETE")
        with pytest.raises(ValueError):
            store.set_state(branch, "RUNNING")

        lines[2] = "line 003 changed\n"
        lines[94] = "line 095 changed\n"
        (workspace / "a.txt").write_text("".join(lines), encoding="utf-8")
        head_tree = snapshots.capture(store.db, workspace, base_tree_id=base_tree)
        diff = snapshots.tree_diff(store.db, base_tree, head_tree)
        assert sum(line.startswith("@@") for line in diff.splitlines()) == 2
        assert "-line 003\n+line 003 changed\n" in diff
        assert "-line 095\n+line 095 changed\n" in diff
        for index in range(20, 81):
            assert f"line {index:03}" not in diff


class _RaceModel:
    def __init__(self) -> None:
        self.order: list[str] = []
        self.counts: dict[str, int] = {}
        self.loser_ready = asyncio.Event()

    async def complete(self, messages, tools=None, *, branch_id=None):
        if branch_id not in self.order:
            self.order.append(branch_id)
        position = self.order.index(branch_id)
        count = self.counts.get(branch_id, 0)
        self.counts[branch_id] = count + 1
        if position == 1:
            if count == 0:
                return ModelReply(tool_calls=[
                    ToolCall(f"read-{i}", "read", {"file_path": "a.txt"}) for i in range(2)
                ])
            self.loser_ready.set()
            await asyncio.Future()  # Cancelled during the next, uncommitted step.
        if count == 0:
            return ModelReply(tool_calls=[
                ToolCall(f"edit-{branch_id[-4:]}", "edit", {
                    "file_path": "a.txt", "old_string": "base",
                    "new_string": branch_id[-4:],
                }),
                ToolCall(f"bash-{branch_id[-4:]}", "bash", {"command": "true"}),
            ])
        await asyncio.wait_for(self.loser_ready.wait(), 5)
        return ModelReply(text="done")


def test_speculative_race_parks_cancelled_losers_incomplete(tmp_path):
    base = tmp_path / "base"
    base.mkdir()
    (base / "a.txt").write_text("base\n", encoding="utf-8")
    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(base)
        node = store.append_node(branch, [{"role": "assistant", "content": "Earlier turn."}])
        result = _run(speculative_race(
            store, node, "change a.txt", _RaceModel(), BatchRunner(2),
            workspaces=[tmp_path / "w1", tmp_path / "w2"], max_steps=3,
            spill_dir=tmp_path / "spill", verification_commands=("true",),
        ))
        assert result.winner_branch is not None
        loser, = (item for bid, item in result.results.items() if bid != result.winner_branch)
        assert loser.state == "INCOMPLETE" and loser.error == "cancelled"
        assert loser.steps == 1
        assert loser.tool_counts == {"read": 2}


# ---------------------------------------------------------------------------
# 3. Anchored claim staleness and step-boundary inbox
# ---------------------------------------------------------------------------

def test_anchored_claim_stale_and_inbox(tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / "a.txt").write_text("one\n")

    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(workspace)
        store.append_user(branch, "task")
        store.record_claim(branch, "a is stable", ["a.txt"])
        assert store.stale_claims(branch) == []

        (workspace / "a.txt").write_text("one!\n")
        tree = snapshots.capture(store.db, workspace, base_tree_id=store.tree_id(branch))
        store.append_node(branch, [{"role": "assistant", "content": "changed"}], tree_id=tree)
        stale = store.stale_claims(branch)
        assert len(stale) == 1
        assert stale[0]["paths"] == ["a.txt"]
        assert store.stale_claims(branch) == []

        store.enqueue_inbox(branch, "first")
        store.enqueue_inbox(branch, "second", supersedes=True)
        consumed = store.consume_inbox(branch)
        assert [message["content"] for message in consumed] == ["second"]

        store.record_claim(branch, "still stable", ["a.txt"])
        (workspace / "a.txt").write_text("one!!\n")
        tree = snapshots.capture(store.db, workspace, base_tree_id=store.tree_id(branch))
        store.append_node(branch, [{"role": "assistant", "content": "changed again"}], tree_id=tree)
        store.enqueue_inbox(branch, "please also check b")

        model = ScriptedModel([ModelReply(text="done")])
        tools = Tools(db=store.db, workspace=workspace, spill_dir=tmp_path / "spill")
        result = _run(step(store, branch, model, tools, BatchRunner(2)))
        assert result.state == "COMPLETE"
        boundary = model.calls[0]
        assert any("Stale claim: still stable" in str(message.get("content", ""))
                   for message in boundary)
        assert any("please also check b" in str(message.get("content", ""))
                   for message in boundary)


# ---------------------------------------------------------------------------
# 4. High-water folding and pinned cross-generation receipts
# ---------------------------------------------------------------------------

class _BigReader:
    def __init__(self, files: list[str]) -> None:
        self.files = files
        self.steps: dict[str, int] = {}

    async def complete(self, messages, tools=None, *, branch_id=None):
        count = self.steps.get(branch_id, 0) + 1
        self.steps[branch_id] = count
        if count <= 2:
            return ModelReply(tool_calls=[
                ToolCall(f"{count}-{index}", "read", {"file_path": name})
                for index, name in enumerate(self.files)
            ])
        return ModelReply(text="done")


def test_high_water_folds_pin_prefix(tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    files = []
    for index in range(6):
        name = f"big{index}.txt"
        (workspace / name).write_text(("x" * 28 + "\n") * 2000)
        files.append(name)

    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(workspace)
        store.append_user(branch, "read everything")
        tools = Tools(db=store.db, workspace=workspace, spill_dir=tmp_path / "spill")
        model = _BigReader(files)
        runner = BatchRunner(8)

        first = _run(step(store, branch, model, tools, runner))
        assert first.folded is True
        folds = store.folds(branch)
        assert len(folds) == 1
        pinned = folds[0]["receipt"]
        assert 'epoch #1]' in pinned

        second = _run(step(store, branch, model, tools, runner))
        assert second.folded is True
        folds = store.folds(branch)
        assert len(folds) == 2
        assert folds[0]["receipt"] == pinned

        third = _run(step(store, branch, model, tools, runner))
        assert third.state == "COMPLETE"
        projection = store.projection(branch, default_system_prompt=DEFAULT_SYSTEM_PROMPT)
        assert projection[0]["role"] == "system"
        assert projection[1]["content"] == "read everything"
        receipts = [message for message in projection
                    if str(message.get("content", "")).startswith("[Earlier work folded:")]
        assert receipts == [{'role': 'user', 'content': folds[-1]['receipt']}]
        assert 'epoch #2]' in receipts[0]['content']


def test_image_pointers_budget_separately_from_wire_data(tmp_path):
    image = {"mime_type": "image/png", "data": "A" * 400_000}
    plain = {"role": "user", "content": ""}
    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(None)
        store.append_user(branch, "Initial task")
        store.append_node(branch, [{"role": "assistant", "content": "Details " * 5_000}])
        head = store.append_user(branch, "", images=[image, image])
        message = store.projection(branch)[-1]
        pointers = message['images']
        assert len(pointers) == 2 and pointers[0] == pointers[1] and 'data' not in pointers[0]
        assert store.hydrate_image(pointers[0])['data'] == image['data']
        assert _serialized_bytes(message) == _serialized_bytes(plain) + 2 * 24_000
        assert _serialized_bytes({**plain, 'images': [image]}) == _serialized_bytes(plain) + 400_000
        assert not _maybe_fold(store, branch, head, None, None, high_water_bytes=100_000)


def test_fold_keeps_one_large_hot_node_when_a_small_cut_suffices(tmp_path):
    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(None)
        store.append_user(branch, "task")
        store.append_node(branch, [{"role": "assistant", "content": "x" * 20_000}])
        head = store.append_node(branch, [{"role": "assistant", "content": "y" * 270_000}])
        assert _maybe_fold(store, branch, head, None, None)
        assert [nid for nid, _ in store.young_messages(branch)] == [head]


def test_fold_receipt_density_and_reasoning_fallback(tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / "a.txt").write_text("one\n", encoding="utf-8")
    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(workspace)
        base_tree = store.tree_id(branch)
        (workspace / "a.txt").write_text("two\n", encoding="utf-8")
        tree = snapshots.capture(store.db, workspace, base_tree_id=base_tree)
        message = {'role': 'assistant', 'content': None, 'reasoning_content': 'R' * 300}
        head = store.append_node(branch, [message], tree_id=tree)
        for index in range(7):
            store.record_receipt(branch, head, f"cmd-{index}", 0, tree, "ok")

        receipt = _fold_receipt(store, branch, head, [(head, message)], None)

        assert 'verification=not_configured' in receipt
        assert len(receipt) <= 2000
        assert "cmd-0" not in receipt
        assert "cmd-6" in receipt
        assert receipt.count(" -> 0") == 6
        assert "R" * 240 in receipt


class _FoldClient(OpenAIStreamClient):
    """Run the real request/telemetry path, substituting only the transport."""

    def __init__(self, replies, **limits):
        super().__init__("http://offline", "test", **limits)
        self.replies = iter(replies)
        self.requests = []

    def _stream_once(self, payload):
        self.requests.append(payload)
        return next(self.replies)


def test_soft_fold_waits_for_check_and_anchors_verified_claims(tmp_path):
    ws = tmp_path / "ws"
    ws.mkdir()
    (ws / "app.py").write_text("old\n")
    (ws / "input.txt").write_text("fixed\n")
    usage = Usage(prompt_tokens=360_810)
    model = _FoldClient([
        ModelReply(text="Work log " * 500, usage=Usage(prompt_tokens=300_000), tool_calls=[ToolCall(
            "write", "write", {"file_path": "app.py", "content": "one\ntwo\n"})]),
        ModelReply(usage=usage, tool_calls=[ToolCall("check", "bash", {"command": "test -s app.py"})]),
        ModelReply(usage=usage, text=("SUMMARY: Check passed; review the input next.\n"
                                     "CLAIM: app.py | app has two lines\n"
                                     "CLAIM: absent | ignore this\n"
                                     "CLAIM: input.txt | input is fixed")),
        ModelReply(tool_calls=[ToolCall("edit", "edit", {
            "file_path": "app.py", "old_string": "two", "new_string": "three"})]),
        ModelReply(text="done"),
    ], fold_tokens=475_000, soft_fold_tokens=360_800)
    assert _FoldClient([], fold_tokens=475_000).soft_fold_tokens == 250_000
    assert model.soft_fold_tokens == 360_800 and model.hard_context_tokens == 451_000
    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(ws)
        store.append_user(branch, "check the app")
        tools = Tools(db=store.db, workspace=ws, spill_dir=tmp_path / "spill")

        def advance():
            return _run(step(store, branch, model, tools, BatchRunner(1)))

        assert not advance().folded
        assert len(model.requests) == 1
        assert advance().folded
        assert len(model.requests) == 3
        assert model.requests[2]["tool_choice"] == "none"
        assert "CLAIM:" in model.requests[2]["messages"][-1]["content"]
        receipt = store.folds(branch)[0]["receipt"]
        assert 'changed_files=1 (+2/-1): app.py (+2/-1)' in receipt
        assert 'SUMMARY: Check passed; review the input next.' in receipt
        assert 'verification=not_configured' in receipt
        assert "CLAIM:" not in str(store.raw_chain(branch))
        assert 'test -s app.py' not in receipt
        assert store.young_messages(branch)[-1][1]["tool_call_id"] == "check"

        store.record_claim(branch, "app and input agree", ["app.py", "input.txt"])
        (ws / "input.txt").write_text("external change\n")
        advance()  # Self-edit app.py while the capture also discovers the external change.
        advance()
        reminder = model.requests[-1]["messages"][-1]["content"]
        assert "Stale claim: app has two lines" not in reminder
        assert "Stale claim: input is fixed" in reminder
        assert "Stale claim: app and input agree" in reminder
        assert "input.txt" in reminder and "app.py" not in reminder


def test_hard_guard_uses_branch_usage_and_reasoning_growth_before_request(tmp_path):
    model = _FoldClient([ModelReply(text="prior", usage=Usage(prompt_tokens=225_000)),
                         ModelReply(text="done", usage=Usage(prompt_tokens=220_000))],
                        fold_tokens=258_000, max_tokens=32_000, reasoning_mode="all")
    view = model.with_effort("high")
    assert view.soft_fold_tokens == 180_800 and view.hard_context_tokens == 226_000
    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(None)
        store.append_user(branch, "original task")
        store.append_node(branch, [{"role": "assistant", "content": "older work " * 800}])
        assert view.telemetry.last_record(branch) is None
        _run(view.complete(store.projection(branch), branch_id=branch))
        view.telemetry.observe("other", [], RequestRecord("other", 10, 0, 10, 0, 0, 1))
        assert view.telemetry.last_record(branch).prompt_tokens == 225_000
        store.append_node(branch, [{"role": "assistant", "content": "latest", "reasoning_content": "R" * 6000}])
        tools = Tools(db=store.db, workspace=None, spill_dir=tmp_path / "spill")
        result = _run(step(store, branch, view, tools, BatchRunner(1), default_system_prompt=None))
        assert result.folded and len(model.requests) == 2  # No side-channel request.
        original, receipt = model.requests[-1]["messages"]
        assert original["content"] == "original task"
        assert receipt["content"].startswith("[Earlier work folded:")
        assert 'SUMMARY: latest' in receipt['content']


def test_hard_guard_counts_full_prompt_when_stream_omits_usage(tmp_path):
    model = _FoldClient([ModelReply(text="prior"), ModelReply(text="done")], fold_tokens=30_000)
    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(None)
        store.append_user(branch, "original task")
        store.append_node(branch, [{"role": "assistant", "content": "x" * 20_000}])
        _run(model.complete(store.projection(branch), branch_id=branch))
        assert model.telemetry.last_record(branch).prompt_tokens == 0

        # Neither the baseline nor the growth alone reaches the 6K guard.
        prompt = "next task " * 800
        store.append_user(branch, prompt)
        tools = Tools(db=store.db, workspace=None, spill_dir=tmp_path / "spill")
        _run(step(store, branch, model, tools, BatchRunner(1), default_system_prompt=None))
        assert len(model.requests) == 2
        original, receipt, latest = model.requests[-1]["messages"]
        assert original["content"] == "original task"
        assert receipt["content"].startswith("[Earlier work folded:")
        assert latest["content"] == prompt


def test_new_turn_folds_before_prompt_and_preserves_active_task(tmp_path):
    ws = tmp_path / "ws"
    ws.mkdir()
    model = _FoldClient([ModelReply(text="Verified prior work.", usage=Usage(prompt_tokens=140_000)),
                         ModelReply(text="done")])
    previous = "Follow up: " + "more detail " * 90
    prompt = "  New task, verbatim:\n\n" + "important constraint; " * 100
    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(ws)
        store.append_user(branch, "original task")
        store.append_node(branch, [{"role": "assistant", "content": "old evidence " * 1000}])
        store.append_user(branch, previous)
        tools = Tools(db=store.db, workspace=ws, spill_dir=tmp_path / "spill")
        _run(step(store, branch, model, tools, BatchRunner(1)))
        assert not store.folds(branch)
        result = _run(run_turn_inplace(store, branch, prompt, model, BatchRunner(1), new_turn=True))
        assert result.folded == 1 and len(model.requests) == 2
        receipt = store.folds(branch)[0]["receipt"]
        assert f'\nActive task:\n{previous}\n' in receipt
        assert NOGIT_NOTE in receipt
        assert 'SUMMARY: Verified prior work.' in receipt
        assert '## Live Workspace Diff' not in receipt
        assert model.requests[-1]["messages"][-1]["content"] == prompt
        assert [m["content"] for _, m in store.young_messages(branch)] == [prompt, "done"]


def test_new_turn_over_hard_guard_keeps_unsent_prompt_verbatim(tmp_path):
    ws = tmp_path / "ws"
    ws.mkdir()
    model = _FoldClient([], fold_tokens=30_000)
    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(ws)
        store.append_user(branch, "pinned task " * 600)
        store.append_node(branch, [{"role": "assistant", "content": "prior work " * 1000}])
        store.set_state(branch, "COMPLETE")

        # The prior turn folds, but its pinned task plus the new prompt still cannot fit.
        prompt = "new constraint\n" * 1400
        result = _run(run_turn_inplace(store, branch, prompt, model, BatchRunner(1), new_turn=True))
        assert result.state == "FAILED" and "hard guard" in result.error
        assert not model.requests
        assert len(store.folds(branch)) == 1
        assert [m["content"] for _, m in store.young_messages(branch)] == [prompt]


# ---------------------------------------------------------------------------
# 5. Diskless blind review after deleting the author directory, then repair
# ---------------------------------------------------------------------------

def test_diskless_blind_review_and_fork_repair(tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / "a.txt").write_text("hello\n")

    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(workspace)
        store.append_user(branch, "make a change")
        base_tree = store.tree_id(branch)
        (workspace / "a.txt").write_text("hello world\n")
        author_tree = snapshots.capture(store.db, workspace, base_tree_id=base_tree)
        author_head = store.append_node(branch, [{"role": "assistant", "content": "changed"}],
                                        tree_id=author_tree)
        shutil.rmtree(workspace)
        assert not workspace.exists()

        review_model = ScriptedModel([
            ModelReply(tool_calls=[ToolCall("r1", "read", {"file_path": "a.txt"})]),
            ModelReply(text="VERDICT: NEEDS_FIX\nThe change needs an explicit test."),
        ])
        review = _run(blind_review(store, author_head, "make a change", review_model,
                                   BatchRunner(2), baseline_tree=base_tree, max_steps=3,
                                   spill_dir=tmp_path / "spill"))
        assert review.verdict == "NEEDS_FIX"
        assert review.tool_counts == {"read": 1}
        review_projection = store.projection(review.branch_id,
                                             default_system_prompt=REVIEW_SYSTEM_PROMPT)
        tool_text = "\n".join(str(message.get("content", "")) for message in review_projection
                              if message.get("role") == "tool")
        assert "hello world" in tool_text

        repair_workspace = tmp_path / "repair"
        repair_branch = store.fork(author_head, workspace=repair_workspace, carry_history=True)
        store.append_user(repair_branch, "fix the review")
        repair_model = ScriptedModel([
            ModelReply(tool_calls=[ToolCall("p1", "read", {"file_path": "a.txt"})]),
            ModelReply(tool_calls=[ToolCall("p2", "edit", {
                "file_path": "a.txt", "old_string": "hello world",
                "new_string": "hello repaired"})]),
            ModelReply(text="Repaired."),
        ])
        repair_tools = Tools(db=store.db, workspace=repair_workspace,
                             spill_dir=tmp_path / "spill")
        repaired = _run(run_branch(store, repair_branch, repair_model, repair_tools,
                                   BatchRunner(2), max_steps=3))
        assert repaired.state == "COMPLETE"
        assert (repair_workspace / "a.txt").read_text() == "hello repaired\n"
        final_diff = snapshots.tree_diff(store.db, base_tree, store.tree_id(repair_branch))
        assert "hello repaired" in final_diff


# ---------------------------------------------------------------------------
# 6. SSE incremental parsing, usage, reasoning stripping and stall detection
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("stream", [True, False], ids=["sse-retry", "json-exhausted"])
def test_step_retries_truncated_replies_without_persisting_them(tmp_path, stream):
    partial = {"content": "unfinished", "tool_calls": [{
        "index": 0, "id": "partial", "function": {"name": "write", "arguments": '{"file_path":'},
    }]}
    client = OpenAIStreamClient("http://example.invalid", "model")

    class TruncatedModel:
        def __init__(self):
            self.requests = []
            self.errors = []

        async def complete(self, messages, tools=None, *, branch_id=None):
            self.requests.append(messages)
            if stream and len(self.requests) == 3:
                return ModelReply(text="finished")
            choice = {"finish_reason": "length", "delta" if stream else "message": partial}
            payload = json.dumps({"choices": [choice]}).encode()
            try:
                if stream:
                    return client._parse_sse([b"data: " + payload + b"\n", b"\n"])
                return client._parse_nonstream(payload)
            except ModelResponseError as exc:
                self.errors.append(exc)
                raise

    with Store(tmp_path / "steward.db") as store:
        workspace = tmp_path / "workspace"
        workspace.mkdir()
        branch = store.create_root(workspace)
        store.append_user(branch, "Make a change")
        model = TruncatedModel()
        tools = Tools(db=store.db, workspace=workspace, spill_dir=tmp_path / "spill")
        runner = CountingRunner(1)
        if stream:
            assert _run(step(store, branch, model, tools, runner)).text == "finished"
        else:
            with pytest.raises(ModelResponseError) as failure:
                _run(step(store, branch, model, tools, runner))
            assert failure.value is model.errors[-1]

        first, retry, last = model.requests
        assert first[-2:] == [{"role": "user", "content": "Make a change"}, {"role": "context", "content": NOGIT_NOTE}]
        assert retry[:-2] == first
        assert retry[-2]["role"] == "assistant" and "write" in retry[-2]["content"]
        assert retry[-1]["role"] == "context"
        assert "smaller edits" in retry[-1]["content"]
        assert last[:-2] == retry
        assert "few lines" in last[-1]["content"]
        assert all(error.truncated for error in model.errors)
        assert runner.calls == []
        assert [msg["content"] for msg in store.projection(branch)] == (
            ["Make a change", NOGIT_NOTE, "finished"] if stream else ["Make a change"]
        )


def test_sse_stream_parsing_and_reasoning_stripping():
    def event(payload: dict) -> bytes:
        return b"data: " + json.dumps(payload).encode("utf-8") + b"\n\n"

    lines = [
        b": keepalive\n\n",
        event({"id": "x", "choices": [{"index": 0, "delta": {
            "role": "assistant", "reasoning_content": "SECRET", "content": "Hel"},
            "finish_reason": None}]}),
        event({"id": "x", "choices": [{"index": 0, "delta": {"content": "lo"},
                                       "finish_reason": None}]}),
        event({"id": "x", "choices": [{"index": 0, "delta": {"tool_calls": [{
            "index": 0, "id": "call_a", "type": "function",
            "function": {"name": "read", "arguments": "{\"file_"}}]},
            "finish_reason": None}]}),
        event({"id": "x", "choices": [{"index": 0, "delta": {"tool_calls": [{
            "index": 0, "function": {"arguments": "path\":\"a.txt\"}"}}]},
            "finish_reason": None}]}),
        event({"id": "x", "choices": [{"index": 0, "delta": {"tool_calls": [{
            "index": 1, "id": "call_b", "type": "function",
            "function": {"name": "glob", "arguments": "{\"pattern\":\"*.py\"}"}}]},
            "finish_reason": None}]}),
        event({"id": "x", "choices": [{"index": 0, "delta": {},
                                       "finish_reason": "tool_calls"}]}),
        event({"id": "x", "choices": [], "usage": {
            "prompt_tokens": 100, "completion_tokens": 7, "total_tokens": 107,
            "prompt_tokens_details": {"cached_tokens": 80}}}),
        b"data: [DONE]\n\n",
    ]

    class FakeResponse:
        def __iter__(self):
            for block in lines:
                yield from block.splitlines(keepends=True)

    client = OpenAIStreamClient("http://example.invalid", "deepseek-flash",
                                timeout=1.0, idle_timeout=1.0, max_retries=0)
    reply = client._parse_sse(FakeResponse())
    assert reply.text == "Hello"
    deltas: list[tuple[str, str]] = []
    client._parse_sse(FakeResponse(), lambda kind, chunk: deltas.append((kind, chunk)))
    assert ("text", "Hel") in deltas
    assert ("text", "lo") in deltas
    assert ("reasoning", "SECRET") in deltas
    assert [(call.call_id, call.name, call.arguments) for call in reply.tool_calls] == [
        ("call_a", "read", {"file_path": "a.txt"}),
        ("call_b", "glob", {"pattern": "*.py"}),
    ]
    assert reply.usage.prompt_tokens == 100
    assert reply.usage.cached_tokens == 80
    assert reply.usage.uncached_tokens == 20
    assert reply.usage.completion_tokens == 7
    assert reply.finish_reason == "tool_calls"
    assert reply.reasoning == "SECRET"
    assert "SECRET" not in reply.text

    cleaned = _clean_messages([{"role": "assistant", "content": "x",
                                "reasoning_content": "SECRET"}])
    assert "reasoning_content" not in cleaned[0]

    class SlowKeepalives:
        def __iter__(self):
            yield b": keepalive\n"
            time.sleep(0.03)
            yield b": keepalive\n"

    stalled = OpenAIStreamClient("http://example.invalid", "deepseek-flash",
                                 timeout=1.0, idle_timeout=0.01, max_retries=0)
    with pytest.raises(ModelTransportError):
        stalled._parse_sse(SlowKeepalives())


# ---------------------------------------------------------------------------
# 7. Active-turn thinking replay, reasoning heartbeat, convergence hint
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("endpoint, field", [("responses", "input"), ("chat/completions", "messages")])
def test_multimodal_wire_payloads(monkeypatch, endpoint, field):
    sent = []

    def stream(client, payload, on_delta=None):
        sent.append((client.url, payload[field]))
        return ModelReply(text="Done.")

    monkeypatch.setattr(OpenAIStreamClient, "_stream_once", stream)
    url = f"http://example.invalid/v1/{endpoint}"
    images = [{"mime_type": "image/png", "data": "AAAA"}, {"mime_type": "image/jpeg", "data": "BBBB"}]
    messages = [{"role": "user", "content": "plain", "images": []},
                {"role": "user", "content": "compare", "images": images},
                {"role": "user", "content": "", "images": images}]
    _run(OpenAIStreamClient(url, "local").complete(messages))

    urls = ["data:image/png;base64,AAAA", "data:image/jpeg;base64,BBBB"]
    if endpoint == "responses":
        plain = [{"type": "input_text", "text": "plain"}]
        text = {"type": "input_text", "text": "compare"}
        parts = [{"type": "input_image", "image_url": data_url} for data_url in urls]
    else:
        plain = "plain"
        text = {"type": "text", "text": "compare"}
        parts = [{"type": "image_url", "image_url": {"url": data_url}} for data_url in urls]
    assert sent == [(url, [{"role": "user", "content": content}
                           for content in (plain, [text, *parts], parts)])]
    assert [message["content"] for message in messages] == ["plain", "compare", ""]


def test_clean_messages_active_turn_reasoning_and_append_only():
    calls = [{"id": "c1", "type": "function",
              "function": {"name": "read", "arguments": "{}"}}]
    messages = [
        {"role": "system", "content": "sys"},
        {"role": "user", "content": "task"},
        {"role": "assistant", "content": None, "tool_calls": calls,
         "reasoning_content": "R1"},
        {"role": "tool", "tool_call_id": "c1", "content": "ok"},
    ]
    cleaned = _clean_messages(messages)
    assert cleaned[2]["reasoning_content"] == "R1"

    telemetry = Telemetry()
    telemetry.observe("b", cleaned, RequestRecord("b", 1, 0, 1, 1, 1.0, 1))
    messages2 = messages + [
        {"role": "assistant", "content": None, "tool_calls": calls,
         "reasoning_content": "R2"},
        {"role": "tool", "tool_call_id": "c1", "content": "ok2"},
    ]
    cleaned2 = _clean_messages(messages2)
    record = RequestRecord("b", 1, 0, 1, 1, 1.0, 1)
    telemetry.observe("b", cleaned2, record)
    assert record.append_only is True
    assert record.prefix_ratio == 1.0

    messages3 = messages2 + [{"role": "user", "content": "new task"}]
    cleaned3 = _clean_messages(messages3)
    assert "reasoning_content" not in cleaned3[2]

    messages4 = messages3 + [
        {"role": "assistant", "content": None, "tool_calls": calls,
         "reasoning_content": "R3"},
    ]
    cleaned4 = _clean_messages(messages4)
    assert "reasoning_content" not in cleaned4[2]
    assert cleaned4[-1]["reasoning_content"] == "R3"

    messages5 = messages3 + [
        {"role": "assistant", "content": "final", "reasoning_content": "R4"},
    ]
    cleaned5 = _clean_messages(messages5)
    assert "reasoning_content" not in cleaned5[-1]

    cleaned6 = _clean_messages([
        {"role": "assistant", "content": None, "tool_calls": calls,
         "reasoning_content": "R5"},
    ])
    assert "reasoning_content" not in cleaned6[0]

    cleaned7 = _clean_messages([
        {"role": "user", "content": "u"},
        {"role": "assistant", "content": None, "tool_calls": calls,
         "reasoning": "R", "reasoning_content": "RC"},
    ])
    assert "reasoning" not in cleaned7[1]
    assert cleaned7[1]["reasoning_content"] == "RC"


def test_sse_reasoning_heartbeat_prevents_idle_stall():
    def event(payload: dict) -> bytes:
        return b"data: " + json.dumps(payload).encode("utf-8") + b"\n\n"

    chunks = [
        event({"id": "x", "choices": [{"index": 0, "delta": {
            "reasoning_content": f"r{index}"}, "finish_reason": None}]})
        for index in range(6)
    ]
    chunks.append(event({"id": "x", "choices": [{"index": 0, "delta": {
        "content": "done"}, "finish_reason": "stop"}]}))
    chunks.append(b"data: [DONE]\n\n")

    class SlowReasoning:
        def __iter__(self):
            for chunk in chunks:
                yield from chunk.splitlines(keepends=True)
                time.sleep(0.003)

    client = OpenAIStreamClient("http://example.invalid", "deepseek-flash",
                                timeout=1.0, idle_timeout=0.01, max_retries=0)
    reply = client._parse_sse(SlowReasoning())
    assert reply.reasoning == "r0r1r2r3r4r5"
    assert reply.text == "done"
    assert "r0" not in reply.text


def test_sse_premature_eof_is_retried_and_attempts_are_telemetried():
    def event(payload: dict) -> bytes:
        return b"data: " + json.dumps(payload, separators=(",", ":")).encode() + b"\n\n"

    partial = event({"choices": [{"index": 0, "delta": {"content": "partial"},
                                  "finish_reason": None}]})
    complete = b"".join([
        event({"choices": [{"index": 0, "delta": {"content": "complete"},
                            "finish_reason": "stop"}]}),
        event({"choices": [], "usage": {
            "prompt_tokens": 12, "completion_tokens": 3, "total_tokens": 15}}),
        b"data: [DONE]\n\n",
    ])

    class Handler(BaseHTTPRequestHandler):
        requests = 0

        def do_POST(self):
            length = int(self.headers.get("Content-Length", "0"))
            self.rfile.read(length)
            type(self).requests += 1
            body = partial if type(self).requests == 1 else complete
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(body)
            self.wfile.flush()
            self.close_connection = True

        def log_message(self, *_args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        telemetry = Telemetry()
        client = OpenAIStreamClient(
            f"http://127.0.0.1:{server.server_address[1]}/v1", "fake-model",
            timeout=5.0, idle_timeout=5.0, max_retries=1, telemetry=telemetry)
        reply = _run(client.complete([{"role": "user", "content": "go"}],
                                     branch_id="b"))
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)

    assert Handler.requests == 2
    assert reply.text == "complete"
    summary = telemetry.summary()
    assert summary["attempts"] == 2
    assert summary["failed_attempts"] == 1
    assert summary["retries"] == 1
    assert "prematurely" in summary["last_error"]
    failed, success = telemetry.attempts
    assert not failed.ok
    assert failed.error_type == "ModelTransportError"
    assert failed.retryable is True
    assert failed.ttft_ms is not None
    assert failed.http_status is None
    assert success.ok
    assert success.http_status == 200
    assert success.finish_reason == "stop"
    assert success.ttft_ms is not None


class _ReadLoopModel:
    def __init__(self) -> None:
        self.steps: dict[str, int] = {}

    async def complete(self, messages, tools=None, *, branch_id=None):
        count = self.steps.get(branch_id, 0) + 1
        self.steps[branch_id] = count
        return ModelReply(tool_calls=[
            ToolCall(f"r{count}", "read", {"file_path": "a.txt"})])


class _OffsetReadModel:
    """Reads a different slice each step so no stall detector fires."""

    def __init__(self) -> None:
        self.steps: dict[str, int] = {}

    async def complete(self, messages, tools=None, *, branch_id=None):
        count = self.steps.get(branch_id, 0) + 1
        self.steps[branch_id] = count
        return ModelReply(tool_calls=[ToolCall(
            f"r{count}", "read",
            {"file_path": "a.txt", "offset": count, "limit": 1})])


def test_empty_streamed_reply_is_retried_without_duplicate_side_effects():
    class Flaky(OpenAIStreamClient):
        def __init__(self) -> None:
            super().__init__("http://example.invalid", "deepseek-flash",
                             max_retries=1)
            self.calls = 0

        def _stream_once(self, payload, on_delta=None):
            self.calls += 1
            if self.calls == 1:
                raise ModelResponseError("empty streamed reply")
            return ModelReply(text="recovered")

    client = Flaky()
    reply = _run(client.complete([{"role": "user", "content": "hello"}]))
    assert client.calls == 2
    assert reply.text == "recovered"


def test_budget_hint_only_on_penultimate_tool_step(tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / "a.txt").write_text(
        "".join(f"line-{index}\n" for index in range(1, 21)), encoding="utf-8")
    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(workspace)
        store.append_user(branch, "task")
        tools = Tools(db=store.db, workspace=workspace, spill_dir=tmp_path / "spill")
        result = _run(run_branch(store, branch, _OffsetReadModel(), tools,
                                 BatchRunner(2), max_steps=10))
        assert result.state == "INCOMPLETE"
        assert result.steps == 10
        nodes = store.raw_chain(branch)
        tool_texts = [message["content"] for node in nodes
                      for message in node["messages"] if message["role"] == "tool"]
        hint = "[steward: 1 tool step remaining in current lease"
        assert sum(hint in text for text in tool_texts) == 1
        wrap = {'role': 'context', 'content': context.BUDGET_WRAP_UP_HINT}
        tool_steps = [n['messages'] for n in nodes if any(m['role'] == 'tool' for m in n['messages'])]
        assert [i for i, messages in enumerate(tool_steps, 1) if wrap in messages] == [8]
        assert not any("no workspace edits yet" in text for text in tool_texts)
        assert not any("step(s) remaining" in text for text in tool_texts)
        user_count = sum(1 for node in nodes for message in node["messages"]
                         if message["role"] == "user")
        assert user_count == 1


def test_penultimate_bash_failure_reaches_progress_before_any_hints(tmp_path):
    from steward.context import ONE_STEP_HINT, STALL_HINT, ProgressTracker

    class AdvisoryTools(Tools):
        def bash_hint(self, command, output, exit_code):
            assert (command, output, exit_code) == ('exit 7', '[exit code: 7]', 7)
            return ' Inspect\n  the\tinput. '

    ws = tmp_path / 'ws'
    ws.mkdir()
    with Store(':memory:') as store:
        branch = store.create_root(ws)
        store.append_user(branch, 'check')
        tools = AdvisoryTools(db=store.db, workspace=ws, spill_dir=tmp_path / 'spill')
        progress = ProgressTracker(error_streak=2)
        model = ScriptedModel([ModelReply(tool_calls=[ToolCall('bad', 'bash', {'command': 'exit 7'})])])
        result = _run(step(store, branch, model, tools, BatchRunner(1), step_index=3, max_steps=4, _progress=progress))
        assert progress.error_streak == 3 and progress.stall_warned
        observation, advice = store.node(result.head_id)['messages'][-2:]
        assert observation['role'] == 'tool'
        assert observation['content'] == f'[exit code: 7]\n\n{STALL_HINT}\n\n{ONE_STEP_HINT}'
        assert advice == {'role': 'context', 'content': '[Domain hint for bash: Inspect the input.]'}
        receipt, = store.receipts(branch)
        assert receipt['output'] == '[exit code: 7]' and receipt['exit_code'] == 7


@pytest.mark.parametrize(('command', 'rc', 'expected'), [
    ('pytest -q | tail -120', 0, True),
    ('pytest 2>&1 | head -200', 0, True),
    ('cargo test | tail -n 50', 0, True),
    ('make |& head -100', 0, True),
    ('pytest -k "a | b" | tail --lines=40', 0, True),
    ('pytest -k "#case" | tail --lines 50 # | cat', 0, True),
    ('make|head -n50', 0, True),
    ('make | tail -c 4096', 0, True),
    ('make | cat | head --bytes=4096', 0, True),
    (r'echo \# | tail', 0, True),
    ('pytest -q | tail -120', 1, False),
    ('grep absent file | wc -l', 0, False),
    ('false | cat', 0, False),
    ('pytest | tee results.log', 0, False),
    ('false || tail -10 file', 0, False),
    ('false || tail -10', 0, False),
    ('echo ok >| head', 0, False),
    ('cat foo | tail -n 10 otherfile', 0, False),
    ('make | head --lines=50 "app.log"', 0, False),
    ("echo 'literal | tail -120'", 0, False),
    ('echo "|" head', 0, False),
    ('echo ok # | head', 0, False),
    (r'echo \| head', 0, False),
    ('pytest | headroom', 0, False),
    ('pytest | head | wc -l', 0, False),
    ('pytest | tail; true', 0, False),
    ('echo ok\npytest | tail', 0, False),
])
def test_truncating_pipeline(command, rc, expected):
    assert context.truncating_pipeline(command, rc) is expected
    assert context.pipeline_caveat(command, rc) == (' [head/tail may mask upstream failure]' if expected else '')


def test_pipeline_hint_is_once_per_step_and_separate_from_domain_advice_and_receipts(tmp_path):
    command = 'false | tail -n 1'
    long_command = 'false ' + 'x' * 130 + ' | head -1'

    class DomainTools(Tools):
        def bash_hint(self, command, output, exit_code):
            return 'Check the logs.' if 'tail' in command else None

    ws = tmp_path / 'ws'
    ws.mkdir()
    with Store(':memory:') as store:
        branch = store.create_root(ws)
        store.append_user(branch, 'check')
        tools = DomainTools(db=store.db, workspace=ws, spill_dir=tmp_path / 'spill')
        calls = [ToolCall('short', 'bash', {'command': command}),
                 ToolCall('long', 'bash', {'command': long_command})]
        model = ScriptedModel([ModelReply(tool_calls=calls)])
        result = _run(step(store, branch, model, tools, BatchRunner(1)))
        first, second, pipeline, domain = store.node(result.head_id)['messages'][-4:]
        assert first['role'] == second['role'] == 'tool'
        assert first['content'] == second['content'] == '[exit code: 0]'
        assert pipeline == {'role': 'context', 'content': context.PIPELINE_HINT}
        assert domain == {'role': 'context', 'content': '[Domain hint for bash: Check the logs.]'}
        receipts = store.receipts(branch)
        assert [(r['command'], r['exit_code'], r['output']) for r in receipts] == [
            (command, 0, '[exit code: 0]'), (long_command, 0, '[exit code: 0]')]
        assert context.check_status(context.tree_checks(receipts, result.tree_id, ())) == ('passed', 0)

        caveat = '[head/tail may mask upstream failure]'
        folded = _fold_receipt(store, branch, result.head_id, store.young_messages(branch), None)
        assert f'{command} -> 0 {caveat}' in folded
        assert f'{long_command[:120]} -> 0 {caveat}' in folded
        summary = _review_receipt_summary(store, branch, store.raw_chain(branch), result.tree_id)
        assert f'- {command} | 0 | yes {caveat}' in summary
        assert store.receipts(branch) == receipts


def test_pipeline_hint_defers_to_wrapped_check_and_exact_pipeline_contract(tmp_path):
    checks = ('false', 'true | head -1')
    calls = [ToolCall('wrapped', 'bash', {'command': 'false | tail -n 1'}),
             ToolCall('exact', 'bash', {'command': checks[1]})]
    ws = tmp_path / 'ws'
    ws.mkdir()
    with Store(':memory:') as store:
        branch = store.create_root(ws)
        store.append_user(branch, 'verify')
        tools = Tools(db=store.db, workspace=ws, spill_dir=tmp_path / 'spill', verification_commands=checks)
        model = ScriptedModel([ModelReply(tool_calls=calls)])
        result = _run(step(store, branch, model, tools, BatchRunner(1)))
        messages = store.node(result.head_id)['messages']
        assert not any(m.get('content') == context.PIPELINE_HINT for m in messages)
        wrapped, exact = (m['content'] for m in messages if m['role'] == 'tool')
        assert wrapped.endswith("run 'false' verbatim.]")
        assert exact == '[exit code: 0]'
        receipts = store.receipts(branch)
        assert all(r['output'] == '[exit code: 0]' for r in receipts)
        assert context.tree_checks(receipts, result.tree_id, checks) == {'false': None, checks[1]: 0}
        summary = _review_receipt_summary(store, branch, store.raw_chain(branch), result.tree_id)
        assert f'- {checks[1]} | 0 | yes [head/tail may mask upstream failure]' in summary


def test_bash_hint_is_bounded_additive_and_receipt_only(tmp_path):
    from steward import RoutedTools, mcp
    from steward.tools import MAX_BASH_BYTES

    seen = []
    commands = ('true', 'echo empty', "printf '%09000d' 0; exit 17", 'echo more', 'echo last', 'echo capped')

    class AdvisoryTools(Tools):
        def extract_receipt(self, call, text):
            if call.name == 'glob':
                return 'other verifier', 0
            return super().extract_receipt(call, text)

        def bash_hint(self, command, output, exit_code):
            seen.append((command, output, exit_code))
            if command == 'true':
                raise RuntimeError('advisory unavailable')
            if command == 'echo empty':
                return '\n  '
            return '猫' * 400 if exit_code else command

    ws = tmp_path / 'ws'
    ws.mkdir()
    (ws / 'note').write_text('n' * 500)
    with Store(':memory:') as store:
        branch = store.create_root(ws)
        store.append_user(branch, 'check')
        base = AdvisoryTools(db=store.db, workspace=ws, spill_dir=tmp_path / 'spill')
        tools = mcp.McpTools(base=RoutedTools(base, split_writes=True))
        read = ToolCall('note', 'read', {'file_path': 'note'})
        calls = [ToolCall('other', 'glob', {'pattern': '*'}), ToolCall('invalid', 'bash', {})]
        calls.extend(ToolCall(str(i), 'bash', {'command': command}) for i, command in enumerate(commands))
        model = ScriptedModel([ModelReply(tool_calls=[*calls, read]), ModelReply(tool_calls=[read])])
        result = _run(step(store, branch, model, tools, BatchRunner(2)))
        messages = store.node(result.head_id)['messages']
        assert messages[-3:] == [{'role': 'context', 'content': f'[Domain hint for bash: {line}]'}
                                 for line in ('猫' * 240, 'echo more', 'echo last')]
        outputs = {m['tool_call_id']: m['content'] for m in messages if m['role'] == 'tool'}
        assert not any('Domain hint' in text for text in outputs.values())
        assert outputs['invalid'].startswith('Error:') and outputs['note'].startswith('1: nnn')
        receipts = store.receipts(branch)
        assert [r['command'] for r in receipts] == ['other verifier', *commands]
        assert seen == [(r['command'], r['output'], r['exit_code']) for r in receipts[1:6]]
        for i, receipt in enumerate(receipts[1:]):
            assert receipt['output'] == outputs[str(i)]
        assert len(outputs['2'].encode()) <= MAX_BASH_BYTES and outputs['2'].endswith('[exit code: 17]')
        log = Path(re.search(r'full output at (.*?)\]', outputs['2'])[1])
        assert log.read_bytes() == b'0' * 9000
        again = _run(step(store, branch, model, tools, BatchRunner(1)))
        assert store.node(again.head_id)['messages'][-1]['content'].startswith('[Unchanged in context: note')


def test_bash_hint_skips_probe_and_propagates_cancellation():
    from steward.loop import _ExecutedTools, _append_bash_hints

    class CancelHint(Tools):
        def bash_hint(self, command, output, exit_code):
            raise asyncio.CancelledError

    call = ToolCall('test', 'bash', {'command': 'true'})
    batch = _ExecutedTools(None, [], [(call, 'true', '[exit code: 0]', 0, None)], set())
    with Store(':memory:') as store:
        _append_bash_hints(batch, CancelHint(db=store.db, spill_dir=None, read_only_probe=True))
        with pytest.raises(asyncio.CancelledError):
            _append_bash_hints(batch, CancelHint(db=store.db, spill_dir=None))
    assert not batch.messages


def test_incomplete_branch_resumes_after_step_budget(tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / "a.txt").write_text("hello\n", encoding="utf-8")
    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(workspace)
        store.append_user(branch, "task")
        tools = Tools(db=store.db, workspace=workspace, spill_dir=tmp_path / "spill")
        first = _run(run_branch(store, branch, _ReadLoopModel(), tools,
                                BatchRunner(2), max_steps=1))
        assert first.state == "INCOMPLETE"
        second = _run(run_branch(store, branch,
                                 ScriptedModel([ModelReply(text="continued")]),
                                 tools, BatchRunner(2), max_steps=1))
        assert second.state == "COMPLETE"
        assert store.branch(branch).state == "COMPLETE"


# ---------------------------------------------------------------------------
# 8. .gitignore filtering, tracked-baseline protection and review convergence
# ---------------------------------------------------------------------------

def test_read_only_budget_closing_turn_completes_without_user_node(tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / "a.txt").write_text("hello\n", encoding="utf-8")

    class Model:
        def __init__(self) -> None:
            self.calls = 0
            self.last_tools = None
            self.last_messages: list[dict] = []

        async def complete(self, messages, tools=None, *, branch_id=None):
            self.calls += 1
            self.last_tools = tools
            self.last_messages = messages
            if tools is not None:
                return ModelReply(tool_calls=[ToolCall(
                    f"r{self.calls}", "read", {"file_path": "a.txt"})])
            return ModelReply(
                text="Investigation report: a.txt contains hello.\n\n"
                     "STEWARD_STATUS: COMPLETE")

    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(workspace)
        store.append_user(branch, "inspect a.txt")
        tools = Tools(db=store.db, workspace=workspace, spill_dir=tmp_path / "spill")
        events: list[dict] = []
        model = Model()
        result = _run(run_branch(store, branch, model, tools, BatchRunner(2),
                                 max_steps=2, on_event=events.append))

        assert result.state == "COMPLETE"
        assert result.steps == 2
        assert result.text == "Investigation report: a.txt contains hello."
        assert model.calls == 3
        assert model.last_tools is None
        assert model.last_messages[-1]["role"] == "context"
        assert "closing turn" in model.last_messages[-1]["content"]
        assert "step_limit_reached" in model.last_messages[-1]["content"]

        nodes = store.raw_chain(branch)
        users = [message for node in nodes for message in node["messages"]
                 if message["role"] == "user"]
        assert len(users) == 1
        last = store.projection(branch)[-1]
        assert last["role"] == "assistant"
        assert last["content"] == "Investigation report: a.txt contains hello."
        finalized = [event for event in events
                     if event.get("type") == "step.committed"
                     and event.get("finalized")]
        assert len(finalized) == 1
        assert finalized[0]["stop_reason"] == "step_limit_reached"
        assert finalized[0]["state"] == "COMPLETE"


def test_incomplete_budget_closing_turn_preserves_handoff(tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / "a.txt").write_text("hello\n", encoding="utf-8")

    class Model:
        def __init__(self) -> None:
            self.calls = 0

        async def complete(self, messages, tools=None, *, branch_id=None):
            self.calls += 1
            if tools is not None:
                return ModelReply(tool_calls=[ToolCall(
                    f"r{self.calls}", "read",
                    {"file_path": "a.txt", "offset": self.calls, "limit": 1})])
            return ModelReply(
                text="Done: inspected part of a.txt.\n"
                     "Remaining: finish the report and summarize.\n"
                     "STEWARD_STATUS: INCOMPLETE")

    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(workspace)
        store.append_user(branch, "inspect a.txt")
        tools = Tools(db=store.db, workspace=workspace, spill_dir=tmp_path / "spill")
        events: list[dict] = []
        model = Model()
        result = _run(run_branch(store, branch, model, tools, BatchRunner(2),
                                 max_steps=2, on_event=events.append))

        assert result.state == "INCOMPLETE"
        assert result.steps == 2
        assert result.text.startswith("Done: inspected part of a.txt.")
        assert "STEWARD_STATUS" not in result.text
        assert model.calls == 3
        nodes = store.raw_chain(branch)
        last = nodes[-1]["messages"][-1]
        assert last["role"] == "assistant"
        assert last["content"] == (
            "Done: inspected part of a.txt.\n"
            "Remaining: finish the report and summarize.")
        users = [message for node in nodes for message in node["messages"]
                 if message["role"] == "user"]
        assert len(users) == 1
        finalized = [event for event in events
                     if event.get("type") == "step.committed"
                     and event.get("finalized")]
        assert len(finalized) == 1
        assert finalized[0]["state"] == "INCOMPLETE"
        assert finalized[0]["declared_status"] == "INCOMPLETE"


def test_kernel_vetoes_unverified_edits_even_if_model_claims_complete(tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / "a.txt").write_text("one\n", encoding="utf-8")

    class Model:
        def __init__(self) -> None:
            self.calls = 0

        async def complete(self, messages, tools=None, *, branch_id=None):
            self.calls += 1
            if self.calls == 1:
                return ModelReply(tool_calls=[ToolCall("e1", "edit", {
                    "file_path": "a.txt", "old_string": "one",
                    "new_string": "two"})])
            if self.calls == 2:
                return ModelReply(tool_calls=[ToolCall(
                    "b1", "bash", {"command": "true"})])
            if self.calls == 3:
                return ModelReply(tool_calls=[ToolCall("e2", "edit", {
                    "file_path": "a.txt", "old_string": "two",
                    "new_string": "three"})])
            return ModelReply(
                text="All done and verified.\nSTEWARD_STATUS: COMPLETE")

    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(workspace)
        store.append_user(branch, "edit, verify, then edit again")
        tools = Tools(db=store.db, workspace=workspace, spill_dir=tmp_path / "spill")
        events: list[dict] = []
        model = Model()
        result = _run(run_branch(store, branch, model, tools, BatchRunner(2),
                                 max_steps=3, on_event=events.append))

        assert result.state == "INCOMPLETE"
        assert result.steps == 3
        assert result.text == "All done and verified."
        assert model.calls == 4
        assert (workspace / "a.txt").read_text() == "three\n"
        receipts = store.receipts(branch)
        assert receipts[-1]["exit_code"] == 0
        assert receipts[-1]["tree_id"] != result.tree_id
        last = store.projection(branch)[-1]
        assert last["role"] == "assistant"
        assert last["content"] == "All done and verified."
        finalized = [event for event in events
                     if event.get("type") == "step.committed"
                     and event.get("finalized")]
        assert len(finalized) == 1
        assert finalized[0]["state"] == "INCOMPLETE"
        assert finalized[0]["declared_status"] == "COMPLETE"


def test_verified_write_budget_closing_turn_completes(tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / "a.txt").write_text("one\n", encoding="utf-8")

    class Model:
        def __init__(self) -> None:
            self.calls = 0

        async def complete(self, messages, tools=None, *, branch_id=None):
            self.calls += 1
            if self.calls == 1:
                return ModelReply(tool_calls=[ToolCall("e1", "edit", {
                    "file_path": "a.txt", "old_string": "one",
                    "new_string": "two"})])
            if self.calls == 2:
                return ModelReply(tool_calls=[ToolCall(
                    "b1", "bash", {"command": "true"})])
            return ModelReply(
                text="Changed a.txt from one to two and verified it.\n"
                     "STEWARD_STATUS: COMPLETE")

    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(workspace)
        store.append_user(branch, "edit and verify")
        tools = Tools(db=store.db, workspace=workspace, spill_dir=tmp_path / "spill")
        events: list[dict] = []
        model = Model()
        result = _run(run_branch(store, branch, model, tools, BatchRunner(2),
                                 max_steps=2, on_event=events.append))

        assert result.state == "COMPLETE"
        assert result.steps == 2
        assert result.text == (
            "Changed a.txt from one to two and verified it.")
        assert model.calls == 3
        assert (workspace / "a.txt").read_text() == "two\n"
        finalized = [event for event in events
                     if event.get("type") == "step.committed"
                     and event.get("finalized")]
        assert len(finalized) == 1
        assert finalized[0]["state"] == "COMPLETE"
        assert finalized[0]["declared_status"] == "COMPLETE"


def test_progress_damper_stops_repeated_identical_reads_early(tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / "a.txt").write_text("hello\n", encoding="utf-8")

    class Model:
        def __init__(self) -> None:
            self.calls = 0

        async def complete(self, messages, tools=None, *, branch_id=None):
            self.calls += 1
            if tools is not None:
                return ModelReply(tool_calls=[ToolCall(
                    "same", "read", {"file_path": "a.txt"})])
            return ModelReply(
                text="Stopped after repeated identical reads.\n"
                     "STEWARD_STATUS: INCOMPLETE")

    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(workspace)
        store.append_user(branch, "inspect a.txt")
        tools = Tools(db=store.db, workspace=workspace, spill_dir=tmp_path / "spill")
        events: list[dict] = []
        model = Model()
        result = _run(run_branch(store, branch, model, tools, BatchRunner(2),
                                 max_steps=120, on_event=events.append))

        assert result.state == "INCOMPLETE"
        assert result.steps == 4
        assert result.steps < 120
        assert model.calls == 5
        assert result.tool_counts == {"read": 4}
        nodes = store.raw_chain(branch)
        tool_texts = [message["content"] for node in nodes
                      for message in node["messages"] if message["role"] == "tool"]
        assert sum("stall-detected" in text for text in tool_texts) == 1
        assert not any("1 tool step remaining" in text for text in tool_texts)
        assert result.text.startswith("Stopped after repeated identical reads.")
        assert "STEWARD_STATUS" not in result.text
        finalized = [event for event in events
                     if event.get("type") == "step.committed"
                     and event.get("finalized")]
        assert len(finalized) == 1
        assert finalized[0]["stop_reason"] == "stall_detected"
        assert finalized[0]["state"] == "INCOMPLETE"


def test_progress_damper_stops_snapshot_oscillation(tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / "a.txt").write_text("base\n", encoding="utf-8")

    class Model:
        def __init__(self) -> None:
            self.calls = 0

        async def complete(self, messages, tools=None, *, branch_id=None):
            self.calls += 1
            if tools is None:
                return ModelReply(
                    text="Stopped after oscillating snapshots.\n"
                         "STEWARD_STATUS: INCOMPLETE")
            content = "one\n" if self.calls % 2 else "two\n"
            return ModelReply(tool_calls=[ToolCall(
                f"w{self.calls}", "write",
                {"file_path": "a.txt", "content": content})])

    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(workspace)
        store.append_user(branch, "write a.txt")
        tools = Tools(db=store.db, workspace=workspace, spill_dir=tmp_path / "spill")
        model = Model()
        result = _run(run_branch(store, branch, model, tools, BatchRunner(2),
                                 max_steps=120))

        assert result.state == "INCOMPLETE"
        assert result.steps == 6
        assert model.calls == 7
        nodes = store.raw_chain(branch)
        tool_texts = [message["content"] for node in nodes
                      for message in node["messages"] if message["role"] == "tool"]
        assert sum("stall-detected" in text for text in tool_texts) == 1
        assert result.text.startswith("Stopped after oscillating snapshots.")


def test_single_revert_and_markdown_closing_status_behave_cleanly(tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / "a.txt").write_text("base\n", encoding="utf-8")

    # 1. A normal probe edit -> revert -> real fix must never trigger stall-detected.
    script = ScriptedModel([
        ModelReply(tool_calls=[ToolCall("w1", "write", {
            "file_path": "a.txt", "content": "probe\n"})]),
        ModelReply(tool_calls=[ToolCall("w2", "write", {
            "file_path": "a.txt", "content": "base\n"})]),
        ModelReply(tool_calls=[ToolCall("w3", "write", {
            "file_path": "a.txt", "content": "fixed\n"})]),
        ModelReply(tool_calls=[ToolCall("b1", "bash", {"command": "true"})]),
        ModelReply(text="done"),
    ])
    with Store(tmp_path / "s1.db") as store:
        branch = store.create_root(workspace)
        store.append_user(branch, "fix a.txt")
        tools = Tools(db=store.db, workspace=workspace, spill_dir=tmp_path / "sp1")
        result = _run(run_branch(store, branch, script, tools, BatchRunner(2)))
        assert result.state == "COMPLETE"
        tool_texts = [m["content"] for node in store.raw_chain(branch)
                      for m in node["messages"] if m["role"] == "tool"]
        assert not any("stall-detected" in text for text in tool_texts)

    # 2. Pre-edit bash receipt on root_tree must not approve a failed edit;
    #    markdown-wrapped STEWARD_STATUS is parsed and stripped cleanly.
    class FailedEditAfterBash:
        def __init__(self) -> None:
            self.calls = 0

        async def complete(self, messages, tools=None, *, branch_id=None):
            self.calls += 1
            if self.calls == 1:
                return ModelReply(tool_calls=[ToolCall(
                    "b1", "bash", {"command": "true"})])
            if self.calls == 2:
                return ModelReply(tool_calls=[ToolCall("e1", "edit", {
                    "file_path": "a.txt", "old_string": "does-not-exist",
                    "new_string": "x"})])
            return ModelReply(
                text="Claimed done.\n\n`STEWARD_STATUS: COMPLETE`",
                reasoning="closing thought")

    (workspace / "a.txt").write_text("base\n", encoding="utf-8")
    with Store(tmp_path / "s2.db") as store:
        branch = store.create_root(workspace)
        store.append_user(branch, "edit a.txt")
        tools = Tools(db=store.db, workspace=workspace, spill_dir=tmp_path / "sp2")
        events: list[dict] = []
        result = _run(run_branch(store, branch, FailedEditAfterBash(), tools,
                                 BatchRunner(2), max_steps=2, on_event=events.append))
        assert result.state == "INCOMPLETE"
        assert result.text == "Claimed done."
        finalized = [e for e in events if e.get("finalized")]
        assert finalized[0]["declared_status"] == "COMPLETE"
        assert finalized[0]["state"] == "INCOMPLETE"
        last_msg = store.raw_chain(branch)[-1]["messages"][-1]
        assert last_msg["reasoning_content"] == "closing thought"


def test_parallel_failures_warn_per_resolved_target_without_stopping(tmp_path, monkeypatch):
    ws = tmp_path / 'ws'
    ws.mkdir()
    (ws / 'ok').write_text('ok')
    with Store(tmp_path / 's.db') as store:
        branch = store.create_root(ws)
        store.append_user(branch, 'inspect')
        tools = Tools(db=store.db, workspace=ws)
        monkeypatch.setattr(tools, 'resolve_call', lambda name, args: (args['file_path'].split('-')[0], args))
        calls = [ToolCall(path, 'read', {'file_path': path}) for path in ('missing-a', 'missing-b', 'ok')]
        batch = ModelReply(tool_calls=calls)
        model = ScriptedModel([batch] * 6 + [ModelReply(text='done')])
        result = _run(run_branch(store, branch, model, tools, BatchRunner(3)))
        assert result.state == 'COMPLETE' and result.steps == 7
        notes = [m['content'] for m in store.projection(branch) if m['role'] == 'context' and 'missing' in m['content']]
        assert len(notes) == 2 and '3' in notes[0] and '6' in notes[1]
        assert context.STALL_HINT not in str(model.calls)


def test_progress_damper_stops_repeated_tool_errors(tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / "a.txt").write_text("hello\n", encoding="utf-8")

    class Model:
        def __init__(self) -> None:
            self.calls = 0

        async def complete(self, messages, tools=None, *, branch_id=None):
            self.calls += 1
            if tools is None:
                return ModelReply(
                    text="Stopped after repeated tool errors.\n"
                         "STEWARD_STATUS: INCOMPLETE")
            return ModelReply(tool_calls=[ToolCall(
                f"r{self.calls}", "read",
                {"file_path": f"missing-{self.calls}.txt"})])

    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(workspace)
        store.append_user(branch, "inspect missing files")
        tools = Tools(db=store.db, workspace=workspace, spill_dir=tmp_path / "spill")
        model = Model()
        result = _run(run_branch(store, branch, model, tools, BatchRunner(2),
                                 max_steps=120))

        assert result.state == "INCOMPLETE"
        assert result.steps == 5
        assert model.calls == 6
        nodes = store.raw_chain(branch)
        tool_texts = [message["content"] for node in nodes
                      for message in node["messages"] if message["role"] == "tool"]
        assert sum("stall-detected" in text for text in tool_texts) == 1
        assert result.text.startswith("Stopped after repeated tool errors.")


def test_empty_closing_reply_is_incomplete_without_empty_node(tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / "a.txt").write_text("hello\n", encoding="utf-8")
    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(workspace)
        store.append_user(branch, "inspect")
        tools = Tools(db=store.db, workspace=workspace, spill_dir=tmp_path / "spill")
        model = _ReadLoopModel()
        events: list[dict] = []
        before = len(store.raw_chain(branch))
        result = _run(run_branch(store, branch, model, tools, BatchRunner(2),
                                 max_steps=1, on_event=events.append))

        assert result.state == "INCOMPLETE"
        assert result.steps == 1
        assert result.text == ""
        assert model.steps[branch] == 2
        nodes = store.raw_chain(branch)
        assert len(nodes) == before + 1
        assert [message["role"] for message in nodes[-1]["messages"]] == [
            "context", "assistant", "tool"]
        assert not [event for event in events
                    if event.get("type") == "step.committed"
                    and event.get("finalized")]


def test_default_step_budgets_are_120():
    assert inspect.signature(run_branch).parameters["max_steps"].default == 120
    assert inspect.signature(run_turn_inplace).parameters["max_steps"].default == 120
    assert inspect.signature(solve_with_review).parameters[
        "author_max_steps"].default == 120


def test_gitignore_filtering_and_tracked_baseline(tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".gitignore").write_text(
        "src-tauri/gen/*\n"
        "!src-tauri/gen/android/\n"
        "!src-tauri/gen/android/**\n"
        "/docs\n",
        encoding="utf-8")
    for relative in (
        "src-tauri/gen/schemas/acl-manifests.json",
        "src-tauri/gen/android/App.kt",
        "src-tauri/gen/other.txt",
        "docs/note.md",
        "pkg/docs/keep.md",
    ):
        path = workspace / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(relative + "\n", encoding="utf-8")
    (workspace / "tracked.log").write_text("tracked\n", encoding="utf-8")

    patterns = snapshots.ignore_patterns(workspace)
    assert snapshots.is_ignored("src-tauri/gen/schemas/acl-manifests.json", patterns)
    assert not snapshots.is_ignored("src-tauri/gen/android/App.kt", patterns)
    assert snapshots.is_ignored("docs/note.md", patterns)
    assert not snapshots.is_ignored("pkg/docs/keep.md", patterns)
    files = {relative for relative, _ in snapshots.workspace_files(workspace)}
    assert "src-tauri/gen/schemas/acl-manifests.json" not in files
    assert "src-tauri/gen/other.txt" not in files
    assert "src-tauri/gen/android/App.kt" in files
    assert "docs/note.md" not in files
    assert "pkg/docs/keep.md" in files

    (workspace / ".stewardignore").write_text("!docs/note.md\n", encoding="utf-8")
    patterns = snapshots.ignore_patterns(workspace)
    assert not snapshots.is_ignored("docs/note.md", patterns)
    files = {relative for relative, _ in snapshots.workspace_files(workspace)}
    assert "docs/note.md" in files

    with Store(tmp_path / "s.db") as store:
        base = snapshots.capture(store.db, workspace)
        base_files = snapshots.list_files(store.db, base)
        assert "tracked.log" in base_files
        assert "src-tauri/gen/schemas/acl-manifests.json" not in base_files
        (workspace / ".gitignore").write_text("*.log\n", encoding="utf-8")
        tracked = snapshots.capture(store.db, workspace, base_tree_id=base)
        assert "tracked.log" in snapshots.list_files(store.db, tracked)
        (workspace / "new.log").write_text("new\n", encoding="utf-8")
        after = snapshots.capture(store.db, workspace, base_tree_id=tracked)
        assert "tracked.log" in snapshots.list_files(store.db, after)
        assert "new.log" not in snapshots.list_files(store.db, after)


def test_blind_review_file_cap_and_forced_verdict(tmp_path):
    class ToolLoopThenVerdict:
        def __init__(self) -> None:
            self.calls: list[tuple[list[dict], object]] = []

        async def complete(self, messages, tools=None, *, branch_id=None):
            self.calls.append((messages, tools))
            if tools is not None:
                return ModelReply(tool_calls=[
                    ToolCall(f"r{len(self.calls)}", "read", {"file_path": "small.txt"})])
            return ModelReply(
                text="VERDICT: APPROVED\nThe change is acceptable.\n"
                     "STEWARD_STATUS: COMPLETE")

    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / "big.txt").write_text(("old-" + "x" * 100 + "\n") * 2000,
                                       encoding="utf-8")
    (workspace / "small.txt").write_text("small old\n", encoding="utf-8")
    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(workspace)
        store.append_user(branch, "change both files")
        base_tree = store.tree_id(branch)
        (workspace / "big.txt").write_text(("new-" + "x" * 100 + "\n") * 2000,
                                           encoding="utf-8")
        (workspace / "small.txt").write_text("small change\n", encoding="utf-8")
        candidate_tree = snapshots.capture(store.db, workspace, base_tree_id=base_tree)
        candidate_head = store.append_node(
            branch, [{"role": "assistant", "content": "done"}], tree_id=candidate_tree)

        model = ToolLoopThenVerdict()
        review = _run(blind_review(store, candidate_head, "change both files", model,
                                   BatchRunner(2), baseline_tree=base_tree, max_steps=2,
                                   spill_dir=tmp_path / "spill"))
        assert review.verdict == "APPROVED"
        assert review.state == "COMPLETE"
        assert review.steps == 2
        assert review.tool_counts == {"read": 2}
        assert model.calls[-1][1] is None
        projection = store.projection(review.branch_id,
                                      default_system_prompt=REVIEW_SYSTEM_PROMPT)
        user_text = "\n".join(str(message.get("content", "")) for message in projection
                              if message.get("role") == "user")
        assert "Changed files (2): big.txt, small.txt" in user_text
        assert "Diff complete: no; truncated: big.txt\n" in user_text
        assert "... [file diff truncated; use read on big.txt if needed]" in user_text
        assert "+small change" in user_text
        assert "Step budget reached." not in user_text


def test_read_only_budget_hint_is_neutral(tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / "a.txt").write_text(
        "".join(f"line-{index}\n" for index in range(1, 11)), encoding="utf-8")
    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(workspace)
        store.append_user(branch, "inspect")
        tools = Tools(db=store.db, workspace=None, tree_id=store.tree_id(branch),
                      spill_dir=tmp_path / "spill")
        result = _run(run_branch(store, branch, _OffsetReadModel(), tools,
                                 BatchRunner(2), max_steps=4))
        assert result.state == "INCOMPLETE"
        assert result.steps == 4
        nodes = store.raw_chain(branch)
        tool_texts = [message["content"] for node in nodes
                      for message in node["messages"] if message["role"] == "tool"]
        hint = "[steward: 1 tool step remaining in current lease"
        assert sum(hint in text for text in tool_texts) == 1
        assert not any("finish inspection" in text for text in tool_texts)
        assert not any("complete verification" in text for text in tool_texts)
        assert not any("stall-detected" in text for text in tool_texts)


# ---------------------------------------------------------------------------
# 9. Reasoning effort, edit fallbacks/preview and dirty-after-receipt reminder
# ---------------------------------------------------------------------------

def test_openai_client_default_stream_timeout_is_relaxed():
    client = OpenAIStreamClient("http://example.invalid", "deepseek-flash")
    assert client.timeout == 900.0
    assert client.idle_timeout == 240.0
    assert min(client.timeout, client.idle_timeout) == 240.0


def test_reasoning_effort_payload_view_and_telemetry():
    class Capturing(OpenAIStreamClient):
        def __init__(self, **kwargs):
            super().__init__("http://example.invalid", "deepseek-flash", **kwargs)
            self.payloads: list[dict] = []

        def _stream_once(self, payload):
            self.payloads.append(payload)
            return ModelReply(text="ok", reasoning="think")

    assert VALID_REASONING_EFFORTS == frozenset(
        {"minimal", "low", "medium", "high", "xhigh", "max", "ultra", "persistent"})
    telemetry = Telemetry()
    client = Capturing(telemetry=telemetry, reasoning_effort="high")
    _run(client.complete([{"role": "user", "content": "hi"}]))
    assert client.payloads[-1]["reasoning_effort"] == "high"
    assert telemetry.records[-1].reasoning_chars == 5
    assert telemetry.records[-1].reasoning_effort == "high"
    assert telemetry.summary()["reasoning_chars"] == 5

    _run(client.complete([{"role": "user", "content": "hi"}], reasoning_effort=None))
    assert "reasoning_effort" not in client.payloads[-1]
    assert telemetry.records[-1].reasoning_effort is None

    view = client.with_effort("low")
    assert view.telemetry is telemetry
    _run(view.complete([{"role": "user", "content": "hi"}]))
    assert client.payloads[-1]["reasoning_effort"] == "low"
    assert telemetry.records[-1].reasoning_effort == "low"

    with pytest.raises(ValueError):
        OpenAIStreamClient("http://example.invalid", "m", reasoning_effort="bogus")
    with pytest.raises(ValueError):
        client.with_effort("bogus")
    with pytest.raises(ValueError):
        _run(client.complete([{"role": "user", "content": "hi"}], reasoning_effort="bogus"))


def test_workflow_stage_effort_binding(tmp_path):
    class EffortModel:
        def __init__(self) -> None:
            self.efforts: list[str] = []
            self.author_calls = 0

        def with_effort(self, effort):
            self.efforts.append(effort)
            return self

        async def complete(self, messages, tools=None, *, branch_id=None):
            system = next((str(m.get("content", "")) for m in messages
                           if m.get("role") == "system"), "")
            if "independent code reviewer" in system:
                return ModelReply(text="VERDICT: APPROVED\nlooks good")
            self.author_calls += 1
            if self.author_calls == 1:
                return ModelReply(tool_calls=[ToolCall("e1", "edit", {
                    "file_path": "a.txt", "old_string": "one", "new_string": "two"})])
            return ModelReply(text="done")

    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / "a.txt").write_text("one\n", encoding="utf-8")
    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(workspace)
        base_node = store.branch(branch).head_id
        model = EffortModel()
        result = _run(solve_with_review(
            store, base_node, "change one to two", model, BatchRunner(2),
            workspace=tmp_path / "author", author_max_steps=2, review_max_steps=2,
            author_effort="low", review_effort="high",
            destroy_author_workspace=True, spill_dir=tmp_path / "spill"))
        assert result.author_state == "COMPLETE"
        assert result.review.verdict == "APPROVED"
        assert model.efforts == ["low", "high"]


def test_probe_effort_binding(tmp_path):
    class ProbeModel:
        def __init__(self) -> None:
            self.efforts: list[str] = []

        def with_effort(self, effort):
            self.efforts.append(effort)
            return self

        async def complete(self, messages, tools=None, *, branch_id=None):
            return ModelReply(text="conclusion")

    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / "a.txt").write_text("one\n", encoding="utf-8")
    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(workspace)
        model = ProbeModel()
        probe = _run(run_probe(store, store.branch(branch).head_id, "inspect", model,
                               BatchRunner(2), reasoning_effort="medium",
                               spill_dir=tmp_path / "spill"))
        assert probe.state == "COMPLETE"
        assert model.efforts == ["medium"]


def test_edit_whitespace_indent_fallback_and_preview(tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / "a.py").write_text("def f():\n    value = 1\n    return value\n",
                                    encoding="utf-8")
    with Store(tmp_path / "s.db") as store:
        store.create_root(workspace)
        tools = Tools(db=store.db, workspace=workspace, spill_dir=tmp_path / "spill")

        out = _call(tools, "edit", {
            "file_path": "a.py",
            "old_string": "    value = 1   \n    return value",
            "new_string": "    value = 2\n    return value"})
        assert out.startswith("Updated a.py (lines 2-3):")
        assert "2:     value = 2" in out
        assert (workspace / "a.py").read_text() == (
            "def f():\n    value = 2\n    return value\n")

        (workspace / "a.py").write_text("def f():\n    value = 2\n    return value\n",
                                        encoding="utf-8")
        out = _call(tools, "edit", {
            "file_path": "a.py",
            "old_string": "  value = 2\n  return value",
            "new_string": "  value = 3\n  return value"})
        assert out.startswith("Updated a.py (lines 2-3):")
        assert (workspace / "a.py").read_text() == (
            "def f():\n    value = 3\n    return value\n")

        (workspace / "a.py").write_text("x\nx\n", encoding="utf-8")
        out = _call(tools, "edit", {"file_path": "a.py", "old_string": "x",
                                    "new_string": "y", "replace_all": True})
        assert out == "Updated a.py (2 replacements)"
        assert (workspace / "a.py").read_text() == "y\ny\n"

        (workspace / "a.py").write_text("x\nx\n", encoding="utf-8")
        ambiguous = _call(tools, "edit", {"file_path": "a.py", "old_string": "x",
                                          "new_string": "y"})
        assert "matched 2 locations" in ambiguous

        (workspace / "a.py").write_text("before\nTARGET\nafter\n", encoding="utf-8")
        out = _call(tools, "edit", {
            "file_path": "a.py", "old_string": "TARGET",
            "new_string": "\n".join(f"n{index}" for index in range(25))})
        assert out.startswith("Updated a.py (lines 2-26):")
        assert "..." in out
        assert len(out.splitlines()) <= 21


def test_edit_result_has_no_verification_nag(tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / "a.txt").write_text("one\n", encoding="utf-8")
    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(workspace)
        store.append_user(branch, "edit then inspect")
        tools = Tools(db=store.db, workspace=workspace, spill_dir=tmp_path / "spill")
        model = ScriptedModel([
            ModelReply(tool_calls=[ToolCall("e1", "edit", {
                "file_path": "a.txt", "old_string": "one", "new_string": "two"})]),
            ModelReply(tool_calls=[ToolCall("r1", "read", {"file_path": "a.txt"})]),
            ModelReply(text="done"),
        ])
        result = _run(run_branch(store, branch, model, tools, BatchRunner(2),
                                 max_steps=3))
        assert result.state == "COMPLETE"
        nodes = store.raw_chain(branch)
        tool_texts = [message["content"] for node in nodes
                      for message in node["messages"] if message["role"] == "tool"]
        assert tool_texts[0] == "Updated a.txt (lines 1-1):\n1: two"


def test_system_prompt_allows_parallel_investigation():
    assert "parallel `read`/`glob`/`grep`" in DEFAULT_SYSTEM_PROMPT
    assert "Any file modification must go through `edit` or `write`" in DEFAULT_SYSTEM_PROMPT
    assert "session spill file" in DEFAULT_SYSTEM_PROMPT


# ---------------------------------------------------------------------------
# 10. Part 2 runtime mechanics: non-zero receipts, hot-tail folding, leases
# ---------------------------------------------------------------------------

def test_nonzero_bash_receipt_recorded_and_blocks_verification(tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / "a.txt").write_text("one\n", encoding="utf-8")

    class Model:
        def __init__(self) -> None:
            self.calls = 0
            self.closing_prompt = ""

        async def complete(self, messages, tools=None, *, branch_id=None):
            self.calls += 1
            if tools is None:
                self.closing_prompt = str(messages[-1].get("content", ""))
                return ModelReply(text="Claiming done.\nSTEWARD_STATUS: COMPLETE")
            if self.calls == 1:
                return ModelReply(tool_calls=[ToolCall("e1", "edit", {
                    "file_path": "a.txt", "old_string": "one", "new_string": "two"})])
            return ModelReply(tool_calls=[ToolCall("b1", "bash", {"command": "exit 1"})])

    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(workspace)
        store.append_user(branch, "edit then fail test")
        tools = Tools(db=store.db, workspace=workspace, spill_dir=tmp_path / "spill")
        model = Model()
        result = _run(run_branch(store, branch, model, tools, BatchRunner(2), max_steps=2))

        assert result.state == "INCOMPLETE"
        assert result.steps == 2
        receipts = store.receipts(branch)
        assert len(receipts) == 1
        assert receipts[0]["command"] == "exit 1"
        assert receipts[0]["exit_code"] == 1
        assert receipts[0]["tree_id"] == result.tree_id
        assert "verified_on_current_tree=False" in model.closing_prompt
        assert "last_bash_exit=1" in model.closing_prompt


def test_multi_cycle_edits_are_clean_and_failed_receipts_are_recorded(tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / "a.txt").write_text("v0\n", encoding="utf-8")

    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(workspace)
        store.append_user(branch, "multi-cycle edits and checks")
        tools = Tools(db=store.db, workspace=workspace, spill_dir=tmp_path / "spill")
        model = ScriptedModel([
            ModelReply(tool_calls=[ToolCall("e1", "edit", {
                "file_path": "a.txt", "old_string": "v0", "new_string": "v1"})]),
            ModelReply(tool_calls=[ToolCall("e2", "edit", {
                "file_path": "a.txt", "old_string": "v1", "new_string": "v2"})]),
            ModelReply(tool_calls=[ToolCall("b1", "bash", {"command": "exit 1"})]),
            ModelReply(tool_calls=[ToolCall("e3", "edit", {
                "file_path": "a.txt", "old_string": "v2", "new_string": "v3"})]),
            ModelReply(tool_calls=[ToolCall("b2", "bash", {"command": "true"})]),
            ModelReply(tool_calls=[ToolCall("e4", "edit", {
                "file_path": "a.txt", "old_string": "v3", "new_string": "v4"})]),
            ModelReply(tool_calls=[ToolCall("e5", "edit", {
                "file_path": "a.txt", "old_string": "v4", "new_string": "v5"})]),
            ModelReply(text="finished"),
        ])
        result = _run(run_branch(store, branch, model, tools, BatchRunner(2), max_steps=12))
        assert result.state == "COMPLETE"

        nodes = store.raw_chain(branch)
        tool_nodes = [
            [m["content"] for m in node["messages"] if m["role"] == "tool"]
            for node in nodes
            if any(m["role"] == "tool" for m in node["messages"])
        ]
        reminded_steps = [
            idx + 1 for idx, texts in enumerate(tool_nodes)
            if any("dirty-after-last-receipt" in t for t in texts)
        ]
        assert not reminded_steps

        receipts = store.receipts(branch)
        assert [(r["command"], r["exit_code"]) for r in receipts] == [
            ("exit 1", 1),
            ("true", 0),
        ]


def test_adaptive_hot_tail_folding_and_live_diff(tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / "modified.txt").write_text("before\n", encoding="utf-8")
    files = []
    for idx in range(15):
        name = f"chunk_{idx:02d}.txt"
        body = "".join(f"marker-{idx:02d}-line-{line:03d}-" + ("z" * 24) + "\n"
                       for line in range(460))
        (workspace / name).write_text(body, encoding="utf-8")
        files.append(name)

    spill_dir = tmp_path / "spill"
    spill_dir.mkdir()
    (spill_dir / 'logs').mkdir()
    spill_file = spill_dir / 'logs' / ('bash-' + '0' * 32 + '.log')
    spill_file.write_text("spill-output\n", encoding="utf-8")

    class MediumReader:
        def __init__(self) -> None:
            self.step_no = 0

        async def complete(self, messages, tools=None, *, branch_id=None):
            self.step_no += 1
            if self.step_no == 1:
                return ModelReply(
                    reasoning="Inspecting modified file and spill log first",
                    tool_calls=[
                        ToolCall("m-edit", "edit", {
                            "file_path": "modified.txt",
                            "old_string": "before",
                            "new_string": "after",
                        }),
                        ToolCall("m-read", "read", {"file_path": "modified.txt"}),
                        ToolCall("s-read", "read", {"file_path": str(spill_file)}),
                    ],
                )
            file_idx = self.step_no - 2
            if file_idx < len(files):
                return ModelReply(tool_calls=[ToolCall(
                    f"r-{file_idx}", "read", {"file_path": files[file_idx]})])
            return ModelReply(text="all chunks read")

    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(workspace)
        store.append_user(branch, "read all medium chunks")
        tools = Tools(db=store.db, workspace=workspace, spill_dir=spill_dir)
        model = MediumReader()
        runner = BatchRunner(4)

        fold_step = None
        head_at_fold = None
        for idx in range(1, 17):
            res = _run(step(store, branch, model, tools, runner, step_index=idx, max_steps=20))
            if res.folded:
                fold_step = idx
                head_at_fold = res.head_id
                break

        assert fold_step is not None, "expected adaptive fold to trigger once context crossed 280 KB"
        folds = store.folds(branch)
        assert len(folds) == 1
        fold = folds[0]
        # Hot-tail preservation: checkpoint must anchor strictly earlier than head_id!
        assert fold["checkpoint_node_id"] != head_at_fold
        receipt = fold["receipt"]
        assert len(receipt) <= 2000
        assert receipt.startswith("[Earlier work folded:")
        assert 'changed_files=1 (+1/-1): modified.txt (+1/-1)' in receipt
        assert '-before\n+after' in receipt
        assert '## Recon Evidence Index' not in receipt
        assert str(spill_file) not in receipt

        # Projection keeps initial user task, fold receipt, AND recent hot-tail tool results unfurled!
        projection = store.projection(branch, default_system_prompt=DEFAULT_SYSTEM_PROMPT)
        assert projection[1]["content"] == "read all medium chunks"
        assert any(str(m.get("content", "")).startswith("[Earlier work folded:")
                   for m in projection)
        tail_tool_msgs = [m for m in projection if m.get("role") == "tool"]
        assert len(tail_tool_msgs) >= 2
        latest_marker = f"marker-{fold_step - 2:02d}-"
        assert any(latest_marker in str(m.get("content", "")) for m in tail_tool_msgs)


def test_lease_read_only_converges_at_step_25(tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / "a.txt").write_text(
        "".join(f"line-{i}\n" for i in range(1, 60)), encoding="utf-8")

    class ReadOnlyModel:
        def __init__(self) -> None:
            self.tool_steps = 0
            self.checkpoint_prompts: list[str] = []

        async def complete(self, messages, tools=None, *, branch_id=None):
            if tools is None:
                self.checkpoint_prompts.append(str(messages[-1].get("content", "")))
                return ModelReply(text="Investigation complete.\nSTEWARD_STATUS: COMPLETE")
            assert messages[-1]["role"] != "assistant"
            self.tool_steps += 1
            return ModelReply(tool_calls=[ToolCall(
                f"r{self.tool_steps}", "read",
                {"file_path": "a.txt", "offset": self.tool_steps, "limit": 1})])

    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(workspace)
        store.append_user(branch, "explore a.txt")
        tools = Tools(db=store.db, workspace=workspace, spill_dir=tmp_path / "spill")
        events: list[dict] = []
        model = ReadOnlyModel()
        result = _run(run_branch(store, branch, model, tools, BatchRunner(2),
                                 max_steps=120, on_event=events.append))

        assert result.state == "COMPLETE"
        assert result.steps == 25
        assert result.text == "Investigation complete."
        assert "STEWARD_STATUS" not in result.text
        assert len(model.checkpoint_prompts) == 1
        assert "steps_used=25/120" in model.checkpoint_prompts[0]
        assert "mode=read_only" in model.checkpoint_prompts[0]

        nodes = store.raw_chain(branch)
        users = [m for node in nodes for m in node["messages"] if m["role"] == "user"]
        assert len(users) == 1
        finalized = [e for e in events
                     if e.get("type") == "step.committed" and e.get("finalized")]
        assert len(finalized) == 1
        assert finalized[0]["stop_reason"] == "lease_checkpoint"
        assert finalized[0]["state"] == "COMPLETE"


def test_lease_edit_upgrades_to_50_and_renews_cleanly(tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / "a.txt").write_text(
        "".join(f"line-{i}\n" for i in range(1, 80)), encoding="utf-8")

    class EditAndRenewModel:
        def __init__(self) -> None:
            self.tool_steps = 0
            self.checkpoints: list[tuple[int, str]] = []
            self.step51_last_msg: dict | None = None
            self.step52_last_msg: dict | None = None

        async def complete(self, messages, tools=None, *, branch_id=None):
            if tools is None:
                self.checkpoints.append((self.tool_steps, str(messages[-1].get("content", ""))))
                return ModelReply(
                    text="Phase 1 done; fixing tests next.\nSTEWARD_STATUS: RENEW")
            assert messages[-1]["role"] != "assistant"
            self.tool_steps += 1
            if self.tool_steps == 1:
                return ModelReply(tool_calls=[ToolCall(
                    "r1", "read", {"file_path": "a.txt", "offset": 1, "limit": 1})])
            if self.tool_steps == 2:
                return ModelReply(tool_calls=[ToolCall("e2", "edit", {
                    "file_path": "a.txt", "old_string": "line-1\n", "new_string": "line-1-fixed\n"})])
            if self.tool_steps <= 50:
                return ModelReply(tool_calls=[ToolCall(
                    f"r{self.tool_steps}", "read",
                    {"file_path": "a.txt", "offset": self.tool_steps, "limit": 1})])
            if self.tool_steps == 51:
                self.step51_last_msg = dict(messages[-1])
                return ModelReply(tool_calls=[ToolCall("b51", "bash", {"command": "true"})])
            self.step52_last_msg = dict(messages[-1])
            return ModelReply(text="Fixed and verified.")

    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(workspace)
        store.append_user(branch, "edit and run long fix")
        tools = Tools(db=store.db, workspace=workspace, spill_dir=tmp_path / "spill")
        events: list[dict] = []
        model = EditAndRenewModel()
        result = _run(run_branch(store, branch, model, tools, BatchRunner(2),
                                 max_steps=70, on_event=events.append))

        assert result.state == "COMPLETE"
        assert result.steps == 52
        assert result.text == "Fixed and verified."
        # Automatic upgrade skipped step 25 checkpoint and paused at step 50.
        assert len(model.checkpoints) == 1
        assert model.checkpoints[0][0] == 50
        assert "steps_used=50/70" in model.checkpoints[0][1]
        assert "mode=workspace_modified" in model.checkpoints[0][1]

        # Renewal hint delivered transiently on step 51's tool message only.
        assert model.step51_last_msg is not None
        assert model.step51_last_msg["role"] == "tool"
        assert "lease renewed" in model.step51_last_msg["content"]
        assert "Phase 1 done; fixing tests next." in model.step51_last_msg["content"]
        assert model.step52_last_msg is not None
        assert model.step52_last_msg["role"] == "tool"
        assert "lease renewed" not in model.step52_last_msg["content"]

        # Zero fake user nodes in store; lease.renewed event emitted.
        nodes = store.raw_chain(branch)
        users = [m for node in nodes for m in node["messages"] if m["role"] == "user"]
        assert len(users) == 1
        renewed = [e for e in events if e.get("type") == "lease.renewed"]
        assert len(renewed) == 1
        assert renewed[0]["steps"] == 50
        assert renewed[0]["lease_limit"] == 70
        assert renewed[0]["reason"] == "renewed"


def test_lease_rejects_unverified_complete_and_grants_verify_extension(tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / "a.txt").write_text(
        "".join(f"line-{i}\n" for i in range(1, 80)), encoding="utf-8")

    class PrematureCompleteModel:
        def __init__(self) -> None:
            self.tool_steps = 0
            self.step51_last_msg: dict | None = None

        async def complete(self, messages, tools=None, *, branch_id=None):
            if tools is None:
                return ModelReply(text="Done without running tests.\nSTEWARD_STATUS: COMPLETE")
            assert messages[-1]["role"] != "assistant"
            self.tool_steps += 1
            if self.tool_steps == 1:
                return ModelReply(tool_calls=[ToolCall("e1", "edit", {
                    "file_path": "a.txt", "old_string": "line-1\n", "new_string": "line-1-new\n"})])
            if self.tool_steps <= 50:
                return ModelReply(tool_calls=[ToolCall(
                    f"r{self.tool_steps}", "read",
                    {"file_path": "a.txt", "offset": self.tool_steps, "limit": 1})])
            if self.tool_steps == 51:
                self.step51_last_msg = dict(messages[-1])
                return ModelReply(tool_calls=[ToolCall("b51", "bash", {"command": "true"})])
            return ModelReply(text="Verified after extension.")

    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(workspace)
        store.append_user(branch, "patch and verify")
        tools = Tools(db=store.db, workspace=workspace, spill_dir=tmp_path / "spill")
        events: list[dict] = []
        model = PrematureCompleteModel()
        result = _run(run_branch(store, branch, model, tools, BatchRunner(2),
                                 max_steps=70, on_event=events.append))

        assert result.state == "COMPLETE"
        assert result.steps == 52
        assert result.text == "Verified after extension."
        assert model.step51_last_msg is not None
        assert model.step51_last_msg["role"] == "tool"
        assert "rejected by kernel" in model.step51_last_msg["content"]
        assert "verified_on_current_tree=False" in model.step51_last_msg["content"]

        renewed = [e for e in events if e.get("type") == "lease.renewed"]
        assert len(renewed) == 1
        assert renewed[0]["steps"] == 50
        assert renewed[0]["lease_limit"] == 60
        assert renewed[0]["reason"] == "unverified_complete_rejected"

        nodes = store.raw_chain(branch)
        users = [m for node in nodes for m in node["messages"] if m["role"] == "user"]
        assert len(users) == 1


def test_lease_checkpoint_incomplete_handoff_stops_cleanly(tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / "a.txt").write_text(
        "".join(f"line-{i}\n" for i in range(1, 40)), encoding="utf-8")

    class BlockedModel:
        def __init__(self) -> None:
            self.tool_steps = 0

        async def complete(self, messages, tools=None, *, branch_id=None):
            if tools is None:
                return ModelReply(
                    text="Blocked on missing API credential.\nSTEWARD_STATUS: INCOMPLETE")
            self.tool_steps += 1
            return ModelReply(tool_calls=[ToolCall(
                f"r{self.tool_steps}", "read",
                {"file_path": "a.txt", "offset": self.tool_steps, "limit": 1})])

    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(workspace)
        store.append_user(branch, "check external service")
        tools = Tools(db=store.db, workspace=workspace, spill_dir=tmp_path / "spill")
        events: list[dict] = []
        result = _run(run_branch(store, branch, BlockedModel(), tools, BatchRunner(2),
                                 max_steps=120, on_event=events.append))

        assert result.state == "INCOMPLETE"
        assert result.steps == 25
        assert result.text == "Blocked on missing API credential."
        nodes = store.raw_chain(branch)
        users = [m for node in nodes for m in node["messages"] if m["role"] == "user"]
        assert len(users) == 1
        finalized = [e for e in events
                     if e.get("type") == "step.committed" and e.get("finalized")]
        assert len(finalized) == 1
        assert finalized[0]["stop_reason"] == "lease_checkpoint"
        assert finalized[0]["state"] == "INCOMPLETE"
        assert finalized[0]["declared_status"] == "INCOMPLETE"


# ---------------------------------------------------------------------------
# 11. Part 3 hardening regression tests
# ---------------------------------------------------------------------------

def test_option_b_lease_rejection_locks_plaintext_complete(tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / "a.txt").write_text(
        "".join(f"line-{i}\n" for i in range(1, 80)), encoding="utf-8")

    class EscapeAttemptModel:
        def __init__(self) -> None:
            self.tool_steps = 0

        async def complete(self, messages, tools=None, *, branch_id=None):
            if tools is None:
                return ModelReply(text="Done.\nSTEWARD_STATUS: COMPLETE")
            self.tool_steps += 1
            if self.tool_steps == 1:
                return ModelReply(tool_calls=[ToolCall("e1", "edit", {
                    "file_path": "a.txt", "old_string": "line-1\n", "new_string": "line-1-mod\n"})])
            if self.tool_steps <= 50:
                return ModelReply(tool_calls=[ToolCall(
                    f"r{self.tool_steps}", "read",
                    {"file_path": "a.txt", "offset": self.tool_steps, "limit": 1})])
            # Step 51 tries to escape via plain text without running bash!
            return ModelReply(text="done without tests")

    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(workspace)
        store.append_user(branch, "patch and try to escape")
        tools = Tools(db=store.db, workspace=workspace, spill_dir=tmp_path / "spill")
        events: list[dict] = []
        result = _run(run_branch(store, branch, EscapeAttemptModel(), tools, BatchRunner(2),
                                 max_steps=70, on_event=events.append))

        assert result.state == "INCOMPLETE"
        assert result.steps == 51
        assert result.text == "done without tests"
        assert "line-1-mod\n" in (workspace / "a.txt").read_text(encoding="utf-8")
        finalized = [e for e in events
                     if e.get("type") == "step.committed" and e.get("finalized")]
        assert len(finalized) == 1
        assert finalized[0]["stop_reason"] == "unverified_complete_rejected"
        assert finalized[0]["state"] == "INCOMPLETE"


def test_speculative_race_prefers_verified_and_rejects_zero_diff(tmp_path):
    base = tmp_path / "base"
    base.mkdir()
    (base / "a.txt").write_text("base\n", encoding="utf-8")

    class VerifiedVsFastUnverified:
        def __init__(self) -> None:
            self.counts: dict[str, int] = {}

        async def complete(self, messages, tools=None, *, branch_id=None):
            count = self.counts.get(branch_id, 0) + 1
            self.counts[branch_id] = count
            user_text = next((str(m.get("content", "")) for m in messages
                              if m.get("role") == "user"), "")
            if "Strategy: fast-unverified" in user_text:
                if count == 1:
                    return ModelReply(tool_calls=[ToolCall("e-fast", "edit", {
                        "file_path": "a.txt", "old_string": "base", "new_string": "fast"})])
                return ModelReply(text="fast done without bash")
            # Slower verified candidate
            if count == 1:
                await asyncio.sleep(0.15)
                return ModelReply(tool_calls=[
                    ToolCall("e-ver", "edit", {
                        "file_path": "a.txt", "old_string": "base", "new_string": "verified"}),
                    ToolCall("b-ver", "bash", {"command": "true"}),
                ])
            return ModelReply(text="verified done")

    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(base)
        node = store.branch(branch).head_id
        race = _run(speculative_race(
            store, node, "update a.txt", VerifiedVsFastUnverified(), BatchRunner(4),
            workspaces=[tmp_path / "w1", tmp_path / "w2"],
            strategies=["fast-unverified", "slow-verified"],
            max_steps=4, spill_dir=tmp_path / "spill", verification_commands=("true",),
        ))
        assert race.winner_branch is not None
        assert "+verified\n" in race.winner_diff
        assert "+fast\n" not in race.winner_diff

    # Zero-diff candidates must never be selected as winner.
    class NoDiffModel:
        async def complete(self, messages, tools=None, *, branch_id=None):
            return ModelReply(text="nothing changed")

    with Store(tmp_path / "s2.db") as store:
        branch = store.create_root(base)
        node = store.branch(branch).head_id
        race = _run(speculative_race(
            store, node, "do nothing", NoDiffModel(), BatchRunner(2),
            workspaces=[tmp_path / "z1", tmp_path / "z2"],
            max_steps=3, spill_dir=tmp_path / "spill2",
        ))
        assert race.winner_branch is None
        assert race.winner_tree is None


def test_same_step_bash_before_edit_binds_receipt_to_base_tree(tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / "a.txt").write_text("one\n", encoding="utf-8")

    class BashThenEditModel:
        def __init__(self) -> None:
            self.calls = 0

        async def complete(self, messages, tools=None, *, branch_id=None):
            self.calls += 1
            if tools is None:
                return ModelReply(text="Done.\nSTEWARD_STATUS: COMPLETE")
            return ModelReply(tool_calls=[
                ToolCall("b1", "bash", {"command": "true"}),
                ToolCall("e1", "edit", {
                    "file_path": "a.txt", "old_string": "one", "new_string": "two"}),
            ])

    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(workspace)
        base_tree = store.tree_id(branch)
        store.append_user(branch, "run bash then edit in one step")
        tools = Tools(db=store.db, workspace=workspace, spill_dir=tmp_path / "spill")
        result = _run(run_branch(store, branch, BashThenEditModel(), tools, BatchRunner(2),
                                 max_steps=1))

        assert result.state == "INCOMPLETE"
        assert result.tree_id != base_tree
        receipts = store.receipts(branch, limit=None)
        assert len(receipts) == 1
        assert receipts[0]["command"] == "true"
        assert receipts[0]["exit_code"] == 0
        assert receipts[0]["tree_id"] == base_tree
        assert receipts[0]["tree_id"] != result.tree_id


def test_configured_verification_preserves_exact_shell_text_and_ignores_other_receipts(tmp_path):
    import shlex
    import subprocess

    from steward.loop import _tree_verification_state

    workspace = tmp_path / "ws"
    workspace.mkdir()
    file = workspace / "a.txt"
    file.write_text("candidate", encoding="utf-8")
    subprocess.run(["git", "init", "-q", workspace], check=True)
    flag = tmp_path / "pass.flag"
    flag.write_text("a b", encoding="utf-8")
    command = f"test \"$(cat {shlex.quote(str(flag))})\" = 'a  b'"
    different = command.replace("a  b", "a b")
    second_check = "test -s a.txt"
    checks = (command, second_check)

    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(workspace)
        store.append_user(branch, "verify")
        tree = store.tree_id(branch)
        tools = Tools(db=store.db, workspace=workspace, spill_dir=tmp_path / "spill",
                      verification_commands=checks)
        runner = BatchRunner(2)

        def shell(num, text):
            reply = ModelReply(tool_calls=[ToolCall(str(num), "bash", {"command": text})])
            _run(step(store, branch, ScriptedModel([reply]), tools, runner))
            return _tree_verification_state(store, branch, tree, checks)

        assert shell(1, "git status --porcelain") == ("unknown", None)
        assert shell(2, command) == ("failed", 1)
        assert shell(3, different) == ("failed", 1)
        assert shell(4, "git status --porcelain") == ("failed", 1)
        flag.write_text("a  b", encoding="utf-8")
        assert shell(5, command) == ("unknown", None)
        assert shell(6, second_check) == ("passed", 0)
        assert shell(7, "grep no-such-match a.txt") == ("passed", 0)
        assert _tree_verification_state(store, branch, tree) == ("unknown", None)
        assert [(r["command"], r["exit_code"]) for r in store.receipts(branch)] == [
            ("git status --porcelain", 0), (command, 1), (different, 0),
            ("git status --porcelain", 0), (command, 0), (second_check, 0),
            ("grep no-such-match a.txt", 1),
        ]


def test_wrapped_check_hint_only_on_matching_bash_result(tmp_path):
    from steward.loop import _tree_checks

    ws = tmp_path / "ws"
    ws.mkdir()
    checks = ("false", "false && true")
    commands = ("false 2>&1 | cat", "true", checks[1])
    reply = ModelReply(tool_calls=[ToolCall(str(i), "bash", {"command": cmd})
                                   for i, cmd in enumerate(commands)])
    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(ws)
        store.append_user(branch, "verify")
        tools = Tools(db=store.db, workspace=ws, verification_commands=checks)
        res = _run(step(store, branch, ScriptedModel([reply]), tools, BatchRunner(2)))
        wrapped, unrelated, exact = (m for m in store.node(res.head_id)["messages"] if m["role"] == "tool")
        assert wrapped["content"].endswith(
            "\n[steward: wrapped command does not record a verification receipt; run 'false' verbatim.]")
        assert "wrapped command" not in unrelated["content"] + exact["content"]
        assert _tree_checks(store, branch, res.tree_id, checks) == {"false": None, "false && true": 1}


def test_multi_turn_base_tree_and_fork_receipt_inheritance(tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / "a.txt").write_text(
        "".join(f"line-{i}\n" for i in range(1, 50)), encoding="utf-8")

    class Turn1Model:
        def __init__(self) -> None:
            self.calls = 0

        async def complete(self, messages, tools=None, *, branch_id=None):
            self.calls += 1
            if self.calls == 1:
                return ModelReply(tool_calls=[
                    ToolCall("e1", "edit", {
                        "file_path": "a.txt", "old_string": "line-1\n", "new_string": "line-1-v2\n"}),
                    ToolCall("b1", "bash", {"command": "true"}),
                ])
            return ModelReply(text="Turn 1 done.")

    class Turn2ReadOnlyModel:
        def __init__(self) -> None:
            self.reads = 0
            self.checkpoint_prompt = ""

        async def complete(self, messages, tools=None, *, branch_id=None):
            if tools is None:
                self.checkpoint_prompt = str(messages[-1].get("content", ""))
                return ModelReply(text="Turn 2 read-only answer.\nSTEWARD_STATUS: COMPLETE")
            self.reads += 1
            return ModelReply(tool_calls=[ToolCall(
                f"r{self.reads}", "read",
                {"file_path": "a.txt", "offset": self.reads, "limit": 1})])

    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(workspace)
        runner = BatchRunner(2)
        t1 = _run(run_turn_inplace(
            store, branch, "edit and verify", Turn1Model(), runner,
            max_steps=10, spill_dir=tmp_path / "spill",
        ))
        assert t1.state == "COMPLETE"
        assert len(store.receipts(branch, limit=None)) == 1

        # Verify carry_history=True fork inherits receipts while carry_history=False does not.
        head = store.branch(branch).head_id
        carried = store.fork_in_place(head, workspace, carry_history=True)
        carried_receipts = store.receipts(carried, limit=None)
        assert len(carried_receipts) == 1
        assert carried_receipts[0]["command"] == "true"
        assert carried_receipts[0]["exit_code"] == 0

        blind = store.fork(head, workspace=None, carry_history=False)
        assert store.receipts(blind, limit=None) == []

        # External user edit before Turn 2 + Turn 2 read-only question uses 25-step lease!
        (workspace / "user_edit.txt").write_text("saved by user\n", encoding="utf-8")
        t2_model = Turn2ReadOnlyModel()
        t2 = _run(run_turn_inplace(
            store, carried, "inspect a.txt", t2_model, runner,
            max_steps=120, spill_dir=tmp_path / "spill",
        ))
        assert t2.state == "COMPLETE"
        assert t2.steps == 25
        assert t2.text == "Turn 2 read-only answer."
        assert "mode=read_only" in t2_model.checkpoint_prompt
        assert "has_changes=False" in t2_model.checkpoint_prompt


def test_multi_generation_fold_scopes_receipts_and_reclaims_repeated_prompt(tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    files = []
    for idx in range(15):
        name = f"m_{idx:02d}.txt"
        body = "".join(f"item-{idx:02d}-{line:03d}-" + ("q" * 24) + "\n" for line in range(460))
        (workspace / name).write_text(body, encoding="utf-8")
        files.append(name)

    class ScopedReceiptReader:
        def __init__(self) -> None:
            self.step_no = 0

        async def complete(self, messages, tools=None, *, branch_id=None):
            self.step_no += 1
            if self.step_no == 1:
                return ModelReply(tool_calls=[
                    ToolCall("b-early", "bash", {"command": "echo early-cmd"}),
                    ToolCall("r-0", "read", {"file_path": files[0]}),
                ])
            if self.step_no <= 11:
                return ModelReply(tool_calls=[ToolCall(
                    f"r-{self.step_no - 1}", "read", {"file_path": files[self.step_no - 1]})])
            if self.step_no == 12:
                return ModelReply(tool_calls=[
                    ToolCall("b-tail", "bash", {"command": "echo hot-tail-cmd"}),
                    ToolCall("r-11", "read", {"file_path": files[11]}),
                ])
            return ModelReply(tool_calls=[ToolCall(
                f"r-{self.step_no - 1}", "read", {"file_path": files[min(self.step_no - 1, 14)]})])

    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(workspace)
        store.append_user(branch, "read everything")
        tools = Tools(db=store.db, workspace=workspace, spill_dir=tmp_path / "spill")
        model = ScopedReceiptReader()
        runner = BatchRunner(4)

        folded = False
        for idx in range(1, 16):
            res = _run(step(store, branch, model, tools, runner, step_index=idx, max_steps=20))
            if res.folded:
                folded = True
                break
        assert folded is True
        fold_receipt = store.folds(branch)[0]["receipt"]
        assert "echo early-cmd -> 0" in fold_receipt
        # Hot-tail command on step 12 must NOT leak into the older pinned fold receipt!
        assert "echo hot-tail-cmd" not in fold_receipt

    # Generation 2: repeated identical user prompt is genuinely reclaimed!
    from steward.loop import _maybe_fold
    with Store(tmp_path / "s2.db") as store:
        branch = store.create_root(workspace)
        big_prompt = "repeat-prompt " + ("P" * 40_000)
        store.append_user(branch, big_prompt)
        n1 = store.append_node(branch, [{"role": "assistant", "content": "A" * 260_000}])
        assert _maybe_fold(store, branch, n1, store.tree_id(branch), DEFAULT_SYSTEM_PROMPT) is True
        # Second generation with the exact same big_prompt (>32KB) and small reply:
        # Must NOT subtract kept_task_bytes again in generation 2!
        store.append_user(branch, big_prompt)
        n2 = store.append_node(branch, [{"role": "assistant", "content": "B" * 240_000}])
        assert _maybe_fold(store, branch, n2, store.tree_id(branch), DEFAULT_SYSTEM_PROMPT) is True
        assert len(store.folds(branch)) == 2


def test_hidden_cot_reasoning_tokens_and_auto_400_negotiation():
    from steward.llm import ModelHTTPError, Usage, _clean_messages

    # 1. Usage extracts completion_tokens_details.reasoning_tokens when reasoning_content is absent.
    usage = Usage.from_payload({
        "prompt_tokens": 500,
        "completion_tokens": 220,
        "total_tokens": 720,
        "prompt_tokens_details": {"cached_tokens": 400},
        "completion_tokens_details": {"reasoning_tokens": 180},
    })
    assert usage.reasoning_tokens == 180
    assert usage.cached_tokens == 400

    # 2. Auto-fallback to reasoning_mode="none" on HTTP 400 unknown parameter: reasoning_content.
    messages = [
        {"role": "user", "content": "turn 1"},
        {
            "role": "assistant", "content": None, "reasoning_content": "old-cot",
            "tool_calls": [{"id": "c1", "type": "function",
                            "function": {"name": "read", "arguments": "{}"}}],
        },
        {"role": "tool", "tool_call_id": "c1", "content": "ok"},
        {"role": "user", "content": "turn 2"},
        {
            "role": "assistant", "content": None, "reasoning_content": "active-cot",
            "tool_calls": [{"id": "c2", "type": "function",
                            "function": {"name": "read", "arguments": "{}"}}],
        },
        {"role": "tool", "tool_call_id": "c2", "content": "ok"},
    ]

    class StrictNonCoTClient(OpenAIStreamClient):
        def __init__(self, **kwargs):
            super().__init__("http://example.invalid", "gpt-5", max_retries=0, **kwargs)
            self.seen_payloads: list[dict] = []

        def _stream_once(self, payload):
            self.seen_payloads.append(payload)
            if any("reasoning_content" in m for m in payload["messages"]):
                raise ModelHTTPError(
                    "model HTTP 400: unknown parameter: reasoning_content",
                    status=400, retryable=False,
                )
            return ModelReply(text="ok-noncot", usage=usage)

    tel1 = Telemetry()
    c1 = StrictNonCoTClient(telemetry=tel1)
    r1 = _run(c1.complete(messages))
    assert r1.text == "ok-noncot"
    assert len(c1.seen_payloads) == 2
    assert any("reasoning_content" in m for m in c1.seen_payloads[0]["messages"])
    assert not any("reasoning_content" in m for m in c1.seen_payloads[1]["messages"])
    assert c1._reasoning_mode == "none"
    assert tel1.summary()["reasoning_tokens"] == 180

    # 3. Auto-fallback to reasoning_mode="all" on HTTP 400 missing reasoning_content.
    mixed_messages = [
        {"role": "user", "content": "turn 1"},
        {
            "role": "assistant", "content": None, "reasoning_content": "hist-cot",
            "tool_calls": [{"id": "c1", "type": "function",
                            "function": {"name": "read", "arguments": "{}"}}],
        },
        {"role": "tool", "tool_call_id": "c1", "content": "ok"},
        {
            "role": "assistant", "content": None,
            "tool_calls": [{"id": "c1b", "type": "function",
                            "function": {"name": "read", "arguments": "{}"}}],
        },
        {"role": "tool", "tool_call_id": "c1b", "content": "ok"},
        {"role": "user", "content": "turn 2"},
    ]

    class StrictFullCoTClient(OpenAIStreamClient):
        def __init__(self, **kwargs):
            super().__init__("http://example.invalid", "thinking-strict", max_retries=0, **kwargs)
            self.seen_payloads: list[dict] = []

        def _stream_once(self, payload):
            self.seen_payloads.append(payload)
            for msg in payload["messages"]:
                if msg.get("role") == "assistant" and msg.get("tool_calls"):
                    if "reasoning_content" not in msg:
                        raise ModelHTTPError(
                            "model HTTP 400: missing reasoning_content on assistant tool call",
                            status=400, retryable=False,
                        )
            return ModelReply(text="ok-fullcot", usage=usage)

    c2 = StrictFullCoTClient()
    r2 = _run(c2.complete(mixed_messages))
    assert r2.text == "ok-fullcot"
    assert len(c2.seen_payloads) == 2
    assert c2._reasoning_mode == "all"
    second_msgs = c2.seen_payloads[1]["messages"]
    assert second_msgs[1]["reasoning_content"] == "hist-cot"
    assert second_msgs[3]["reasoning_content"] == ""

    # Direct _clean_messages modes preserve default 1-arg contract.
    assert "reasoning_content" not in _clean_messages(messages, reasoning_mode="none")[4]
    assert _clean_messages(messages, reasoning_mode="all")[1]["reasoning_content"] == "old-cot"
    assert _clean_messages(messages)[4]["reasoning_content"] == "active-cot"
    assert "reasoning_content" not in _clean_messages(messages)[1]


def test_concurrent_deepseek_reasoning_replay_negotiates_each_sent_payload():
    import threading
    from steward.llm import ModelHTTPError

    branches = ["left", "right", "center"]
    barrier = threading.Barrier(len(branches))
    histories = {}
    for branch in branches:
        histories[branch] = [
            {"role": "user", "content": branch},
            {"role": "assistant", "content": None, "reasoning_content": branch + "-cot",
             "tool_calls": [{"id": branch, "type": "function",
                             "function": {"name": "read", "arguments": "{}"}}]},
            {"role": "tool", "tool_call_id": branch, "content": "read"},
            {"role": "user", "content": "next turn"},
        ]

    class DeepSeek(OpenAIStreamClient):
        def __init__(self):
            super().__init__("https://example.invalid/v1", "deepseek", max_retries=0)
            self.attempts = {branch: [] for branch in branches}

        def _stream_once(self, payload):
            messages = payload["messages"]
            branch = messages[0]["content"]
            history = messages[1]
            self.attempts[branch].append(history.get("reasoning_content"))
            if "reasoning_content" not in history:
                barrier.wait(timeout=5)
                raise ModelHTTPError(
                    "HTTP 400: The reasoning_content in the thinking mode must be passed back to the API.",
                    status=400, retryable=False)
            return ModelReply(text=branch)

    client = DeepSeek()

    async def complete():
        return await asyncio.gather(*(
            client.complete(histories[branch], branch_id=branch) for branch in branches
        ))

    assert [reply.text for reply in _run(complete())] == branches
    assert client.attempts == {branch: [None, branch + "-cot"] for branch in branches}


def test_race_excludes_venv_previously_tracked_in_legacy_snapshot(tmp_path):
    import contextlib
    import hashlib
    import json
    import sqlite3

    workspace = tmp_path / "workspace"
    workspace.mkdir()
    (workspace / "source.txt").write_text("base")
    (workspace / ".venv").mkdir()
    (workspace / ".venv" / "legacy").write_text("base")
    db_path = tmp_path / "legacy.db"
    with Store(db_path) as store:
        branch = store.create_root(workspace)
        root = store.branch(branch)

    # Simulate a keyframe produced before .venv was a default ignore.
    with contextlib.closing(sqlite3.connect(db_path)) as sqlite, sqlite:
        encoded, = sqlite.execute("SELECT entries FROM artifact_trees WHERE tree_id=?",
                                  (root.tree_id,)).fetchone()
        source, = json.loads(encoded)
        legacy = {**source, "path": ".venv/legacy"}
        encoded = json.dumps([legacy, source], separators=(",", ":"))
        legacy_id = hashlib.sha256(encoded.encode()).hexdigest()
        sqlite.execute("INSERT INTO artifact_trees(tree_id,entries) VALUES (?,?)", (legacy_id, encoded))
        sqlite.execute("UPDATE nodes SET workspace_id=? WHERE id=?", (legacy_id, root.head_id))

    class EditModel:
        def __init__(self):
            self.seen = set()

        async def complete(self, messages, tools=None, *, branch_id=None):
            if branch_id not in self.seen:
                self.seen.add(branch_id)
                return ModelReply(tool_calls=[ToolCall(
                    "edit", "edit", {"file_path": "source.txt", "old_string": "base", "new_string": "changed"}
                )])
            return ModelReply(text="edited")

    with Store(db_path) as store:
        assert ".venv/legacy" in snapshots.list_files(store.db, legacy_id)
        live = snapshots.capture(store.db, workspace, base_tree_id=legacy_id)
        assert snapshots.list_files(store.db, live) == ["source.txt"]
        paths = [tmp_path / "candidate-left", tmp_path / "candidate-right"]
        race = _run(speculative_race(store, root.head_id, "edit", EditModel(), BatchRunner(2),
                                     workspaces=paths, max_steps=3))
        assert race.winner_tree is not None
        assert snapshots.list_files(store.db, race.winner_tree) == ["source.txt"]
        assert all(not (path / ".venv").exists() for path in paths)
        assert (workspace / ".venv" / "legacy").read_text() == "base"


def test_read_pages_and_absolute_paths_share_workspace_coordinates(tmp_path):
    ws = tmp_path / "ws"
    ws.mkdir()
    path = ws / "a.txt"
    lines = ["猫" * 390 for _ in range(100)] + ["}"] * 12
    path.write_text("\n".join(lines))
    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(ws)
        tools = Tools(db=store.db, workspace=ws, spill_dir=tmp_path / "spill")
        offset = 1
        observed = []
        while offset <= len(lines):
            page = _call(tools, "read", {"file_path": str(path), "offset": offset})
            numbered = re.findall(r"^(\d+): (.*)$", page, re.M)
            observed.extend((int(n), line) for n, line in numbered)
            offset += len(numbered)
            if offset <= len(lines):
                assert f"Use offset={offset} to continue" in page
        assert observed == list(enumerate(lines, 1))
        assert "End of file" in page
        for tool, args in [("write", {"content": "new"}), ("edit", {"old_string": "new", "new_string": "done"})]:
            assert not _call(tools, tool, {"file_path": str(path), **args}).startswith("Error:")
        assert _call(tools, "glob", {"path": str(ws), "pattern": "*.txt"}) == "a.txt"
        assert _call(tools, "grep", {"path": str(path), "pattern": "done"}) == "a.txt:1: done"
        for outside in (str(tmp_path / "other"), "../other"):
            for tool, args in [("write", {"content": "x"}), ("edit", {"old_string": "a", "new_string": "b"})]:
                error = _call(tools, tool, {"file_path": outside, **args})
                assert str(ws) in error and "--cwd" in error
        snapshot = Tools(db=store.db, tree_id=store.tree_id(branch), spill_dir=tools.spill_dir)
        assert "snapshot-relative" in _call(snapshot, "read", {"file_path": str(path)})
        head = store.append_node(branch, [{'role': 'assistant', 'tool_calls': [
            {'id': 'r', 'function': {'name': 'read', 'arguments': {'file_path': str(path)}}}]},
            {'role': 'tool', 'tool_call_id': 'r', 'content': page}])
        assert 'a.txt | inspected:' in _fold_receipt(store, branch, head, store.young_messages(branch), None)


def test_bash_preview_offsets_match_the_raw_spill(tmp_path):
    import io
    from steward.tools import _bash_preview, BASH_HEAD_BYTES, BASH_TAIL_BYTES

    (tmp_path / 'logs').mkdir()
    spill = tmp_path / 'logs' / ('bash-' + '0' * 32 + '.log')
    rows = [f"row {i} {'猫' * 20}" for i in range(1, 501)]
    raw = "".join(f"old frame\r\x1b[32m{row}\x1b[0m\r\n" for row in rows).encode()
    spill.write_bytes(raw)
    with spill.open("rb") as stream:
        preview, truncated = _bash_preview(stream, spill)
    assert truncated and len(preview.encode()) <= BASH_HEAD_BYTES + BASH_TAIL_BYTES
    marker = re.search(r"truncated lines (\d+)-(\d+) of 500; read offset=(\d+)", preview)
    first, last, offset = map(int, marker.groups())
    assert 1 < first == offset <= last < 500
    visible = preview.splitlines()
    assert visible[:first-1] == rows[:first-1]
    assert visible[first:] == rows[last:]
    assert spill.read_bytes() == raw
    with Store(tmp_path / "s.db") as store:
        tools = Tools(db=store.db, spill_dir=tmp_path)
        assert _call(tools, "read", {"file_path": str(spill), "offset": offset, "limit": 1}).startswith(
            f"{offset}: {rows[offset-1]}\n")
    giant = ("始" + "猫" * 100_000 + "終").encode()
    preview, truncated = _bash_preview(io.BytesIO(giant), spill)
    assert truncated
    assert preview.startswith("始") and preview.endswith("終\n")
    assert "truncated lines 1-1 of 1" in preview and "�" not in preview
    assert len(preview.encode()) <= BASH_HEAD_BYTES + BASH_TAIL_BYTES


def test_nested_ignore_patterns_match_capture_and_preserve_tracked_files(tmp_path):
    ws = tmp_path / "ws"
    sub = ws / "android[1]"
    app = sub / "app"
    app.mkdir(parents=True)
    tracked = app / "tauri.properties"
    tracked.touch()
    with Store(tmp_path / "s.db") as store:
        baseline = snapshots.capture(store.db, ws)
        (sub / ".gitignore").write_text(".gradle\ngen/*\n!gen/keep/\n")
        (app / ".gitignore").write_text("/tauri.properties\n")
        (app / ".stewardignore").write_text("!keep.log\n")
        (ws / ".gitignore").write_text("*.log\n")
        excluded = ["android[1]/.gradle/x", "android[1]/app/.gradle/y",
                    "android[1]/gen/drop/z", "android[1]/app/tauri.properties", "sibling/keep.log"]
        visible = ["android[1]/app/deep/tauri.properties", "android[1]/gen/keep/z",
                   "android[1]/app/keep.log", "sibling/.gradle/x", "android1/.gradle/x"]
        for rel in excluded + visible:
            (ws / rel).parent.mkdir(parents=True, exist_ok=True)
            (ws / rel).touch()
        patterns = snapshots.ignore_patterns(ws)
        files = snapshots.list_files(store.db, snapshots.capture(store.db, ws))
        for rel in excluded + visible:
            assert (rel in files) == (rel in visible)
            assert snapshots.is_ignored(rel, patterns) == (rel in excluded)
        keep = snapshots.capture(store.db, ws, base_tree_id=baseline)
        assert set(snapshots.list_files(store.db, keep)) == {*files, str(tracked.relative_to(ws))}


@pytest.mark.parametrize("fork_repair", [True, False])
def test_review_repair_keeps_checks_and_original_baseline(tmp_path, fork_repair):
    ws = tmp_path / "base"
    ws.mkdir()
    check = "test -f made"
    # The author and reviewer accept a candidate for repair. The user edits it
    # during the repair reply, invalidating the author's passing receipt.
    repair_ws = tmp_path / "isolated-repair" if fork_repair else ws

    class Model:
        async def complete(self, messages, tools=None, **kwargs):
            if messages[0]["content"] == REVIEW_SYSTEM_PROMPT:
                return ModelReply(text="VERDICT: NEEDS_FIX\nRecheck generated output")
            assert any(check in m["content"] for m in messages if m["role"] == "context")
            if any("An independent review found problems" in (m.get("content") or "") for m in messages):
                (repair_ws / "made").write_text("editor save")
                return ModelReply(text="repair handoff")
            if messages[-1]["role"] == "tool":
                return ModelReply(text="author complete")
            return ModelReply(tool_calls=[
                ToolCall("w", "write", {"file_path": "made", "content": "initial"}),
                ToolCall("b", "bash", {"command": check})])

    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(ws)
        if fork_repair:
            result = _run(solve_with_review(
                store, store.branch(branch).head_id, "build", Model(), BatchRunner(1),
                workspace=tmp_path / "author", repair_workspace=repair_ws,
                verification_commands=(check,), spill_dir=tmp_path / "spill"))
            assert result.author_state == "COMPLETE" and result.repair_state == "INCOMPLETE"
            assert result.final_tree == result.author_tree
            assert result.review.final_tree_id == result.review.reviewed_tree_id == result.author_tree
            repair_branch = result.repair_branch
        else:
            result = _run(run_turn_inplace(
                store, branch, "build", Model(), BatchRunner(1), review=True,
                verification_commands=(check,), spill_dir=tmp_path / "spill"))
            assert result.state == "INCOMPLETE"
            assert result.review.final_tree_id == result.tree_id != result.review.reviewed_tree_id
            repair_branch = branch
        assert not result.review.repaired
        contract = store.verification_contract(repair_branch)
        assert contract.baseline == store.root_tree(branch) and contract.commands == (check,)


@pytest.mark.parametrize("mode", ["active_turn", "none", "all"])
def test_text_length_retry_preserves_tool_output_and_wire_roles(mode):
    from steward.llm import complete_with_recovery

    client = OpenAIStreamClient("http://localhost", "model", reasoning_mode=mode)
    history = [{"role": "user", "content": "inspect"},
               {"role": "assistant", "content": None, "reasoning_content": "look up source",
                "tool_calls": [{"id": "r", "function": {"name": "read", "arguments": "{}"}}]},
               {"role": "tool", "tool_call_id": "r", "content": "long receipt\n" * 1000}]
    requests = []

    def reply(payload):
        requests.append(payload["messages"])
        if len(requests) < 3:
            return client._parse_nonstream(b'{"choices":[{"message":{"content":"unfinished"},'
                                           b'"finish_reason":"length"}]}')
        return ModelReply(text="done")

    client._stream_once = reply
    result = _run(complete_with_recovery(client, history, None, branch_id="branch"))
    assert result.text == "done"
    for attempt, request in enumerate(requests):
        assert request[2] == history[2]
        assert ("reasoning_content" in request[1]) == (mode != "none")
        assert [m["role"] for m in request[3:]] == ["assistant", "user"] * attempt
        assert all("tool_calls" not in m for m in request[3:])
    assert "reply" in requests[1][-2]["content"] and "two sentences" in requests[2][-1]["content"]


def test_internal_dir_symlink_and_edit_revert_check_parity(tmp_path):
    from steward.llm import _clean_messages

    ws = tmp_path / "ws"
    (ws / "real").mkdir(parents=True)
    (ws / "real" / "a.txt").write_text("base\n")
    (ws / "sym").symlink_to(ws / "real", target_is_directory=True)
    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(ws)
        tools = Tools(db=store.db, workspace=ws, spill_dir=tmp_path / "spill",
                      verification_commands=("false",))
        assert "1: base" in _call(tools, "read", {"file_path": "sym/a.txt"})
        assert "symlink" in _call(tools, "write", {"file_path": "sym/a.txt", "content": "x\n"})
        assert "not a file" in _call(tools, "read", {"file_path": "."})
        assert "not a file" in _call(tools, "read", {"file_path": str(ws)})
        assert "protected spill" in _call(tools, "read", {"file_path": str(tools.spill_dir)})
        assert (ws / "real" / "a.txt").read_text() == "base\n"

        # Editing then reverting back to baseline must NOT bypass an unpassed --check!
        class EditRevertModel:
            def __init__(self) -> None:
                self.n = 0

            async def complete(self, messages, tools=None, **kwargs):
                self.n += 1
                if self.n == 1:
                    return ModelReply(tool_calls=[
                        ToolCall("e1", "edit", {"file_path": "real/a.txt",
                                                "old_string": "base", "new_string": "broken"}),
                        ToolCall("b1", "bash", {"command": "false"}),
                    ])
                if self.n == 2:
                    return ModelReply(tool_calls=[
                        ToolCall("e2", "edit", {"file_path": "real/a.txt",
                                                "old_string": "broken", "new_string": "base"}),
                    ])
                return ModelReply(text="gave up and reverted")

        store.append_user(branch, "fix it")
        res = _run(run_branch(store, branch, EditRevertModel(), tools, BatchRunner(2), max_steps=6))
        assert res.state == "INCOMPLETE"

        # Reverting back to baseline AND passing --check on the final tree DOES complete;
        # and an external edit during _closing_turn invalidates a stale receipt.
        b_pass = store.create_root(ws)
        store.append_user(b_pass, "investigate and verify")
        t_pass = Tools(db=store.db, workspace=ws, spill_dir=tmp_path / "spill2",
                       verification_commands=("true",))
        ok = _run(run_branch(store, b_pass, ScriptedModel([
            ModelReply(tool_calls=[
                ToolCall("e1", "edit", {"file_path": "real/a.txt", "old_string": "base", "new_string": "tmp"}),
                ToolCall("e2", "edit", {"file_path": "real/a.txt", "old_string": "tmp", "new_string": "base"}),
                ToolCall("b1", "bash", {"command": "true"}),
            ]),
            ModelReply(text="verified clean"),
        ]), t_pass, BatchRunner(2), max_steps=4))
        assert ok.state == "COMPLETE"

        class ClosingDirtyModel:
            async def complete(self, messages, tools=None, **kwargs):
                if tools is None:
                    (ws / "real" / "a.txt").write_text("edited-during-closing\n")
                    return ModelReply(text="summary\nSTEWARD_STATUS: COMPLETE")
                return ModelReply(tool_calls=[
                    ToolCall("e1", "edit", {"file_path": "real/a.txt", "old_string": "base", "new_string": "v2"}),
                    ToolCall("b1", "bash", {"command": "true"}),
                ])

        b_close = store.create_root(ws)
        store.append_user(b_close, "closing race")
        res_close = _run(run_branch(store, b_close, ClosingDirtyModel(), t_pass, BatchRunner(2), max_steps=1))
        assert res_close.state == "INCOMPLETE"

    # Strict DeepSeek 'all' replay fills reasoning_content='' on synthetic plain assistant turns too.
    cleaned = _clean_messages(
        [{"role": "user", "content": "hi"},
         {"role": "assistant", "content": "[Output limit reached]"},
         {"role": "user", "content": "shorten"}],
        reasoning_mode="all", _fill_missing_reasoning=True,
    )
    assert cleaned[1]["reasoning_content"] == ""


def test_bash_isolates_stdin_with_devnull(tmp_path):
    ws = tmp_path / "ws"
    ws.mkdir()
    r_fd, w_fd = os.pipe()
    saved_stdin = os.dup(0)
    try:
        os.write(w_fd, b"host-keystroke\n")
        os.dup2(r_fd, 0)
        with Store(tmp_path / "s.db") as store:
            tools = Tools(db=store.db, workspace=ws, spill_dir=tmp_path / "spill")
            out = _call(tools, "bash", {"command": 'IFS= read -r line && echo "stole:$line" || exit 7',
                                        "timeout_ms": 2000})
        assert out == "[exit code: 7]"
        assert os.read(r_fd, 32) == b"host-keystroke\n"
    finally:
        os.dup2(saved_stdin, 0)
        os.close(saved_stdin)
        os.close(r_fd)
        os.close(w_fd)


def test_openai_responses_sse_encrypted_replay_service_tier_and_upgrade(tmp_path):
    from steward.llm import _responses_input
    from steward.loop import _serialized_bytes

    ws = tmp_path / "ws"
    ws.mkdir()
    (ws / "hello.txt").write_text("world\n")
    requests: list[tuple[str, dict, dict]] = []

    def sse_event(name: str, payload: dict) -> bytes:
        return f"event: {name}\ndata: {json.dumps(payload)}\n\n".encode("utf-8")

    class ResponsesHandler(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def do_POST(self):
            length = int(self.headers.get("Content-Length", "0"))
            body = json.loads(self.rfile.read(length).decode("utf-8"))
            hdrs = {k.lower(): v for k, v in self.headers.items()}
            requests.append((self.path, body, hdrs))

            if self.path.endswith("/chat/completions"):
                err = json.dumps({"error": {"message": "This model is only supported in v1/responses"}}).encode()
                self.send_response(404)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(err)))
                self.end_headers()
                self.wfile.write(err)
                return

            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            step = sum(1 for p, _, _ in requests if p.endswith("/responses"))
            if step == 1:
                chunks = [
                    sse_event("response.output_item.added", {
                        "type": "response.output_item.added", "output_index": 0,
                        "item": {"type": "reasoning", "id": "rs_1", "summary": []},
                    }),
                    sse_event("response.reasoning_summary_text.delta", {
                        "type": "response.reasoning_summary_text.delta", "output_index": 0,
                        "delta": "plan read",
                    }),
                    sse_event("response.output_item.done", {
                        "type": "response.output_item.done", "output_index": 0,
                        "item": {"type": "reasoning", "id": "rs_1",
                                 "summary": [{"type": "summary_text", "text": "plan read"}]},
                    }),
                    sse_event("response.output_item.added", {
                        "type": "response.output_item.added", "output_index": 1,
                        "item": {"type": "function_call", "id": "fc_1", "call_id": "call_r1", "name": "read"},
                    }),
                    sse_event("response.function_call_arguments.delta", {
                        "type": "response.function_call_arguments.delta", "output_index": 1,
                        "delta": '{"file_path":',
                    }),
                    sse_event("response.function_call_arguments.delta", {
                        "type": "response.function_call_arguments.delta", "output_index": 1,
                        "delta": '"hello.txt"}',
                    }),
                    sse_event("response.output_item.done", {
                        "type": "response.output_item.done", "output_index": 1,
                        "item": {"type": "function_call", "id": "fc_1", "call_id": "call_r1",
                                 "name": "read", "arguments": '{"file_path":"hello.txt"}'},
                    }),
                    sse_event("response.completed", {
                        "type": "response.completed",
                        "response": {
                            "id": "resp_1",
                            "status": "completed",
                            "service_tier": "fast",
                            "output": [
                                {"type": "reasoning", "id": "rs_1",
                                 "summary": [{"type": "summary_text", "text": "plan read"}],
                                 "encrypted_content": "enc_secret_blob"},
                                {"type": "function_call", "id": "fc_1", "call_id": "call_r1",
                                 "name": "read", "arguments": '{"file_path":"hello.txt"}'},
                            ],
                            "usage": {
                                "input_tokens": 1000,
                                "input_tokens_details": {"cached_tokens": 800},
                                "output_tokens": 60,
                                "output_tokens_details": {"reasoning_tokens": 40},
                                "total_tokens": 1060,
                            },
                        },
                    }),
                ]
            elif step == 2:
                # Simulate max_output_tokens incomplete -> triggers complete_with_recovery
                chunks = [
                    sse_event("response.output_item.added", {
                        "type": "response.output_item.added", "output_index": 0,
                        "item": {"type": "message", "id": "msg_trunc"},
                    }),
                    sse_event("response.output_text.delta", {
                        "type": "response.output_text.delta", "output_index": 0,
                        "delta": "too long",
                    }),
                    sse_event("response.incomplete", {
                        "type": "response.incomplete",
                        "response": {
                            "id": "resp_2",
                            "status": "incomplete",
                            "incomplete_details": {"reason": "max_output_tokens"},
                            "usage": {"input_tokens": 1100, "output_tokens": 50},
                        },
                    }),
                ]
            else:
                chunks = [
                    sse_event("response.output_item.added", {
                        "type": "response.output_item.added", "output_index": 0,
                        "item": {"type": "message", "id": "msg_ok"},
                    }),
                    sse_event("response.output_text.delta", {
                        "type": "response.output_text.delta", "output_index": 0,
                        "delta": "read world",
                    }),
                    sse_event("response.output_item.done", {
                        "type": "response.output_item.done", "output_index": 0,
                        "item": {"type": "message", "id": "msg_ok", "phase": "final_answer",
                                 "content": [{"type": "output_text", "text": "read world"}]},
                    }),
                    sse_event("response.completed", {
                        "type": "response.completed",
                        "response": {
                            "id": "resp_3",
                            "status": "completed",
                            "service_tier": "fast",
                            "usage": {
                                "input_tokens": 1200,
                                "input_tokens_details": {"cached_tokens": 1000},
                                "output_tokens": 20,
                                "output_tokens_details": {"reasoning_tokens": 5},
                            },
                        },
                    }),
                ]
            for raw in chunks:
                self.wfile.write(raw)
                self.wfile.flush()

    server = ThreadingHTTPServer(("127.0.0.1", 0), ResponsesHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        base = f"http://127.0.0.1:{server.server_port}/v1"
        telemetry = Telemetry()
        # Omit api=... to also test automatic 404 -> /v1/responses upgrade + service_tier="fast" + effort="ultra"
        deltas: list[tuple[str, str]] = []
        client = OpenAIStreamClient(
            base, "gpt-6.2-sol", service_tier="fast", max_tokens=8,
            reasoning_effort="ultra", telemetry=telemetry,
            on_delta=lambda kind, piece: deltas.append((kind, piece)),
        )
        with Store(tmp_path / "s.db") as store:
            branch = store.create_root(ws)
            store.append_user(branch, "read hello.txt")
            tools = Tools(db=store.db, workspace=ws, spill_dir=tmp_path / "spill")
            res = _run(run_branch(store, branch, client, tools, BatchRunner(2), max_steps=4))
            proj = store.projection(branch, default_system_prompt=DEFAULT_SYSTEM_PROMPT)

        assert res.state == "COMPLETE" and res.text == "read world"
        assert requests[0][0] == "/v1/chat/completions"
        assert [p for p, _, _ in requests[1:]] == ["/v1/responses", "/v1/responses", "/v1/responses"]
        first_resp_req = requests[1][1]
        first_hdrs = requests[1][2]
        assert first_resp_req["service_tier"] == "fast"
        assert first_resp_req["store"] is False
        assert first_resp_req["parallel_tool_calls"] is True
        assert "instructions" in first_resp_req and len(first_resp_req["instructions"]) > 20
        assert all(it.get("role") != "system" for it in first_resp_req["input"])
        cache_uuid = first_resp_req["prompt_cache_key"]
        assert len(cache_uuid) == 36 and cache_uuid.count("-") == 4
        assert first_hdrs["session-id"] == cache_uuid
        assert first_hdrs["session_id"] == cache_uuid
        assert first_hdrs["conversation_id"] == cache_uuid
        assert first_hdrs["x-client-request-id"] == cache_uuid
        assert first_resp_req["max_output_tokens"] == 16  # clamped minimum
        assert first_resp_req["reasoning"] == {"effort": "ultra", "summary": "auto"}
        assert first_resp_req["include"] == ["reasoning.encrypted_content"]
        assert first_resp_req["tools"][0]["type"] == "function" and "name" in first_resp_req["tools"][0]

        # Step 2 request replays encrypted_content + fc_1 id + function_call_output verbatim
        second_input = requests[2][1]["input"]
        assert any(item.get("type") == "reasoning" and item.get("encrypted_content") == "enc_secret_blob"
                   for item in second_input)
        assert any(item.get("type") == "function_call" and item.get("id") == "fc_1"
                   for item in second_input)
        assert any(item.get("type") == "function_call_output" and item.get("call_id") == "call_r1"
                   for item in second_input)

        # Folding byte meter excludes encrypted_content / response_items inflation
        asst_msg = next(m for m in proj if m.get("role") == "assistant" and m.get("response_items"))
        assert _serialized_bytes(asst_msg) < 200

        summary = telemetry.summary()
        assert summary["service_tier"] == "fast"
        assert summary["cached_tokens"] == 1800
        assert summary["reasoning_tokens"] == 45
        assert summary["append_only_rate"] == 1.0
        assert ("reasoning", "plan read") in deltas

        # Cross-model / chat-mode hygiene: switching models drops paired fc_ ids; chat strips response_items
        other_instr, other_items = _responses_input(proj, "other-model")
        assert other_instr and all("id" not in item for item in other_items if item.get("type") == "function_call")
        chat_cleaned = _clean_messages(proj)
        assert all("response_items" not in m and "response_model" not in m for m in chat_cleaned)
        assert client.fold_high_water_bytes == 720_000
        assert client.with_effort("low").fold_high_water_bytes == 720_000
    finally:
        server.shutdown()
        server.server_close()


def test_grep_include_matches_slashless_literal_basename_and_subpath(tmp_path):
    ws = tmp_path / "ws"
    (ws / "steward").mkdir(parents=True)
    (ws / "steward" / "loop.py").write_text("ALPHA_MARKER = 1\n", encoding="utf-8")
    (ws / "steward" / "other.py").write_text("ALPHA_MARKER = 2\n", encoding="utf-8")
    with Store(tmp_path / "s.db") as store:
        tools = Tools(db=store.db, workspace=ws)
        hit = _call(tools, "grep", {"path": "steward", "include": "loop.py", "pattern": "ALPHA_MARKER"})
        assert "steward/loop.py:1:" in hit
        assert "other.py" not in hit


@pytest.mark.parametrize("pattern,line,literals", [
    ("(?i)^needle$", "NEEDLE", []),
    ("^(?i:pre)Suffix$", "PRESuffix", ["Suffix"]),
    ("(?i)^pre(?-i:Suffix)$", "PRESuffix", ["Suffix"]),
    ("^(cat|dog)$", "dog", []),
    ("^(?:abc)+end$", "abcabcend", ["abc", "end"]),
    ("^(?:abc)+?end$", "abcend", ["abc", "end"]),
    ("^(?:abc)*end$", "end", ["end"]),
    ("^(?:abc)?end$", "end", ["end"]),
    (r"^(?=word)(?!absent)\w+$", "word", []),
])
def test_diskless_grep_workspace_parity(tmp_path, pattern, line, literals):
    assert _required_literals(pattern) == literals
    ws = tmp_path / "ws"
    ws.mkdir()
    data = f"before\r\n{line}\r\nafter\r\n".encode()
    (ws / "text").write_bytes(data)
    (ws / "binary").write_bytes(data + b"\0")
    (ws / "invalid").write_bytes(data + b"\xff")
    with Store(tmp_path / "s.db") as store:
        tree = snapshots.capture(store.db, ws)
        diskless = Tools(db=store.db, tree_id=tree)
        workspace = Tools(db=store.db, tree_id=tree, workspace=ws)
        args = {"pattern": pattern, "context": 1}
        assert _call(diskless, "grep", args) == _call(workspace, "grep", args) == (
            f"text-1- before\ntext:2: {line}\ntext-3- after")


def test_required_literal_runs_split_deduplicate_and_limit():
    assert _required_literals("a\0longest\rwide\nlongest\ud800mid") == ["longest", "wide", "mid"]


def test_diskless_grep_batches_by_blob_and_stops_at_truncation(tmp_path, monkeypatch):
    ws = tmp_path / "ws"
    ws.mkdir()
    names = [f"f{i:03}" for i in range(70)]
    content = "needle\n" * 4
    for name in names:
        (ws / name).write_text(content)
    with Store(tmp_path / "s.db") as store:
        tree = snapshots.capture(store.db, ws)
        tools = Tools(db=store.db, tree_id=tree)
        request = store.db.request
        calls = []

        def record(op, **payload):
            result = request(op, **payload)
            calls.append((op, payload, result))
            return result

        monkeypatch.setattr(store.db, "request", record)
        for pattern, literals, paths in [("needle", ["needle"], names), (".", [], names[:64])]:
            calls.clear()
            output = _call(tools, "grep", {"pattern": pattern})
            assert f"... (truncated; showing {MAX_GREP_MATCHES} matches /" in output
            assert [op for op, _, _ in calls] == ["list_files", "grep_candidates"]
            _, payload, result = calls[-1]
            assert payload == dict(tree_id=tree, paths=paths, literals=literals,
                                   max_bytes=MAX_GREP_FILE_BYTES)
            assert list(result["blobs"].values()) == [content]
            sha, = result["blobs"]
            assert result["files"] == [[name, sha] for name in paths]


def test_edit_multi_hunk_edits_and_codex_patch_atomic(tmp_path):
    ws = tmp_path / "ws"
    ws.mkdir()
    (ws / "mod.py").write_text("def a():\n    return 1\n\ndef b():\n    return 2\n", encoding="utf-8")
    (ws / "win.txt").write_bytes(b"head\r\nmid\r\ntail\r\n")
    (ws / "gone.txt").write_text("bye\n", encoding="utf-8")
    outside = tmp_path / "outside.txt"
    outside.write_text("secret\n", encoding="utf-8")
    (ws / "sym.txt").symlink_to(outside)

    with Store(tmp_path / "s.db") as store:
        tools = Tools(db=store.db, workspace=ws)

        # 1. Atomic rollback when a later item in `edits` fails
        err = _call(tools, "edit", {
            "file_path": "mod.py",
            "edits": [
                {"old_string": "return 1", "new_string": "return 10"},
                {"old_string": "missing_token", "new_string": "x"},
            ],
        })
        assert err.startswith("Error:") and "return 1\n" in (ws / "mod.py").read_text(encoding="utf-8")

        # 2. Multi-hunk `edits` succeeds in one atomic write
        ok = _call(tools, "edit", {
            "file_path": "mod.py",
            "edits": [
                {"old_string": "return 1", "new_string": "return 10"},
                {"old_string": "return 2", "new_string": "return 20"},
            ],
        })
        assert ok == "Updated mod.py (2 edits applied)"
        assert "return 10" in (ws / "mod.py").read_text(encoding="utf-8")
        assert "return 20" in (ws / "mod.py").read_text(encoding="utf-8")

        # 3. Codex/DSH `*** Begin Patch` preflight rejects before touching any file if later op fails
        bad_patch = "\n".join([
            "*** Begin Patch",
            "*** Add File: sub/created.py",
            "+X = 1",
            "*** Update File: mod.py",
            "@@",
            "-not_present_line",
            "+Y = 2",
            "*** End Patch",
        ])
        bad_res = _call(tools, "edit", {"patch": bad_patch})
        assert bad_res.startswith("Error:") and not (ws / "sub" / "created.py").exists()

        # 4. Symlink rejection in `patch`
        sym_patch = "*** Begin Patch\n*** Delete File: sym.txt\n*** End Patch"
        assert "symlink" in _call(tools, "edit", {"patch": sym_patch})

        # 5. Multi-file Add + multi-hunk Update (with CRLF preservation) + Move + Delete in one call
        good_patch = "\n".join([
            "*** Begin Patch",
            "*** Add File: pkg/new.py",
            "+VALUE = 42",
            "*** Update File: mod.py",
            "@@ def a():",
            "-    return 10",
            "+    return 100",
            "@@ def b():",
            "-    return 20",
            "+    return 200",
            "*** End of File",
            "*** Update File: win.txt",
            "*** Move to: win_moved.txt",
            "@@",
            " head",
            "-mid",
            "+MID",
            " tail",
            "*** Delete File: gone.txt",
            "*** End Patch",
        ])
        res = _call(tools, "edit", {"patch": good_patch})
        assert res == "Success. Updated the following files:\nA pkg/new.py\nM mod.py\nM win_moved.txt\nD gone.txt"
        assert (ws / "pkg" / "new.py").read_text(encoding="utf-8") == "VALUE = 42\n"
        assert "return 100" in (ws / "mod.py").read_text(encoding="utf-8")
        assert "return 200" in (ws / "mod.py").read_text(encoding="utf-8")
        assert not (ws / "win.txt").exists()
        assert (ws / "win_moved.txt").read_bytes() == b"head\r\nMID\r\ntail\r\n"
        assert not (ws / "gone.txt").exists()

        # 6. Strict-grammar empty placeholders ("" / []) from /v1/responses are accepted cleanly
        from steward.llm import _responses_tools
        assert all(t["strict"] is False for t in _responses_tools(tools.definitions()))
        assert "VALUE = 42" in _call(tools, "grep", {"pattern": "VALUE", "path": "", "include": "", "context": 0})
        strict_patch = _call(tools, "edit", {
            "file_path": "", "old_string": "", "new_string": "", "replace_all": False, "edits": [],
            "patch": "*** Begin Patch\n*** Update File: pkg/new.py\n@@\n-VALUE = 42\n+VALUE = 99\n*** End Patch",
        })
        assert "M pkg/new.py" in strict_patch
        strict_edits = _call(tools, "edit", {
            "file_path": "pkg/new.py", "old_string": "", "new_string": "", "replace_all": False, "patch": "",
            "edits": [{"old_string": "VALUE = 99", "new_string": "VALUE = 100", "replace_all": False}],
        })
        assert strict_edits == "Updated pkg/new.py (1: VALUE = 100)" or "VALUE = 100" in strict_edits
        strict_del = _call(tools, "edit", {
            "file_path": "pkg/new.py", "old_string": "VALUE = 100\n", "new_string": "",
            "replace_all": False, "edits": [], "patch": "",
        })
        assert strict_del.startswith("Updated pkg/new.py")
        assert (ws / "pkg" / "new.py").read_text(encoding="utf-8") == ""


@pytest.mark.parametrize("suffix, heading", [("py", False), ("sh", False), ("toml", False), ("yaml", False),
                                            ("md", True), ("markdown", True), ("mdx", True)])
def test_outline_hash_headings_only_in_markdown(tmp_path, suffix, heading):
    file = tmp_path / f"example.{suffix}"
    file.write_text("# Overview\n")
    with Store(tmp_path / "s.db") as store:
        tools = Tools(db=store.db, workspace=tmp_path)
        outline = _call(tools, "read", {"file_path": file.name, "outline": True})
        assert ("1: # Overview" in outline) if heading else ("No structural symbols" in outline)


def test_read_outline_and_fold_aware_causal_dedup(tmp_path, monkeypatch):
    import steward.loop as loop_mod

    ws = tmp_path / "ws"
    ws.mkdir()
    ts_code = "\n".join([
        "export interface LayoutConfig {",
        "  gapPx: number;",
        "}",
        "",
        "export const clampGap = (v: number): number => {",
        "  if (v < 0) {",
        "    return 0;",
        "  }",
        "  return v;",
        "};",
        "",
        "export class Paginator {",
        "  private state = 0;",
        "  async renderSpread(page: number): Promise<void> {",
        "    if (page > 0) {",
        "      this.state = page;",
        "    }",
        "  }",
        "}",
    ]) + "\n"
    (ws / "paginator.ts").write_text(ts_code, encoding="utf-8")
    big_lines = [f"def fn_{i:02d}(x: int) -> int:\n    return x + {i}  # padding_line_for_size_{i:02d}" for i in range(40)]
    (ws / "big.py").write_text("\n\n".join(big_lines) + "\n", encoding="utf-8")

    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(ws)
        tools = Tools(db=store.db, workspace=ws, spill_dir=tmp_path / "spill")

        # 1. Structural outline extracts interfaces, arrow exports, classes & methods while skipping `if` blocks
        outline = _call(tools, "read", {"file_path": "paginator.ts", "outline": True})
        assert "1: export interface LayoutConfig {" in outline
        assert "5: export const clampGap = (v: number): number => {" in outline
        assert "12: export class Paginator {" in outline
        assert "14:   async renderSpread(page: number): Promise<void> {" in outline
        assert "if (" not in outline
        assert "Outline complete - 4 symbols across 19 lines" in outline

        # Snapshot diskless view also supports outline=True and offset/limit pagination
        snap_tools = Tools(db=store.db, tree_id=store.tree_id(branch), spill_dir=tools.spill_dir)
        paged_outline = _call(snap_tools, "read", {"file_path": "paginator.ts", "outline": True, "offset": 10, "limit": 1})
        assert "12: export class Paginator {" in paged_outline
        assert "Outline showing 1 symbols through line 12 of 19 lines" in paged_outline

        # 2. Causal read deduplication in step():
        # Step 1: read full big.py -> full numbered output
        # Step 2: read subset offset=10, limit=20 -> deduplicated 1-line notice!
        # Step 3: edit big.py, then read subset offset=1, limit=6 -> fresh lines returned (edit invalidated cache)!
        store.append_user(branch, "inspect and edit big.py")
        calls_seq = [
            ModelReply(tool_calls=[ToolCall("r1", "read", {"file_path": "big.py"})]),
            ModelReply(tool_calls=[ToolCall("r2", "read", {"file_path": "big.py", "offset": 10, "limit": 20})]),
            ModelReply(tool_calls=[
                ToolCall("e1", "edit", {"file_path": "big.py", "old_string": "return x + 0", "new_string": "return x + 999"}),
                ToolCall("r3", "read", {"file_path": "big.py", "offset": 1, "limit": 6}),
            ]),
            ModelReply(text="all done"),
        ]
        seen_prompts: list[list[dict]] = []

        class SeqModel:
            def __init__(self):
                self.idx = 0

            async def complete(self, messages, tools=None, *, branch_id=None):
                seen_prompts.append(list(messages))
                reply = calls_seq[self.idx]
                self.idx += 1
                return reply

        res = _run(run_branch(store, branch, SeqModel(), tools, BatchRunner(2), max_steps=6))
        assert res.state == "COMPLETE"
        assert seen_prompts[0][-1] == {"role": "context", "content": NOGIT_NOTE}

        young = [msg for _nid, msg in store.young_messages(branch) if msg.get("role") == "tool"]
        assert "1: def fn_00" in young[0]["content"] and len(young[0]["content"]) > 2000
        assert young[1]["content"].startswith("[Unchanged in context: big.py lines 10-29")
        assert len(young[1]["content"]) < 160
        assert "return x + 999" in young[3]["content"]

        # 3. Once `_maybe_fold` folds earlier reads out of `young_messages`, re-reading returns full content again!
        monkeypatch.setattr(loop_mod, "FOLD_HIGH_WATER_BYTES", 500)
        monkeypatch.setattr(loop_mod, "FOLD_MIN_RECLAIM_BYTES", 200)
        monkeypatch.setattr(loop_mod, "FOLD_HOT_TAIL_NODES", 0)
        assert _maybe_fold(store, branch, store.branch(branch).head_id, store.tree_id(branch), DEFAULT_SYSTEM_PROMPT) is True
        monkeypatch.setattr(loop_mod, "FOLD_HIGH_WATER_BYTES", 280_000)

        store.append_user(branch, "read big.py again after fold")
        after_fold_model = ScriptedModel([
            ModelReply(tool_calls=[ToolCall("r4", "read", {"file_path": "big.py", "offset": 10, "limit": 20})]),
            ModelReply(text="post-fold done"),
        ])
        res2 = _run(run_branch(store, branch, after_fold_model, tools, BatchRunner(2), max_steps=4))
        assert res2.state == "COMPLETE"
        young_after = [msg for _nid, msg in store.young_messages(branch) if msg.get("role") == "tool"]
        assert any("10: " in m["content"] and not m["content"].startswith("[Unchanged") for m in young_after)


def test_step_heartbeat_and_inflight_tool_argument_telemetry(tmp_path, monkeypatch):
    import http.server
    import threading
    import time
    import steward.loop as loop_mod

    monkeypatch.setattr(loop_mod, "HEARTBEAT_INTERVAL_SECONDS", 0.03)
    ws = tmp_path / "ws"
    ws.mkdir()
    (ws / ".git").mkdir()
    (ws / "note.txt").write_text("ok\n", encoding="utf-8")

    in_flight_snapshots: list[dict] = []
    telemetry = Telemetry(on_change=lambda: in_flight_snapshots.append(telemetry.summary()))

    class SlowArgsHandler(http.server.BaseHTTPRequestHandler):
        step_no = 0

        def log_message(self, *_args):
            pass

        def do_POST(self):
            SlowArgsHandler.step_no += 1
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            if SlowArgsHandler.step_no == 1:
                events = [
                    {"type": "response.output_item.added", "output_index": 0,
                     "item": {"type": "function_call", "id": "fc_slow", "call_id": "call_slow", "name": "read", "arguments": ""}},
                    {"type": "response.function_call_arguments.delta", "output_index": 0, "delta": '{"file_path": '},
                    {"type": "response.function_call_arguments.delta", "output_index": 0, "delta": '"note.txt"}'},
                    {"type": "response.completed", "response": {
                        "status": "completed",
                        "usage": {"input_tokens": 100, "output_tokens": 12},
                        "output": [{"type": "function_call", "id": "fc_slow", "call_id": "call_slow",
                                    "name": "read", "arguments": '{"file_path": "note.txt"}'}],
                    }},
                ]
                for item in events:
                    self.wfile.write(f"data: {json.dumps(item)}\n\n".encode("utf-8"))
                    self.wfile.flush()
                    time.sleep(0.035)
            else:
                done = {
                    "type": "response.completed",
                    "response": {
                        "status": "completed",
                        "usage": {"input_tokens": 120, "output_tokens": 5},
                        "output": [{"type": "message", "role": "assistant", "status": "completed",
                                    "content": [{"type": "output_text", "text": "finished", "annotations": []}]}],
                    },
                }
                self.wfile.write(f"data: {json.dumps(done)}\n\n".encode("utf-8"))
                self.wfile.flush()

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), SlowArgsHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        client = OpenAIStreamClient(
            f"http://127.0.0.1:{server.server_port}/v1", "gpt-6.2-sol",
            api="responses", telemetry=telemetry,
        )
        events: list[dict] = []
        with Store(tmp_path / "s.db") as store:
            branch = store.create_root(ws)
            store.append_user(branch, "read note.txt")
            tools = Tools(db=store.db, workspace=ws, spill_dir=tmp_path / "spill")
            res = _run(run_branch(store, branch, client, tools, BatchRunner(2), max_steps=4, on_event=events.append))
        assert res.state == "COMPLETE"
        # `on_change` captured immediate attempt increment on request start
        assert in_flight_snapshots and in_flight_snapshots[0]["attempts"] == 1
        assert in_flight_snapshots[0]["in_flight"]["phase"] == "waiting"
        heartbeats = [e for e in events if e.get("type") == "step.heartbeat"]
        assert heartbeats, f"expected step.heartbeat events, got {[e.get('type') for e in events]}"
        assert any(hb.get("phase") == "tool_arguments" and hb.get("stream_chars", 0) > 0 for hb in heartbeats)
        final_summary = telemetry.summary()
        assert final_summary["in_flight"] is None
        assert final_summary["attempts"] == 2
    finally:
        server.shutdown()
        server.server_close()


@pytest.mark.parametrize("api_mode", ["responses", "chat"])
def test_tool_free_turn_preserves_pinned_tools_with_tool_choice_none(tmp_path, api_mode):
    ws = tmp_path / "ws"
    ws.mkdir()
    (ws / "mod.py").write_text("X = 1\n")

    captured: list[dict] = []
    client = OpenAIStreamClient("http://localhost/v1", "gpt-6.2-sol", api=api_mode)

    def fake_stream(payload, *_args):
        captured.append(json.loads(json.dumps(payload)))
        if len(captured) == 1:
            return ModelReply(text="plain unpinned")
        if len(captured) == 2:
            return ModelReply(tool_calls=[ToolCall("r1", "read", {"file_path": "mod.py"})])
        return ModelReply(text="VERDICT: APPROVED looks good")

    client._stream_once = fake_stream
    # Unpinned branch with tools=None omits tools completely.
    r0 = _run(client.complete([{"role": "user", "content": "hello"}], tools=None, branch_id="plain"))
    assert r0.text == "plain unpinned"
    assert "tools" not in captured[0]
    assert "tool_choice" not in captured[0]

    # blind_review with max_steps=1 forces the final tool-free verdict turn (tools=None) on the same branch.
    with Store(tmp_path / "s.db") as store:
        b = store.create_root(ws)
        base_tree = store.tree_id(b)
        (ws / "mod.py").write_text("X = 2\n")
        cand_tree = snapshots.capture(store.db, ws, base_tree_id=base_tree)
        store.append_node(b, [{"role": "user", "content": "bump"}], tree_id=cand_tree)
        rev = _run(blind_review(
            store, store.branch(b).head_id, "bump X to 2", client, BatchRunner(2),
            baseline_tree=base_tree, max_steps=1, spill_dir=tmp_path / "spill",
        ))
    assert rev.verdict == "APPROVED"
    assert len(captured) == 3
    assert captured[1]["tool_choice"] == "auto"
    assert captured[2]["tool_choice"] == "none"
    assert captured[2]["tools"] == captured[1]["tools"]
    rev_records = [rec for rec in client.telemetry.records if rec.branch_id == rev.branch_id]
    assert len(rev_records) == 2 and rev_records[1].append_only is True


def test_shared_recon_retries_until_a_successful_read(tmp_path):
    ws = tmp_path / "ws"
    ws.mkdir()
    (ws / "bug.py").write_text("value = 1\n")
    model = ScriptedModel([
        ModelReply(tool_calls=[ToolCall("g", "glob", {"pattern": "*.py"}), ToolCall("b", "bash", {})]),
        ModelReply(tool_calls=[ToolCall("bad", "read", {"file_path": "missing"}), ToolCall("e", "edit", {})]),
        ModelReply(text="Ready to implement."),
        ModelReply(tool_calls=[ToolCall("src", "read", {"file_path": "bug.py"}), ToolCall("b2", "bash", {})]),
        ModelReply(tool_calls=[ToolCall("w", "write", {})]),
    ])
    with Store(tmp_path / "s.db") as store:
        base = store.branch(store.create_root(ws))
        recon, fork_node, steps = _run(_run_shared_recon(
            store, base.head_id, "Inspect bug.py", model, BatchRunner(2), base_tree=base.tree_id,
            max_steps=6, spill=tmp_path / "spill", env=None, verification_commands=(),
            default_system_prompt=DEFAULT_SYSTEM_PROMPT, on_event=None))
        assert steps == 5
        retry = model.calls[3][-1]
        assert retry["role"] == "context" and "read the key target files" in retry["content"].lower()
        assert store.node(store.branch(recon).head_id)["parent"] == fork_node
        assert "value = 1" in store.node(fork_node)["messages"][1]["content"]


def test_speculative_race_shared_recon_and_cache_group_prefix(tmp_path):
    from steward.llm import _ACTIVE_BRANCH, _cache_session_id

    ws = tmp_path / "ws"
    ws.mkdir()
    (ws / "bug.py").write_text("VAL = 0\n")

    wire_calls: list[tuple[str | None, dict[str, str], dict]] = []
    client = OpenAIStreamClient("http://localhost/v1", "gpt-6.2-sol", api="responses")
    call_Lock = threading.Lock()
    per_branch_calls: dict[str, int] = {}

    def fake_stream(payload, *_args):
        bid = _ACTIVE_BRANCH.get()
        headers = client._headers()
        snapshot = json.loads(json.dumps(payload))
        with call_Lock:
            wire_calls.append((bid, headers, snapshot))
            step_n = per_branch_calls.get(bid or "", 0) + 1
            per_branch_calls[bid or ""] = step_n

        # Recon branch: user message does NOT start with "[Race candidate "
        last_user = ""
        for item in reversed(snapshot.get("input", [])):
            if item.get("role") == "user":
                parts = item.get("content") or []
                last_user = parts[0].get("text", "") if parts else ""
                break
        if not last_user.startswith("[Race candidate "):
            if step_n == 1:
                return ModelReply(tool_calls=[ToolCall("rc_read", "read", {"file_path": "bug.py"})])
            # Step 2 jumps early to `edit`: _ReconTools blocks it AND _run_shared_recon strips this step!
            return ModelReply(tool_calls=[
                ToolCall("rc_edit", "edit", {"file_path": "bug.py", "old_string": "0", "new_string": "1"})
            ])

        if "Strategy: fast" in last_user:
            if step_n == 1:
                return ModelReply(tool_calls=[
                    ToolCall("c_edit", "edit", {"file_path": "bug.py", "old_string": "0", "new_string": "42"}),
                    ToolCall("c_chk", "bash", {"command": "python3 -c 'import bug; assert bug.VAL == 42'"}),
                ])
            return ModelReply(text="Fixed VAL=42 and verified.")
        time.sleep(0.25)
        return ModelReply(text="slow candidate")

    client._stream_once = fake_stream
    events: list[dict] = []
    with Store(tmp_path / "s.db") as store:
        root = store.create_root(ws)
        race = _run(speculative_race(
            store, store.branch(root).head_id, "set VAL to 42", client, BatchRunner(4),
            workspaces=[tmp_path / "c0", tmp_path / "c1"],
            strategies=["fast", "slow"],
            recon_steps=4,
            spill_dir=tmp_path / "spill",
            on_event=events.append,
            verification_commands=("python3 -c 'import bug; assert bug.VAL == 42'",),
        ))

    assert race.winner_branch is not None
    assert race.recon_branch is not None
    assert race.recon_steps == 2
    assert "VAL = 42" in race.winner_diff
    assert any(e.get("type") == "recon.started" for e in events)
    assert any(e.get("type") == "recon.completed" and e.get("steps") == 2 for e in events)

    recon_calls = [(h, p) for bid, h, p in wire_calls if bid == race.recon_branch]
    cand_calls = [(bid, h, p) for bid, h, p in wire_calls if bid != race.recon_branch]
    assert len(recon_calls) == 2
    assert cand_calls
    recon_headers, recon_first = recon_calls[0]
    cand_keys = set()
    for bid, c_headers, c_payload in cand_calls:
        # Candidates keep identical system instructions & 6-tool schema while using independent per-branch cache keys.
        expected_key = _cache_session_id(bid)
        assert c_payload["prompt_cache_key"] == expected_key
        assert c_headers["session_id"] == expected_key
        assert c_payload["prompt_cache_key"] != recon_first["prompt_cache_key"]
        assert c_headers["session_id"] != recon_headers["session_id"]
        cand_keys.add(expected_key)
        assert c_payload["instructions"] == recon_first["instructions"]
        assert c_payload["tools"] == recon_first["tools"]
        serialized = json.dumps(c_payload["input"])
        assert "VAL = 0" in serialized
        assert "disabled during shared read-only recon" not in serialized
    assert len(cand_keys) == len({bid for bid, _, _ in cand_calls})


def test_nogit_workspace_sets_git_ceiling_and_blocks_parent_git(tmp_path, monkeypatch):
    import subprocess

    monkeypatch.delenv("GIT_CEILING_DIRECTORIES", raising=False)
    parent = tmp_path / "parent_repo"
    sub = parent / "isolated_ws"
    nested = sub / "nested"
    nested.mkdir(parents=True)
    subprocess.run(["git", "init", "-q", str(parent)], check=True)
    logical = tmp_path / "logical_parent" / "ws"
    logical.mkdir(parents=True)

    with Store(tmp_path / "s.db") as store:
        tools = Tools(db=store.db, workspace=sub, spill_dir=tmp_path / "spill")
        assert tools.subprocess_env()["GIT_CEILING_DIRECTORIES"] == str(sub.parent)

        # Logical workspace in a distinct parent gets added to the ceiling list too.
        bound = Tools(db=store.db, workspace=sub, logical_workspace=logical, spill_dir=tmp_path / "spill2")
        assert bound.subprocess_env()["GIT_CEILING_DIRECTORIES"] == os.pathsep.join(
            (str(sub.parent), str(logical.parent))
        )

        # Explicit caller/host GIT_CEILING_DIRECTORIES is preserved.
        assert tools.subprocess_env(overrides={"GIT_CEILING_DIRECTORIES": "/custom"})["GIT_CEILING_DIRECTORIES"] == "/custom"
        monkeypatch.setenv("GIT_CEILING_DIRECTORIES", "/host-ceiling")
        assert tools.subprocess_env()["GIT_CEILING_DIRECTORIES"] == "/host-ceiling"
        monkeypatch.delenv("GIT_CEILING_DIRECTORIES", raising=False)

        # Real git commands in sub (and nested subdir) must NOT climb into parent/.git.
        out = _call(tools, "bash", {"command": "git status"})
        assert "not a git repository" in out.lower()
        assert out.endswith("[exit code: 128]")

        nested_out = _call(tools, "bash", {"command": "cd nested && git status"})
        assert "not a git repository" in nested_out.lower()
        assert nested_out.endswith("[exit code: 128]")

        # A workspace that has its own .git does NOT set GIT_CEILING_DIRECTORIES and works normally.
        git_tools = Tools(db=store.db, workspace=parent, spill_dir=tmp_path / "spill3")
        assert "GIT_CEILING_DIRECTORIES" not in git_tools.subprocess_env()
        top = _call(git_tools, "bash", {"command": "git rev-parse --show-toplevel"})
        assert top.endswith("[exit code: 0]") and str(parent.resolve()) in top

        # If sub itself is later initialized with git, ceiling=sub.parent still allows sub/.git to work.
        subprocess.run(["git", "init", "-q", str(sub)], check=True)
        own = _call(tools, "bash", {"command": "git rev-parse --show-toplevel"})
        assert own.endswith("[exit code: 0]") and str(sub.resolve()) in own


def test_nogit_workspace_bash_git_status_emits_snapshot_hint(tmp_path, monkeypatch):
    from steward.tools import NOGIT_BASH_HINT

    monkeypatch.delenv("GIT_CEILING_DIRECTORIES", raising=False)
    ws = tmp_path / "snapshot_ws"
    ws.mkdir()
    git_ws = tmp_path / "git_ws"
    git_ws.mkdir()
    (git_ws / ".git").mkdir()

    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(ws)
        store.append_user(branch, "check status")
        tools = Tools(db=store.db, workspace=ws, spill_dir=tmp_path / "spill")
        git_tools = Tools(db=store.db, workspace=git_ws, spill_dir=tmp_path / "spill2")

        assert tools.bash_hint("git status", "FATAL: Not A Git Repository\n[exit code: 128]", 128) == NOGIT_BASH_HINT
        assert tools.bash_hint("echo ok", "not a git repository\n[exit code: 0]", 0) is None
        assert tools.bash_hint("false", "some other error\n[exit code: 1]", 1) is None
        assert git_tools.bash_hint("git status", "fatal: not a git repository\n[exit code: 128]", 128) is None

        model = ScriptedModel([ModelReply(tool_calls=[ToolCall("g1", "bash", {"command": "git status"})])])
        result = _run(step(store, branch, model, tools, BatchRunner(1)))
        messages = store.node(result.head_id)["messages"]
        tool_msg = next(m for m in messages if m["role"] == "tool")
        assert "not a git repository" in tool_msg["content"].lower()
        assert tool_msg["content"].endswith("[exit code: 128]")
        assert NOGIT_BASH_HINT not in tool_msg["content"]
        assert messages[-1] == {"role": "context", "content": f"[Domain hint for bash: {NOGIT_BASH_HINT}]"}
        receipt, = store.receipts(branch)
        assert receipt["exit_code"] == 128
        assert NOGIT_BASH_HINT not in receipt["output"]
