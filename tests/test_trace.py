"""Offline deterministic tests for Store.branches(), steward trace, and HTML Flight Recorder."""
from __future__ import annotations

import ast
import asyncio
import json
import re
from pathlib import Path

import pytest

import steward.cli as cli
import steward.trace as trace
from agent_runtime.batch import BatchRunner
from steward import Store, snapshots
from steward.config import session_db_path
from steward.llm import ModelReply, ToolCall
from steward.workflows import (
    PROBE_SYSTEM_PROMPT,
    REVIEW_SYSTEM_PROMPT,
    run_probe,
)


@pytest.fixture(autouse=True)
def isolated_home(tmp_path, monkeypatch):
    home = tmp_path / "home"
    monkeypatch.setenv("STEWARD_HOME", str(home))
    for name in (
        "STEWARD_BASE_URL", "OPENAI_BASE_URL",
        "STEWARD_API_KEY", "OPENAI_API_KEY", "NEARTOKEN_API_KEY",
        "DEEPSEEK_API_KEY", "ANTHROPIC_API_KEY",
        "STEWARD_MODEL", "OPENAI_MODEL", "STEWARD_EFFORT",
        "STEWARD_NO_PROGRESS",
    ):
        monkeypatch.delenv(name, raising=False)
    return home


def _configure() -> None:
    assert cli.main([
        "config", "--profile", "test",
        "--base-url", "https://example.com/v1",
        "--api-key", "sk-secret1234",
        "--model", "fake-model",
        "--set-default",
    ]) == 0


def test_zero_sqlite3_imports_in_steward_package():
    pkg_dir = Path(__file__).resolve().parent.parent / "steward"
    py_files = sorted(pkg_dir.glob("*.py"))
    assert py_files
    for path in py_files:
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert alias.name != "sqlite3", f"sqlite3 imported in {path}"
            elif isinstance(node, ast.ImportFrom):
                assert node.module != "sqlite3", f"sqlite3 imported in {path}"


def test_store_branches_rpc_order_and_fields(tmp_path):
    ws = tmp_path / "ws"
    ws.mkdir()
    (ws / "hello.txt").write_text("hello\n", encoding="utf-8")

    with Store(tmp_path / "session.db") as store:
        root_b = store.create_root(ws, "root prompt")
        n1 = store.append_user(root_b, "step one")
        fork_carry = store.fork(n1, workspace=None, system_prompt="carry prompt", carry_history=True)
        store.set_state(fork_carry, "RUNNING")
        store.set_state(fork_carry, "INCOMPLETE")
        fork_blind = store.fork(n1, workspace=None, system_prompt="blind prompt", carry_history=False)
        store.set_state(fork_blind, "COMPLETE")

        listed = store.branches()
        assert [b.branch_id for b in listed] == [root_b, fork_carry, fork_blind]

        root_info, carry_info, blind_info = listed
        assert isinstance(root_info.created_ms, int) and root_info.created_ms > 0
        assert root_info.created_ms <= carry_info.created_ms <= blind_info.created_ms
        assert root_info.tree_id is not None
        assert carry_info.tree_id == root_info.tree_id
        assert blind_info.tree_id == root_info.tree_id
        assert root_info.state == "READY"
        assert carry_info.state == "INCOMPLETE"
        assert blind_info.state == "COMPLETE"
        assert root_info.system_prompt == "root prompt"
        assert carry_info.system_prompt == "carry prompt"
        assert blind_info.system_prompt == "blind prompt"


class _EditBashReviewModel:
    """Edits a file with XSS payload, runs bash for a receipt, and performs blind review."""

    def __init__(self, payload_marker: str) -> None:
        self.payload_marker = payload_marker
        self.counts: dict[str, int] = {}

    async def complete(self, messages, tools=None, *, branch_id=None, **kwargs):
        count = self.counts.get(branch_id, 0) + 1
        self.counts[branch_id] = count
        system = next((str(m.get("content", "")) for m in messages if m.get("role") == "system"), "")
        if "independent code reviewer" in system:
            if count == 1:
                return ModelReply(
                    reasoning="Inspecting candidate snapshot diff",
                    tool_calls=[ToolCall("rev-read", "read", {"file_path": "app.py"})],
                )
            return ModelReply(text="VERDICT: APPROVED\nLooks clean and verified.")
        if "read-only investigator" in system:
            return ModelReply(text="Probe found app.py.")

        if count == 1:
            return ModelReply(
                reasoning="Step 1: edit app.py with marker",
                tool_calls=[ToolCall("e1", "edit", {
                    "file_path": "app.py",
                    "old_string": 'MSG = "init"',
                    "new_string": f'MSG = "{self.payload_marker}"',
                })],
            )
        if count == 2:
            return ModelReply(
                reasoning="Step 2: verify with bash",
                tool_calls=[ToolCall("b1", "bash", {"command": "python3 -c 'import app; print(len(app.MSG))'"})],
            )
        return ModelReply(
            reasoning="All verified.",
            text=f"Updated app.py with {self.payload_marker}",
        )


def test_trace_cli_json_text_html_xss_and_links(isolated_home, tmp_path, monkeypatch, capsys):
    _configure()
    capsys.readouterr()

    xss = "</script><script>alert(1)</script>"
    workspace = tmp_path / "repo"
    workspace.mkdir()
    (workspace / "app.py").write_text('MSG = "init"\n', encoding="utf-8")

    model = _EditBashReviewModel(xss)
    monkeypatch.setattr(cli, "_make_model", lambda resolved, telemetry: model)

    # 1. Run with edit + bash receipt + blind_review (carry_history=False)
    assert cli.main([
        "run", f"update message to include {xss}",
        "--cwd", str(workspace), "--review", "--output", "json",
    ]) == 0
    run_payload = json.loads(capsys.readouterr().out)
    session_id = run_payload["session_id"]
    assert run_payload["review"]["verdict"] == "APPROVED"

    # 2. Add a probe fork in the same session DB, then run `steward undo`
    db_path = session_db_path(session_id)
    with Store(db_path) as store:
        active_head = store.branch(run_payload["branch_id"]).head_id
        probe = asyncio.run(run_probe(
            store, active_head, "check app.py", model, BatchRunner(2),
            spill_dir=tmp_path / "spill",
        ))
        assert probe.state == "COMPLETE"

    monkeypatch.chdir(workspace)
    assert cli.main(["undo"]) == 0
    capsys.readouterr()

    # Run trace from a different working directory using --cwd!
    other_dir = tmp_path / "elsewhere"
    other_dir.mkdir()
    monkeypatch.chdir(other_dir)

    html_out = tmp_path / "reports" / "nested" / "flight.html"
    assert cli.main([
        "trace", "--cwd", str(workspace),
        "--html", str(html_out), "--output", "json",
    ]) == 0
    captured = capsys.readouterr()
    assert f"wrote {html_out.resolve()}" in captured.err
    # stdout must remain pure valid JSON even when --html is passed!
    trace_json = json.loads(captured.out)
    assert trace_json["schema"] == "steward.trace.v1"
    assert trace_json["session"]["session_id"] == session_id
    assert trace_json["tree_stats"]["trees"] >= 2
    assert "stored_bytes" in trace_json["tree_stats"]
    assert len(trace_json["runs"]) >= 1

    roles = {b["role"] for b in trace_json["branches"]}
    assert {"active", "review", "probe", "fork"}.issubset(roles)

    review_branches = [b for b in trace_json["branches"] if b["role"] == "review"]
    assert len(review_branches) == 1
    rev = review_branches[0]
    assert rev["verdict"] == "APPROVED"
    assert rev["attached_to_node"] is not None
    assert rev["attached_to_tree"] == rev["tree_id"]

    # Confirm the review root node carries the logical attachment and receipts are indexed on nodes.
    nodes_by_id = {n["id"]: n for n in trace_json["nodes"]}
    rev_root = nodes_by_id[rev["root_id"]]
    assert rev_root["parent"] is None
    assert rev_root["attached_to_node"] == rev["attached_to_node"]
    assert any(n["receipts"] for n in trace_json["nodes"])
    assert any(n["changed_files"] == ["app.py"] and xss in n["diff"] for n in trace_json["nodes"])

    # Verify HTML report offline safety & XSS escaping
    assert html_out.is_file()
    html = html_out.read_text(encoding="utf-8")
    assert xss not in html, "raw </script><script>alert(1)</script> must be escaped!"
    assert not re.search(r'<script[^>]+src\s*=\s*["\']https?://', html, re.IGNORECASE)
    assert not re.search(r'<link[^>]+href\s*=\s*["\']https?://', html, re.IGNORECASE)
    assert not re.search(r'url\(\s*["\']?https?://', html, re.IGNORECASE)
    assert "https://" not in html

    match = re.search(
        r'<script id="steward-trace-data" type="application/json">(.*?)</script>',
        html,
        re.DOTALL,
    )
    assert match is not None
    embedded = json.loads(match.group(1))
    assert embedded["schema"] == "steward.trace.v1"
    # Embedded JSON decodes back to the exact payload string safely!
    assert any(xss in (n.get("diff") or "") for n in embedded["nodes"])
    assert any(xss in (n.get("assistant_text") or "") for n in embedded["nodes"])

    # Verify --output text includes ASCII causal tree and html path
    html_out_2 = tmp_path / "reports" / "text-mode.html"
    assert cli.main([
        "trace", "--cwd", str(workspace),
        "--html", str(html_out_2), "--output", "text",
    ]) == 0
    text_out = capsys.readouterr().out
    assert f"session: {session_id}" in text_out
    assert f"html: {html_out_2.resolve()}" in text_out
    assert "[active]" in text_out
    assert "[review]" in text_out
    assert "[probe]" in text_out
    assert ("├─ " in text_out) or ("└─ " in text_out)


def test_trace_diff_truncation_caps_node_diff(tmp_path):
    ws = tmp_path / "ws"
    ws.mkdir()
    big_file = ws / "big.txt"
    big_file.write_text("start\n", encoding="utf-8")

    with Store(tmp_path / "big.db") as store:
        branch_id = store.create_root(ws, "sys")
        big_file.write_text("".join(f"line-{i:05d}-" + ("x" * 60) + "\n" for i in range(1500)),
                            encoding="utf-8")
        new_tree = snapshots.capture(store.db, ws, base_tree_id=store.tree_id(branch_id))
        store.append_node(branch_id, [{"role": "assistant", "content": "big write"}], tree_id=new_tree)

        payload = trace.build_session_trace(store, active_branch_id=branch_id)
        mutated = [n for n in payload["nodes"] if n["changed_files"]]
        assert len(mutated) == 1
        diff_text = mutated[0]["diff"]
        assert mutated[0]["diff_truncated"] is True
        assert "... [diff truncated in trace]" in diff_text
        assert len(diff_text.encode("utf-8")) <= trace.MAX_NODE_DIFF_BYTES


def test_trace_historical_session_after_workspace_reindexed(isolated_home, tmp_path,
                                                            monkeypatch, capsys):
    _configure()
    capsys.readouterr()
    workspace = tmp_path / "repo"
    workspace.mkdir()
    (workspace / "app.py").write_text('MSG = "init"\n', encoding="utf-8")

    monkeypatch.setattr(cli, "_make_model", lambda resolved, telemetry: _EditBashReviewModel("v1"))
    assert cli.main(["run", "first session", "--cwd", str(workspace), "--output", "json"]) == 0
    first_sid = json.loads(capsys.readouterr().out)["session_id"]

    # Starting a brand-new session (without -c) in the same workspace overwrites index.json[cwd].
    monkeypatch.setattr(cli, "_make_model", lambda resolved, telemetry: _EditBashReviewModel("v2"))
    assert cli.main(["run", "second session", "--cwd", str(workspace), "--output", "json"]) == 0
    second_sid = json.loads(capsys.readouterr().out)["session_id"]
    assert second_sid != first_sid

    # Historical first_sid must still be inspectable via --session!
    assert cli.main(["trace", "--session", first_sid, "--output", "json"]) == 0
    hist = json.loads(capsys.readouterr().out)
    assert hist["session"]["session_id"] == first_sid
    assert any("first session" in (n.get("user_text") or "") for n in hist["nodes"])


def test_trace_reasoning_tokens_unlimited_receipts_and_diff_budget_skip(tmp_path, monkeypatch):
    ws = tmp_path / "ws"
    ws.mkdir()
    (ws / "big.txt").write_text("v0\n", encoding="utf-8")

    # 1. Unlimited receipts (> 200) and tree_diff skip once MAX_TOTAL_DIFF_BYTES is exhausted.
    with Store(tmp_path / "many.db") as store:
        branch_id = store.create_root(ws, "sys")
        head = store.branch(branch_id).head_id
        for idx in range(205):
            store.record_receipt(branch_id, head, f"cmd-{idx}", 0, store.tree_id(branch_id), "ok")

        # Create 3 mutated nodes with tiny budget cap to prove tree_diff RPC is skipped after exhaustion.
        for step_no in range(1, 4):
            (ws / "big.txt").write_text(f"step-{step_no}-" + ("X" * 300) + "\n", encoding="utf-8")
            new_tree = snapshots.capture(store.db, ws, base_tree_id=store.tree_id(branch_id))
            store.append_node(branch_id, [{"role": "assistant", "content": f"s{step_no}"}],
                              tree_id=new_tree)

        diff_calls: list[tuple[str | None, str | None]] = []
        real_tree_diff = snapshots.tree_diff

        def spy_tree_diff(db, base_tree, head_tree):
            diff_calls.append((base_tree, head_tree))
            return real_tree_diff(db, base_tree, head_tree)

        monkeypatch.setattr(trace, "MAX_TOTAL_DIFF_BYTES", 200)
        monkeypatch.setattr(snapshots, "tree_diff", spy_tree_diff)

        runs_file = tmp_path / "runs.jsonl"
        runs_file.write_text(
            json.dumps({
                "session_id": "s-think",
                "telemetry": {
                    "calls": 2, "prompt_tokens": 1000, "cached_tokens": 500,
                    "completion_tokens": 300, "reasoning_tokens": 210, "retries": 0,
                },
            }) + "\n",
            encoding="utf-8",
        )

        payload = trace.build_session_trace(
            store, active_branch_id=branch_id,
            entry={"session_id": "s-think", "base_tree": store.root_tree(branch_id)},
            runs_path=runs_file,
        )

    assert payload["summary"]["receipt_count"] == 205
    assert payload["summary"]["telemetry"]["reasoning_tokens"] == 210
    # 1 call for node 1 (exhausts 200B budget) + 1 call for session_diff; nodes 2 & 3 skipped!
    assert len(diff_calls) == 2
    mutated = [n for n in payload["nodes"] if n["changed_files"]]
    assert len(mutated) == 3
    assert all(n["diff_truncated"] is True for n in mutated)

    text_out = trace.render_trace_text(payload)
    assert "reasoning=210" in text_out
    html_out = trace.render_trace_html(payload)
    assert "reasoning_tokens" in html_out


def test_trace_receipt_inheritance_deduplicates_execution_across_old_database(tmp_path):
    import contextlib
    import sqlite3
    from steward import trace

    db_path = tmp_path / "old-receipts.db"
    with Store(db_path) as store:
        branch = store.create_root(tmp_path)
        node = store.append_user(branch, "original task")
        tree = store.tree_id(branch)
        first = store.record_receipt(branch, node, "same check", 0, tree)
        second = store.record_receipt(branch, node, "same check", 0, tree)
    with contextlib.closing(sqlite3.connect(db_path)) as sqlite, sqlite:
        sqlite.execute("ALTER TABLE receipts DROP COLUMN origin_id")
        sqlite.execute("UPDATE receipts SET created_ms=42")

    with Store(db_path) as store:
        fork = store.fork(node, carry_history=True)
        grandchild = store.fork(store.branch(fork).head_id, carry_history=True)
        leaf_receipts = store.receipts(grandchild)
        assert [receipt["execution_id"] for receipt in leaf_receipts] == [first, second]
        assert all(receipt["execution_branch_id"] == branch for receipt in leaf_receipts)
        payload = trace.build_session_trace(store, active_branch_id=grandchild)
        node_payload = next(item for item in payload["nodes"] if item["id"] == node)

    assert payload["summary"]["receipt_count"] == 2
    assert [receipt["id"] for receipt in node_payload["receipts"]] == [first, second]
    assert all(receipt["branch_id"] == branch for receipt in node_payload["receipts"])
