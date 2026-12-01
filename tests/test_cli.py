from __future__ import annotations

import contextlib
import io
import json
import os
import stat
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

import steward.cli as cli
from steward import Store
from steward.config import config_path, ensure_state_dir, runs_path
from steward.llm import ModelReply, ToolCall
from steward.tools import Tools


@pytest.fixture(autouse=True)
def isolated_home(tmp_path, monkeypatch):
    home = tmp_path / "home"
    monkeypatch.setenv("STEWARD_HOME", str(home))
    for name in (
        "STEWARD_BASE_URL", "OPENAI_BASE_URL",
        "STEWARD_API_KEY", "OPENAI_API_KEY", "NEARTOKEN_API_KEY",
        "DEEPSEEK_API_KEY", "ANTHROPIC_API_KEY",
        "STEWARD_MODEL", "OPENAI_MODEL", "STEWARD_EFFORT",
    ):
        monkeypatch.delenv(name, raising=False)
    return home


def _configure(profile: str = "test") -> None:
    with contextlib.redirect_stdout(io.StringIO()):
        assert cli.main([
            "config", "--profile", profile,
            "--base-url", "https://example.com/v1/chat/completions/",
            "--api-key", "sk-secret1234",
            "--model", "fake-model",
            "--effort", "low",
            "--set-default",
        ]) == 0


def _install_model(monkeypatch, model):
    monkeypatch.setattr(cli, "_make_model", lambda resolved, telemetry: model)


class TextModel:
    def __init__(self, texts: list[str]) -> None:
        self.texts = list(texts)
        self.calls: list[list[dict]] = []

    async def complete(self, messages, tools=None, *, branch_id=None, **kwargs):
        self.calls.append([dict(message) for message in messages])
        return ModelReply(text=self.texts.pop(0))


class ReadThenTextModel:
    def __init__(self) -> None:
        self.counts: dict[str, int] = {}

    async def complete(self, messages, tools=None, *, branch_id=None, **kwargs):
        count = self.counts.get(branch_id, 0) + 1
        self.counts[branch_id] = count
        if count == 1:
            return ModelReply(tool_calls=[ToolCall("read-1", "read", {"file_path": "a.txt"})])
        return ModelReply(text="done")


class ReviewModel:
    def __init__(self) -> None:
        self.counts: dict[str, int] = {}
        self.repair_steps = 0

    async def complete(self, messages, tools=None, *, branch_id=None, **kwargs):
        count = self.counts.get(branch_id, 0) + 1
        self.counts[branch_id] = count
        system = next((str(message.get("content", "")) for message in messages
                       if message.get("role") == "system"), "")
        if "independent code reviewer" in system:
            if count == 1:
                return ModelReply(tool_calls=[ToolCall("rev-read", "read",
                                                       {"file_path": "app.py"})])
            return ModelReply(text="VERDICT: NEEDS_FIX\nUse three.")
        repairing = any("independent review found problems" in str(message.get("content", ""))
                        for message in messages if message.get("role") == "user")
        if repairing:
            self.repair_steps += 1
            if self.repair_steps == 1:
                return ModelReply(tool_calls=[ToolCall("repair-edit", "edit", {
                    "file_path": "app.py", "old_string": '"two"', "new_string": '"three"',
                })])
            return ModelReply(text="repair done")
        if count == 1:
            return ModelReply(tool_calls=[ToolCall("author-edit", "edit", {
                "file_path": "app.py", "old_string": '"one"', "new_string": '"two"',
            })])
        return ModelReply(text="author done")


class WriteModel:
    def __init__(self) -> None:
        self.counts: dict[str, int] = {}

    async def complete(self, messages, tools=None, *, branch_id=None, **kwargs):
        count = self.counts.get(branch_id, 0) + 1
        self.counts[branch_id] = count
        if count == 1:
            return ModelReply(tool_calls=[ToolCall("w1", "edit", {
                "file_path": "tracked.txt", "old_string": "base", "new_string": "changed",
            })])
        if count == 2:
            return ModelReply(tool_calls=[ToolCall("w2", "write", {
                "file_path": "new.txt", "content": "new\n",
            })])
        return ModelReply(text="written")


class FailingModel:
    async def complete(self, messages, tools=None, *, branch_id=None, **kwargs):
        raise RuntimeError("provider unavailable")


def test_config_permissions_mask_and_base_url(isolated_home, capsys):
    _configure()
    capsys.readouterr()
    path = config_path()
    assert path.is_file()
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    saved = json.loads(path.read_text(encoding="utf-8"))
    assert saved["default_profile"] == "test"
    profile = saved["profiles"]["test"]
    assert profile["base_url"] == "https://example.com/v1"
    assert profile["api_key"] == "sk-secret1234"
    assert profile["reasoning_effort"] == "low"

    assert cli.main(["config", "--show"]) == 0
    shown = capsys.readouterr().out
    assert "sk-secret1234" not in shown
    assert "sk-...1234" in shown


def test_ensure_state_dir_rejects_nonwritable_state_dir(isolated_home, monkeypatch):
    monkeypatch.setattr("steward.config.os.access", lambda _path, _mode: False)
    with pytest.raises(PermissionError, match="not writable.*STEWARD_HOME"):
        ensure_state_dir()


def test_run_continue_injects_guide_and_records_stats(isolated_home, tmp_path,
                                                       monkeypatch, capsys):
    _configure()
    workspace = tmp_path / "work"
    workspace.mkdir()
    (workspace / "AGENTS.md").write_text("GUIDE-MARKER\n", encoding="utf-8")
    model = TextModel(["first answer", "second answer"])
    _install_model(monkeypatch, model)

    assert cli.main(["run", "first", "--cwd", str(workspace), "--output", "json"]) == 0
    first = json.loads(capsys.readouterr().out)
    assert first["schema"] == "steward.result.v1"
    assert first["state"] == "COMPLETE"
    assert first["text"] == "first answer"
    assert any("GUIDE-MARKER" in str(message.get("content", ""))
               for message in model.calls[0] if message.get("role") == "system")

    assert cli.main(["run", "-c", "second", "--cwd", str(workspace), "--output", "json"]) == 0
    second = json.loads(capsys.readouterr().out)
    assert second["state"] == "COMPLETE"
    assert second["text"] == "second answer"
    assert second["branch_id"] == first["branch_id"]

    assert runs_path().is_file()
    assert cli.main(["stats", "--output", "json"]) == 0
    stats = json.loads(capsys.readouterr().out)
    assert stats["total_runs"] == 2
    assert stats["completed"] == 2
    assert stats["total_prompt_tokens"] >= 0
    recorded = runs_path().read_text(encoding="utf-8")
    assert "sk-secret1234" not in recorded
    assert '"calls"' in recorded
    telemetry = json.loads(recorded.splitlines()[-1])["telemetry"]
    assert telemetry["attempts"] == 0
    assert telemetry["failed_attempts"] == 0
    assert telemetry["retries"] == 0
    assert telemetry["last_error"] is None


def test_run_accepts_prompt_flag_after_subcommand(isolated_home, tmp_path,
                                                  monkeypatch, capsys):
    _configure()
    workspace = tmp_path / "work"
    workspace.mkdir()
    _install_model(monkeypatch, TextModel(["from flag"]))

    assert cli.main(["run", "--cwd", str(workspace), "-p", "hello",
                     "--output", "json"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["state"] == "COMPLETE"
    assert payload["text"] == "from flag"


def test_run_reads_prompt_from_non_tty_stdin(isolated_home, tmp_path,
                                             monkeypatch, capsys):
    _configure()
    workspace = tmp_path / "work"
    workspace.mkdir()
    _install_model(monkeypatch, TextModel(["from stdin"]))
    monkeypatch.setattr("sys.stdin", io.StringIO("read this prompt"))

    assert cli.main(["run", "--cwd", str(workspace), "--output", "json"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["state"] == "COMPLETE"
    assert payload["text"] == "from stdin"


def test_run_rejects_conflicting_positional_and_flag_prompts(isolated_home, tmp_path,
                                                             capsys):
    _configure()
    workspace = tmp_path / "work"
    workspace.mkdir()

    assert cli.main(["run", "--cwd", str(workspace), "positional",
                     "-p", "flag"]) == 2
    captured = capsys.readouterr()
    assert "differ" in captured.err


def test_run_review_repair_json(isolated_home, tmp_path, monkeypatch, capsys):
    _configure()
    workspace = tmp_path / "work"
    workspace.mkdir()
    (workspace / "app.py").write_text('VALUE = "one"\n', encoding="utf-8")
    _install_model(monkeypatch, ReviewModel())

    assert cli.main(["run", "make it three", "--cwd", str(workspace),
                     "--review", "--output", "json"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["schema"] == "steward.result.v1"
    assert payload["review"]["verdict"] == "NEEDS_FIX"
    assert "app.py" in payload["files_changed"]
    assert 'VALUE = "three"' in (workspace / "app.py").read_text(encoding="utf-8")


def test_run_jsonl_event_stream(isolated_home, tmp_path, monkeypatch, capsys):
    _configure()
    workspace = tmp_path / "work"
    workspace.mkdir()
    (workspace / "a.txt").write_text("alpha\n", encoding="utf-8")
    _install_model(monkeypatch, ReadThenTextModel())

    assert cli.main(["run", "inspect", "--cwd", str(workspace), "--output", "jsonl"]) == 0
    rows = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert rows
    assert all(row["schema"] == "steward.event.v1" for row in rows)
    assert all(isinstance(row.get("ts_ms"), int) for row in rows)
    kinds = [row["type"] for row in rows]
    for expected in ("session.started", "step.started", "tool.started",
                     "tool.finished", "step.committed", "turn.completed"):
        assert expected in kinds


def test_run_failure_surfaces_error_and_records_it(isolated_home, tmp_path,
                                                   monkeypatch, capsys):
    _configure()
    workspace = tmp_path / "work"
    workspace.mkdir()
    _install_model(monkeypatch, FailingModel())

    assert cli.main(["run", "fail", "--cwd", str(workspace),
                     "--output", "json"]) == 1
    captured = capsys.readouterr()
    payload = json.loads(captured.out)
    assert payload["state"] == "FAILED"
    assert payload["error"] == "RuntimeError: provider unavailable"
    assert "provider unavailable" in captured.err
    record = json.loads(runs_path().read_text(encoding="utf-8").splitlines()[-1])
    assert record["state"] == "FAILED"
    assert record["error"] == "RuntimeError: provider unavailable"


def test_undo_restores_baseline_and_preserves_ignored_dirs(isolated_home, tmp_path,
                                                           monkeypatch, capsys):
    _configure()
    workspace = tmp_path / "work"
    workspace.mkdir()
    (workspace / ".git").mkdir()
    (workspace / ".git" / "config").write_text("git-config\n", encoding="utf-8")
    (workspace / "node_modules" / "pkg").mkdir(parents=True)
    (workspace / "node_modules" / "pkg" / "keep.txt").write_text("keep\n", encoding="utf-8")
    (workspace / "tracked.txt").write_text("base\n", encoding="utf-8")
    monkeypatch.chdir(workspace)
    _install_model(monkeypatch, WriteModel())

    assert cli.main(["run", "change it", "--cwd", str(workspace)]) == 0
    capsys.readouterr()
    assert (workspace / "tracked.txt").read_text(encoding="utf-8") == "changed\n"
    assert (workspace / "new.txt").read_text(encoding="utf-8") == "new\n"

    assert cli.main(["undo"]) == 0
    capsys.readouterr()
    assert (workspace / "tracked.txt").read_text(encoding="utf-8") == "base\n"
    assert not (workspace / "new.txt").exists()
    assert (workspace / ".git" / "config").read_text(encoding="utf-8") == "git-config\n"
    assert (workspace / "node_modules" / "pkg" / "keep.txt").read_text(encoding="utf-8") == "keep\n"


def test_tools_bash_env_scrubs_keys_and_sets_pagers(isolated_home, tmp_path, monkeypatch):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    monkeypatch.setenv("OPENAI_API_KEY", "host-secret")
    monkeypatch.setenv("STEWARD_API_KEY", "host-secret-2")
    with Store(tmp_path / "s.db") as store:
        tools = Tools(db=store.db, workspace=workspace, spill_dir=tmp_path / "spill")
        invocation = tools.invocation("bash", {"command": "true"}, "env-test")
        env = invocation.spec.env or {}
        assert "OPENAI_API_KEY" not in env
        assert "STEWARD_API_KEY" not in env
        assert env["GIT_PAGER"] == "cat"
        assert env["PAGER"] == "cat"

        explicit = Tools(db=store.db, workspace=workspace, spill_dir=tmp_path / "spill2",
                         env={"OPENAI_API_KEY": "explicit"})
        explicit_env = explicit.invocation("bash", {"command": "true"}, "env-test").spec.env
        assert explicit_env["OPENAI_API_KEY"] == "explicit"


def test_config_check_uses_local_models_endpoint(isolated_home, capsys):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path.endswith("/models"):
                body = json.dumps({"data": [{"id": "m-one"}, {"id": "m-two"}]}).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            else:
                self.send_response(404)
                self.end_headers()

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        port = server.server_address[1]
        assert cli.main([
            "config", "--check", "--profile", "local",
            "--base-url", f"http://127.0.0.1:{port}/v1",
            "--api-key", "local-key", "--model", "m-one",
        ]) == 0
        output = capsys.readouterr().out
        assert "m-one" in output and "m-two" in output
    finally:
        server.shutdown()
        server.server_close()


def test_cli_default_max_steps_is_120():
    assert cli._parser().parse_args([]).max_steps == 120
    assert cli._parser().parse_args(["run", "hello"]).max_steps == 120
