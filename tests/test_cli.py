from __future__ import annotations

import asyncio
import contextlib
import io
import json
import os
import shutil
import signal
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
    monkeypatch.setenv('STEWARD_BASH_LOGIN', '0')
    for name in (
        "STEWARD_BASE_URL", "OPENAI_BASE_URL",
        "STEWARD_API_KEY", "OPENAI_API_KEY",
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
                        for message in messages if message.get("role") in {"user", "context"})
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
    thread = threading.Thread(target=server.serve_forever, args=(0.01,), daemon=True)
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


@pytest.fixture
def discovery(monkeypatch):
    url, key = "https://example.org/v1", "example-key-1234"
    data = [{"id": "gpt-5", "supported_endpoint_types": ["openai", "openai-response"]},
            {"id": "other"}, {"id": "gpt-5"}, {"id": "deepseek", "supported_endpoint_types": ["OPENAI"]}]

    def respond(request, timeout):
        assert (request.method, request.full_url) == ("GET", f"{url}/models")
        assert request.get_header("Authorization") == f"Bearer {key}"
        return io.BytesIO(json.dumps({"data": data}).encode())

    monkeypatch.setattr(cli.config, "_open_url", respond)
    assert cli.main(["config", "--base-url", url, "--api-key", key]) == 0
    return url, key


def test_discovery_and_whitelist_edits(discovery, capsys):
    url, key = discovery
    assert cli.config.discover_remote_models(url + "/responses", key) == [
        {"id": "deepseek", "api": "chat", "endpoint_types": ("OPENAI",)},
        {"id": "gpt-5", "api": "responses", "endpoint_types": ("openai", "openai-response")},
        {"id": "other", "api": None, "endpoint_types": ()}]

    def edit(*flags):
        assert cli.main(["config", *flags]) == 0
        return cli.config.load_config()["profiles"]["default"]

    path = config_path()
    before = path.read_bytes()
    edit("--discover")
    assert "gpt-5 [responses]" in capsys.readouterr().out and path.read_bytes() == before
    models = edit("--discover", "--models", "all")["models"]
    assert models == {"deepseek": {}, "gpt-5": {"api": "responses"}, "other": {}}
    profile = edit("--discover", "--models", "gpt-5,manual", "--efforts", "high,off,high")
    assert profile["model"] == "gpt-5" and profile["reasoning_efforts"] == ["none", "high"]
    assert profile["models"] == {"gpt-5": {"api": "responses"}, "manual": {}}
    profile = edit("--discover", "--for-model", "gpt-5", "--api", "chat", "--service-tier", "flex",
                   "--effort", "none", "--efforts", "empty", "--max-tokens", "256", "--fold-tokens", "9k")
    entry = profile["models"]["gpt-5"]
    assert entry == {"api": "chat", "service_tier": "flex", "reasoning_effort": None,
                     "reasoning_efforts": [], "max_tokens": 256, "fold_tokens": 9000}
    assert "api" not in profile
    assert edit("--discover", "--add-model", "gpt-5,other", "--add-model", "deepseek")["models"]["gpt-5"] == entry
    edit("--show")
    shown = capsys.readouterr().out
    assert all(s in shown for s in ("models:", "gpt-5", "api: chat", "reasoning_effort: None", "efforts: []"))
    assert key not in shown and cli.config.mask_api_key(key) in shown
    entry = edit("--for-model", "gpt-5", "--api", "none", "--service-tier", "none",
                 "--fold-tokens", "none", "--efforts", "auto")["models"]["gpt-5"]
    assert entry == {"max_tokens": 256, "reasoning_effort": None}
    assert edit("--discover", "--add-model", "other")["models"]["gpt-5"] == entry  # not selected
    assert edit("--api", "chat", "--discover", "--models", "gpt-5,manual")["models"]["gpt-5"] == entry
    profile = edit("--remove-model", "gpt-5,other")
    assert profile["models"] == {"manual": {}} and profile["model"] == "manual"
    assert "models" not in edit("--remove-model", "manual")
    edit("--models", "manual", "--model", "outside", "--api", "none", "--efforts", "auto")
    profile = edit("--discover", "--for-model", "gpt-5")
    assert profile["models"]["gpt-5"] == {"api": "responses"} and profile["model"] == "outside"
    assert "models" not in edit("--models", "clear")
    before = path.read_bytes()
    for flags in (["--profile", "bad/name", "--model", "a"], ["--efforts", "low,invalid"], ["--models", "all"]):
        assert cli.main(["config", *flags]) != 0
    assert path.read_bytes() == before


def test_discovery_checklist(discovery, monkeypatch, capsys):
    monkeypatch.setattr(cli.sys.stdin, "isatty", lambda: True)
    monkeypatch.setattr(cli.sys.stdout, "isatty", lambda: True)
    answers = iter(["all", "none", "1,2-3", "/other", "1", "/", "done", "gpt-5", "max", "xhigh"])
    monkeypatch.setattr("builtins.input", lambda _: next(answers))
    assert cli.main(["config", "--discover"]) == 0
    profile = cli.config.load_config()["profiles"]["default"]
    assert profile["models"] == {"deepseek": {}, "gpt-5": {"api": "responses"}}
    assert (profile["model"], profile["reasoning_effort"]) == ("gpt-5", "xhigh")
    output = capsys.readouterr().out
    assert "[x] gpt-5 [responses]" in output and "[ ] deepseek" in output
    before = config_path().read_bytes()
    monkeypatch.setattr("builtins.input", lambda _: "q")
    assert cli.main(["config", "--discover", "--effort", "high"]) == 0
    assert config_path().read_bytes() == before


def test_race_private_dependencies_materialization_cleanup_and_status(isolated_home, tmp_path,
                                                                     monkeypatch, capsys):
    _configure()
    capsys.readouterr()

    workspace = tmp_path / "repo"
    workspace.mkdir()
    (workspace / ".gitignore").write_text(".venv/\n", encoding="utf-8")
    (workspace / ".git").mkdir()
    (workspace / ".git" / "HEAD").write_text("ref: refs/heads/main\n", encoding="utf-8")
    (workspace / "target").mkdir()
    (workspace / "target" / "artifact.bin").write_text("bin\n", encoding="utf-8")
    (workspace / "node_modules" / "pkg").mkdir(parents=True)
    (workspace / "node_modules" / "pkg" / "dep.js").write_text("export const DEP = 42;\n", encoding="utf-8")
    (workspace / ".venv" / "bin").mkdir(parents=True)
    (workspace / ".venv" / "bin" / "marker").write_text("venv-ok\n", encoding="utf-8")
    (workspace / "app.py").write_text('VERSION = "old"\n', encoding="utf-8")
    (workspace / "obsolete.txt").write_text("remove me\n", encoding="utf-8")

    observed = []

    class RaceFakeModel:
        def __init__(self) -> None:
            self.counts: dict[str, int] = {}
            self.ready = asyncio.Event()

        async def complete(self, messages, tools=None, *, branch_id=None, **kwargs):
            count = self.counts.get(branch_id, 0) + 1
            self.counts[branch_id] = count
            user_text = next(
                (str(m.get("content", "")) for m in messages if m.get("role") == "user"),
                "",
            )
            # Candidate 1 ("Test-first verification") finishes fast after verifying
            # private dependencies, editing app.py, and deleting obsolete.txt.
            if "Test-first verification" in user_text:
                if count == 1:
                    return ModelReply(tool_calls=[
                        ToolCall("c-check", "bash", {
                            "command": (
                                "python3 -c \""
                                "import os, pathlib; "
                                "assert not pathlib.Path('node_modules').is_symlink(); "
                                "assert 'DEP = 42' in pathlib.Path('node_modules/pkg/dep.js').read_text(); "
                                "pathlib.Path('node_modules/pkg/dep.js').write_text('candidate'); "
                                "assert not pathlib.Path('.venv').is_symlink(); "
                                "marker = pathlib.Path('.venv/bin/marker'); "
                                "assert marker.read_text().strip() == 'venv-ok'; "
                                "marker.write_text('private'); "
                                "assert not pathlib.Path('.git').exists(); "
                                "t = pathlib.Path('target/artifact.bin'); "
                                "t.exists() and t.write_text('candidate-bin'); "
                                "pathlib.Path('obsolete.txt').unlink(); "
                                "print('WS=' + os.getcwd())\""
                            ),
                        }),
                        ToolCall("c-edit", "edit", {
                            "file_path": "app.py",
                            "old_string": '"old"',
                            "new_string": '"winner"',
                        }),
                    ])
                # The shell may see the logical cwd rather than its physical disk.
                for m in messages:
                    if m.get("role") == "tool" and "WS=" in str(m.get("content", "")):
                        for line in str(m["content"]).splitlines():
                            if line.startswith("WS="):
                                observed.append(Path(line[3:].strip()))
                self.ready.set()
                return ModelReply(text="winner finished cleanly")

            await asyncio.wait_for(self.ready.wait(), 2)
            return ModelReply(text="slow loser")

    _install_model(monkeypatch, RaceFakeModel())

    assert cli.main([
        "race", "upgrade version and remove obsolete",
        "-n", "3", "--cwd", str(workspace), "--output", "json",
    ]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["schema"] == "steward.race.v1"
    assert payload["state"] == "COMPLETE"
    assert payload["winner_branch"] is not None
    assert payload["branch_id"] != payload["winner_branch"]
    assert payload["tree_id"] is not None
    assert sorted(payload["files_changed"]) == ["app.py", "obsolete.txt"]
    assert len(payload["candidates"]) == 3
    assert sum(1 for c in payload["candidates"] if c["winner"]) == 1

    # Winner materialized onto cwd, deleted file removed, ignored/heavy dirs preserved!
    assert (workspace / "app.py").read_text(encoding="utf-8") == 'VERSION = "winner"\n'
    assert not (workspace / "obsolete.txt").exists()
    assert (workspace / "node_modules" / "pkg" / "dep.js").read_text(encoding="utf-8") == "export const DEP = 42;\n"
    assert (workspace / ".venv" / "bin" / "marker").read_text(encoding="utf-8") == "venv-ok\n"
    assert (workspace / ".git" / "HEAD").read_text(encoding="utf-8") == "ref: refs/heads/main\n"
    assert (workspace / "target" / "artifact.bin").read_text(encoding="utf-8") == "bin\n"

    # Check physical cleanup independently of the canonical path seen by bash.
    from steward import snapshots
    from steward.config import session_db_path
    with Store(session_db_path(payload["session_id"])) as store:
        scratch = store.branch(payload['winner_branch']).workspace
        assert observed in ([workspace], [scratch])
        assert scratch.parent.parent == cli.config.store_dir() / 'race'
        assert not scratch.exists() and not scratch.parent.exists()
        tracked_paths = [e["path"] for e in snapshots.entries(store.db, payload["tree_id"])]
        assert "app.py" in tracked_paths
        assert "obsolete.txt" not in tracked_paths
        assert not any(p.startswith("node_modules") or p.startswith(".venv") for p in tracked_paths)

    # `steward status` reflects the promoted active branch on cwd.
    monkeypatch.chdir(workspace)
    assert cli.main(["status", "--output", "json"]) == 0
    status = json.loads(capsys.readouterr().out)
    assert status["branch_id"] == payload["branch_id"]
    assert status["state"] == "COMPLETE"
    assert Path(status["workspace"]).resolve() == workspace.resolve()
    assert sorted(status["files_changed"]) == ["app.py", "obsolete.txt"]

    # `runs.jsonl` records the race metadata.
    run_row = json.loads(runs_path().read_text(encoding="utf-8").splitlines()[-1])
    assert run_row["mode"] == "race"
    assert run_row["candidates"] == 3
    assert run_row["winner_branch"] == payload["winner_branch"]
    assert run_row["state"] == "COMPLETE"
    assert "telemetry" in run_row

    # `steward trace` classifies candidate branches cleanly.
    assert cli.main(["trace", "--cwd", str(workspace), "--output", "json"]) == 0
    traced = json.loads(capsys.readouterr().out)
    roles = [b["role"] for b in traced["branches"]]
    assert "active" in roles
    assert roles.count("candidate") >= 2


def test_race_validation_rejects_bad_candidate_counts_and_strategy_mismatch(
    isolated_home, tmp_path, capsys
):
    _configure()
    capsys.readouterr()
    workspace = tmp_path / "repo"
    workspace.mkdir()

    assert cli.main(["race", "fix bug", "-n", "1", "--cwd", str(workspace)]) == 2
    assert ">= 2" in capsys.readouterr().err

    assert cli.main([
        "race", "fix bug", "-n", "2",
        "--strategy", "s1", "--strategy", "s2", "--strategy", "s3",
        "--cwd", str(workspace),
    ]) == 2
    assert "does not match" in capsys.readouterr().err


@pytest.mark.parametrize("terminate", [False, True], ids=["ctrl-c", "sigterm"])
def test_interrupted_run_saves_incomplete_and_resumes(isolated_home, tmp_path,
                                                      monkeypatch, capsys, terminate):
    _configure()
    capsys.readouterr()
    workspace = tmp_path / "work"
    workspace.mkdir()
    (workspace / "a.txt").write_text("hello\n", encoding="utf-8")

    class InterruptModel:
        def __init__(self) -> None:
            self.calls = 0
            self.cancelled = False

        async def complete(self, messages, tools=None, *, branch_id=None, **kwargs):
            self.calls += 1
            if self.calls == 1:
                return ModelReply(tool_calls=[ToolCall("r1", "read", {"file_path": "a.txt"})])
            if terminate:
                timer = threading.Timer(0.05, os.kill, (os.getpid(), signal.SIGTERM))
                timer.start()
                try:
                    await asyncio.Event().wait()
                finally:
                    self.cancelled = True
                    timer.cancel()
                    timer.join()
            raise KeyboardInterrupt()

    model = InterruptModel()
    _install_model(monkeypatch, model)
    previous = signal.getsignal(signal.SIGTERM)
    rc = cli.main(["run", "do work", "--cwd", str(workspace)])
    assert rc == (143 if terminate else 130)
    assert model.cancelled == terminate
    assert signal.getsignal(signal.SIGTERM) == previous
    captured = capsys.readouterr()
    assert "steward: interrupted; session" in captured.err
    assert "saved as INCOMPLETE" in captured.err

    record = json.loads(runs_path().read_text(encoding="utf-8").splitlines()[-1])
    assert record["state"] == "INCOMPLETE"
    assert record["error"] == ("SIGTERM" if terminate else "KeyboardInterrupt")
    session_id = record["session_id"]

    # Branch must be transitioned from RUNNING -> INCOMPLETE (not stuck RUNNING).
    monkeypatch.chdir(workspace)
    assert cli.main(["status", "--output", "json"]) == 0
    status = json.loads(capsys.readouterr().out)
    assert status["session_id"] == session_id
    assert status["state"] == "INCOMPLETE"

    # Subsequent `steward run -c -p "continue"` resumes cleanly to COMPLETE!
    _install_model(monkeypatch, TextModel(["resumed and finished"]))
    assert cli.main([
        "run", "-c", "-p", "continue", "--cwd", str(workspace), "--output", "json",
    ]) == 0
    resumed = json.loads(capsys.readouterr().out)
    assert resumed["session_id"] == session_id
    assert resumed["state"] == "COMPLETE"
    assert resumed["text"] == "resumed and finished"


@pytest.mark.parametrize("terminate", [False, True], ids=["ctrl-c", "sigterm"])
def test_interrupted_race_marks_branches_incomplete(isolated_home, tmp_path,
                                                    monkeypatch, capsys, terminate):
    _configure()
    capsys.readouterr()
    workspace = tmp_path / "work"
    workspace.mkdir()
    (workspace / "a.txt").write_text("hello\n", encoding="utf-8")

    class RaceInterruptModel:
        async def complete(self, messages, tools=None, *, branch_id=None, **kwargs):
            if terminate:
                signal.raise_signal(signal.SIGTERM)
                await asyncio.Event().wait()
            raise KeyboardInterrupt()

    _install_model(monkeypatch, RaceInterruptModel())
    rc = cli.main(["race", "interrupt me", "-n", "2", "--cwd", str(workspace)])
    assert rc == (143 if terminate else 130)
    err = capsys.readouterr().err
    assert "saved as INCOMPLETE" in err

    record = json.loads(runs_path().read_text(encoding="utf-8").splitlines()[-1])
    assert record["mode"] == "race"
    assert record["state"] == "INCOMPLETE"
    assert record["error"] == ("SIGTERM" if terminate else "KeyboardInterrupt")

    from steward.config import session_db_path
    with Store(session_db_path(record["session_id"])) as store:
        states = {b.state for b in store.branches()}
        assert "RUNNING" not in states


@pytest.mark.parametrize("active_turn", [False, True], ids=["prompt", "turn"])
def test_sigterm_exits_repl(isolated_home, tmp_path, monkeypatch, active_turn):
    _configure()
    workspace = tmp_path / "work"
    workspace.mkdir()
    monkeypatch.setattr(cli.sys.stdin, "isatty", lambda: True)
    monkeypatch.setattr(cli.sys.stdout, "isatty", lambda: True)

    def prompt(_):
        if active_turn:
            return "do work"
        signal.raise_signal(signal.SIGTERM)
        pytest.fail("SIGTERM returned to the prompt")

    class InterruptModel:
        async def complete(self, messages, tools=None, *, branch_id=None):
            signal.raise_signal(signal.SIGTERM)
            await asyncio.Event().wait()

    monkeypatch.setattr("builtins.input", prompt)
    _install_model(monkeypatch, InterruptModel())
    assert cli.main(["--cwd", str(workspace)]) == 143
    if active_turn:
        entry = cli.config.lookup_session(workspace)
        with Store(cli.config.session_db_path(entry["session_id"])) as store:
            assert store.branch(entry["branch_id"]).state == "INCOMPLETE"


def test_sigterm_cancels_live_blocking_http_stream_immediately(isolated_home, tmp_path):
    import time

    release_server = threading.Event()
    request_arrived = threading.Event()

    class SlowHandler(BaseHTTPRequestHandler):
        def do_POST(self):  # noqa: N802
            length = int(self.headers.get("Content-Length") or "0")
            if length:
                self.rfile.read(length)
            request_arrived.set()
            release_server.wait(timeout=3.0)
            try:
                self.send_response(200)
                self.end_headers()
            except OSError:
                pass

        def log_message(self, *args):
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), SlowHandler)
    server_thread = threading.Thread(target=server.serve_forever, args=(0.01,), daemon=True)
    server_thread.start()
    try:
        port = server.server_address[1]
        assert cli.main([
            "config", "--base-url", f"http://127.0.0.1:{port}/v1",
            "--model", "slow-test", "--api-key", "sk-test", "--set-default",
        ]) == 0
        workspace = tmp_path / "work"
        workspace.mkdir()

        def trigger_sigterm():
            if request_arrived.wait(timeout=2.0):
                os.kill(os.getpid(), signal.SIGTERM)

        killer = threading.Thread(target=trigger_sigterm, daemon=True)
        killer.start()
        t0 = time.monotonic()
        rc = cli.main(["run", "wait on slow stream", "--cwd", str(workspace)])
        elapsed = time.monotonic() - t0
        assert rc == 143
        assert elapsed < 1.5
    finally:
        release_server.set()
        server.shutdown()
        server.server_close()
        server_thread.join(timeout=1.0)


def test_tty_heartbeat_safety_and_model_compat(isolated_home, tmp_path, monkeypatch, capsys):
    import asyncio
    from steward.llm import OpenAIStreamClient

    _configure()
    capsys.readouterr()
    workspace = tmp_path / "work"
    workspace.mkdir()
    (workspace / "a.txt").write_text("alpha\n", encoding="utf-8")

    class StreamingFakeModel:
        def __init__(self) -> None:
            self.on_delta = None

        async def complete(self, messages, tools=None, *, branch_id=None, **kwargs):
            if self.on_delta is not None:
                self.on_delta("reasoning", "analyzing carefully...")
                self.on_delta("text", "final answer")
            return ModelReply(text="final answer", reasoning="analyzing carefully...")

    # 1. Non-TTY stderr in text mode -> zero ANSI/CR escapes.
    _install_model(monkeypatch, StreamingFakeModel())
    assert cli.main(["run", "hi", "--cwd", str(workspace)]) == 0
    captured = capsys.readouterr()
    assert "\x1b[2K" not in captured.err
    assert "\r" not in captured.err
    assert captured.out.strip() == "final answer"

    # 2. Fake TTY stderr: --output json and --output jsonl must emit zero escapes!
    class FakeTTY(io.StringIO):
        def isatty(self) -> bool:
            return True

    for mode in ("json", "jsonl"):
        tty_err = FakeTTY()
        monkeypatch.setattr("sys.stderr", tty_err)
        _install_model(monkeypatch, StreamingFakeModel())
        assert cli.main(["run", "hi", "--cwd", str(workspace), "--output", mode]) == 0
        capsys.readouterr()
        assert "\x1b[2K" not in tty_err.getvalue()
        assert "\r" not in tty_err.getvalue()

    # 3. STEWARD_NO_PROGRESS=1 disables TTY heartbeat even on a TTY!
    tty_err = FakeTTY()
    monkeypatch.setattr("sys.stderr", tty_err)
    monkeypatch.setenv("STEWARD_NO_PROGRESS", "1")
    _install_model(monkeypatch, StreamingFakeModel())
    assert cli.main(["run", "hi", "--cwd", str(workspace)]) == 0
    capsys.readouterr()
    assert "\x1b[2K" not in tty_err.getvalue()
    monkeypatch.delenv("STEWARD_NO_PROGRESS", raising=False)

    # 4. Active TTY stderr in text mode updates with heartbeat and clears cleanly!
    tty_err = FakeTTY()
    monkeypatch.setattr("sys.stderr", tty_err)
    model = StreamingFakeModel()
    # Exact 2-arg _make_model monkeypatch signature must remain unbroken.
    monkeypatch.setattr(cli, "_make_model", lambda resolved, telemetry: model)
    assert cli.main(["run", "hi", "--cwd", str(workspace)]) == 0
    out = capsys.readouterr().out
    err_val = tty_err.getvalue()
    assert out.strip() == "final answer"
    assert "\r\x1b[2K" in err_val
    assert "thinking" in err_val
    # Ends cleanly cleared (ends with newline from permanent event or clear sequence).
    assert err_val.endswith("\n") or err_val.endswith("\r\x1b[2K")

    # 5. OpenAIStreamClient forwards instance on_delta when set, and preserves 1-arg _stream_once when None.
    received: list[tuple[str, str]] = []

    class TwoArgClient(OpenAIStreamClient):
        def _stream_once(self, payload, on_delta=None):
            if on_delta is not None:
                on_delta("reasoning", "r")
                on_delta("text", "ok")
            return ModelReply(text="ok", reasoning="r")

    client = TwoArgClient("http://example.invalid", "m", on_delta=lambda k, c: received.append((k, c)))
    reply = asyncio.run(client.complete([{"role": "user", "content": "hi"}]))
    assert reply.text == "ok"
    assert received == [("reasoning", "r"), ("text", "ok")]

    class OneArgClient(OpenAIStreamClient):
        def _stream_once(self, payload):
            return ModelReply(text="compat")

    compat_client = OneArgClient("http://example.invalid", "m")
    assert asyncio.run(compat_client.complete([{"role": "user", "content": "hi"}])).text == "compat"


def test_kernel_bridge_survives_foreground_sigint_and_revives_failed_branch(
    isolated_home, tmp_path, monkeypatch, capsys
):
    import signal
    import subprocess
    import sys

    # 1. Real POSIX process-group SIGINT: child runs in its own pgrp; KernelBridge
    # uses start_new_session=True so SIGINT to the foreground pgrp interrupts Python
    # WITHOUT killing steward-kernel-bridge!
    repo_root = Path(__file__).resolve().parent.parent
    db_path = tmp_path / "sigint.db"
    ws = tmp_path / "ws_sig"
    ws.mkdir()
    (ws / "a.txt").write_text("hi\n", encoding="utf-8")
    ready_file = tmp_path / "ready"
    script = f"""
import os, sys, time
sys.path.insert(0, {str(repo_root)!r})
from pathlib import Path
from steward import Store
with Store({str(db_path)!r}) as store:
    b = store.create_root({str(ws)!r})
    store.set_state(b, "RUNNING")
    assert os.getpgid(store.db._process.pid) != os.getpgid(os.getpid())
    Path({str(ready_file)!r}).write_text(b, encoding="utf-8")
    try:
        time.sleep(10)
    except KeyboardInterrupt:
        assert store.is_alive(), "bridge died on foreground SIGINT!"
        store.set_state(b, "INCOMPLETE")
        sys.exit(130)
sys.exit(1)
"""
    proc = subprocess.Popen(
        [sys.executable, "-c", script],
        start_new_session=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        deadline = 5.0
        waited = 0.0
        while not ready_file.exists() and waited < deadline:
            import time
            time.sleep(0.05)
            waited += 0.05
        assert ready_file.exists(), proc.stderr.read() if proc.stderr else "not ready"
        branch_id = ready_file.read_text(encoding="utf-8").strip()
        os.killpg(os.getpgid(proc.pid), signal.SIGINT)
        out, err = proc.communicate(timeout=5)
        assert proc.returncode == 130, f"stdout={out!r} stderr={err!r}"
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=2)

    with Store(db_path) as store:
        assert store.branch(branch_id).state == "INCOMPLETE"

    # 2. FAILED -> READY revival via `steward run -c`!
    _configure()
    capsys.readouterr()
    work = tmp_path / "revive"
    work.mkdir()
    (work / "a.txt").write_text("ok\n", encoding="utf-8")
    _install_model(monkeypatch, FailingModel())
    assert cli.main(["run", "first try", "--cwd", str(work), "--output", "json"]) == 1
    first = json.loads(capsys.readouterr().out)
    assert first["state"] == "FAILED"

    _install_model(monkeypatch, TextModel(["revived answer"]))
    assert cli.main(["run", "-c", "-p", "retry", "--cwd", str(work), "--output", "json"]) == 0
    second = json.loads(capsys.readouterr().out)
    assert second["session_id"] == first["session_id"]
    assert second["branch_id"] == first["branch_id"]
    assert second["state"] == "COMPLETE"
    assert second["steps"] == 1
    assert second["text"] == "revived answer"


def test_scoped_ctrl_c_and_session_cwd_mismatch_guard(isolated_home, tmp_path,
                                                      monkeypatch, capsys):
    from steward.config import session_db_path

    _configure()
    capsys.readouterr()
    ws = tmp_path / "ws"
    ws.mkdir()
    (ws / "a.txt").write_text("one\n", encoding="utf-8")
    other = tmp_path / "other"
    other.mkdir()

    _install_model(monkeypatch, TextModel(["turn 1"]))
    assert cli.main(["run", "init", "--cwd", str(ws), "--output", "json"]) == 0
    first = json.loads(capsys.readouterr().out)
    sid = first["session_id"]

    # --session + mismatched --cwd must be rejected in both `run` and `trace`.
    assert cli.main(["run", "--session", sid, "--cwd", str(other), "-p", "wrong"]) == 1
    assert "belongs to" in capsys.readouterr().err
    assert cli.main(["trace", "--session", sid, "--cwd", str(other)]) == 1
    assert "belongs to" in capsys.readouterr().err

    # Unrelated RUNNING branch created before turn must NOT be clobbered on Ctrl-C!
    with Store(session_db_path(sid)) as store:
        unrelated = store.fork(first["head_id"], workspace=None, carry_history=False)
        store.set_state(unrelated, "RUNNING")

    concurrently_created = []

    class InterruptNow:
        async def complete(self, messages, tools=None, *, branch_id=None, **kwargs):
            with Store(session_db_path(sid)) as other_store:
                separate = other_store.fork(first["head_id"], carry_history=False)
                other_store.set_state(separate, "RUNNING")
                concurrently_created.append(separate)
            raise KeyboardInterrupt()

    _install_model(monkeypatch, InterruptNow())
    assert cli.main(["run", "-c", "-p", "interrupt", "--cwd", str(ws)]) == 130
    capsys.readouterr()

    with Store(session_db_path(sid)) as store:
        assert store.branch(first["branch_id"]).state == "INCOMPLETE"
        assert store.branch(unrelated).state == "RUNNING"
        assert store.branch(concurrently_created[0]).state == "RUNNING"


@pytest.mark.parametrize("configured", [False, True])
def test_race_continue_syncs_live_disk_edits_and_no_share_deps(
    isolated_home, tmp_path, monkeypatch, capsys, configured
):
    _configure()
    capsys.readouterr()
    ws = tmp_path / "repo"
    ws.mkdir()
    (ws / "a.py").write_text("A = 1\n", encoding="utf-8")
    (ws / "b.py").write_text("B = 1\n", encoding="utf-8")
    (ws / "node_modules" / "pkg").mkdir(parents=True)
    (ws / "node_modules" / "pkg" / "x.js").write_text("1\n", encoding="utf-8")
    (ws / '.venv').mkdir()
    (ws / '.venv' / 'marker.txt').write_text('host')

    # Turn 1 establishes the session.
    _install_model(monkeypatch, TextModel(["initial"]))
    assert cli.main(["run", "start", "--cwd", str(ws), "--output", "json"]) == 0
    capsys.readouterr()

    # User edits a.py externally on disk BEFORE `steward race -c`.
    (ws / "a.py").write_text("A = 999  # user edit\n", encoding="utf-8")

    check = ("python3 -c \"import pathlib; "
             "assert '999' in pathlib.Path('a.py').read_text(); "
             "assert not pathlib.Path('node_modules').exists(); "
             "assert not pathlib.Path('.venv').exists()\"")

    class LiveSyncRaceModel:
        def __init__(self) -> None:
            self.counts: dict[str, int] = {}
            self.ready = asyncio.Event()

        async def complete(self, messages, tools=None, *, branch_id=None, **kwargs):
            count = self.counts.get(branch_id, 0) + 1
            self.counts[branch_id] = count
            user_text = next((str(m.get("content", "")) for m in reversed(messages)
                              if m.get("role") == "user"), "")
            if "Strategy: win" in user_text:
                if count == 1:
                    return ModelReply(tool_calls=[
                        ToolCall("e-b", "edit", {
                            "file_path": "b.py", "old_string": "B = 1", "new_string": "B = 2"}),
                        ToolCall("b-ok", "bash", {
                            "command": check,
                        }),
                    ])
                (ws / "a.py").write_text("A = 1000  # editor during race\n", encoding="utf-8")
                (ws / "new.py").write_text("NEW = 1\n", encoding="utf-8")
                self.ready.set()
                return ModelReply(text="winner kept user a.py and updated b.py")
            await asyncio.wait_for(self.ready.wait(), 2)
            return ModelReply(text="slow")

    _install_model(monkeypatch, LiveSyncRaceModel())
    assert cli.main([
        "race", "-c", "update b.py", "--cwd", str(ws),
        "--strategy", "win", "--strategy", "lose",
        "--no-share-deps", "--output", "json", *(["--check", check] if configured else []),
    ]) == (1 if configured else 0)
    payload = json.loads(capsys.readouterr().out)
    assert payload["state"] == ("INCOMPLETE" if configured else "COMPLETE")
    assert (ws / "a.py").read_text(encoding="utf-8") == "A = 1000  # editor during race\n"
    assert (ws / "b.py").read_text(encoding="utf-8") == "B = 2\n"

    from steward.config import session_db_path
    from steward import snapshots

    winning = next(candidate for candidate in payload["candidates"] if candidate["winner"])
    assert payload["tree_id"] != winning["tree_id"]
    assert payload["verification"] == "unknown"
    assert payload["files_changed"] == ["a.py", "b.py", "new.py"]
    with Store(session_db_path(payload["session_id"])) as store:
        assert payload["tree_id"] == store.tree_id(payload["branch_id"])
        assert snapshots.read_text(store.db, payload["tree_id"], "new.py") == "NEW = 1\n"
    record = json.loads(runs_path().read_text().splitlines()[-1])
    assert record["tree_id"] == payload["tree_id"]
    assert record["files_changed"] == payload["files_changed"]
    assert cli.main(['undo', '--cwd', str(ws)]) == 0
    assert (ws / 'a.py').read_text() == 'A = 1000  # editor during race\n'
    assert (ws / 'b.py').read_text() == 'B = 1\n'
    assert (ws / 'new.py').read_text() == 'NEW = 1\n'


def test_undo_handles_directory_transitions_and_concurrent_saves(isolated_home, tmp_path):
    from steward import snapshots

    ws = tmp_path / "ws"
    ws.mkdir()
    (ws / "pkg").write_text("original file")
    (ws / "editor").write_text("before")
    with Store(tmp_path / "s.db") as store:
        branch = store.create_root(ws)
        original = store.branch(branch).head_id
        (ws / "pkg").unlink()
        (ws / "pkg").mkdir()
        (ws / "pkg" / "a.txt").write_text("new file")
        (ws / ".venv").mkdir()
        (ws / ".venv" / "python").write_text("ignored")
        tree = snapshots.capture(store.db, ws)
        store.append_user(branch, "change package", tree_id=tree)
        (ws / "editor").write_text("concurrent save")
        inode = (ws / "editor").stat().st_ino

        outside = tmp_path / "external"
        (ws / "pkg").rename(outside)
        (ws / "pkg").symlink_to(outside, target_is_directory=True)
        with pytest.raises((ValueError, OSError)):
            cli._undo_in_store(store, branch, {}, original, ws)
        assert (outside / "a.txt").read_text() == "new file"
        (ws / "pkg").unlink()
        outside.rename(ws / "pkg")

        restored, _ = cli._undo_in_store(store, branch, {}, original, ws)
        assert (ws / "pkg").read_text() == "original file"
        assert (ws / ".venv" / "python").is_file()
        assert (ws / "editor").stat().st_ino == inode
        assert snapshots.read_text(store.db, store.tree_id(restored), "editor") == "concurrent save"


def test_tty_waiting_heartbeat_when_no_deltas_arrive(monkeypatch):
    import time

    class FakeTTY(io.StringIO):
        def isatty(self) -> bool:
            return True

    tty = FakeTTY()
    monkeypatch.setattr("sys.stderr", tty)
    progress = cli._TTYProgress(enabled=True, min_interval=0.01, tick_interval=0.05)
    try:
        progress.emit_event({"type": "step.started", "step": 2}, "[step 2]")
        time.sleep(0.14)
        progress.clear()
    finally:
        progress.clear()
    val = tty.getvalue()
    assert "waiting for model" in val
    assert "step 2" in val
    assert progress._ticker is None


def test_interrupt_while_bridge_response_pending_reopens_cleanly(tmp_path, monkeypatch):
    import selectors
    import signal

    with Store(tmp_path / "sigint-rpc.db") as store:
        branch = store.create_root(tmp_path)
        store.start_running(branch)
        old = store.db
        select = selectors.DefaultSelector.select

        def interrupt_after_readiness(selector, timeout):
            ready = select(selector, timeout)
            assert ready
            signal.raise_signal(signal.SIGINT)
            return ready

        with monkeypatch.context() as patch:
            patch.setattr(selectors.DefaultSelector, "select", interrupt_after_readiness)
            with pytest.raises(KeyboardInterrupt):
                store.branches()

        assert not old.is_alive()
        cli._mark_running_incomplete(store)
        assert store.db is not old
        assert store.branch(branch).state == "INCOMPLETE"
        assert store.db.ping()


@pytest.mark.parametrize("new_turn", [False, True])
def test_interrupted_lease_rejection_survives_default_continue(tmp_path, monkeypatch, capsys,
                                                              new_turn):
    from steward import loop

    _configure()
    workspace = tmp_path / "work"
    workspace.mkdir()
    (workspace / "file.txt").write_text("old")
    monkeypatch.setattr(loop, "EXPLORE_LEASE_STEPS", 1)
    monkeypatch.setattr(loop, "EDIT_INITIAL_LEASE_STEPS", 1)
    check = "grep -qx new file.txt"

    class RejectThenInterrupt:
        def __init__(self):
            self.tool_calls = 0

        async def complete(self, messages, tools=None, **kwargs):
            if tools is None:
                return ModelReply(text="Ready.\nSTEWARD_STATUS: COMPLETE")
            self.tool_calls += 1
            if self.tool_calls == 1:
                return ModelReply(tool_calls=[ToolCall(
                    "edit", "edit", {"file_path": "file.txt", "old_string": "old", "new_string": "new"}
                )])
            raise KeyboardInterrupt

    _install_model(monkeypatch, RejectThenInterrupt())
    assert cli.main(["run", "first task", "--cwd", str(workspace), "--check", check]) == 130
    capsys.readouterr()
    monkeypatch.chdir(workspace)
    assert cli.main(["status", "--output", "json"]) == 0
    interrupted = json.loads(capsys.readouterr().out)
    assert interrupted["state"] == "INCOMPLETE"
    assert interrupted["verification_required"] is True

    model = TextModel(["done"])
    _install_model(monkeypatch, model)
    args = ["run", "-c", "continue the task", "--output", "json"]
    if new_turn:
        args.append("--new-turn")
    assert cli.main(args) == (0 if new_turn else 1)
    resumed = json.loads(capsys.readouterr().out)
    assert resumed["state"] == ("COMPLETE" if new_turn else "INCOMPLETE")

    if not new_turn:
        class VerifyThenFinish:
            async def complete(self, messages, tools=None, **kwargs):
                if tools is None:
                    return ModelReply(text="Verified.\nSTEWARD_STATUS: COMPLETE")
                assert any(check in str(message.get("content")) for message in messages)
                return ModelReply(tool_calls=[ToolCall("check", "bash", {"command": check})])

        _install_model(monkeypatch, VerifyThenFinish())
        assert cli.main(["run", "-c", "verify", "--output", "json"]) == 0
        assert json.loads(capsys.readouterr().out)["state"] == "COMPLETE"

    assert cli.main(["status", "--output", "json"]) == 0
    assert json.loads(capsys.readouterr().out)["verification_required"] is False


class _RaceEditWithoutChecks:
    def __init__(self):
        self.seen = set()

    async def complete(self, messages, tools=None, *, branch_id=None):
        if branch_id not in self.seen:
            self.seen.add(branch_id)
            return ModelReply(tool_calls=[
                ToolCall("edit", "edit", {
                    "file_path": "file.txt", "old_string": "old", "new_string": "candidate"
                }),
                ToolCall("status", "bash", {"command": "true"}),
            ])
        return ModelReply(text="candidate ready")


def test_race_without_required_checks_does_not_publish(tmp_path, monkeypatch, capsys):
    _configure()
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    (workspace / "file.txt").write_text("old")
    _install_model(monkeypatch, _RaceEditWithoutChecks())

    assert cli.main(["race", "edit", "--cwd", str(workspace), "-n", "2",
                     "--check", "test -s file.txt", "--output", "json"]) == 1
    payload = json.loads(capsys.readouterr().out)

    assert payload["winner_branch"] is None
    assert "passed every configured verification command" in payload["error"]
    assert all(candidate["verification"] == "unknown" for candidate in payload["candidates"])
    assert (workspace / "file.txt").read_text() == "old"


def test_race_cli_reports_recovery_path_when_editor_saves_before_rollback(
    tmp_path, monkeypatch, capsys
):
    _configure()
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    host_file = workspace / "file.txt"
    host_file.write_text("old")
    _install_model(monkeypatch, TextModel(["initialized"]))
    assert cli.main(["run", "init", "--cwd", str(workspace), "--output", "json"]) == 0
    initial = json.loads(capsys.readouterr().out)

    def save_then_fail(_workspace, _entry, _root):
        assert host_file.read_text() == "candidate"
        host_file.write_text("editor save")
        raise OSError("injected session index failure")

    _install_model(monkeypatch, _RaceEditWithoutChecks())
    monkeypatch.setattr(cli.config, "update_session_index", save_then_fail)
    assert cli.main(["race", "-c", "edit", "--cwd", str(workspace), "-n", "2"]) == 1

    journal, = tmp_path.glob(".steward-race-apply-*")
    error = capsys.readouterr().err
    assert str(journal) in error
    assert "injected session index failure" in error
    assert host_file.read_text() == "editor save"
    assert cli.config.lookup_session(workspace)["branch_id"] == initial["branch_id"]


@pytest.mark.parametrize("corrected", [True, False])
def test_short_run_check_corrects_once_on_the_final_tree(tmp_path, monkeypatch, capsys, corrected):
    from steward.config import session_db_path
    _configure()
    ws = tmp_path / "repo"
    ws.mkdir()
    check = "grep -qx good result"
    calls = [
        ModelReply(tool_calls=[ToolCall("write", "write", {"file_path": "result", "content": "bad"}),
                               ToolCall("failed", "bash", {"command": check})]),
        ModelReply(text="premature"),
    ]
    if corrected:
        calls.append(ModelReply(tool_calls=[
            ToolCall("fix", "edit", {"file_path": "result", "old_string": "bad", "new_string": "good"}),
            ToolCall("verify", "bash", {"command": check}),
            ToolCall("other", "bash", {"command": "true"}),
        ]))
    calls.append(ModelReply(text="final handoff"))

    class Model:
        async def complete(self, messages, **kwargs):
            if messages[-2].get("content") == "premature":
                hint = messages[-1]["content"]
                assert check in hint and "exit 1" in hint and "'true' (missing)" in hint
            return calls.pop(0)

    _install_model(monkeypatch, Model())
    rc = cli.main(["run", "task", "--cwd", str(ws), "--check", check, "--check", "true", "--output", "json"])
    result = json.loads(capsys.readouterr().out)
    assert rc == (0 if corrected else 1)
    assert result["state"] == ("COMPLETE" if corrected else "INCOMPLETE")
    assert not calls
    with Store(session_db_path(result["session_id"])) as store:
        assert store.projection(result["branch_id"])[-1]["content"] == "final handoff"


def test_sandbox_state_fallback_reopens_sessions_with_original_config(tmp_path, monkeypatch, capsys):
    import tempfile
    from steward import config

    monkeypatch.delenv("STEWARD_HOME")
    monkeypatch.delenv("XDG_STATE_HOME", raising=False)
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / ".config"))
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    (tmp_path / ".local").touch()
    _configure()
    assert config.config_path() == tmp_path / ".config/steward/config.json"
    ws = tmp_path / "ws"
    ws.mkdir()
    _install_model(monkeypatch, TextModel(["first", "continued"]))
    session = None
    for args in (["run", "task"], ["run", "-c", "continue"], ["status"], ["trace"]):
        assert cli.main([*args, "--cwd", str(ws), "--output", "json"]) == 0
        result = json.loads(capsys.readouterr().out)
        session_id = result.get("session", result)["session_id"]
        session = session or session_id
        assert session_id == session
    private = config.state_dir()
    assert private.parent == tmp_path
    assert stat.S_IMODE(private.stat().st_mode) == 0o700
    private.chmod(0o755)
    with pytest.raises(PermissionError, match="unsafe"):
        config.state_dir()
    moved = private.rename(tmp_path / "moved")
    shutil.rmtree(moved / "sessions")
    private.symlink_to(moved, target_is_directory=True)
    with pytest.raises(PermissionError, match="unsafe"):
        config.state_dir()
    assert not (moved / "sessions").exists()


def test_max_tokens_profile_reaches_the_wire(tmp_path, monkeypatch):
    from steward import config
    from steward.llm import OpenAIStreamClient, Telemetry
    _configure()
    assert cli.main(["config", "--profile", "test", "--max-tokens", "8192"]) == 0
    payloads = []
    def complete_once(self, payload):
        payloads.append(payload)
        return ModelReply(text="done")
    monkeypatch.setattr(OpenAIStreamClient, "_stream_once", complete_once)
    client = cli._make_model(config.resolve_profile(), Telemetry())
    asyncio.run(client.with_effort("low").complete([{"role": "user", "content": "task"}]))
    assert payloads[-1]["max_tokens"] == 8192
    asyncio.run(OpenAIStreamClient("http://localhost", "m").complete([]))
    assert "max_tokens" not in payloads[-1]


def test_check_survives_interrupt_before_first_warning(tmp_path, monkeypatch, capsys):
    _configure()
    ws = tmp_path / "repo"
    ws.mkdir()
    check = "test -f changed"

    class Interrupted:
        async def complete(self, messages, **kwargs):
            if messages[-1]["role"] == "tool":
                raise KeyboardInterrupt
            return ModelReply(tool_calls=[ToolCall("w", "write", {"file_path": "changed", "content": "yes"})])

    _install_model(monkeypatch, Interrupted())
    assert cli.main(["run", "edit", "--cwd", str(ws), "--check", check]) == 130
    capsys.readouterr()
    model = TextModel(["premature", "checks still pending"])
    _install_model(monkeypatch, model)
    assert cli.main(["run", "-c", "continue", "--cwd", str(ws), "--output", "json"]) == 1
    result = json.loads(capsys.readouterr().out)
    assert result["state"] == "INCOMPLETE" and result["text"] == "checks still pending"
    assert check in model.calls[1][-1]["content"]


def test_config_api_responses_and_service_tier_fast(isolated_home, monkeypatch, capsys):
    from steward import config
    from steward.llm import OpenAIStreamClient, Telemetry

    assert cli.main([
        "config", "--profile", "sol",
        "--base-url", "https://example.com/v1/responses",
        "--api-key", "sk-solkey9999",
        "--model", "gpt-6.2-sol",
        "--effort", "ultra",
        "--service-tier", "fast",
        "--fold-tokens", "475k",
        "--set-default",
    ]) == 0
    capsys.readouterr()

    assert cli.main(["config", "--show"]) == 0
    shown = capsys.readouterr().out
    assert "api: responses" in shown
    assert "service_tier: fast" in shown
    assert "fold_tokens: 475000" in shown
    assert "reasoning_effort: ultra" in shown
    assert "sk-solkey9999" not in shown

    resolved = config.resolve_profile()
    assert resolved["base_url"] == "https://example.com/v1"
    assert resolved["api"] == "responses"
    assert resolved["service_tier"] == "fast"
    assert resolved["fold_tokens"] == 475_000
    assert resolved["reasoning_effort"] == "ultra"

    client = cli._make_model(resolved, Telemetry())
    assert isinstance(client, OpenAIStreamClient)
    assert client.api == "responses"
    assert client.url == "https://example.com/v1/responses"
    assert client.service_tier == "fast"
    assert client.fold_high_water_bytes == 475_000 * 4

    # Clearing service_tier/fold_tokens with "none" and switching api alias
    assert cli.main(["config", "--profile", "sol", "--api", "openai-completions",
                     "--service-tier", "none", "--fold-tokens", "none"]) == 0
    capsys.readouterr()
    resolved2 = config.resolve_profile()
    assert resolved2["api"] == "chat"
    assert resolved2["service_tier"] is None
    assert resolved2["fold_tokens"] is None


def test_resolve_profile_precedence_protects_configured_profiles(isolated_home, monkeypatch, capsys):
    from steward import config

    assert cli.main([
        "config", "--profile", "default-grp",
        "--base-url", "https://default.example/v1",
        "--api-key", "sk-default-profile",
        "--model", "default-model",
        "--set-default",
    ]) == 0
    assert cli.main([
        "config", "--profile", "sol",
        "--base-url", "https://sol.example/v1",
        "--api-key", "sk-sol-profile",
        "--model", "sol-model",
    ]) == 0
    capsys.readouterr()

    # Ambient OPENAI_* must never hijack a configured profile, only fill missing fields.
    monkeypatch.setenv("OPENAI_API_KEY", "sk-ambient-openai")
    monkeypatch.setenv("OPENAI_MODEL", "ambient-model")
    default_resolved = config.resolve_profile()
    assert default_resolved["api_key"] == "sk-default-profile"
    assert default_resolved["model"] == "default-model"
    assert config.resolve_profile(profile="sol")["api_key"] == "sk-sol-profile"

    # Zero-config profile falls back to ambient OPENAI_*.
    empty_resolved = config.resolve_profile(profile="unconfigured")
    assert empty_resolved["api_key"] == "sk-ambient-openai"
    assert empty_resolved["model"] == "ambient-model"

    # Explicit STEWARD_* overrides implicit default profile, but NOT explicit --profile,
    # while explicit CLI overrides always win.
    monkeypatch.setenv("STEWARD_API_KEY", "sk-steward-env")
    assert config.resolve_profile()["api_key"] == "sk-steward-env"
    assert config.resolve_profile(profile="sol")["api_key"] == "sk-sol-profile"
    assert config.resolve_profile(
        profile="sol", overrides={"api_key": "sk-cli-flag"}
    )["api_key"] == "sk-cli-flag"


def test_run_json_output_updates_live_telemetry_in_index(isolated_home, monkeypatch, tmp_path, capsys):
    from steward import config
    from steward.llm import ModelReply, RequestRecord, ToolCall, Usage

    ws = tmp_path / "ws"
    ws.mkdir()
    (ws / "a.txt").write_text("hello\n", encoding="utf-8")
    seen_mid_run: list[dict | None] = []

    def fake_make_model(resolved, telemetry):
        class Tracked:
            def __init__(self):
                self.n = 0

            async def complete(self, messages, tools=None, **kwargs):
                self.n += 1
                if self.n == 1:
                    reply = ModelReply(
                        tool_calls=[ToolCall("c1", "read", {"file_path": "a.txt"})],
                        usage=Usage(prompt_tokens=1200, cached_tokens=800, uncached_tokens=400, completion_tokens=20),
                    )
                else:
                    seen_mid_run.append(config.lookup_session(ws))
                    reply = ModelReply(
                        text="done",
                        usage=Usage(prompt_tokens=1500, cached_tokens=1000, uncached_tokens=500, completion_tokens=10),
                    )
                telemetry.observe(
                    kwargs.get("branch_id"), messages,
                    RequestRecord(kwargs.get("branch_id"), reply.usage.prompt_tokens,
                                  reply.usage.cached_tokens, reply.usage.uncached_tokens,
                                  reply.usage.completion_tokens, 5.0, 1),
                )
                return reply
        return Tracked()

    monkeypatch.setattr(cli, "_make_model", fake_make_model)
    assert cli.main(["run", "--new", "--cwd", str(ws), "--output", "json", "-p", "read a.txt"]) == 0
    out = json.loads(capsys.readouterr().out)
    assert out["state"] == "COMPLETE"
    assert seen_mid_run and seen_mid_run[0] is not None
    assert seen_mid_run[0]["live_steps"] == 1
    assert seen_mid_run[0]["owner_ns"] == config.pid_namespace_id()
    assert seen_mid_run[0]["live_telemetry"]["prompt_tokens"] == 1200


@pytest.mark.parametrize("command", ["run", "race"])
def test_cli_renews_lease_during_bash_check(tmp_path, monkeypatch, capsys, command):
    from agent_runtime.batch import CommandSpec

    ws = tmp_path / "ws"
    ws.mkdir()
    (ws / "file.txt").write_text("old")
    _install_model(monkeypatch, _RaceEditWithoutChecks())
    now = 1000
    monkeypatch.setattr(cli.time, "time", lambda: now)
    monkeypatch.setattr(cli.loop, "HEARTBEAT_INTERVAL_SECONDS", 0.01)
    monkeypatch.setattr(cli.config, "pid_namespace_id", lambda: 1)
    run = cli.BatchRunner.run
    statuses = []

    async def slow_check(runner, specs):
        nonlocal now
        if isinstance(specs[0], CommandSpec):
            now = 1031  # The check outlasts the initial 30-second lease.
            sid = cli.config.lookup_session(ws)["session_id"]
            for _ in range(100):
                if cli.config.read_live_state(sid)["updated_ms"] == now * 1000:
                    break
                await asyncio.sleep(0.01)
            if not statuses:
                with monkeypatch.context() as observer:
                    observer.setattr(cli.config, "pid_namespace_id", lambda: 2)
                    assert cli.main(["status", "--cwd", str(ws), "--output", "json"]) == 0
                statuses.append(json.loads(capsys.readouterr().out))
        return await run(runner, specs)

    monkeypatch.setattr(cli.BatchRunner, "run", slow_check)
    assert cli.main([command, "edit", "--cwd", str(ws), "--check", "true"]) == 0
    status, = statuses
    assert status["owner_pid"] == os.getpid() and status["state"] == "RUNNING"
    assert cli.config.lookup_session(ws)["owner_pid"] is None


@pytest.mark.parametrize("owner_ns, age_ms, alive", [(2, 29_999, True), (2, 30_001, False), (1, 0, False)])
def test_reconcile_uses_heartbeat_only_across_pid_namespaces(tmp_path, monkeypatch, owner_ns, age_ms, alive):
    from unittest.mock import Mock

    monkeypatch.setattr(cli.config, "pid_namespace_id", lambda: 1)
    pid_check = Mock(return_value=False)
    monkeypatch.setattr(cli.config, "is_pid_alive", pid_check)
    monkeypatch.setattr(cli.time, "time", lambda: 1000)
    sid = cli.config.new_session_id()
    with Store(cli.config.session_db_path(sid)) as store:
        branch = store.create_root(None)
        store.set_state(branch, "RUNNING")
        entry = {"session_id": sid, "branch_id": branch}
        cli.config.write_live_state(sid, {"owner_pid": 42, "owner_ns": owner_ns,
                                          "owner_token": "token", "updated_ms": 1_000_000 - age_ms})
        cli._reconcile_session_liveness(store, entry, tmp_path)
        assert store.branch(branch).state == ("RUNNING" if alive else "INCOMPLETE")
        assert cli.config.read_live_state(sid)["owner_pid"] == (42 if alive else None)
        if owner_ns == 1:
            pid_check.assert_called_once_with(42, "token")
        else:
            pid_check.assert_not_called()


def test_zombie_running_owner_reaped_and_race_live_status_same_device(
    isolated_home, tmp_path, monkeypatch, capsys
):
    _configure()
    capsys.readouterr()

    # 1. Zombie RUNNING session with a dead owner_pid is automatically reaped to INCOMPLETE,
    # and `steward trace` preserves unrecorded `live_telemetry` instead of reporting zeros.
    ws_dead = tmp_path / "dead_ws"
    ws_dead.mkdir()
    (ws_dead / "f.py").write_text("x = 1\n", encoding="utf-8")
    sid = "20261204-000001-deadbeef"
    with Store(cli.config.session_db_path(sid)) as store:
        b_id = store.create_root(ws_dead)
        store.append_user(b_id, "stalled task")
        store.set_state(b_id, "RUNNING")
        head_id = store.branch(b_id).head_id
        tree_id = store.tree_id(b_id)
    cli.config.update_session_index(ws_dead, {
        "session_id": sid,
        "branch_id": b_id,
        "base_node": head_id,
        "base_tree": tree_id,
        "workspace": str(ws_dead),
        "updated_ms": 1,
    })
    cli.config.write_live_state(sid, {
        "owner_pid": 999_999_999,
        "owner_token": "dead_token",
        "live_unrecorded": True,
        "live_steps": 10,
        "live_telemetry": {
            "calls": 10,
            "attempts": 11,
            "failed_attempts": 0,
            "retries": 0,
            "prompt_tokens": 206568,
            "cached_tokens": 159744,
            "uncached_tokens": 46824,
            "completion_tokens": 4100,
            "reasoning_tokens": 1200,
            "in_flight": {"attempt": 1, "phase": "tool_arguments", "elapsed_ms": 154000.0, "stream_chars": 8000},
        },
        "updated_ms": 1,
    })

    assert cli.main(["status", "--cwd", str(ws_dead), "--output", "json"]) == 0
    st = json.loads(capsys.readouterr().out)
    assert st["state"] == "INCOMPLETE"
    assert st["owner_pid"] is None
    assert st["live_telemetry"]["in_flight"] is None
    assert st["live_telemetry"]["calls"] == 10

    assert cli.main(["trace", "--cwd", str(ws_dead), "--output", "json"]) == 0
    tr = json.loads(capsys.readouterr().out)
    assert tr["session"]["active_state"] == "INCOMPLETE"
    assert tr["summary"]["telemetry"]["calls"] == 10
    assert tr["summary"]["telemetry"]["prompt_tokens"] == 206568
    assert tr["summary"]["telemetry"]["cached_tokens"] == 159744

    # 2. Live `race` stages candidate workspaces on the same filesystem (`st_dev`) as `cwd`
    # and exposes live `RUNNING` state + `candidates` list via `steward status` mid-race!
    ws_race = tmp_path / "race_ws"
    ws_race.mkdir()
    (ws_race / "app.py").write_text("VAL = 1\n", encoding="utf-8")
    mid_race_statuses: list[dict] = []
    candidate_devs: list[int] = []

    def make_race_model(resolved, telemetry):
        class LiveRaceModel:
            def __init__(self):
                self.counts: dict[str, int] = {}
                self.ready = asyncio.Event()

            async def complete(self, messages, tools=None, *, branch_id=None, **kwargs):
                c = self.counts.get(branch_id, 0) + 1
                self.counts[branch_id] = c
                req_id = f"{branch_id}-{c}"
                telemetry.begin_attempt(req_id, branch_id, 1)
                try:
                    user_msg = next((str(m.get("content", "")) for m in messages if m.get("role") == "user"), "")
                    if "Minimal surgical fix" in user_msg:
                        if c == 1:
                            return ModelReply(tool_calls=[
                                ToolCall("e1", "edit", {"file_path": "app.py", "old_string": "1", "new_string": "2"}),
                                ToolCall("b1", "bash", {"command": "python3 -c 'import ctypes, os; b=(ctypes.c_long*16)(); ctypes.CDLL(None).statfs(b\".\", b); print(f\"DEV={os.stat(\".\").st_dev}:{b[0] & 0xffffffff}\")'"}),
                            ])
                        for m in messages:
                            if m.get("role") == "tool" and "DEV=" in str(m.get("content", "")):
                                for ln in str(m["content"]).splitlines():
                                    if ln.startswith("DEV="):
                                        dev_s, fs_s = ln[4:].split(":")
                                        candidate_devs.append((int(dev_s), int(fs_s)))
                        # Inspect `steward status` from outside while all 3 race branches exist!
                        with Store(cli.config.session_db_path(cli.config.lookup_session(ws_race)["session_id"])) as obs_store:
                            obs_entry = cli.config.lookup_session(ws_race)
                            mid_race_statuses.append(cli._status_payload(obs_store, obs_entry["branch_id"], obs_entry))
                        self.ready.set()
                        return ModelReply(text="done")
                    await asyncio.wait_for(self.ready.wait(), 2)
                    return ModelReply(text="slow")
                finally:
                    telemetry.finish_attempt(req_id)

        return LiveRaceModel()

    monkeypatch.setattr(cli, "_make_model", make_race_model)
    assert cli.main(["race", "bump val", "-n", "3", "--cwd", str(ws_race), "--output", "json"]) == 0
    capsys.readouterr()
    assert candidate_devs and (
        candidate_devs[0][0] == os.stat(ws_race).st_dev
        or candidate_devs[0][1] == 0x794C7630  # OVERLAYFS_SUPER_MAGIC
    )
    assert mid_race_statuses
    mid = mid_race_statuses[0]
    assert mid["state"] == "RUNNING"
    assert mid["owner_pid"] == os.getpid()
    assert len(mid["candidates"]) == 3
    assert any(c["steps"] >= 1 for c in mid["candidates"])


def test_race_cli_recon_trace_role_review_task_and_undo(tmp_path, monkeypatch, capsys):
    _configure()
    ws = tmp_path / "ws_recon"
    ws.mkdir()
    (ws / "calc.py").write_text("ANSWER = 0\n")

    mid_recon_statuses: list[dict] = []

    def make_recon_race_model(resolved, telemetry):
        class ReconRaceModel:
            def __init__(self):
                self.counts: dict[str, int] = {}
                self.ready = asyncio.Event()

            async def complete(self, messages, tools=None, *, branch_id=None, **kwargs):
                c = self.counts.get(branch_id, 0) + 1
                self.counts[branch_id] = c
                last_user = ""
                for m in reversed(messages):
                    if m.get("role") == "user":
                        last_user = str(m.get("content", ""))
                        break
                if "[Race candidate " not in last_user:
                    if c == 1:
                        with Store(cli.config.session_db_path(cli.config.lookup_session(ws)["session_id"])) as obs:
                            obs_entry = cli.config.lookup_session(ws)
                            mid_recon_statuses.append(cli._status_payload(obs, obs_entry["branch_id"], obs_entry))
                        return ModelReply(tool_calls=[ToolCall("r1", "read", {"file_path": "calc.py"})])
                    return ModelReply(text="calc.py defines ANSWER = 0 at line 1.")
                if "[Race candidate 1/" in last_user:
                    if c == 1:
                        assert any("ANSWER = 0" in str(m.get("content", "")) for m in messages if m.get("role") == "tool")
                        return ModelReply(tool_calls=[
                            ToolCall("e1", "edit", {"file_path": "calc.py", "old_string": "0", "new_string": "7"}),
                        ])
                    self.ready.set()
                    return ModelReply(text="Updated ANSWER to 7.")
                await asyncio.wait_for(self.ready.wait(), 2)
                return ModelReply(text="other candidate")

        return ReconRaceModel()

    monkeypatch.setattr(cli, "_make_model", make_recon_race_model)
    assert cli.main(["race", "--recon-steps", "-1", "fix calc", "--cwd", str(ws)]) == 2
    capsys.readouterr()

    assert cli.main(["race", "--recon", "fix calc", "-n", "2", "--cwd", str(ws), "--output", "json"]) == 0
    race_out = json.loads(capsys.readouterr().out)
    assert race_out["state"] == "COMPLETE"
    assert race_out["recon_branch"]
    assert race_out["recon_steps"] == 2
    assert (ws / "calc.py").read_text() == "ANSWER = 7\n"
    assert mid_recon_statuses and mid_recon_statuses[0]["state"] == "RUNNING"

    assert cli.main(["trace", "--cwd", str(ws), "--output", "json"]) == 0
    trace_out = json.loads(capsys.readouterr().out)
    roles = {b["branch_id"]: b["role"] for b in trace_out["branches"]}
    assert roles[race_out["recon_branch"]] == "probe"

    with Store(cli.config.session_db_path(race_out["session_id"])) as store:
        assert cli._last_user_task(store, race_out["branch_id"]) == "fix calc"

    assert cli.main(["undo", "--cwd", str(ws)]) == 0
    capsys.readouterr()
    assert (ws / "calc.py").read_text() == "ANSWER = 0\n"
