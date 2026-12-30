"""Contract tests for OpenAI SIWC OAuth, `steward mcp-serve`, and `steward connect`."""
from __future__ import annotations

import base64
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import threading
import time
import tomllib
from urllib.parse import parse_qs, urlparse
import urllib.request

import pytest

from steward import __version__, auth, cli, config, connect, mcp_server


def _make_jwt(claims: dict) -> str:
    hdr = base64.urlsafe_b64encode(b'{"alg":"RS256","typ":"JWT"}').decode().rstrip("=")
    body = base64.urlsafe_b64encode(json.dumps(claims).encode("utf-8")).decode().rstrip("=")
    return f"{hdr}.{body}.sig"


@contextmanager
def _local_server(handler_fn):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            handler_fn(self, b"")

        def do_POST(self):
            length = int(self.headers.get("Content-Length") or 0)
            handler_fn(self, self.rfile.read(length) if length else b"")

        def log_message(self, *args):
            return

    srv = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    try:
        host, port = srv.server_address
        yield f"http://{host}:{port}"
    finally:
        srv.shutdown()
        srv.server_close()
        t.join(timeout=2)


def test_openai_siwc_dynamic_client_login_relogin_and_refresh(tmp_path, monkeypatch):
    monkeypatch.setenv("STEWARD_HOME", str(tmp_path))
    monkeypatch.delenv("SSH_CONNECTION", raising=False)
    monkeypatch.delenv("WSL_DISTRO_NAME", raising=False)
    monkeypatch.delenv("WSL_INTEROP", raising=False)
    monkeypatch.setenv("DISPLAY", ":0")

    seen_auth_queries: list[dict[str, list[str]]] = []
    seen_token_forms: list[dict[str, list[str]]] = []
    latest_nonce = ""

    def handle(req: BaseHTTPRequestHandler, body: bytes):
        if req.path == "/api/accounts/oauth/token":
            form = parse_qs(body.decode("utf-8"))
            seen_token_forms.append(form)
            grant = form["grant_type"][0]
            if grant == "authorization_code":
                assert form["client_id"] == ["cid_steward_001"]
                id_tok = _make_jwt({
                    "iss": issuer_url,
                    "aud": "cid_steward_001",
                    "nonce": latest_nonce,
                    "sub": "user_abc",
                    "email": "dev@example.com",
                    "https://api.openai.com/auth": {"chatgpt_plan_type": "pro"},
                })
                resp = {
                    "access_token": "at_initial",
                    "refresh_token": "rt_initial",
                    "id_token": id_tok,
                    "expires_in": 1,
                    "scope": auth.OPENAI_SIWC_SCOPES,
                }
            else:
                assert grant == "refresh_token"
                assert form["client_id"] == ["cid_steward_001"]
                assert form["refresh_token"] == ["rt_initial"]
                resp = {
                    "access_token": "at_refreshed",
                    "refresh_token": "rt_next",
                    "token_type": "Bearer",
                    "expires_in": 3600,
                }
            raw = json.dumps(resp).encode("utf-8")
            req.send_response(200)
            req.send_header("Content-Type", "application/json")
            req.end_headers()
            req.wfile.write(raw)
            return
        req.send_response(404)
        req.end_headers()

    with _local_server(handle) as issuer_url:
        def fake_browser(url: str) -> bool:
            nonlocal latest_nonce
            parsed = urlparse(url)
            q = parse_qs(parsed.query)
            seen_auth_queries.append(q)
            latest_nonce = q["nonce"][0]
            redirect_uri = q["redirect_uri"][0]
            assert redirect_uri.endswith("/auth/callback")
            cb = f"{redirect_uri}?code=code_xyz&state={q['state'][0]}&client_id=cid_steward_001"
            threading.Thread(
                target=lambda: urllib.request.urlopen(cb, timeout=5).read(),
                daemon=True,
            ).start()
            return True

        info1 = connect.setup_chatgpt_siwc(
            "chatgpt",
            issuer=issuer_url,
            authorize_url=f"{issuer_url}/api/accounts/authorize",
            token_url=f"{issuer_url}/api/accounts/oauth/token",
            resource=f"{issuer_url}/v1",
            callback_port=0,
            open_browser_fn=fake_browser,
            print_fn=lambda *_: None,
        )
        assert (info1["email"], info1["plan"], info1["client_id"]) == ("dev@example.com", "pro", "cid_steward_001")
        assert seen_auth_queries[0]["client_id"] == ["dynamic_agent_client"]
        assert seen_auth_queries[0]["agent_name_hint"] == ["steward"]
        assert seen_auth_queries[0]["ext_agent_host_id"][0].startswith("urn:uuid:")

        # Re-login must reuse the issued client_id + login_hint rather than registering a new client.
        auth.login_openai_siwc(
            "chatgpt",
            issuer=issuer_url,
            authorize_url=f"{issuer_url}/api/accounts/authorize",
            token_url=f"{issuer_url}/api/accounts/oauth/token",
            resource=f"{issuer_url}/v1",
            callback_port=0,
            open_browser_fn=fake_browser,
            print_fn=lambda *_: None,
        )
        assert seen_auth_queries[1]["client_id"] == ["cid_steward_001"]
        assert seen_auth_queries[1]["login_hint"] == ["dev@example.com"]

        # Verify profile_bearer_provider refreshes expired token automatically.
        cfg = config.load_config()
        cfg["profiles"]["chatgpt"]["oauth"] = auth.openai_siwc_oauth_config(
            issuer=issuer_url,
            authorize_url=f"{issuer_url}/api/accounts/authorize",
            token_url=f"{issuer_url}/api/accounts/oauth/token",
            resource=f"{issuer_url}/v1",
        )
        cfg["profiles"]["chatgpt"]["base_url"] = f"{issuer_url}/v1"
        resolved = config.resolve_profile(cfg, "chatgpt")
        bearer_fn = auth.profile_bearer_provider(resolved)
        assert bearer_fn is not None
        assert bearer_fn(True) == "at_refreshed"


def test_mcp_server_stdio_progress_review_and_cancellation(tmp_path):
    # Initialize a tiny git repo with uncommitted diff to verify steward_review git-diff mode.
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(["git", "init", str(repo)], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.email", "t@example.com"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.name", "Test"], check=True)
    (repo / "mod.py").write_text("x = 1\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", "mod.py"], check=True)
    subprocess.run(["git", "-C", str(repo), "commit", "-m", "init"], check=True, capture_output=True)
    (repo / "mod.py").write_text("x = 2\n", encoding="utf-8")

    argv_review, is_jsonl = mcp_server._build_cli_argv("steward_review", {"cwd": str(repo), "prompt": "Check x"})
    assert is_jsonl is True
    assert "--permissions" in argv_review and "read-only" in argv_review
    assert "+x = 2" in argv_review[-1]

    def fake_executor(argv, *, expects_jsonl, on_progress, register_proc, unregister_proc):
        on_progress(1, "step 1: thinking...")
        on_progress(2, "step 1: running read, grep")
        result_obj = {
            "schema": "steward.result.v1",
            "state": "COMPLETE",
            "session_id": "s_123",
            "verified": True,
            "files_changed": ["mod.py"],
            "text": "Updated mod.py and verified tests.",
        }
        return mcp_server._format_tool_output(result_obj, [], "", 0)

    requests = [
        {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-06-18"}},
        {"jsonrpc": "2.0", "method": "notifications/initialized"},
        {"jsonrpc": "2.0", "id": 2, "method": "tools/list"},
        {
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "steward_run",
                "arguments": {"prompt": "Fix mod.py", "cwd": str(repo), "checks": ["pytest -q"]},
                "_meta": {"progressToken": "pt_99"},
            },
        },
    ]
    in_buf = io.BytesIO("".join(json.dumps(r) + "\n" for r in requests).encode("utf-8"))
    out_buf = io.BytesIO()
    assert mcp_server.serve_stdio(in_buf, out_buf, executor=fake_executor) == 0

    replies = [json.loads(line) for line in out_buf.getvalue().decode("utf-8").splitlines() if line.strip()]
    by_id = {r["id"]: r for r in replies if "id" in r}
    progress_msgs = [r for r in replies if r.get("method") == "notifications/progress"]

    assert by_id[1]["result"]["protocolVersion"] == "2025-06-18"
    tools = by_id[2]["result"]["tools"]
    assert [t["name"] for t in tools] == ["steward_run", "steward_race", "steward_review", "steward_manage"]
    assert len(progress_msgs) == 2
    assert progress_msgs[0]["params"]["progressToken"] == "pt_99"
    call_text = by_id[3]["result"]["content"][0]["text"]
    assert by_id[3]["result"]["isError"] is False
    assert "avoid re-reading all files_changed" in call_text

    # Verify live subprocess cancellation via notifications/cancelled.
    r_in, w_in = os.pipe()
    r_out, w_out = os.pipe()

    def slow_executor(argv, *, expects_jsonl, on_progress, register_proc, unregister_proc):
        return mcp_server._execute_tool_subprocess(
            [sys.executable, "-c", "import time; time.sleep(30)"],
            expects_jsonl=False,
            on_progress=on_progress,
            register_proc=register_proc,
            unregister_proc=unregister_proc,
        )

    def _run_srv():
        with os.fdopen(r_in, "rb") as sin, os.fdopen(w_out, "wb") as sout:
            mcp_server.serve_stdio(sin, sout, executor=slow_executor)

    srv_thread = threading.Thread(target=_run_srv, daemon=True)
    srv_thread.start()
    with os.fdopen(w_in, "wb") as writer, os.fdopen(r_out, "rb") as reader:
        writer.write(
            (json.dumps({
                "jsonrpc": "2.0",
                "id": 77,
                "method": "tools/call",
                "params": {"name": "steward_manage", "arguments": {"action": "doctor"}},
            }) + "\n").encode("utf-8")
        )
        writer.flush()
        time.sleep(0.15)
        writer.write(
            (json.dumps({
                "jsonrpc": "2.0",
                "method": "notifications/cancelled",
                "params": {"requestId": 77},
            }) + "\n").encode("utf-8")
        )
        writer.flush()
        line = reader.readline()
        cancelled_reply = json.loads(line.decode("utf-8"))
        assert cancelled_reply["id"] == 77
        assert cancelled_reply["result"]["isError"] is True
    srv_thread.join(timeout=3.0)


def test_connect_four_harnesses_uninstall_and_compliance(tmp_path, monkeypatch):
    fake_home = tmp_path / "home"
    fake_home.mkdir()
    monkeypatch.setenv("STEWARD_HOME", str(tmp_path / "steward_home"))

    # Seed pre-existing user configurations + forbidden consumer OAuth artifacts.
    (fake_home / ".claude").mkdir()
    (fake_home / ".claude" / ".credentials.json").write_text(
        '{"claudeAiOauth":{"accessToken":"sk-ant-oat01-FORBIDDEN"}}', encoding="utf-8"
    )
    (fake_home / ".claude.json").write_text(
        json.dumps({"mcpServers": {"user-existing": {"command": "echo", "args": ["keep"]}}, "theme": "dark"}),
        encoding="utf-8",
    )

    (fake_home / ".codex").mkdir()
    (fake_home / ".codex" / "auth.json").write_text(
        '{"tokens":{"refresh_token":"rt_codex_DO_NOT_ROTATE"}}', encoding="utf-8"
    )
    (fake_home / ".codex" / "config.toml").write_text(
        'model = "gpt-5.4"\n\n[mcp_servers.other]\ncommand = "other-mcp"\n', encoding="utf-8"
    )

    dsh_profile = fake_home / ".dsh" / "profiles" / "desktop"
    dsh_profile.mkdir(parents=True)
    (dsh_profile / "cordis.patch.yml").write_text("- id: user-row\n  config:\n    ok: true\n", encoding="utf-8")
    (fake_home / ".dsh" / ".env").write_text(
        "DEEPSEEK_API_KEY=sk-ds-valid12345\nANTHROPIC_API_KEY=sk-ant-oat01-MUST_IGNORE\n",
        encoding="utf-8",
    )

    loose_agy = fake_home / ".gemini" / "config" / "skills" / "steward"
    loose_agy.mkdir(parents=True)
    (loose_agy / "SKILL.md").write_text("old loose skill", encoding="utf-8")

    # 1. Verify credential discovery strictly ignores consumer OAuth vaults and sk-ant-oat* tokens.
    env = {
        "ANTHROPIC_API_KEY": "sk-ant-oat01-MUST_IGNORE_ENV",
        "GEMINI_API_KEY": "gm-valid-key-9999",
    }
    sources = connect.discover_credential_sources(home=fake_home, env=env, probe_magpie=False)
    source_ids = [s["id"] for s in sources]
    assert source_ids == ["dsh-deepseek", "env-gemini"]
    applied = connect.apply_credential_source(sources[0])
    assert applied["profile"] == "deepseek"

    # 2. Wire all 4 harnesses atomically.
    fake_cmd = ("/usr/local/bin/steward", ["mcp-serve"])
    for hid in connect.HARNESS_IDS:
        res = connect.wire_harness(hid, home=fake_home, env={}, command=fake_cmd, try_dsh_cli=False)
        assert res["harness"] == hid

    detected = connect.detect_harnesses(home=fake_home, env={}, check_path=False)
    assert all(detected[h]["wired"] for h in connect.HARNESS_IDS)

    # Verify Antigravity unified plugin bundle & deduplication of loose skill.
    agy_plugin = fake_home / ".gemini" / "config" / "plugins" / "steward"
    assert json.loads((agy_plugin / "plugin.json").read_text())["version"] == __version__
    assert json.loads((agy_plugin / "mcp_config.json").read_text()) == {
        "mcpServers": {"steward": {"command": "/usr/local/bin/steward", "args": ["mcp-serve"]}}
    }
    agy_skill = (agy_plugin / "skills" / "steward" / "SKILL.md").read_text(encoding="utf-8")
    assert 'steward_manage(action="wait", job_id=...)' in agy_skill
    assert "(remaining - 6) // K" in agy_skill
    assert "max_steps" in agy_skill
    assert not loose_agy.exists()

    # Verify Claude Code preserved user's MCP server & theme, added 40m timeout & 3 slash commands.
    claude_cfg = json.loads((fake_home / ".claude.json").read_text())
    assert claude_cfg["theme"] == "dark"
    assert "user-existing" in claude_cfg["mcpServers"]
    assert claude_cfg["mcpServers"]["steward"]["timeout"] == 2400000
    for cmd_name in ("steward.md", "steward-race.md", "steward-review.md"):
        assert (fake_home / ".claude" / "commands" / cmd_name).is_file()
    claude_steward_cmd = (fake_home / ".claude" / "commands" / "steward.md").read_text(encoding="utf-8")
    claude_race_cmd = (fake_home / ".claude" / "commands" / "steward-race.md").read_text(encoding="utf-8")
    assert 'steward_manage(action="wait", job_id=...)' in claude_steward_cmd
    assert "(remaining - 6) // K" in claude_steward_cmd
    assert 'steward_manage(action="wait", job_id=...)' in claude_race_cmd
    assert "max_steps" in claude_race_cmd

    # Verify Codex valid TOML preserved user keys & set tool_timeout_sec = 2400.0 + 3 prompts.
    codex_cfg = tomllib.loads((fake_home / ".codex" / "config.toml").read_text())
    assert codex_cfg["model"] == "gpt-5.4"
    assert "other" in codex_cfg["mcp_servers"]
    assert codex_cfg["mcp_servers"]["steward"]["tool_timeout_sec"] == 2400.0
    for p_name in ("steward.md", "steward-race.md", "steward-review.md"):
        assert (fake_home / ".codex" / "prompts" / p_name).is_file()
    assert 'steward_manage(action="wait", job_id=...)' in (fake_home / ".codex" / "prompts" / "steward.md").read_text(encoding="utf-8")

    # Verify DSH global SKILL.md + materialized bundle plugin + cordis.patch.yml preservation.
    assert (fake_home / ".dsh" / "skills" / "steward" / "SKILL.md").is_file()
    patch_text = (dsh_profile / "cordis.patch.yml").read_text()
    assert "id: user-row" in patch_text and "@deepseek-ai/dsh-mcp-client" in patch_text
    dsh_bundle = config.state_dir() / "integrations" / "dsh-plugin-steward" / "package.json"
    assert json.loads(dsh_bundle.read_text())["dsh"] == {"bundle": {"patch": "./cordis.patch.yml"}}

    # 3. Uninstall all 4 harnesses and verify user configs are restored cleanly.
    for hid in connect.HARNESS_IDS:
        connect.unwire_harness(hid, home=fake_home, env={}, try_dsh_cli=False)

    after = connect.detect_harnesses(home=fake_home, env={}, check_path=False)
    assert all(not after[h]["wired"] for h in connect.HARNESS_IDS)
    assert set(json.loads((fake_home / ".claude.json").read_text())["mcpServers"]) == {"user-existing"}
    assert set(tomllib.loads((fake_home / ".codex" / "config.toml").read_text())["mcp_servers"]) == {"other"}
    assert "@deepseek-ai/dsh-mcp-client" not in (dsh_profile / "cordis.patch.yml").read_text()
    assert "id: user-row" in (dsh_profile / "cordis.patch.yml").read_text()


def test_cli_connect_magpie_discovery_and_dsh_plugin_cli(tmp_path, monkeypatch, capsys):
    fake_home = tmp_path / "home"
    fake_home.mkdir()
    monkeypatch.setenv("HOME", str(fake_home))
    monkeypatch.setenv("STEWARD_HOME", str(tmp_path / "steward_home"))

    # Create fake `dsh` and `pnpm` executables to test native `dsh plugin add/remove` mode.
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    dsh_log = tmp_path / "dsh_calls.log"
    for tool_name in ("dsh", "pnpm"):
        exe = fake_bin / tool_name
        exe.write_text(
            f"#!/bin/sh\necho \"{tool_name} $*\" >> {str(dsh_log)!r}\nexit 0\n",
            encoding="utf-8",
        )
        exe.chmod(0o755)
    monkeypatch.setenv("PATH", f"{fake_bin}{os.pathsep}{os.environ.get('PATH', '')}")
    (fake_home / ".dsh" / "profiles" / "desktop").mkdir(parents=True)

    def magpie_handler(req: BaseHTTPRequestHandler, _body: bytes):
        if req.path == "/api/hello":
            raw = b'{"name":"magpie","version":"1.9.0"}'
        elif req.path == "/v1/models":
            raw = json.dumps({
                "data": [
                    {"id": "claude/claude-sonnet-4-6", "magpie_prefers": "/v1/messages"},
                    {"id": "codex/gpt-5.4", "magpie_prefers": "/v1/responses"},
                ]
            }).encode("utf-8")
        else:
            req.send_response(404)
            req.end_headers()
            return
        req.send_response(200)
        req.send_header("Content-Type", "application/json")
        req.end_headers()
        req.wfile.write(raw)

    with _local_server(magpie_handler) as mag_url:
        port = urlparse(mag_url).port
        mag_cfg_dir = fake_home / ".config" / "magpie"
        mag_cfg_dir.mkdir(parents=True)
        (mag_cfg_dir / "settings.json").write_text(json.dumps({"port": port}), encoding="utf-8")

        rc = cli.main(["connect", "--import-source", "magpie", "--harness", "dsh", "--output", "json"])
        assert rc == 0
        payload = json.loads(capsys.readouterr().out)
        assert payload["schema"] == "steward.connect.v1"
        assert payload["auth"]["profile"] == "magpie"
        assert payload["auth"]["discovered_models"] == 2
        assert payload["actions"][0]["mode"] == "dsh-plugin+skill"
        assert "dsh plugin --profile desktop add" in dsh_log.read_text(encoding="utf-8")

        saved_cfg = config.load_config()
        assert saved_cfg["profiles"]["magpie"]["api_key"] == "magpie-steward"
        assert saved_cfg["profiles"]["magpie"]["models"] == {
            "claude/claude-sonnet-4-6": {"api": "anthropic"},
            "codex/gpt-5.4": {"api": "responses"},
        }

        assert cli.main(["connect", "--uninstall", "--harness", "dsh", "--output", "json"]) == 0
        capsys.readouterr()
        assert "dsh plugin --profile desktop remove dsh-plugin-steward" in dsh_log.read_text(encoding="utf-8")


def test_pixel_icons_svg_and_terminal_half_blocks():
    repo_root = Path(__file__).resolve().parents[1]
    mascot_svg = (repo_root / "docs" / "assets" / "steward-mascot.svg").read_text(encoding="utf-8")
    mark_svg = (repo_root / "docs" / "assets" / "steward-mark.svg").read_text(encoding="utf-8")
    for svg in (mascot_svg, mark_svg, connect._AGY_LOGO_SVG):
        assert 'shape-rendering="crispEdges"' in svg
        assert "#F3D5C0" in svg and "#BBD9B5" in svg and "#2D2520" in svg
    assert "#C49A7E" in mascot_svg and "#C49A7E" in connect._AGY_LOGO_SVG

    ansi_mascot = cli._render_pixel_banner(cli._MASCOT_GRID, {1: "Steward"}, color=True)
    mono_mascot = cli._render_pixel_banner(cli._MASCOT_GRID, {1: "Steward"}, color=False)
    mono_mark = cli._render_pixel_banner(cli._MARK_GRID, {0: "Steward"}, color=False, indent="")
    assert len(ansi_mascot.splitlines()) == 6
    assert "\x1b[38;2;243;213;192m" in ansi_mascot
    assert len(mono_mascot.splitlines()) == 6
    assert "\x1b[" not in mono_mascot and "█" in mono_mascot and "▀" in mono_mascot
    assert len(mono_mark.splitlines()) == 3
    assert "\x1b[" not in mono_mark and "▄" in mono_mark


def test_mcp_server_progress_timeout_and_eof_teardown(tmp_path):
    # Real loop.py event shapes and heartbeat summaries.
    assert mcp_server._progress_summary({"type": "tool.started", "name": "bash", "call_id": "c1"}) == "running bash"
    assert mcp_server._progress_summary({"type": "tool.started", "tool": "grep", "step": 2}) == "step 2: running grep"
    assert mcp_server._progress_summary({"type": "tool.started", "tools": ["read", "grep"], "role": "slice"}) == "[slice] running read, grep"
    assert mcp_server._progress_summary({"type": "step.committed", "node_id": "n1", "folded": False}) == "step committed"
    assert mcp_server._progress_summary({"type": "step.committed", "step": 3}) == "step 3 committed"
    assert mcp_server._progress_summary({"type": "step.heartbeat", "step": 2, "elapsed_ms": 15200, "phase": "waiting"}) == "step 2: waiting (15s)"
    assert mcp_server._progress_summary({"type": "tool.heartbeat", "tools": ["bash", "grep", "read", "write"], "elapsed_ms": 42000}) == "running bash, grep, read (42s)"
    assert mcp_server._progress_summary({"type": "tool.heartbeat", "name": "bash", "elapsed_ms": 60000}) == "running bash (60s)"

    # timeout_seconds, max_steps, and wait_seconds schema & argv forwarding.
    run_schema = next(t for t in mcp_server.MCP_SERVER_TOOLS if t["name"] == "steward_run")["inputSchema"]["properties"]
    race_schema = next(t for t in mcp_server.MCP_SERVER_TOOLS if t["name"] == "steward_race")["inputSchema"]["properties"]
    manage_schema = next(t for t in mcp_server.MCP_SERVER_TOOLS if t["name"] == "steward_manage")["inputSchema"]["properties"]
    assert run_schema["timeout_seconds"]["type"] == "integer"
    assert run_schema["max_steps"]["type"] == "integer"
    assert run_schema["wait_seconds"]["type"] == "integer"
    assert race_schema["max_steps"]["type"] == "integer"
    assert race_schema["wait_seconds"]["type"] == "integer"
    assert {"wait", "cancel"} <= set(manage_schema["action"]["enum"])
    argv_t, _ = mcp_server._build_cli_argv(
        "steward_run", {"prompt": "fix", "cwd": str(tmp_path), "timeout_seconds": 300, "max_steps": 260}
    )
    assert argv_t[argv_t.index("--run-timeout") + 1] == "300"
    assert argv_t[argv_t.index("--max-steps") + 1] == "260"
    argv_r, _ = mcp_server._build_cli_argv(
        "steward_race", {"prompt": "fix", "cwd": str(tmp_path), "checks": ["pytest -q"], "max_steps": 200}
    )
    assert argv_r[argv_r.index("--max-steps") + 1] == "200"
    for ignored in (None, 0, -5, True):
        argv_no, _ = mcp_server._build_cli_argv(
            "steward_run", {"prompt": "fix", "cwd": str(tmp_path), "timeout_seconds": ignored, "max_steps": ignored}
        )
        assert "--run-timeout" not in argv_no
        assert "--max-steps" not in argv_no

    # _terminate_proc escalates to SIGKILL when a child ignores SIGTERM.
    stubborn = subprocess.Popen(
        [sys.executable, "-c", "import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); print('ready', flush=True); time.sleep(30)"],
        stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, start_new_session=True,
    )
    assert stubborn.stdout is not None and stubborn.stdout.readline().strip() == "ready"
    stubborn.stdout.close()
    mcp_server._terminate_proc(stubborn, grace=0.1)
    assert stubborn.poll() is not None

    # stdin EOF terminates active child process group (parent + grandchild) cleanly.
    marker = tmp_path / "pids.txt"
    child_script = (
        "import os, subprocess, sys, time; "
        "c = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)']); "
        f"open({str(marker)!r}, 'w').write(f'{{os.getpid()}} {{c.pid}}'); "
        "time.sleep(60)"
    )
    r_in, w_in = os.pipe()

    def group_executor(argv, *, expects_jsonl, on_progress, register_proc, unregister_proc):
        return mcp_server._execute_tool_subprocess(
            [sys.executable, "-c", child_script],
            expects_jsonl=False,
            on_progress=on_progress,
            register_proc=register_proc,
            unregister_proc=unregister_proc,
        )

    def _run():
        with os.fdopen(r_in, "rb") as sin:
            mcp_server.serve_stdio(sin, io.BytesIO(), executor=group_executor)

    srv_thread = threading.Thread(target=_run, daemon=True)
    srv_thread.start()
    with os.fdopen(w_in, "wb") as writer:
        writer.write((json.dumps({
            "jsonrpc": "2.0", "id": 91, "method": "tools/call",
            "params": {"name": "steward_manage", "arguments": {"action": "doctor"}},
        }) + "\n").encode("utf-8"))
        writer.flush()
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline and (not marker.exists() or len(marker.read_text().split()) < 2):
            time.sleep(0.02)
        pids = [int(p) for p in marker.read_text().split()]
        assert len(pids) == 2
    # Closing writer sends EOF on stdin; serve_stdio must terminate the whole process group.
    srv_thread.join(timeout=5.0)
    assert not srv_thread.is_alive()
    deadline = time.monotonic() + 2.0
    for pid in pids:
        while time.monotonic() < deadline:
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                break
            time.sleep(0.02)
        with pytest.raises(ProcessLookupError):
            os.kill(pid, 0)
