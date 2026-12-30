"""Zero-dependency stdio MCP server exposing Steward to outer coding harnesses.

Runs outside the host agent's per-command shell sandbox (solving network-blocked
sandboxes in Codex and short Bash timeouts in Claude Code / Antigravity / DSH),
streams live step heartbeats via ``notifications/progress``, supports per-call
``notifications/cancelled`` process-group termination, and keeps the exposed
tool surface under ~550 tokens (4 tools total).
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import sys
import threading
from typing import Any, BinaryIO

from . import __version__, mcp

SUPPORTED_MCP_VERSIONS = ("2025-06-18", "2025-03-26", "2024-11-05")

MCP_SERVER_TOOLS: tuple[dict[str, Any], ...] = (
    {
        "name": "steward_run",
        "description": (
            "Delegate context-isolated multi-file coding, architecture research, or "
            "parallel worldline refactoring to Steward. Returns verified summary and "
            "files_changed so the caller does not bloat its own context."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "prompt": {"type": "string", "description": "Self-contained task goal, target files/invariants, and acceptance criteria."},
                "cwd": {"type": "string", "description": "Absolute workspace directory path."},
                "checks": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Exact shell commands (e.g. ['pytest -q']) that must exit 0 before completion.",
                },
                "permissions": {
                    "type": "string",
                    "enum": ["read-only", "read-only-exec", "workspace-write", "full-access"],
                    "description": "Execution permission boundary (default: workspace-write).",
                },
                "split": {"type": "boolean", "description": "Enable eager parallel worldline split-fold for disjoint multi-module edits."},
                "review": {"type": "boolean", "description": "Append an automatic zero-history blind diff review gate before returning."},
                "read_dirs": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Optional external read-only reference directories mounted Off-Bonsai.",
                },
                "packs": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Optional Domain Pack directories (pack.json).",
                },
                "effort": {
                    "type": "string",
                    "enum": ["none", "minimal", "low", "medium", "high", "xhigh", "max"],
                    "description": "Optional reasoning effort override.",
                },
                "model": {"type": "string", "description": "Optional model or <profile>/<model> override."},
                "continue_session": {"type": "boolean", "description": "Resume active workspace session (-c)."},
                "new_turn": {"type": "boolean", "description": "Start a clean turn boundary when continuing (-c --new-turn)."},
                "timeout_seconds": {"type": "integer", "description": "Optional overall wall-clock budget in seconds (--run-timeout)."},
            },
            "required": ["prompt", "cwd"],
        },
    },
    {
        "name": "steward_race",
        "description": (
            "Race 2-4 speculative candidate fixes in parallel isolated worktrees against "
            "a tight verification check and materialize only the first passing winner."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "prompt": {"type": "string", "description": "Bug description, reproduction details, and constraints."},
                "cwd": {"type": "string", "description": "Absolute workspace directory path."},
                "checks": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Tight verification command(s) required to declare a race winner.",
                },
                "candidates": {"type": "integer", "description": "Number of parallel candidates (2-4, default 3)."},
                "strategies": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Optional explicit hypothesis hint per candidate.",
                },
                "recon": {"type": "boolean", "description": "Run shared diskless read-only recon before forking candidates (default true)."},
                "no_share_deps": {"type": "boolean", "description": "Do not share host node_modules/.venv when candidates mutate dependencies."},
                "effort": {"type": "string", "enum": ["none", "minimal", "low", "medium", "high", "xhigh", "max"]},
                "model": {"type": "string"},
            },
            "required": ["prompt", "cwd", "checks"],
        },
    },
    {
        "name": "steward_review",
        "description": (
            "Run an independent, zero-history blind code review over uncommitted git changes "
            "or the active Steward session diff without mutating any files."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "cwd": {"type": "string", "description": "Absolute workspace directory path."},
                "prompt": {"type": "string", "description": "Optional review focus, invariants, or task spec to audit against."},
                "session_id": {"type": "string", "description": "Optional Steward session_id to review specifically."},
                "read_dirs": {"type": "array", "items": {"type": "string"}},
                "packs": {"type": "array", "items": {"type": "string"}},
            },
            "required": ["cwd"],
        },
    },
    {
        "name": "steward_manage",
        "description": "Inspect Steward session status/diff, safely undo Steward edits while preserving user saves, or run doctor.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "action": {"type": "string", "enum": ["status", "diff", "undo", "doctor"]},
                "cwd": {"type": "string", "description": "Absolute workspace directory path (optional for doctor)."},
                "session_id": {"type": "string", "description": "Optional target session_id."},
            },
            "required": ["action"],
        },
    },
)


def _steward_cmd_prefix() -> list[str]:
    launcher = Path(__file__).resolve().parent.parent / "bin" / "steward"
    return [sys.executable, str(launcher)] if launcher.is_file() else [sys.executable, "-m", "steward"]


def _event_tools(event: dict[str, Any]) -> list[str]:
    raw = event.get("tools")
    if isinstance(raw, (list, tuple)):
        return [str(t) for t in raw if t]
    single = event.get("name") or event.get("tool")
    return [str(single)] if single else []


def _progress_summary(event: dict[str, Any]) -> str | None:
    kind = str(event.get("type") or "")
    step = event.get("step")
    branch = event.get("role") or event.get("branch") or ""
    tag = f"[{branch}] " if branch and branch != "trunk" else ""
    step_prefix = f"step {step}: " if step is not None else ""
    if kind == "step.started":
        return f"{tag}{step_prefix}thinking..."
    if kind == "tool.started":
        names = ", ".join(_event_tools(event)[:4])
        return f"{tag}{step_prefix}running {names}" if names else None
    if kind == "step.committed":
        return f"{tag}step {step} committed" if step is not None else f"{tag}step committed"
    if kind in {"step.heartbeat", "tool.heartbeat"}:
        raw_ms = event.get("elapsed_ms")
        secs = (
            int(round(float(raw_ms) / 1000.0))
            if raw_ms is not None
            else int(round(float(event.get("elapsed_s") or event.get("elapsed") or 0)))
        )
        if kind == "step.heartbeat":
            phase = str(event.get("phase") or "waiting")
            return f"{tag}{step_prefix}{phase} ({secs}s)"
        names = ", ".join(_event_tools(event)[:3]) or "tools"
        return f"{tag}{step_prefix}running {names} ({secs}s)"
    if kind in {"worldline.split", "probe.started", "race.started", "review.started", "review.finished"}:
        return f"{tag}{kind}"
    return None


def _git_diff_bundle(cwd: str, max_bytes: int = 32_768) -> str:
    rc, stat_out, _ = mcp.run_peripheral_command(["git", "-C", cwd, "status", "--short"], timeout=10)
    if rc != 0:
        return ""
    _, patch, _ = mcp.run_peripheral_command(["git", "-C", cwd, "diff", "HEAD"], timeout=15)
    if not patch.strip():
        _, patch, _ = mcp.run_peripheral_command(["git", "-C", cwd, "diff"], timeout=15)
    if not stat_out.strip() and not patch.strip():
        return ""
    if len(patch.encode("utf-8")) > max_bytes:
        patch = patch[:max_bytes] + "\n...[diff truncated; use read/grep to inspect full files]..."
    return f"Git status:\n{stat_out.strip()}\n\nDiff:\n{patch}"


def _build_cli_argv(name: str, args: dict[str, Any]) -> tuple[list[str], bool]:
    """Return ``(argv, expects_jsonl)`` for an MCP tool invocation."""
    prefix = _steward_cmd_prefix()
    if name == "steward_run":
        prompt = str(args.get("prompt") or "").strip()
        cwd = str(args.get("cwd") or "").strip()
        if not prompt or not cwd:
            raise ValueError("steward_run requires non-empty 'prompt' and 'cwd'")
        cmd = [*prefix, "run", "--cwd", cwd, "--output", "jsonl"]
        if args.get("continue_session"):
            cmd.append("-c")
            if args.get("new_turn"):
                cmd.append("--new-turn")
        if perm := args.get("permissions"):
            cmd.extend(["--permissions", str(perm)])
        if args.get("split"):
            cmd.append("--split")
        if args.get("review"):
            cmd.append("--review")
        for check in args.get("checks") or ():
            if str(check).strip():
                cmd.extend(["--check", str(check)])
        for rdir in args.get("read_dirs") or ():
            if str(rdir).strip():
                cmd.extend(["--read-dir", str(rdir)])
        for pack in args.get("packs") or ():
            if str(pack).strip():
                cmd.extend(["--pack", str(pack)])
        if effort := args.get("effort"):
            cmd.extend(["--effort", str(effort)])
        if model := args.get("model"):
            cmd.extend(["--model", str(model)])
        timeout_seconds = args.get("timeout_seconds")
        if isinstance(timeout_seconds, (int, float)) and not isinstance(timeout_seconds, bool) and int(timeout_seconds) > 0:
            cmd.extend(["--run-timeout", str(int(timeout_seconds))])
        cmd.extend(["-p", prompt])
        return cmd, True

    if name == "steward_race":
        prompt = str(args.get("prompt") or "").strip()
        cwd = str(args.get("cwd") or "").strip()
        checks = [str(c) for c in (args.get("checks") or ()) if str(c).strip()]
        if not prompt or not cwd or not checks:
            raise ValueError("steward_race requires 'prompt', 'cwd', and at least one 'checks' command")
        cmd = [*prefix, "race", "--cwd", cwd, "--output", "jsonl"]
        if args.get("recon", True):
            cmd.append("--recon")
        if args.get("no_share_deps"):
            cmd.append("--no-share-deps")
        if cand := args.get("candidates"):
            cmd.extend(["-n", str(int(cand))])
        for strat in args.get("strategies") or ():
            if str(strat).strip():
                cmd.extend(["--strategy", str(strat)])
        for check in checks:
            cmd.extend(["--check", check])
        if effort := args.get("effort"):
            cmd.extend(["--effort", str(effort)])
        if model := args.get("model"):
            cmd.extend(["--model", str(model)])
        cmd.extend(["-p", prompt])
        return cmd, True

    if name == "steward_review":
        cwd = str(args.get("cwd") or "").strip()
        if not cwd:
            raise ValueError("steward_review requires 'cwd'")
        focus = str(args.get("prompt") or "").strip()
        sid = str(args.get("session_id") or "").strip()
        read_dirs = [str(d) for d in (args.get("read_dirs") or ()) if str(d).strip()]
        packs = [str(d) for d in (args.get("packs") or ()) if str(d).strip()]
        if sid and not focus and not read_dirs and not packs:
            return [*prefix, "review", "--cwd", cwd, "--session", sid, "--output", "json"], False
        git_bundle = _git_diff_bundle(cwd)
        if not git_bundle and not focus:
            cmd = [*prefix, "review", "--cwd", cwd, "--output", "json"]
            if sid:
                cmd.extend(["--session", sid])
            return cmd, False
        audit_prompt = (
            "Perform a zero-history blind code review of the current workspace changes.\n"
            "Inspect surrounding callers and invariants with read/glob/grep as needed. "
            "Report concrete bugs, regressions, edge cases, and end with VERDICT: APPROVED or VERDICT: NEEDS_FIX.\n"
        )
        if focus:
            audit_prompt += f"\nReview focus / requirements:\n{focus}\n"
        if git_bundle:
            audit_prompt += f"\n{git_bundle}\n"
        cmd = [*prefix, "run", "--cwd", cwd, "--permissions", "read-only", "--output", "jsonl"]
        for rdir in read_dirs:
            cmd.extend(["--read-dir", rdir])
        for pack in packs:
            cmd.extend(["--pack", pack])
        cmd.extend(["-p", audit_prompt])
        return cmd, True

    if name == "steward_manage":
        action = str(args.get("action") or "").strip()
        cwd = str(args.get("cwd") or "").strip()
        sid = str(args.get("session_id") or "").strip()
        if action == "doctor":
            return [*prefix, "doctor", "--output", "json"], False
        if action not in {"status", "diff", "undo"}:
            raise ValueError(f"unsupported steward_manage action: {action!r}")
        cmd = [*prefix, action]
        if cwd:
            cmd.extend(["--cwd", cwd])
        if sid:
            cmd.extend(["--session", sid])
        if action == "status":
            cmd.extend(["--output", "json"])
        return cmd, False

    raise ValueError(f"unknown tool: {name!r}")


def _format_tool_output(last_json: dict[str, Any] | None, raw_stdout: list[str], raw_stderr: str, rc: int) -> tuple[str, bool]:
    if last_json is not None:
        schema = last_json.get("schema")
        if schema == "steward.result.v1":
            state = last_json.get("state") or ("COMPLETE" if rc == 0 else "FAILED")
            verified = last_json.get("verified")
            files = last_json.get("files_changed") or []
            ext_files = last_json.get("external_files_changed") or []
            sid = last_json.get("session_id") or ""
            summary = str(last_json.get("text") or last_json.get("error") or "").strip()
            header = {
                "state": state,
                "session_id": sid,
                "verified": verified,
                "files_changed": files,
                **({"external_files_changed": ext_files} if ext_files else {}),
            }
            lines = [json.dumps(header, ensure_ascii=False)]
            if summary:
                lines.append(summary)
            if state == "COMPLETE" and (verified is True or not files):
                lines.append(
                    "[steward: task completed in isolated context; avoid re-reading all files_changed "
                    "into outer context unless diagnosing a follow-up issue.]"
                )
            return "\n\n".join(lines), (rc != 0 and state not in {"COMPLETE"})
        return json.dumps(last_json, ensure_ascii=False, indent=2), rc != 0
    combined = "\n".join(raw_stdout).strip()
    if not combined and raw_stderr.strip():
        combined = raw_stderr.strip()
    if len(combined) > 12_000:
        combined = combined[:12_000] + "\n...[truncated]..."
    return combined or f"[steward exited with code {rc}]", rc != 0


def _execute_tool_subprocess(
    argv: list[str],
    *,
    expects_jsonl: bool,
    on_progress: Any,
    register_proc: Any,
    unregister_proc: Any,
) -> tuple[str, bool]:
    proc = mcp.spawn_peripheral_worker(argv)
    register_proc(proc)
    stderr_chunks: list[str] = []

    def _drain_stderr():
        assert proc.stderr is not None
        for line in proc.stderr:
            if sum(len(c) for c in stderr_chunks) < 16_384:
                stderr_chunks.append(line)

    err_thread = threading.Thread(target=_drain_stderr, daemon=True)
    err_thread.start()

    raw_lines: list[str] = []
    last_result_json: dict[str, Any] | None = None
    progress_count = 0
    try:
        assert proc.stdout is not None
        for line in proc.stdout:
            clean = line.rstrip("\r\n")
            if not clean:
                continue
            if expects_jsonl or clean.startswith("{"):
                try:
                    obj = json.loads(clean)
                except ValueError:
                    raw_lines.append(clean)
                    continue
                if isinstance(obj, dict):
                    if obj.get("schema") == "steward.event.v1":
                        msg = _progress_summary(obj)
                        if msg and on_progress is not None:
                            progress_count += 1
                            on_progress(progress_count, msg)
                        continue
                    last_result_json = obj
                    continue
            raw_lines.append(clean)
        rc = proc.wait()
    finally:
        unregister_proc(proc)
        err_thread.join(timeout=1.0)
        if proc.stdout is not None:
            proc.stdout.close()
        if proc.stderr is not None:
            proc.stderr.close()

    return _format_tool_output(last_result_json, raw_lines, "".join(stderr_chunks), rc)


def _read_message(stream: BinaryIO) -> tuple[dict[str, Any] | None, bool]:
    """Read one JSON-RPC message; returns ``(msg, use_content_length)``."""
    while True:
        first = stream.readline()
        if not first:
            return None, False
        stripped = first.strip()
        if not stripped:
            continue
        if stripped.lower().startswith(b"content-length:"):
            length = int(stripped.partition(b":")[2].strip())
            while True:
                hdr = stream.readline()
                if not hdr or not hdr.strip():
                    break
            body = stream.read(length)
            return json.loads(body.decode("utf-8")), True
        return json.loads(stripped.decode("utf-8")), False


_terminate_proc = mcp.terminate_peripheral_worker


def serve_stdio(
    stdin: BinaryIO | None = None,
    stdout: BinaryIO | None = None,
    *,
    executor=_execute_tool_subprocess,
) -> int:
    in_stream = stdin if stdin is not None else sys.stdin.buffer
    out_stream = stdout if stdout is not None else sys.stdout.buffer
    write_lock = threading.Lock()
    framed_mode = False
    active_lock = threading.Lock()
    active_procs: dict[Any, Any] = {}
    closing = False
    workers: list[threading.Thread] = []

    def send(payload: dict[str, Any]) -> None:
        raw = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        with write_lock:
            try:
                if framed_mode:
                    out_stream.write(f"Content-Length: {len(raw)}\r\n\r\n".encode("ascii") + raw)
                else:
                    out_stream.write(raw + b"\n")
                out_stream.flush()
            except (BrokenPipeError, ValueError):
                return

    def handle_call(req_id: Any, params: dict[str, Any]) -> None:
        tool_name = str(params.get("name") or "")
        arguments = params.get("arguments") or {}
        if not isinstance(arguments, dict):
            send({"jsonrpc": "2.0", "id": req_id, "error": {"code": -32602, "message": "arguments must be an object"}})
            return
        meta = params.get("_meta") if isinstance(params.get("_meta"), dict) else {}
        progress_token = meta.get("progressToken")

        def emit_progress(step_num: int, message: str) -> None:
            if progress_token is not None:
                send({
                    "jsonrpc": "2.0",
                    "method": "notifications/progress",
                    "params": {"progressToken": progress_token, "progress": step_num, "message": message},
                })

        def reg(proc: Any) -> None:
            with active_lock:
                if closing:
                    terminate_now = True
                else:
                    active_procs[req_id] = proc
                    terminate_now = False
            if terminate_now:
                _terminate_proc(proc)

        def unreg(_proc: Any) -> None:
            with active_lock:
                active_procs.pop(req_id, None)

        try:
            argv, expects_jsonl = _build_cli_argv(tool_name, arguments)
            text, is_error = executor(
                argv,
                expects_jsonl=expects_jsonl,
                on_progress=emit_progress,
                register_proc=reg,
                unregister_proc=unreg,
            )
        except Exception as exc:
            text, is_error = f"Error: {exc}", True

        send({
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {"content": [{"type": "text", "text": text}], "isError": bool(is_error)},
        })

    while True:
        try:
            msg, is_framed = _read_message(in_stream)
        except ValueError as exc:
            send({"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": f"parse error: {exc}"}})
            continue
        if msg is None:
            break
        framed_mode = is_framed
        if not isinstance(msg, dict):
            continue
        method = msg.get("method")
        req_id = msg.get("id")
        params = msg.get("params") if isinstance(msg.get("params"), dict) else {}

        if method == "initialize":
            requested = str(params.get("protocolVersion") or "")
            negotiated = requested if requested in SUPPORTED_MCP_VERSIONS else SUPPORTED_MCP_VERSIONS[1]
            send({
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "protocolVersion": negotiated,
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "steward", "version": __version__},
                },
            })
        elif method in {"notifications/initialized", "initialized"}:
            continue
        elif method == "ping":
            if req_id is not None:
                send({"jsonrpc": "2.0", "id": req_id, "result": {}})
        elif method == "tools/list":
            send({"jsonrpc": "2.0", "id": req_id, "result": {"tools": list(MCP_SERVER_TOOLS)}})
        elif method == "tools/call":
            worker = threading.Thread(target=handle_call, args=(req_id, params), daemon=True)
            worker.start()
            workers = [w for w in workers if w.is_alive()]
            workers.append(worker)
        elif method == "notifications/cancelled":
            target_id = params.get("requestId")
            with active_lock:
                proc = active_procs.get(target_id)
            if proc is not None and proc.poll() is None:
                threading.Thread(target=_terminate_proc, args=(proc,), daemon=True).start()
        elif req_id is not None:
            send({"jsonrpc": "2.0", "id": req_id, "error": {"code": -32601, "message": f"method not found: {method}"}})

    with active_lock:
        closing = True
        remaining = list(active_procs.values())
    for proc in remaining:
        _terminate_proc(proc)

    for w in workers:
        w.join(timeout=2.0)
    return 0
