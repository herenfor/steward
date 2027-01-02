"""Zero-dependency stdio MCP server exposing Steward to outer coding harnesses.

Runs outside the host agent's per-command shell sandbox (solving network-blocked
sandboxes in Codex and short Bash timeouts in Claude Code / Antigravity / DSH),
streams live step heartbeats via ``notifications/progress``, supports per-call
``notifications/cancelled`` process-group termination, and keeps the exposed
tool surface under ~550 tokens (4 tools total).
"""
from __future__ import annotations

import json
import math
import os
from pathlib import Path
import sys
import threading
import time
from typing import Any, BinaryIO
import uuid

from . import __version__, mcp

SUPPORTED_MCP_VERSIONS = ("2025-06-18", "2025-03-26", "2024-11-05")
DEFAULT_MCP_WAIT_SECONDS = 110
MCP_JOB_SCHEMA = "steward.mcp.job.v1"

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
                "max_steps": {
                    "type": "integer",
                    "description": "Optional total tool-step budget shared across trunk and any --split slices (--max-steps, default 120; e.g. 200-320 for deep 3-4 slice refactors).",
                },
                "wait_seconds": {
                    "type": "integer",
                    "description": "Max seconds to wait in this MCP call before returning a live RUNNING job handle (default 110s, safely under ~3-min host MCP RPC timeouts; continue waiting via steward_manage action='wait').",
                },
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
                "max_steps": {
                    "type": "integer",
                    "description": "Optional per-candidate tool-step budget (--max-steps, default 120).",
                },
                "wait_seconds": {
                    "type": "integer",
                    "description": "Max seconds to wait in this MCP call before returning a live RUNNING job handle (default 110s, safely under ~3-min host MCP RPC timeouts; continue waiting via steward_manage action='wait').",
                },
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
        "description": (
            "Inspect Steward session status/diff, safely undo Steward edits while preserving "
            "user saves, run doctor, or wait/cancel a RUNNING background MCP job."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "action": {"type": "string", "enum": ["status", "diff", "undo", "doctor", "wait", "cancel"]},
                "cwd": {"type": "string", "description": "Absolute workspace directory path (optional for doctor; fallback lookup for wait/cancel)."},
                "session_id": {"type": "string", "description": "Optional target session_id."},
                "job_id": {
                    "type": "string",
                    "description": "Background job_id returned by steward_run/steward_race when state is RUNNING (optional for wait/cancel if cwd is provided).",
                },
                "wait_seconds": {
                    "type": "integer",
                    "description": "Seconds to wait when action='wait' (default 110).",
                },
            },
            "required": ["action"],
        },
    },
)


def _steward_cmd_prefix() -> list[str]:
    root = Path(__file__).resolve().parent.parent
    for candidate in (root / "bin" / "steward", root.parent / "bin" / "steward",
                      root.parent.parent / "bin" / "steward"):
        if candidate.is_file():
            return [sys.executable, str(candidate)]
    return [sys.executable, "-m", "steward"]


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


def _positive_int_arg(value: Any) -> int | None:
    if isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value):
        parsed = int(value)
        if parsed > 0:
            return parsed
    return None


def _parse_wait_seconds(args: dict[str, Any]) -> float:
    raw = args.get("wait_seconds")
    if raw is None or isinstance(raw, bool):
        return float(DEFAULT_MCP_WAIT_SECONDS)
    if isinstance(raw, (int, float)) and math.isfinite(raw):
        return float(max(1, min(1800, int(raw))))
    raise ValueError("wait_seconds must be an integer between 1 and 1800")


def _normalize_cwd(cwd: str) -> str:
    raw = str(cwd or "").strip()
    if not raw:
        return ""
    try:
        return str(Path(raw).expanduser().resolve())
    except OSError:
        return os.path.normpath(os.path.abspath(os.path.expanduser(raw)))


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
        if (timeout_val := _positive_int_arg(args.get("timeout_seconds"))) is not None:
            cmd.extend(["--run-timeout", str(timeout_val)])
        if (max_steps_val := _positive_int_arg(args.get("max_steps"))) is not None:
            cmd.extend(["--max-steps", str(max_steps_val)])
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
        if (max_steps_val := _positive_int_arg(args.get("max_steps"))) is not None:
            cmd.extend(["--max-steps", str(max_steps_val)])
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


def _finalize_parsed_output(
    last_result_json: dict[str, Any] | None,
    last_completed_event: dict[str, Any] | None,
    raw_lines: list[str],
    raw_stderr: str,
    rc: int,
) -> tuple[str, bool]:
    if last_result_json is None and last_completed_event is not None and not raw_lines:
        if last_completed_event.get("mode") == "race":
            last_result_json = {
                "schema": "steward.race.v1",
                "state": last_completed_event.get("state") or ("COMPLETE" if rc == 0 else "FAILED"),
                "session_id": last_completed_event.get("session_id") or "",
                "winner_branch": last_completed_event.get("winner_branch"),
                "steps": last_completed_event.get("steps"),
                "files_changed": last_completed_event.get("files_changed") or [],
            }
        else:
            last_result_json = {
                "schema": "steward.result.v1",
                "state": last_completed_event.get("state") or ("COMPLETE" if rc == 0 else "FAILED"),
                "session_id": last_completed_event.get("session_id") or "",
                "verified": None,
                "files_changed": last_completed_event.get("files_changed") or [],
                "text": "",
            }
    return _format_tool_output(last_result_json, raw_lines, raw_stderr, rc)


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
    job = _ManagedJob(job_id="sync", tool="sync", cwd="", norm_cwd="", argv=argv, expects_jsonl=expects_jsonl, proc=proc)
    if on_progress is not None:
        job._waiters["sync"] = on_progress
    try:
        job.start_readers()
        job.done_event.wait()
    finally:
        unregister_proc(proc)
    return job.format_result()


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


class _ManagedJob:
    """Live background Steward CLI worker managed across windowed MCP calls."""

    def __init__(
        self,
        *,
        job_id: str,
        tool: str,
        cwd: str,
        norm_cwd: str,
        argv: list[str],
        expects_jsonl: bool,
        proc: Any,
    ) -> None:
        self.job_id = job_id
        self.tool = tool
        self.cwd = cwd
        self.norm_cwd = norm_cwd
        self.argv = argv
        self.expects_jsonl = expects_jsonl
        self.proc = proc
        self.started_at = time.monotonic()

        self._lock = threading.Lock()
        self.done_event = threading.Event()
        self.finished = False
        self.cancelled = False
        self.returncode: int | None = None
        self.session_id: str | None = None
        self.latest_progress: str | None = None
        self.progress_count = 0

        self.raw_lines: list[str] = []
        self.stderr_chunks: list[str] = []
        self.last_result_json: dict[str, Any] | None = None
        self.last_completed_event: dict[str, Any] | None = None
        self._waiters: dict[Any, Any] = {}

        self._stderr_thread: threading.Thread | None = None
        self._stdout_thread: threading.Thread | None = None

    def start_readers(self) -> None:
        def _drain_stderr() -> None:
            try:
                assert self.proc.stderr is not None
                total = 0
                for line in self.proc.stderr:
                    if total < 16_384:
                        with self._lock:
                            self.stderr_chunks.append(line)
                        total += len(line)
            except Exception:
                pass
            finally:
                try:
                    if self.proc.stderr is not None:
                        self.proc.stderr.close()
                except Exception:
                    pass

        def _drain_stdout() -> None:
            try:
                assert self.proc.stdout is not None
                for line in self.proc.stdout:
                    clean = line.rstrip("\r\n")
                    if not clean:
                        continue
                    self._handle_stdout_line(clean)
            except Exception:
                pass
            finally:
                rc = self.proc.wait()
                if self._stderr_thread is not None:
                    self._stderr_thread.join(timeout=1.0)
                try:
                    if self.proc.stdout is not None:
                        self.proc.stdout.close()
                except Exception:
                    pass
                with self._lock:
                    self.returncode = rc
                    self.finished = True
                self.done_event.set()

        self._stderr_thread = threading.Thread(target=_drain_stderr, daemon=True)
        self._stdout_thread = threading.Thread(target=_drain_stdout, daemon=True)
        self._stderr_thread.start()
        self._stdout_thread.start()

    def _handle_stdout_line(self, clean: str) -> None:
        if self.expects_jsonl or clean.startswith("{"):
            try:
                obj = json.loads(clean)
            except ValueError:
                with self._lock:
                    self.raw_lines.append(clean)
                return
            if isinstance(obj, dict):
                if obj.get("schema") == "steward.event.v1":
                    sid = obj.get("session_id")
                    msg = _progress_summary(obj)
                    callbacks: list[Any] = []
                    step_num = 0
                    with self._lock:
                        if isinstance(sid, str) and sid.strip():
                            self.session_id = sid.strip()
                        if obj.get("type") == "turn.completed":
                            self.last_completed_event = obj
                        if msg:
                            self.latest_progress = msg
                            self.progress_count += 1
                            step_num = self.progress_count
                            callbacks = list(self._waiters.values())
                    for cb in callbacks:
                        try:
                            cb(step_num, msg)
                        except Exception:
                            pass
                    return
                with self._lock:
                    sid = obj.get("session_id")
                    if isinstance(sid, str) and sid.strip():
                        self.session_id = sid.strip()
                    self.last_result_json = obj
                return
        with self._lock:
            self.raw_lines.append(clean)

    def format_running(self) -> str:
        with self._lock:
            session_id = self.session_id
            latest_progress = self.latest_progress
        elapsed = max(0.0, time.monotonic() - self.started_at)
        payload = {
            "schema": MCP_JOB_SCHEMA,
            "state": "RUNNING",
            "job_id": self.job_id,
            "tool": self.tool,
            "cwd": self.cwd,
            "session_id": session_id,
            "elapsed_seconds": round(elapsed, 1),
            "latest_progress": latest_progress,
            "next_action": (
                f"Steward is still running. Call steward_manage(action='wait', job_id='{self.job_id}') "
                f"to await the next window, or steward_manage(action='cancel', job_id='{self.job_id}') to stop it."
            ),
        }
        return json.dumps(payload, ensure_ascii=False)

    def format_cancelled(self) -> str:
        return json.dumps(
            {
                "schema": MCP_JOB_SCHEMA,
                "state": "CANCELLED",
                "job_id": self.job_id,
            },
            ensure_ascii=False,
        )

    def format_result(self) -> tuple[str, bool]:
        with self._lock:
            last_json = self.last_result_json
            completed = self.last_completed_event
            raw_lines = list(self.raw_lines)
            stderr_text = "".join(self.stderr_chunks)
            rc = self.returncode if self.returncode is not None else 1
        return _finalize_parsed_output(last_json, completed, raw_lines, stderr_text, rc)


class _JobManager:
    """Manages windowed non-killing background jobs inside ``serve_stdio``."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._jobs: dict[str, _ManagedJob] = {}
        self._req_to_job: dict[Any, _ManagedJob] = {}
        self._closing = False

    def _find_active_by_cwd_locked(self, norm_cwd: str) -> _ManagedJob | None:
        if not norm_cwd:
            return None
        for job in reversed(list(self._jobs.values())):
            if job.norm_cwd != norm_cwd:
                continue
            with job._lock:
                active = not job.finished and not job.cancelled
            if active:
                return job
        return None

    def _lookup_job_locked(self, *, job_id: str, cwd: str) -> _ManagedJob | None:
        if job_id:
            return self._jobs.get(job_id)
        norm_cwd = _normalize_cwd(cwd)
        if not norm_cwd:
            return None
        active = self._find_active_by_cwd_locked(norm_cwd)
        if active is not None:
            return active
        for job in reversed(list(self._jobs.values())):
            if job.norm_cwd == norm_cwd:
                return job
        return None

    def run_or_attach(
        self,
        *,
        tool: str,
        cwd: str,
        argv: list[str],
        expects_jsonl: bool,
        req_id: Any,
        on_progress: Any,
        wait_seconds: float,
    ) -> tuple[str, bool]:
        norm_cwd = _normalize_cwd(cwd)
        with self._lock:
            if self._closing:
                return "Error: MCP server is shutting down", True
            job = self._find_active_by_cwd_locked(norm_cwd)
            if job is None:
                if norm_cwd:
                    for stale_id in [jid for jid, j in self._jobs.items() if j.norm_cwd == norm_cwd]:
                        self._jobs.pop(stale_id, None)
                proc = mcp.spawn_peripheral_worker(argv)
                job_id = f"job_{uuid.uuid4().hex[:12]}"
                job = _ManagedJob(
                    job_id=job_id,
                    tool=tool,
                    cwd=cwd,
                    norm_cwd=norm_cwd,
                    argv=argv,
                    expects_jsonl=expects_jsonl,
                    proc=proc,
                )
                self._jobs[job_id] = job
                with job._lock:
                    job._waiters[req_id] = on_progress
                self._req_to_job[req_id] = job
                job.start_readers()
            else:
                with job._lock:
                    job._waiters[req_id] = on_progress
                self._req_to_job[req_id] = job
        return self._wait_attached(job, req_id=req_id, wait_seconds=wait_seconds)

    def wait_job(
        self,
        *,
        job_id: str,
        cwd: str,
        req_id: Any,
        on_progress: Any,
        wait_seconds: float,
    ) -> tuple[str, bool]:
        if not job_id and not cwd:
            raise ValueError("steward_manage action='wait' requires 'job_id' or 'cwd'")
        with self._lock:
            if self._closing:
                return "Error: MCP server is shutting down", True
            job = self._lookup_job_locked(job_id=job_id, cwd=cwd)
            if job is None:
                target = f"job_id={job_id!r}" if job_id else f"cwd={cwd!r}"
                raise ValueError(f"no active or uncollected job found for {target}")
            with job._lock:
                job._waiters[req_id] = on_progress
            self._req_to_job[req_id] = job
        return self._wait_attached(job, req_id=req_id, wait_seconds=wait_seconds)

    def _wait_attached(self, job: _ManagedJob, *, req_id: Any, wait_seconds: float) -> tuple[str, bool]:
        try:
            finished = job.done_event.wait(timeout=wait_seconds)
            if not finished:
                with job._lock:
                    was_cancelled = job.cancelled
                if was_cancelled:
                    job.done_event.wait(timeout=2.5)
                    return job.format_cancelled(), True
                return job.format_running(), False

            with job._lock:
                was_cancelled = job.cancelled
            if was_cancelled:
                return job.format_cancelled(), True

            with self._lock:
                if self._jobs.get(job.job_id) is job:
                    self._jobs.pop(job.job_id, None)
            return job.format_result()
        finally:
            with self._lock:
                if self._req_to_job.get(req_id) is job:
                    self._req_to_job.pop(req_id, None)
                with job._lock:
                    job._waiters.pop(req_id, None)

    def cancel_job(self, *, job_id: str, cwd: str) -> tuple[str, bool]:
        if not job_id and not cwd:
            raise ValueError("steward_manage action='cancel' requires 'job_id' or 'cwd'")
        with self._lock:
            job = self._lookup_job_locked(job_id=job_id, cwd=cwd)
            if job is None:
                target = f"job_id={job_id!r}" if job_id else f"cwd={cwd!r}"
                raise ValueError(f"no active or uncollected job found for {target}")
            self._jobs.pop(job.job_id, None)
            with job._lock:
                job.cancelled = True
        _terminate_proc(job.proc)
        job.done_event.wait(timeout=2.0)
        return job.format_cancelled(), False

    def cancel_request(self, req_id: Any) -> bool:
        with self._lock:
            job = self._req_to_job.get(req_id)
            if job is None:
                return False
            self._jobs.pop(job.job_id, None)
            with job._lock:
                job.cancelled = True
        threading.Thread(target=_terminate_proc, args=(job.proc,), daemon=True).start()
        return True

    def shutdown(self) -> None:
        with self._lock:
            self._closing = True
            seen: dict[str, _ManagedJob] = dict(self._jobs)
            for job in self._req_to_job.values():
                seen.setdefault(job.job_id, job)
            self._jobs.clear()
            jobs = list(seen.values())
            for job in jobs:
                with job._lock:
                    job.cancelled = True
        for job in jobs:
            _terminate_proc(job.proc)
        for job in jobs:
            job.done_event.wait(timeout=1.5)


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
    job_manager = _JobManager()
    use_job_manager = executor is _execute_tool_subprocess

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
            if tool_name == "steward_manage" and str(arguments.get("action") or "").strip() in {"wait", "cancel"}:
                action = str(arguments.get("action") or "").strip()
                job_id = str(arguments.get("job_id") or "").strip()
                cwd = str(arguments.get("cwd") or "").strip()
                if action == "wait":
                    wait_seconds = _parse_wait_seconds(arguments)
                    text, is_error = job_manager.wait_job(
                        job_id=job_id,
                        cwd=cwd,
                        req_id=req_id,
                        on_progress=emit_progress,
                        wait_seconds=wait_seconds,
                    )
                else:
                    text, is_error = job_manager.cancel_job(job_id=job_id, cwd=cwd)
            elif use_job_manager and tool_name in {"steward_run", "steward_race"}:
                argv, expects_jsonl = _build_cli_argv(tool_name, arguments)
                wait_seconds = _parse_wait_seconds(arguments)
                cwd = str(arguments.get("cwd") or "").strip()
                text, is_error = job_manager.run_or_attach(
                    tool=tool_name,
                    cwd=cwd,
                    argv=argv,
                    expects_jsonl=expects_jsonl,
                    req_id=req_id,
                    on_progress=emit_progress,
                    wait_seconds=wait_seconds,
                )
            else:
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

    try:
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
                job_manager.cancel_request(target_id)
            elif req_id is not None:
                send({"jsonrpc": "2.0", "id": req_id, "error": {"code": -32601, "message": f"method not found: {method}"}})
    finally:
        with active_lock:
            closing = True
            remaining = list(active_procs.values())
        for proc in remaining:
            _terminate_proc(proc)
        job_manager.shutdown()
        for w in workers:
            w.join(timeout=2.0)
    return 0
