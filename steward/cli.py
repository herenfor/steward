"""Standard-library CLI for Steward: config, run, replay, review and sessions."""
from __future__ import annotations

import argparse
import asyncio
import builtins
import codecs
import getpass
import json
import math
import os
import platform
import select
import shutil
import signal
import sys
import tempfile
import threading
import time
import unicodedata
from collections.abc import Callable
from functools import partial
from pathlib import Path
from urllib.parse import urlsplit

try:
    import termios
    import tty
except ImportError:  # Non-POSIX terminals use the line prompts.
    termios = tty = None

from . import __version__, _platform

# Keep the unsupported-platform path stdlib-only.  Several normal imports below
# transitively require fcntl and POSIX open flags, so they must not run before
# the capability preflight has had a chance to produce a useful diagnosis.
_PLATFORM = _platform.preflight()
if _PLATFORM["ok"]:
    import fcntl

    from agent_runtime.batch import BatchRunner

    from . import (
        acp, auth, budget, config, connect as connect_mod, gc, loop, mcp, mcp_server, overlay, packs, reap, session,
        skills, telemetry as telemetry_mod, trace,
    )
    from .bridge import bridge_version, resolve_binary
    from .config import _mount_filesystem, filesystem_type as _state_filesystem
    from .dag import Store
    from .llm import Telemetry
    from .paths import VALID_PERMISSIONS, normalise_permissions
    from .session import (
        _LeaseHeartbeat, last_user_task as _last_user_task, mark_running_incomplete as _mark_running_incomplete,
        reconcile_session_liveness as _reconcile_session_liveness, status_payload as _status_payload,
        undo_in_store as _undo_in_store,
    )
    from .tools import Tools
else:
    fcntl = None

_TEXT_PREVIEW = 160
_BUILTIN_INPUT = builtins.input


class _SigtermInterrupt(KeyboardInterrupt):
    pass


class _SigtermHandler:
    def __init__(self) -> None:
        self.task: asyncio.Task | None = None
        self.requested = False

    def __call__(self, _signum=None, _frame=None) -> None:
        if self.requested:
            return
        self.requested = True
        if self.task is None:
            raise _SigtermInterrupt
        # Wake the selector and let the top-level coroutine cancel its children.
        self.task.get_loop().call_soon_threadsafe(self.task.cancel)


def _run_async(coro):
    handler = signal.getsignal(signal.SIGTERM)
    if (threading.current_thread() is not threading.main_thread()
            or not isinstance(handler, _SigtermHandler)):
        return asyncio.run(coro)

    async def run():
        ev_loop = asyncio.get_running_loop()
        handler.task = asyncio.current_task()
        registered = False
        try:
            try:
                ev_loop.add_signal_handler(signal.SIGTERM, handler)
                registered = True
            except NotImplementedError:
                pass
            return await coro
        finally:
            handler.task = None
            if registered:
                ev_loop.remove_signal_handler(signal.SIGTERM)
                signal.signal(signal.SIGTERM, handler)

    try:
        result = asyncio.run(run())
    except asyncio.CancelledError as exc:
        if handler.requested:
            interrupted = _SigtermInterrupt()
            for note in getattr(exc, "__notes__", ()):
                interrupted.add_note(note)
            raise interrupted from None
        raise
    if handler.requested:
        raise _SigtermInterrupt
    return result


def _interrupt_exit_code(exc: KeyboardInterrupt) -> int:
    return 128 + (signal.SIGTERM if isinstance(exc, _SigtermInterrupt) else signal.SIGINT)


def _make_model(resolved: dict, telemetry: Telemetry):
    return session.make_model(resolved, telemetry)


def _resolved_for_run(args) -> dict:
    cfg = config.load_config()
    return config.resolve_profile(
        cfg, args.profile,
        {key: getattr(args, key, None) for key in (
            "base_url", "api", "service_tier", "api_key", "model", "effort", "max_tokens",
            "fold_tokens", "soft_fold_tokens", *config.TIMEOUT_FIELDS,
            "verification_commands", "permissions",
        )},
    ) | {'explicit_split': args.split, 'explicit_probe': args.probe, 'max_worldlines': args.max_worldlines,
         'review_max_steps': args.review_max_steps, 'review_effort': args.review_effort,
         'mcp_servers': mcp.select_cli_servers(cfg, include=getattr(args, 'mcp_servers', None),
                                               no_mcp=getattr(args, 'no_mcp', False)),
         'no_mcp': bool(getattr(args, 'no_mcp', False))}


def _budget_from_args(args) -> budget.TurnBudget | None:
    raw = {
        key: val for key, attr in (
            ("maxWallMs", "max_wall_ms"),
            ("maxInputTokens", "max_input_tokens"),
            ("maxTotalTokens", "max_total_tokens"),
            ("maxModelCalls", "max_model_calls"),
        ) if (val := getattr(args, attr, None)) is not None
    }
    return budget.parse_budget(raw) if raw else None


def _cwd(args) -> Path:
    return Path(args.cwd or os.getcwd()).expanduser().resolve()


def _open_session(args, resolved):
    root = config.store_dir()
    cwd = _cwd(args)
    if args.session and not args.cwd and (found := session.find_session_entry(args.session, root)):
        cwd = found[0]
    policy, checks = packs.resolve_execution_policy(
        workspace=cwd, store_root=root, explicit_skills=args.skills, no_skills=args.no_skills,
        explicit_read_dirs=args.read_dirs or (), explicit_packs=args.packs or (),
        explicit_write_dirs=args.write_dirs or (), ambient_write_dirs=resolved["write_dirs"],
        ambient_read_dirs=resolved["read_dirs"], ambient_packs=resolved["packs"])
    packs.apply_pack_checks(resolved, checks)
    has_mcp = bool(resolved.get("mcp_servers") or (policy.tool_packs and not resolved.get("no_mcp")))
    handle = session.open_session(cwd=cwd, session_id=args.session, continue_session=args.continue_, policy=policy,
                                  explicit_cwd=args.cwd, no_guide=args.no_guide, store_root=root,
                                  extra_system_notes=(mcp.MCP_NOTE,) if has_mcp else ())
    return handle, checks


def _open_existing(args, *, read_only=False) -> session.SessionHandle | None:
    try:
        return session.open_existing(cwd=_cwd(args), session_id=args.session, explicit_cwd=args.cwd, read_only=read_only)
    except Exception as exc:
        print(f"steward: {exc}", file=sys.stderr)
        return None


def _event_text(event: dict) -> str:
    if event.get("candidate") is not None:
        prefix = f"[c{event['candidate']}] "
    elif event.get("stage") == "recon":
        prefix = "[recon] "
    else:
        prefix = ""
    kind = event.get("type", "event")
    if kind == "recon.started":
        return f"[recon max_steps={event.get('max_steps')}]"
    if kind == "recon.completed":
        return (f"[recon completed steps={event.get('steps')} "
                f"fork={str(event.get('fork_node', ''))[:10]}]")
    if kind == "step.started":
        return f"{prefix}[step {event.get('step')}]"
    if kind == "step.heartbeat":
        phase = event.get("phase", "waiting")
        chars = event.get("stream_chars", 0)
        elapsed_s = (event.get("elapsed_ms") or 0.0) / 1000.0
        return f"{prefix}  ⋯ [step {event.get('step')} · {phase} {chars} chars ({elapsed_s:.1f}s)]"
    if kind == "tool.started":
        arguments = json.dumps(event.get("arguments"), ensure_ascii=False)
        return f"{prefix}  -> {event.get('name')} {arguments[:_TEXT_PREVIEW]}"
    if kind == "tool.heartbeat":
        return f"{prefix}  ⋯ [{', '.join(event['tools'])} ({event['elapsed_ms'] / 1000:.1f}s)]"
    if kind == "tool.finished":
        preview = str(event.get("preview", "")).splitlines()
        first = preview[0] if preview else ""
        return f"{prefix}  <- {event.get('name')} {first[:_TEXT_PREVIEW]}"
    if kind == "step.committed":
        return (f"{prefix}  [committed {str(event.get('node_id', ''))[:10]} "
                f"tree={str(event.get('tree_id', ''))[:10]} folded={event.get('folded')}]")
    return prefix + json.dumps(event, ensure_ascii=False)


_MARK_GRID = (
    ".##.A",
    "####.",
    "#E#E#",
    "#####",
    "#...#",
)
_MASCOT_GRID = (
    "...LLLLL....",
    "..LLLLLLL...",
    ".....SS.LLL.",
    "....SS......",
    "..BBBBBBBB..",
    ".BBBBBBBBBB.",
    "BBBBEBBEBBBB",
    "BBBBEBBEBBBB",
    ".BBBBBBBBBB.",
    "..BBBBBBBB..",
    "..BB....BB..",
    "..BB....BB..",
)
_PIXEL_RGB: dict[str, tuple[int, int, int]] = {
    "#": (243, 213, 192),
    "B": (243, 213, 192),
    "A": (187, 217, 181),
    "L": (187, 217, 181),
    "S": (196, 154, 126),
    "E": (45, 37, 32),
}


def _render_pixel_rows(grid: tuple[str, ...], *, color: bool) -> list[str]:
    rows = (*grid, "." * len(grid[0])) if len(grid) % 2 else grid
    out: list[str] = []
    for y in range(0, len(rows), 2):
        top_row, bot_row = rows[y], rows[y + 1]
        cells: list[str] = []
        for top_ch, bot_ch in zip(top_row, bot_row):
            if not color:
                t_on = top_ch not in {".", "E"}
                b_on = bot_ch not in {".", "E"}
                cells.append("█" if (t_on and b_on) else ("▀" if t_on else ("▄" if b_on else " ")))
                continue
            tc = _PIXEL_RGB.get(top_ch)
            bc = _PIXEL_RGB.get(bot_ch)
            if tc is None and bc is None:
                cells.append(" ")
            elif tc == bc and tc is not None:
                cells.append(f"\x1b[38;2;{tc[0]};{tc[1]};{tc[2]}m█\x1b[0m")
            elif tc is not None and bc is None:
                cells.append(f"\x1b[38;2;{tc[0]};{tc[1]};{tc[2]}m▀\x1b[0m")
            elif bc is not None and tc is None:
                cells.append(f"\x1b[38;2;{bc[0]};{bc[1]};{bc[2]}m▄\x1b[0m")
            elif tc is not None and bc is not None:
                cells.append(
                    f"\x1b[38;2;{tc[0]};{tc[1]};{tc[2]};48;2;{bc[0]};{bc[1]};{bc[2]}m▀\x1b[0m"
                )
        out.append("".join(cells))
    return out


def _render_pixel_banner(
    grid: tuple[str, ...], side_lines: dict[int, str], *, color: bool, indent: str = " "
) -> str:
    rows = _render_pixel_rows(grid, color=color)
    return "\n".join(
        f"{indent}{row}  {side_lines[idx]}" if idx in side_lines else f"{indent}{row}".rstrip()
        for idx, row in enumerate(rows)
    )


def _progress_enabled(args) -> bool:
    if getattr(args, "output", "text") != "text":
        return False
    disabled = os.environ.get("STEWARD_NO_PROGRESS", "").strip().lower()
    if disabled in {"1", "true", "yes"}:
        return False
    isatty = getattr(sys.stderr, "isatty", None)
    return bool(callable(isatty) and isatty())


class _TTYProgress:
    """Thread-safe transient stderr heartbeat; silent off-TTY and in JSON modes."""

    def __init__(self, *, enabled: bool, min_interval: float = 0.12,
                 tick_interval: float = 0.5) -> None:
        self.enabled = enabled
        self._min_interval = min_interval
        self._tick_interval = tick_interval
        self._lock = threading.Lock()
        self._dirty = False
        self._waiting = False
        self._step = 0
        self._step_started = time.monotonic()
        self._reasoning_chars = 0
        self._text_chars = 0
        self._last_kind = ""
        self._last_draw = 0.0
        self._stop_event = threading.Event()
        self._ticker: threading.Thread | None = None

    def _clear_locked(self) -> None:
        if self._dirty:
            sys.stderr.write("\r\x1b[2K")
            sys.stderr.flush()
            self._dirty = False

    def _ensure_ticker_locked(self) -> None:
        if not self.enabled or self._ticker is not None:
            return
        self._stop_event.clear()
        self._ticker = threading.Thread(
            target=self._tick_loop, name="steward-tty-heartbeat", daemon=True)
        self._ticker.start()

    def _tick_loop(self) -> None:
        while not self._stop_event.wait(self._tick_interval):
            with self._lock:
                if not self.enabled or not self._waiting:
                    continue
                if self._reasoning_chars > 0 or self._text_chars > 0:
                    continue
                elapsed = max(0.0, time.monotonic() - self._step_started)
                step_label = f"step {self._step}" if self._step else "step 1"
                status = f"  ⋯ {step_label} · waiting for model ({elapsed:.1f}s)"
                sys.stderr.write(f"\r\x1b[2K{status}")
                sys.stderr.flush()
                self._dirty = True
                self._last_draw = time.monotonic()

    def clear(self) -> None:
        if not self.enabled:
            return
        with self._lock:
            self._waiting = False
            self._clear_locked()
            ticker = self._ticker
            self._ticker = None
            if ticker is not None:
                self._stop_event.set()
        if ticker is not None and ticker is not threading.current_thread():
            ticker.join(timeout=1.0)

    def emit_event(self, event: dict, line: str) -> None:
        with self._lock:
            if self.enabled:
                self._clear_locked()
                kind = event.get("type")
                if kind == "step.started":
                    step_no = event.get("step")
                    self._step = int(step_no) if isinstance(step_no, int) else self._step + 1
                    self._step_started = time.monotonic()
                    self._reasoning_chars = 0
                    self._text_chars = 0
                    self._last_kind = ""
                    self._last_draw = 0.0
                    self._waiting = True
                    self._ensure_ticker_locked()
                elif kind == "step.heartbeat":
                    phase = event.get("phase", "waiting")
                    chars = event.get("stream_chars", 0)
                    elapsed_s = (event.get("elapsed_ms") or 0.0) / 1000.0
                    step_label = f"step {event.get('step') or self._step or 1}"
                    status = f"  ⋯ {step_label} · {phase} {chars:,} chars ({elapsed_s:.1f}s)"
                    sys.stderr.write(f"\r\x1b[2K{status}")
                    sys.stderr.flush()
                    self._dirty = True
                    self._last_draw = time.monotonic()
                    return
                elif kind in {"tool.started", "step.committed", "turn.completed", "review.finished"}:
                    self._waiting = False
            print(line, file=sys.stderr, flush=True)

    def on_delta(self, kind: str, chunk: str) -> None:
        if not self.enabled or not chunk:
            return
        with self._lock:
            if kind == "reasoning":
                self._reasoning_chars += len(chunk)
                self._last_kind = "reasoning"
            elif kind == "text":
                self._text_chars += len(chunk)
                self._last_kind = "text"
            else:
                return
            now = time.monotonic()
            if self._dirty and (now - self._last_draw) < self._min_interval:
                return
            elapsed = max(0.0, now - self._step_started)
            step_label = f"step {self._step}" if self._step else "step 1"
            if self._last_kind == "reasoning":
                status = (f"  ⋯ {step_label} · thinking "
                          f"{self._reasoning_chars:,} chars ({elapsed:.1f}s)")
            else:
                status = (f"  ⋯ {step_label} · streaming reply "
                          f"{self._text_chars:,} chars ({elapsed:.1f}s)")
            sys.stderr.write(f"\r\x1b[2K{status}")
            sys.stderr.flush()
            self._dirty = True
            self._last_draw = now


def _attach_progress(client, progress: _TTYProgress) -> Callable[[], None]:
    if progress.enabled and hasattr(client, "on_delta"):
        client.on_delta = progress.on_delta
    return progress.clear


def _make_sink(args, progress: _TTYProgress | None = None):
    output = getattr(args, "output", "text")

    def sink(event: dict) -> None:
        event.setdefault("ts_ms", int(time.time() * 1000))
        if output == "jsonl":
            row = {"schema": "steward.event.v1", **event}
            print(json.dumps(row, ensure_ascii=False), flush=True)
        elif output == "text":
            line = _event_text(event)
            if progress is not None:
                progress.emit_event(event, line)
            else:
                print(line, file=sys.stderr, flush=True)

    return sink


def _resolve_prompt(args, command_name: str) -> tuple[str | None, int]:
    positional = getattr(args, "prompt", None)
    option = getattr(args, "prompt_option", None)
    if positional is not None and option is not None and positional != option:
        print(f"{command_name}: positional prompt and --prompt differ", file=sys.stderr)
        return None, 2
    prompt = option if option is not None else positional
    if prompt is None and not sys.stdin.isatty():
        prompt = sys.stdin.read().strip()
    if not isinstance(prompt, str) or not prompt.strip():
        print(f"{command_name} requires a prompt (argument, -p, or stdin)", file=sys.stderr)
        return None, 2
    return prompt, 0


def _cli_tools_factory(permissions):
    if permissions != 'read-only-exec' or not (sys.stdin.isatty() and sys.stderr.isatty()):
        return None

    # Keep concurrent candidates from sharing an answer. Never read approvals from a pipe.
    lock = asyncio.Lock()

    async def authorize(task_id, call, request):
        if call.name == 'bash':
            question = f"Allow bash to run {call.arguments.get('command')!r} once? [y/N] "
        elif request is not None:
            question = f"Allow {request.title} once? [y/N] "
        else:
            return False
        async with lock:
            print(question, file=sys.stderr, end='', flush=True)
            loop = asyncio.get_running_loop()
            ready = asyncio.Event()
            loop.add_reader(sys.stdin, ready.set)
            try:
                await ready.wait()
                return sys.stdin.readline().strip().lower() in ('y', 'yes')
            finally:
                loop.remove_reader(sys.stdin)

    return partial(Tools, authorizer=authorize)


def _cmd_run(args) -> int:
    prompt, code = _resolve_prompt(args, "steward run")
    if prompt is None:
        return code
    return _run_command(args, prompt, session.run_turn, review=args.review, new_turn=args.new_turn)


def _cmd_race(args) -> int:
    prompt, code = _resolve_prompt(args, "steward race")
    if prompt is None:
        return code
    try:
        strategies = session.resolve_race_strategies(args.candidates, args.strategies)
    except ValueError as exc:
        print(str(exc), file=sys.stderr)
        return 2
    recon_steps = args.recon_steps
    if recon_steps is None:
        recon_steps = 6 if args.recon else 0
    elif recon_steps < 0:
        print("steward race: --recon-steps must be an integer >= 0", file=sys.stderr)
        return 2
    return _run_command(args, prompt, session.run_race, strategies=strategies,
                        recon_steps=recon_steps, share_deps=not args.no_share_deps)


def _run_command(args, prompt, run, **options) -> int:
    try:
        resolved = _resolved_for_run(args)
        handle, _ = _open_session(args, resolved)
    except Exception as exc:
        print(f"steward: {exc}", file=sys.stderr)
        return 1
    initial_branch_id = handle.branch_id
    is_race = args.command == "race"
    progress = _TTYProgress(enabled=_progress_enabled(args))
    sigterm = signal.getsignal(signal.SIGTERM)

    def interrupted_reason(exc: BaseException) -> str:
        if isinstance(exc, _SigtermInterrupt) or (
                isinstance(sigterm, _SigtermHandler) and sigterm.requested):
            return "SIGTERM"
        return "KeyboardInterrupt"

    with handle:
        try:
            try:
                with budget.budget_scope(_budget_from_args(args)):
                    outcome = _run_async(run(
                        handle, prompt, resolved, **options, policy=handle.policy, max_steps=args.max_steps,
                        tools_factory=_cli_tools_factory(resolved['permissions']),
                        on_event=_make_sink(args, progress), model_factory=_make_model,
                        attach_client=lambda client: _attach_progress(client, progress),
                        interrupted_reason=interrupted_reason,
                    ))
            finally:
                progress.clear()
        except KeyboardInterrupt as exc:
            for note in getattr(exc, "__notes__", ()):
                print(f"steward: {note}", file=sys.stderr)
            if is_race and handle.entry.get("branch_id") != initial_branch_id:
                print(f"steward: interrupted after applying winner {handle.entry['branch_id']}", file=sys.stderr)
            else:
                print(f'steward: interrupted; session {handle.session_id} saved as INCOMPLETE '
                      '(resume with: steward -c -p "...")', file=sys.stderr)
            return _interrupt_exit_code(exc)
        except Exception as exc:
            print(f"steward: {type(exc).__name__}: {exc}", file=sys.stderr)
            for note in getattr(exc, "__notes__", ()):
                print(f"steward: {note}", file=sys.stderr)
            return 1
        if is_race:
            if args.output == "text":
                print(f"steward race: winner={outcome.winner_branch or 'none'} "
                      f"state={outcome.state} verification={outcome.verification} "
                      f"candidates={len(options['strategies'])} files_changed={len(outcome.files_changed)}",
                      file=sys.stderr)
                if outcome.error:
                    print(f"steward: {outcome.error}", file=sys.stderr)
            text = outcome.text
            complete = outcome.materialized and outcome.state == "COMPLETE"
        else:
            if outcome.result.error:
                print(f"steward: run failed: {outcome.result.error}", file=sys.stderr)
            _review_notice(outcome.result.review)
            text = outcome.result.text
            review = outcome.result.review
            complete = outcome.result.state == "COMPLETE" and not (review and review.verdict == "ERROR")
        if args.output == "json":
            print(json.dumps(outcome.payload, ensure_ascii=False))
        elif args.output == "text" and text:
            print(text)
        return 0 if complete else 1


def _oauth_status(key, resource=None):
    try:
        return auth.auth_status(key, resource=resource)
    except (auth.AuthError, OSError):
        return "none"  # Diagnostics must not print vault contents or parse errors.


def _profile_oauth_status(name, profile):
    oauth = profile.get("oauth")
    return "none" if oauth is None else _oauth_status(oauth.get("credential_key", auth.profile_key(name)),
                                                     oauth.get("resource") or profile.get("base_url") or None)


def _mcp_summary(cfg):
    rows = []
    for name, spec in mcp.validate_servers(cfg.get("mcp_servers", {})).items():
        http = spec["transport"] == "http"
        target = urlsplit(spec["url"])._replace(query="").geturl() if http else spec["command"]
        rows.append(dict(name=name, transport=spec["transport"], enabled=spec["enabled"], target=target,
                         auth_status=_oauth_status(auth.mcp_key(name), spec["url"]) if http else "none",
                         header_names=sorted(spec.get("headers", {})), env_keys=sorted(spec.get("env", {}))))
    return rows


def _print_mcp(rows):
    for row in rows:
        name, transport, target = (row[key] for key in ("name", "transport", "target"))
        state = "enabled" if row["enabled"] else "disabled"
        headers = ", ".join(row["header_names"]) or "-"
        env = ", ".join(row["env_keys"]) or "-"
        print(f"{name}: {transport} {target} ({state}, oauth: {row['auth_status']}, headers: {headers}, env: {env})")


def _mcp_pairs(values, separator, option):
    pairs = {}
    for item in values:
        key, sep, value = item.partition(separator)
        if not sep or not key.strip():
            raise ValueError(f"invalid {option} assignment")
        pairs[key.strip()] = value.strip() if separator == ":" else value
    return pairs


def _cmd_skill(args):
    cfg = config.load_config()
    action = args.skill_action
    if action == 'list':
        rows = [s.summary() for s in skills.discover_skills(cfg, cwd=args.cwd, discover_external=args.discover_external)]
        if args.output == 'json':
            print(json.dumps(dict(schema=skills.SKILL_SCHEMA, skills=rows), ensure_ascii=False))
        elif not rows:
            print('No skills found.')
        else:
            for row in rows:
                state = 'invalid' if not row['valid'] else 'enabled' if row['enabled'] else 'disabled'
                print(f"{row['name']} ({row['scope']}, {state}): {row['description']} [{row['path']}]")
        return 0
    entries = cfg.setdefault('skills', {})
    name = args.name
    if action == 'add':
        skill = skills.load_skill(args.dir_path)
        if not skill.valid:
            raise ValueError(f'invalid SKILL.md in {args.dir_path}')
        name = skill.name if name is None else name
        if name in entries:
            raise ValueError(f'skill already registered: {name}')
        entries[name] = dict(path=str(skill.path), enabled=not args.disabled)
    elif action == 'remove':
        if entries.pop(name, None) is None:
            raise ValueError(f'unknown registered skill: {name}')
    else:
        if name not in entries:
            skill = next((s for s in skills.discover_skills(cfg) if s.scope == 'global' and not s.registered
                          and name in (s.name, s.path.name)), None)
            if not skill:
                raise ValueError(f'unknown skill: {name}')
            entries[name] = dict(path=str(skill.path))
        entries[name]['enabled'] = action == 'enable'
    config.save_config(cfg)
    return 0


def _cmd_mcp(args):
    cfg = config.load_config()
    action = args.mcp_action
    if action == "list":
        rows = _mcp_summary(cfg)
        if args.output == "json":
            print(json.dumps({"schema": mcp.MCP_SCHEMA, "servers": rows}, ensure_ascii=False))
        elif rows:
            _print_mcp(rows)
        else:
            print("No MCP servers configured.")
        return 0
    name = args.name
    servers = cfg.setdefault("mcp_servers", {})
    if action == "add":
        if name in servers:
            raise ValueError(f"MCP server already exists: {name}")
        spec = dict(enabled=not args.disabled)
        if args.url is not None:
            oauth = {k: v for k, v in (("client_id", args.client_id), ("scopes", args.scope), ("issuer", args.issuer))
                     if v is not None}
            spec.update(transport="http", url=args.url, headers=_mcp_pairs(args.header, ":", "--header"))
            if oauth:
                spec["oauth"] = oauth
        else:
            spec.update(transport="stdio", command=args.mcp_argv[0], args=args.mcp_argv[1:],
                        env=_mcp_pairs(args.env, "=", "--env"))
        servers[name] = mcp.validate_server(name, spec)
    elif name not in servers:
        raise ValueError(f"unknown MCP server: {name}")
    elif action == "login":
        spec = mcp.validate_server(name, servers[name])
        if spec["transport"] != "http":
            raise ValueError("OAuth login requires an HTTP MCP server")
        auth.login_oauth(auth.mcp_key(name), spec["url"], oauth=spec.get("oauth"), client_id=args.client_id,
                         scopes=args.scope, no_browser=args.no_browser, device_code=args.device)
        print(f"Authenticated MCP server {name}.")
        return 0
    elif action == "logout":
        auth.logout(auth.mcp_key(name))
        print(f"Logged out of MCP server {name}.")
        return 0
    elif action == "remove":
        del servers[name]
        auth.delete_entry(auth.mcp_key(name))
    else:
        servers[name]["enabled"] = action == "enable"
    config.save_config(cfg)
    return 0


def _print_config(cfg: dict) -> None:
    def mounts(section, indent=""):
        for key in config.MOUNT_FIELDS:
            if key in section:
                print(f"{indent}{key}: {json.dumps(section[key], ensure_ascii=False)}")

    print(f"config: {config.config_path()}")
    print(f"default_profile: {cfg.get('default_profile', 'default')}")
    tel_on, tel_src = telemetry_mod.resolve_status(cfg)
    print(f"telemetry: {'on' if tel_on else 'off'} (source={tel_src}, local-only)")
    for key in config.TIMEOUT_FIELDS:
        if cfg.get(key) is not None:
            print(f"{key}: {cfg[key]}")
    mounts(cfg)
    for name, profile in sorted((cfg.get("profiles") or {}).items()):
        if not isinstance(profile, dict):
            continue
        print(f"[{name}]")
        mounts(profile, "  ")
        print(f"  base_url: {profile.get('base_url', '')}")
        if profile.get("api"):
            print(f"  api: {profile['api']}")
        print(f"  model: {profile.get('model', '')}")
        if profile.get("permissions"):
            print(f"  permissions: {profile['permissions']}")
        if profile.get("service_tier"):
            print(f"  service_tier: {profile['service_tier']}")
        for key in ("max_tokens", "fold_tokens", "soft_fold_tokens", *config.TIMEOUT_FIELDS):
            if profile.get(key) is not None:
                print(f"  {key}: {profile[key]}")
        print(f"  reasoning_effort: {profile.get('reasoning_effort')}")
        if "reasoning_efforts" in profile:
            print(f"  reasoning_efforts: {', '.join(config.normalise_efforts(profile['reasoning_efforts'])) or '[]'}")
        if profile.get("models"):
            print("  models:")
            for mid, entry in profile["models"].items():
                print(f"    {_model_line(mid, profile, {})}")
                for field in ("api", "service_tier", "max_tokens", "fold_tokens", "soft_fold_tokens", "reasoning_effort",
                              *config.TIMEOUT_FIELDS):
                    if field in entry:
                        print(f"      {field}: {entry[field]}")
        print(f"  api_key: {config.mask_api_key(profile.get('api_key'))}")
        if profile.get("oauth") is not None:
            print(f"  oauth: {_profile_oauth_status(name, profile)}")
    if cfg.get("mcp_servers"):
        print("mcp_servers:")
        _print_mcp(_mcp_summary(cfg))


def _model_line(mid: str, profile: dict, remote: dict, pad=0, badge_width=0) -> str:
    api = remote.get(mid)
    badge = f" [{api}]" if api in {"responses", "anthropic", "gemini"} else ""
    efforts = ", ".join(config.model_efforts(mid, profile)) or "[]"
    return f"{mid}{' ' * pad}{badge:<{badge_width}}  efforts: {efforts}"


def _selected_models(profile: dict, ids, remote: dict) -> dict:
    existing = config.profile_models(profile)
    models = {}
    for mid in ids:
        entry = dict(existing.get(mid, {}))
        api = remote.get(mid)
        if not profile.get("api") and api in {"responses", "anthropic", "gemini"}:
            entry.setdefault("api", api)
        models[mid] = entry
    return models


def _model_choices(profile, remote):
    selected = set(profile.get("models") or ([profile["model"]] if profile.get("model") else []))
    return sorted(remote.keys() | selected), selected


def _checklist(profile: dict, remote: dict) -> list[str] | None:
    ids, selected = _model_choices(profile, remote)
    query = ""
    while ids:
        visible = [mid for mid in ids if query in mid.lower()]
        for i, mid in enumerate(visible, 1):
            print(f"{i}. [{'x' if mid in selected else ' '}] {_model_line(mid, profile, remote)}")
        if not visible:
            print("(no matches)")
        cmd = input("Toggle (1,3-5), all/none, /filter, done or q: ").strip().lower()
        if cmd in ("", "done"):
            break
        if cmd == "q":
            return None
        if cmd.startswith("/"):
            query = cmd[1:]
        elif cmd in ("a", "all"):
            selected.update(visible)
        elif cmd in ("n", "none"):
            selected.difference_update(visible)
        else:
            toggled = set()
            try:
                for span in cmd.split(","):
                    first, _, last = span.partition("-")
                    start, end = int(first), int(last or first)
                    if not 1 <= start <= end <= len(visible):
                        raise ValueError
                    toggled.update(visible[start - 1:end])
            except ValueError:
                print("Enter numbers from the displayed list.")
            else:
                selected ^= toggled
    return [mid for mid in ids if mid in selected]


def _can_raw_tty() -> bool:
    if (termios is None or tty is None or builtins.input is not _BUILTIN_INPUT
            or not sys.stdin.isatty() or not sys.stdout.isatty()):
        return False
    try:
        termios.tcgetattr(sys.stdin.fileno())
    except (AttributeError, OSError, ValueError, termios.error):
        return False
    return True


_KEYS = {b"\x1b[A": "UP", b"\x1bOA": "UP", b"\x1b[B": "DOWN", b"\x1bOB": "DOWN",
         b"\x1b[5~": "PGUP", b"\x1b[6~": "PGDN", b"\x1b": "ESC", b"\r": "ENTER", b"\n": "ENTER",
         b" ": "SPACE", b"\x7f": "BACKSPACE", b"\x08": "BACKSPACE", b"\x03": "CTRL_C", b"": "CTRL_C"}


def _read_key(fd):
    data = os.read(fd, 1)
    if data == b"\x1b":
        # A lone Escape has no terminator. Never read past a complete sequence.
        while any(seq != data and seq.startswith(data) for seq in _KEYS):
            if not select.select([fd], [], [], 0.03)[0] or not (byte := os.read(fd, 1)):
                break
            data += byte
    if data in _KEYS:
        return _KEYS[data]
    decoder = codecs.getincrementaldecoder(sys.stdin.encoding or "utf-8")(errors="replace")
    char = decoder.decode(data)
    while not char:
        byte = os.read(fd, 1)
        char = decoder.decode(byte, final=not byte)
        if not byte:
            break
    if char.isprintable():
        return ("CHAR", char)


def _cell_width(ch):
    return 0 if unicodedata.combining(ch) else 1 + (unicodedata.east_asian_width(ch) in ("W", "F"))


def _clip(text, width):
    chars = []
    for ch in text:
        ch = ch if ch.isprintable() else "?"  # Model IDs are remote data, not terminal commands.
        width -= _cell_width(ch)
        if width < 0:
            break
        chars.append(ch)
    return "".join(chars)


class _Picker:
    def __init__(self, title, items, *, multi=False, selected=(), default=None, labels=None):
        self.title, self.items, self.multi = title, list(items), multi
        self.labels = labels or {}
        self.selected = set(selected)
        self.cursor = self.items.index(default) if default in self.items else 0
        self.scroll = 0
        self.query, self.filtering = "", False
        self.result = None

    def matches(self):
        query = self.query.casefold()
        return [item for item in self.items if query in item.casefold()] if query else self.items

    def window(self, height, count):
        # Title, optional filter, two overflow indicators, key hints.
        page = max(1, height - 4 - bool(self.query or self.filtering))
        start = max(0, self.cursor - page + 1, min(self.scroll, self.cursor, count - page))
        return start, page

    def step(self, key, height):
        """Apply a decoded key. True means finished (result is None on cancel)."""
        items = self.matches()
        self.scroll, page = self.window(height, len(items))
        char = key[1] if isinstance(key, tuple) else ""
        if key == "CTRL_C" or (not self.filtering and char == "q"):
            return True
        if key == "ESC":
            if not self.filtering and not self.query:
                return True
            self.query, self.filtering = "", False
        elif key in ("UP", "DOWN", "PGUP", "PGDN"):
            self.cursor += {"UP": -1, "DOWN": 1, "PGUP": -page, "PGDN": page}[key]
        elif self.filtering:
            if key == "ENTER" or (key == "BACKSPACE" and not self.query):
                self.filtering = False
            elif key == "BACKSPACE":
                self.query = self.query[:-1]
            else:
                self.query += " " if key == "SPACE" else char
        elif char in ("j", "k"):
            self.cursor += 1 if char == "j" else -1
        elif char == "/":
            self.filtering = True
        elif self.multi and key == "SPACE" and items:
            self.selected ^= {items[self.cursor]}
        elif self.multi and char == "a":
            if self.selected.issuperset(items):
                self.selected.difference_update(items)
            else:
                self.selected.update(items)
        elif key == "ENTER" and (self.multi or items):
            self.result = [i for i in self.items if i in self.selected] if self.multi else items[self.cursor]
            return True
        count = len(self.matches())
        self.cursor = max(0, min(self.cursor, count - 1))
        self.scroll, _ = self.window(height, count)
        return False

    def render(self, size, color):
        width, height = size
        items = self.matches()
        start, page = self.window(height, len(items))
        lines = []

        def line(text, style=None):
            text = _clip(text, width)
            lines.append(f"\x1b[{style}m{text}\x1b[0m" if color and style else text)

        count = f"  {len(self.selected)}/{len(self.items)} selected" if self.multi else ""
        if height > 1:
            line(self.title + count, "1")
        if height > 2 and (self.filtering or self.query):
            line(f"Filter: /{self.query}", "36")
        if height > 3:
            line(f"  ▲ {start} more" if start else "", "2")
        for i, item in enumerate(items[start:start + page], start):
            cursor = ("❯" if color else ">") if i == self.cursor else " "
            check = ("[x] " if item in self.selected else "[ ] ") if self.multi else ""
            line(f"{cursor} {check}{self.labels.get(item, item)}", "1;36" if i == self.cursor else None)
        if not items:
            line("  (no matches)")
        more = len(items) - start - page
        line(f"  ▼ {more} more" if more > 0 else "", "2")
        actions = "Space toggle · a all · " if self.multi else ""
        line("↑↓ move · " + ("Enter keep filter · Esc clear" if self.filtering else
             actions + "/ filter · Enter confirm · q cancel"), "2")
        return "\r\n".join(lines[:height])


_LINE_INPUT = object()  # Raw mode unavailable, distinct from cancelling with None.


def _pick(picker):
    out = sys.stdout
    color = not bool(os.environ.get("NO_COLOR"))
    entered = False
    try:
        fd = sys.stdin.fileno()
        saved = termios.tcgetattr(fd)
        try:
            tty.setraw(fd, termios.TCSADRAIN)  # Preserve queued keys between pickers.
            entered = True
            out.write("\x1b[?1049h\x1b[?25l")
            while True:
                size = shutil.get_terminal_size((80, 24))
                out.write("\x1b[H\x1b[2J" + picker.render(size, color))
                out.flush()
                if picker.step(_read_key(fd), size[1]):
                    return picker.result
        finally:
            try:
                termios.tcsetattr(fd, termios.TCSADRAIN, saved)
            finally:
                if entered:
                    out.write("\x1b[?25h\x1b[?1049l")
                    out.flush()
    except (OSError, ValueError, termios.error):
        if entered:
            raise
        return _LINE_INPUT


def _profile_name(name: str) -> str:
    if "/" in name:
        raise ValueError("profile name cannot contain '/'")
    return name


def _discover(cfg, name, overrides=None) -> dict:
    resolved = config.resolve_profile(cfg, name, overrides)
    return {
        m["id"]: m["api"]
        for m in config.discover_remote_models(resolved["base_url"], resolved["api_key"], api=resolved["api"])
    }


def _interactive_config(cfg: dict, name: str, remote: dict | None = None) -> int:
    setup = remote is None
    if setup:
        name = _profile_name(input(f"Profile [{name}]: ").strip() or name)
    profile = cfg["profiles"].setdefault(name, {})
    if setup:
        url = input(f"Base URL [{profile.get('base_url', '')}]: ").strip()
        if url:
            profile["base_url"] = config.normalise_base_url(url)
        key = getpass.getpass("API Key (leave blank to keep): ").strip()
        if key:
            profile["api_key"] = key
        remote = {}
        if profile.get("base_url"):
            try:
                remote = _discover(cfg, name)
            except RuntimeError as exc:
                print(exc, file=sys.stderr)
        cfg["default_profile"] = name

    raw = _can_raw_tty()
    if raw:
        choices, selected = _model_choices(profile, remote)
        widths = {mid: sum(map(_cell_width, mid)) for mid in choices}
        longest = max(widths.values(), default=0)
        badges = [f" [{a}]" for a in remote.values() if a in {"responses", "anthropic", "gemini"}]
        badge = max(map(len, badges), default=0)
        labels = {mid: _model_line(mid, profile, remote, longest - widths[mid], badge) for mid in choices}
        ids = _pick(_Picker("Model whitelist", choices, multi=True, selected=selected, labels=labels)) if choices else []
        raw = ids is not _LINE_INPUT
    if not raw:
        ids = _checklist(profile, remote)
    if ids is None:
        return 0
    if ids:
        profile["models"] = _selected_models(profile, ids, remote)
    else:
        profile.pop("models", None)
    default = profile.get("model", "")
    if ids and default not in ids:
        default = ids[0]
    if raw and ids:
        mid = _pick(_Picker("Default model", ids, default=default, labels=labels))
        if mid is None:
            return 0
        raw = mid is not _LINE_INPUT
    if not raw or not ids:
        if ids:
            print(", ".join(f"{i}. {mid}" for i, mid in enumerate(ids, 1)))
        while True:
            mid = input(f"Default model [{default}]: ").strip() or default
            if mid not in ids and mid.isdecimal() and 1 <= int(mid) <= len(ids):
                mid = ids[int(mid) - 1]
            if not ids or mid in ids:
                break
            print("Choose a selected model: " + ", ".join(ids))
    levels = config.model_efforts(mid, profile)
    entry = profile.get("models", {}).get(mid, {})
    target = entry if "reasoning_effort" in entry else profile
    effort = config.converge_effort(target.get("reasoning_effort"), levels)
    if raw and levels:
        choice = _pick(_Picker("Default effort", levels, default=effort or "none"))
        if choice is None:
            return 0
        raw = choice is not _LINE_INPUT
        if raw:
            effort = config.normalise_effort(choice)
    if not raw:
        while levels:
            choice = input(f"Default effort ({', '.join(levels)}) [{effort or 'none'}]: ").strip()
            if not choice:
                break
            token = "none" if choice == "off" else choice
            if token in levels:
                effort = config.normalise_effort(token)
                break
            print("Choose one of the listed efforts.")
    if effort is not None or "reasoning_effort" in target:
        target["reasoning_effort"] = effort
    if mid:
        profile["model"] = mid
    print(f"saved {config.save_config(cfg)}")
    return 0


def _csv(spec: str) -> list[str]:
    values = [token.strip() for token in spec.split(",")]
    if "" in values:
        raise ValueError("empty item in comma-separated list")
    return values


def _model_settings(target: dict, args) -> None:
    for field, value, normalise in (
        ("api", "" if args.api == "none" else args.api, config.normalise_api),
        ("service_tier", args.service_tier, config.normalise_service_tier),
        ("fold_tokens", args.fold_tokens, config.normalise_fold_tokens),
        ("soft_fold_tokens", args.soft_fold_tokens, config.normalise_fold_tokens),
    ):
        if value is not None:
            parsed = normalise(value)
            if parsed is None:
                target.pop(field, None)
            else:
                target[field] = parsed
    if args.max_tokens is not None:
        target["max_tokens"] = args.max_tokens
    if args.run_timeout is not None:
        target["run_timeout"] = args.run_timeout
    if args.effort is not None:
        target["reasoning_effort"] = config.normalise_effort(args.effort)
    if args.efforts == "auto":
        target.pop("reasoning_efforts", None)
    elif args.efforts is not None:
        values = [] if args.efforts in ("", "empty") else _csv(args.efforts)
        target["reasoning_efforts"] = list(config.normalise_efforts(values))


def _edit_whitelist(profile: dict, args, remote: dict) -> None:
    models = profile.get("models", {})
    if args.models is not None:
        if args.models == "all" and not args.discover:
            raise ValueError("--models all requires --discover")
        ids = (remote if args.models == "all" else [] if args.models in ("clear", "none")
               else _csv(args.models))
        models = _selected_models(profile, ids, remote)
    added = [mid for spec in args.add_model for mid in _csv(spec)]
    if args.for_model:
        added.append(args.for_model)
    models.update(_selected_models(profile, added, remote))
    if args.for_model:
        _model_settings(models[args.for_model], args)
    removed = [mid for spec in args.remove_model for mid in _csv(spec)]
    for mid in removed:
        models.pop(mid, None)
    if models:
        profile["models"] = models
        default = profile.get("model")
        replaced = args.models is not None and not args.model and default not in models
        if not default or replaced or default in removed:
            profile["model"] = next(iter(models))
    else:
        profile.pop("models", None)


def _cmd_config(args) -> int:
    cfg = config.load_config()
    profile = args.profile or cfg.get("default_profile") or "default"
    if args.show:
        _print_config(cfg)
        return 0
    if args.check:
        try:
            resolved = config.resolve_profile(cfg, args.profile, {
                "base_url": args.base_url, "api_key": args.api_key,
                "api": args.api, "model": args.model, "effort": args.effort,
            })
            if not resolved["base_url"]:
                raise ValueError("base_url is not configured")
            models = config.list_remote_models(resolved["base_url"], resolved["api_key"], api=resolved["api"])
        except Exception as exc:
            print(f"config check failed: {exc}", file=sys.stderr)
            return 1
        print("\n".join(models) if models else "(no models returned)")
        return 0
    tel_toggle = getattr(args, "telemetry", None)
    updates = any(
        value is not None
        for value in (args.base_url, args.api, args.service_tier, args.api_key,
                      args.model, args.effort, args.max_tokens, args.fold_tokens, args.soft_fold_tokens,
                      args.run_timeout, args.permissions)
    )
    selection = args.models is not None or args.add_model or args.remove_model or args.for_model
    tty = sys.stdin.isatty() and sys.stdout.isatty()
    if not (updates or selection or args.discover or args.set_default or args.efforts is not None or tel_toggle is not None):
        if tty:
            return _interactive_config(cfg, profile)
        print("no config changes requested; use --base-url/--model/--api-key/--telemetry or --show", file=sys.stderr)
        return 2
    if tel_toggle is not None:
        cfg["telemetry"] = telemetry_mod.normalise_toggle(tel_toggle)
        if not (updates or selection or args.discover or args.set_default or args.efforts is not None):
            print(f"saved {config.save_config(cfg)}")
            return 0
    profile_cfg = cfg["profiles"].setdefault(_profile_name(profile), {})
    remote = _discover(cfg, args.profile, {"base_url": args.base_url, "api_key": args.api_key, "api": args.api}) if args.discover else {}
    if args.discover and not selection and not tty:
        for mid in remote:
            print(_model_line(mid, profile_cfg, remote))
        return 0
    if args.permissions == "none":
        profile_cfg.pop("permissions", None)
    elif args.permissions is not None:
        profile_cfg["permissions"] = args.permissions
    if args.base_url:
        if (inferred := config.infer_url_api(args.base_url, endpoint_only=True)) and (args.api is None or args.for_model):
            profile_cfg["api"] = inferred
        profile_cfg["base_url"] = config.normalise_base_url(args.base_url)
    if args.api_key:
        profile_cfg["api_key"] = args.api_key
    if args.model:
        profile_cfg["model"] = args.model
    if not args.for_model:
        _model_settings(profile_cfg, args)
    if args.set_default:
        cfg["default_profile"] = profile
    if selection:
        _edit_whitelist(profile_cfg, args, remote)
    elif args.discover:
        return _interactive_config(cfg, profile, remote)
    print(f"saved {config.save_config(cfg)}")
    return 0


def _review_notice(review, *, standalone=False) -> None:
    if review and review.verdict in {"ERROR", "NO_VERDICT"}:
        detail = review.error or "reviewer did not return a verdict"
        suffix = "" if standalone else "; no repair attempted (re-run with: steward review)"
        print(f"steward: review {review.verdict}: {detail}{suffix}", file=sys.stderr)
    elif review and review.verdict == "NEEDS_FIX" and not standalone:
        print("[review: NEEDS_FIX -> REPAIRED]" if review.repaired else "[review: NEEDS_FIX]", file=sys.stderr)


def _cmd_review(args) -> int:
    handle = _open_existing(args)
    if handle is None:
        return 1
    with handle:
        try:
            if not session.files_changed(handle.store, handle.branch_id, handle.entry):
                print("No changes to review.")
                return 0
            review = _run_async(session.review_in_store(
                handle.store, handle.branch_id, handle.entry, _resolved_for_run(args), model_factory=_make_model))
            _review_notice(review, standalone=True)
            if args.output == "json":
                print(json.dumps({"schema": "steward.review.v1", **session.review_payload(review)}, ensure_ascii=False))
            else:
                print(f"{review.verdict}: {review.reason}")
            return 0 if review.verdict == "APPROVED" else 1
        except KeyboardInterrupt as exc:
            _mark_running_incomplete(handle.store)
            print("steward: review interrupted", file=sys.stderr)
            return _interrupt_exit_code(exc)


def _cmd_diff(args) -> int:
    handle = _open_existing(args, read_only=True)
    if handle is None:
        return 1
    with handle:
        text = session.diff_text(handle.store, handle.branch_id, handle.entry)
        if text:
            sys.stdout.write(text)
        else:
            print("No changes.")
        return 0


def _cmd_status(args) -> int:
    handle = _open_existing(args, read_only=True)
    if handle is None:
        return 1
    with handle:
        payload = _status_payload(handle.store, handle.branch_id, handle.entry)
    if args.output == "json":
        print(json.dumps(payload, ensure_ascii=False, default=str))
    else:
        print(f"session: {payload['session_id']}")
        print(f"branch: {payload['branch_id']}")
        print(f"head: {payload['head_id']}")
        if payload["verification_required"]:
            print("Verification is still required for the pending task.")
        print(f"tree: {payload['tree_id']}")
        print(f"state: {payload['state']}")
        if isinstance(payload.get("live_telemetry"), dict):
            tel = payload["live_telemetry"]
            rate = (tel.get("cache_hit_rate") or 0.0) * 100.0
            print(
                f"telemetry: calls={tel.get('calls', 0)} "
                f"prompt={tel.get('prompt_tokens', 0)} "
                f"cached={tel.get('cached_tokens', 0)} ({rate:.1f}%) "
                f"uncached={tel.get('uncached_tokens', 0)} "
                f"completion={tel.get('completion_tokens', 0)} "
                f"reasoning={tel.get('reasoning_tokens', 0)}"
            )
        print(f"workspace: {payload['workspace']}")
        print("files changed: " + (", ".join(payload["files_changed"]) or "(none)"))
        print("recent receipts:")
        for receipt in payload["receipts"]:
            print(f"  {receipt.get('id')} {receipt.get('exit_code')} "
                  f"{str(receipt.get('command', ''))[:100]}")
    return 0


def _cmd_sessions(args) -> int:
    try:
        index = config.load_index()
    except (OSError, ValueError) as exc:
        print(f'steward sessions: {exc}', file=sys.stderr)
        return 1
    if args.output == "json":
        print(json.dumps(index, ensure_ascii=False, default=str))
        return 0
    if not index:
        print("(no sessions)")
        return 0
    for workspace, entry in sorted(index.items()):
        if not isinstance(entry, dict):
            continue
        print(f"{entry.get('session_id')}  {workspace}  "
              f"branch={entry.get('branch_id')}  base={entry.get('base_tree')}")
    return 0


def _format_reap_line(result: dict) -> str:
    sid = result["session_id"]
    dirty = ' (uncommitted workspace changes remain)' if result.get('uncommitted_workspace_changes') else ''
    if 'error' in result:
        return f"{sid}: {result['error']}{dirty}"
    if result["skipped_alive"]:
        return f"{sid}: skipped (live owner; pass --force to terminate)"
    status = "fenced" if result["fenced"] else "UNFENCED"
    line = f"{sid}: {status}; {len(result['recovered_branches'])} branches recovered"
    if result.get('external_effects'):
        line += (f"; external effects={result['external_effects']}, pending={result['pending_effects']}"
                 + ('; only workspace files undone' if result['workspace_undone'] else ''))
    return line + dirty


def _cmd_reap(args) -> int:
    if not math.isfinite(args.grace) or args.grace < 0:
        print("steward reap: --grace must be >= 0", file=sys.stderr)
        return 2
    if args.reap_all and (args.force or args.undo or args.session is not None or args.cwd is not None):
        print("steward reap: --all cannot be combined with --force, --undo, --session, or --cwd",
              file=sys.stderr)
        return 2
    if args.cwd is not None and args.session is not None:
        print('steward reap: choose either --cwd or --session', file=sys.stderr)
        return 2
    output = args.output
    try:
        root = config.store_dir()
        if args.reap_all:
            sids = reap.discover_reap_sessions(root)
        elif args.session is not None:
            sids = [args.session]
        else:
            entry = config.load_index(root).get(str(_cwd(args)))
            if not entry or not entry.get('session_id'):
                raise ValueError('no session for this workspace')
            sids = [entry['session_id']]
    except (OSError, ValueError) as exc:
        print(f'steward reap: {exc}', file=sys.stderr)
        return 1
    results = []
    for sid in sids:
        try:
            result = reap.reap_session(sid, force=args.force, grace=args.grace, undo=args.undo, store_root=root)
        except (OSError, ValueError) as exc:
            result = dict(schema=reap.REAP_SCHEMA, session_id=sid, fenced=False, skipped_alive=False, error=str(exc))
        results.append(result)
    targets = [r for r in results if not (args.reap_all and r['skipped_alive'])]
    fenced = all(r['fenced'] for r in targets)
    if args.reap_all and output == 'json':
        print(json.dumps(dict(schema=reap.REAP_SCHEMA, all=True, fenced=fenced, sessions=results)))
    else:
        for item in results:
            print(_format_reap_line(item) if output == 'text' else json.dumps(item))
    return 0 if fenced and not any('error' in r for r in targets) else 1


def _cmd_undo(args) -> int:
    handle = _open_existing(args)
    if handle is None:
        return 1
    with handle:
        try:
            new_branch, target = _undo_in_store(handle.store, handle.branch_id, handle.entry, args.to, handle.cwd,
                                                policy=handle.policy, workspace_only=args.workspace_only)
            prefix = 'workspace only: ' if args.workspace_only else ''
            print(f"{prefix}undid to {target}; active branch {new_branch}")
            return 0
        except (Exception, KeyboardInterrupt) as exc:
            print(f"steward: undo {type(exc).__name__}: {exc}", file=sys.stderr)
            for note in getattr(exc, "__notes__", ()):
                print(f"steward: {note}", file=sys.stderr)
            return _interrupt_exit_code(exc) if isinstance(exc, KeyboardInterrupt) else 1


def _print_telemetry_summary(summary: dict, *, output: str) -> None:
    if output == "json":
        print(json.dumps(summary, ensure_ascii=False))
        return
    print(f"runs: {summary['total_runs']}")
    print(f"completed: {summary['completed']} ({summary['completion_rate']:.2%})")
    print(f"average steps: {summary['average_steps']}")
    print(f"total tokens: {summary['total_tokens']}")
    print(f"prompt tokens: {summary['total_prompt_tokens']}")
    print(f"completion tokens: {summary['total_completion_tokens']}")
    print(f"cached tokens: {summary['total_cached_tokens']}")
    print(f"cache hit rate: {summary['cache_hit_rate']:.2%}")
    rate = summary["average_append_only_rate"]
    print(f"append-only rate: {'n/a' if rate is None else f'{rate:.2%}'}")
    print(f"folds: {summary['total_folds']}")
    print(f"review verdicts: {summary['review_verdicts']}")
    if isinstance(timings := summary.get("timings_ms"), dict):
        print(
            f"timings (ms): llm={timings.get('llm_ms', 0.0):.1f}, "
            f"tool_exec={timings.get('tool_exec_ms', 0.0):.1f}, "
            f"bash={timings.get('bash_exec_ms', 0.0):.1f}, "
            f"snapshot={timings.get('snapshot_ms', 0.0):.1f}, "
            f"scratch_fork={timings.get('scratch_fork_ms', 0.0):.1f}"
        )
    if "overlay_mounts" in summary or "copy_mounts" in summary:
        print(f"scratch mounts: overlay={summary.get('overlay_mounts', 0)}, copy={summary.get('copy_mounts', 0)}")
    if "error_events" in summary:
        print(f"diagnostic errors logged: {summary['error_events']}")


def _cmd_stats(args) -> int:
    _print_telemetry_summary(config.summarise_runs(), output=args.output)
    return 0


def _cmd_telemetry(args) -> int:
    action = getattr(args, "telemetry_action", "status") or "status"
    if action in {"on", "enable", "off", "disable"}:
        enable = action in {"on", "enable"}
        cfg = config.load_config()
        cfg["telemetry"] = enable
        saved_path = config.save_config(cfg)
        migrated = telemetry_mod.migrate_legacy_telemetry() if enable else None
        report = telemetry_mod.status_report(cfg=cfg)
        report["config_path"] = str(saved_path)
        if migrated is not None:
            report["migrated"] = migrated
        if args.output == "json":
            print(json.dumps(report, ensure_ascii=False))
        else:
            state_txt = "enabled" if enable else "disabled"
            print(f"telemetry: {state_txt} in {saved_path} (local-only, never uploaded)")
            if report["source"] == "env":
                print("note: STEWARD_TELEMETRY environment variable is currently overriding config.json", file=sys.stderr)
            print(f"directory: {report['telemetry_dir']}")
        return 0
    if action == "migrate":
        res = {"schema": telemetry_mod.TELEMETRY_SCHEMA, "action": "migrate", **telemetry_mod.migrate_legacy_telemetry()}
        if args.output == "json":
            print(json.dumps(res, ensure_ascii=False))
        else:
            print(f"telemetry dir: {res['telemetry_dir']}")
            print(f"migrated runs.jsonl: {res['migrated_runs']}")
            print(f"migrated usage files: {res['migrated_usage_files']}")
        return 0
    if action == "summary":
        _print_telemetry_summary(telemetry_mod.summarise_runs(), output=args.output)
        return 0
    if action == "errors":
        rows = telemetry_mod.read_errors(limit=args.limit, session_id=getattr(args, "session", None))
        if args.output == "json":
            print(json.dumps({"schema": telemetry_mod.TELEMETRY_SCHEMA, "count": len(rows), "errors": rows},
                             ensure_ascii=False))
        elif not rows:
            print("No diagnostic errors recorded.")
        else:
            for row in rows:
                ts = row.get("timestamp") or row.get("ts_ms")
                sid = row.get("session_id") or "-"
                kind = row.get("kind") or "error"
                mdl = row.get("model") or "-"
                msg = row.get("error") or row.get("error_type") or ""
                print(f"[{ts}] {kind} session={sid} model={mdl} {msg}")
        return 0
    if action == "clear":
        target_dir = telemetry_mod._readonly_telemetry_dir()
        if not getattr(args, "yes", False):
            if not (sys.stdin.isatty() and sys.stdout.isatty()):
                print("steward telemetry clear: pass --yes (-y) to confirm non-interactive deletion", file=sys.stderr)
                return 2
            ans = _BUILTIN_INPUT(f"Clear local telemetry records in {target_dir}? [y/N]: ").strip().lower()
            if ans not in {"y", "yes"}:
                print("cancelled")
                return 0
        res = telemetry_mod.clear_telemetry()
        if args.output == "json":
            print(json.dumps(res, ensure_ascii=False))
        else:
            print(f"cleared {res['removed_files']} telemetry files ({res['freed_bytes']} bytes) in {res['telemetry_dir']}")
        return 0
    report = telemetry_mod.status_report()
    if args.output == "json":
        print(json.dumps(report, ensure_ascii=False))
    else:
        print(f"telemetry: {'on' if report['enabled'] else 'off'} (source={report['source']}, local-only, never uploaded)")
        print(f"directory: {report['telemetry_dir']}")
        print(f"runs.jsonl: {report['runs_bytes']} B")
        print(f"errors.jsonl: {report['errors_bytes']} B")
        print(f"usage files: {report['usage_sessions']} ({report['usage_bytes']} B)")
        if report["legacy_pending"]:
            print("legacy data: pending migration (run `steward telemetry migrate` or next enabled turn)")
    return 0


def _location(path: Path) -> dict:
    return {'path': str(path), 'filesystem': _state_filesystem(path)}


def _parse_harness_targets(specs: list[str], *, detected: dict[str, dict], uninstall: bool) -> list[str]:
    targets: list[str] = []
    for raw in specs:
        for token in (t.strip().lower() for t in raw.split(",") if t.strip()):
            if token == "all":
                pool = [
                    hid for hid in connect_mod.HARNESS_IDS
                    if uninstall or detected.get(hid, {}).get("detected")
                ]
                for hid in pool:
                    if hid not in targets:
                        targets.append(hid)
            elif token in connect_mod.HARNESS_IDS:
                if token not in targets:
                    targets.append(token)
            else:
                raise ValueError(
                    f"unknown harness: {token!r} (expected claude, codex, dsh, antigravity, or all)"
                )
    return targets


def _cmd_connect(args) -> int:
    output = getattr(args, "output", "text")
    detected = connect_mod.detect_harnesses()
    auth_result: dict | None = None
    actions: list[dict] = []

    if args.login == "chatgpt":
        prof = getattr(args, "profile", None) or "chatgpt"
        mod = getattr(args, "model", None) or "gpt-5.4"
        auth_result = connect_mod.setup_chatgpt_siwc(
            prof, model=mod, no_browser=bool(getattr(args, "no_browser", False))
        )

    if src_id := getattr(args, "import_source", None):
        sources = connect_mod.discover_credential_sources()
        chosen = None
        if src_id == "auto":
            chosen = sources[0] if sources else None
        else:
            chosen = next((s for s in sources if s["id"] == src_id), None)
            if chosen is None:
                raise ValueError(f"credential source {src_id!r} was not found")
        if chosen is not None:
            auth_result = connect_mod.apply_credential_source(chosen)

    harness_specs = getattr(args, "harness", None) or []
    tty = sys.stdin.isatty() and sys.stdout.isatty() and output == "text"

    if not harness_specs and not args.login and not getattr(args, "import_source", None):
        if not tty:
            public_sources = [
                {k: v for k, v in s.items() if k != "api_key"}
                for s in connect_mod.discover_credential_sources()
            ]
            report = {
                "schema": connect_mod.CONNECT_SCHEMA,
                "harnesses": detected,
                "credential_sources": public_sources,
            }
            if output == "json":
                print(json.dumps(report, ensure_ascii=False, indent=2))
            else:
                for hid, info in detected.items():
                    state = "wired" if info["wired"] else ("detected" if info["detected"] else "not found")
                    print(f"{info['label']}: {state} ({info['dir']})")
            return 0

        cfg = config.load_config()
        try:
            res = config.resolve_profile(cfg)
            ready = bool(res["base_url"] and (res["api_key"] or res["oauth"]))
        except ValueError:
            ready = False
        if not ready and not args.uninstall:
            sources = connect_mod.discover_credential_sources()
            opts = [*(s["id"] for s in sources), "chatgpt-siwc", "skip"]
            labels = {s["id"]: s["label"] for s in sources}
            labels["chatgpt-siwc"] = "Sign in with ChatGPT (official OpenAI OAuth)"
            labels["skip"] = "Skip model setup for now"
            picked_auth = _pick(_Picker("Steward model setup", opts, default=opts[0], labels=labels))
            if picked_auth in (None, _LINE_INPUT):
                picked_auth = "skip"
            if picked_auth == "chatgpt-siwc":
                auth_result = connect_mod.setup_chatgpt_siwc(
                    "chatgpt", no_browser=bool(getattr(args, "no_browser", False))
                )
            elif picked_auth != "skip":
                matched = next((s for s in sources if s["id"] == picked_auth), None)
                if matched:
                    auth_result = connect_mod.apply_credential_source(matched)

        all_ids = list(connect_mod.HARNESS_IDS)
        preselected = {
            hid for hid, info in detected.items()
            if (info["wired"] if args.uninstall else (info["detected"] or info["wired"]))
        }
        h_labels = {
            hid: f"{info['label']} ({'wired' if info['wired'] else ('detected' if info['detected'] else 'not installed')})"
            for hid, info in detected.items()
        }
        title = "Uninstall Steward from harnesses" if args.uninstall else "Connect Steward into harnesses"
        picked = _pick(_Picker(title, all_ids, multi=True, selected=preselected, labels=h_labels))
        if picked is None or picked is _LINE_INPUT:
            return 0
        targets = list(picked)
    else:
        targets = _parse_harness_targets(harness_specs, detected=detected, uninstall=bool(args.uninstall))

    for hid in targets:
        if args.uninstall:
            actions.append(connect_mod.unwire_harness(hid))
        else:
            actions.append(connect_mod.wire_harness(hid))

    payload = {
        "schema": connect_mod.CONNECT_SCHEMA,
        "uninstall": bool(args.uninstall),
        "auth": auth_result,
        "actions": actions,
    }
    if output == "json":
        print(json.dumps(payload, ensure_ascii=False, indent=2))
    else:
        if auth_result:
            print(f"configured profile {auth_result['profile']!r} -> {auth_result['base_url']}")
        for item in actions:
            if args.uninstall:
                print(f"unwired {item['harness']}: {len(item['removed'])} item(s) removed")
            else:
                print(f"wired {item['harness']} [{item['mode']}]: {len(item['files'])} file(s) updated")
    return 0


def _cmd_doctor(args) -> int:
    platform_info = _platform.preflight()
    bash_path = shutil.which("bash")
    python = {"executable": sys.executable, "version": platform.python_version(),
              "ok": sys.version_info >= (3, 12)}
    kernel = {"path": None, "bridge_version": None, "version_matches": False,
              "latency_ms": None, "ok": False}
    try:
        binary = resolve_binary()
        kernel["path"] = str(binary)
        version = bridge_version(binary)
        kernel["bridge_version"] = version
        kernel["version_matches"] = version == f"steward-kernel-bridge {__version__}"
        started = time.perf_counter()
        with Store(":memory:") as store:
            store.branch(store.create_root(None))
            kernel["latency_ms"] = round((time.perf_counter() - started) * 1000, 3)
        kernel["ok"] = kernel["version_matches"]
    except Exception as exc:
        kernel["error"] = str(exc)
    state = {'path': None, 'ok': False, 'flock': False}
    pool = {'path': None, 'ok': False}
    try:
        state_path = config.store_dir()
        state.update(_location(state_path))
        kind = state['filesystem']
        if kind in config.NETWORK_FILESYSTEMS:
            state['hint'] = (f'Store is on a network filesystem ({kind}). Set STEWARD_STORE_DIR to node-local '
                             'storage for full WAL concurrency while keeping config.json and auth.json shared.')
        pool.update(_location(config.blob_pool_path(state_path)), mode=config.blob_storage(state_path), ok=True)
        with tempfile.TemporaryDirectory(prefix=".doctor-", dir=state_path) as tmp:
            with config._lock_file(Path(tmp) / 'probe.lock') as lock:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                state['flock'] = True
            with Store(Path(tmp) / "probe.db") as store:
                store.create_root(None)
        state["ok"] = True
    except Exception as exc:
        state["error"] = str(exc)
    cfg_path = config.config_path()
    try:
        vault = {**_location(config.auth_path()), 'ok': True}
    except OSError as exc:
        vault = {**_location(config._configured_state_dir() / 'auth.json'), 'ok': False, 'error': str(exc)}
    cfg = {"config_path": str(cfg_path), "exists": cfg_path.is_file(), "profile": args.profile,
           "model": None, "api": None, "base_url": None, "api_key_configured": False, "ready": False}
    try:
        overrides = {key: getattr(args, key) for key in ("base_url", "api", "api_key", "model")}
        loaded = config.load_config()
        resolved = config.resolve_profile(loaded, args.profile, overrides)
    except (ValueError, TypeError):
        # Validation errors can contain raw values from config or overrides.
        cfg["hint"] = "Fix the config file or overrides, then rerun steward doctor."
    else:
        cfg.update({key: resolved[key] for key in ("profile", "model", "api", "base_url")})
        cfg["api_key_configured"] = bool(resolved["api_key"])
        if resolved.get("oauth") is not None:
            cfg["oauth"] = _profile_oauth_status(resolved["profile"], resolved)
        if "mcp_servers" in loaded:
            cfg["mcp_servers"] = _mcp_summary(loaded)
        cfg["ready"] = bool(cfg["base_url"] and cfg["model"] and
                            (cfg["api_key_configured"] or cfg.get("oauth") == "authenticated"))
        if not cfg["ready"]:
            cfg["hint"] = "Run steward config to set the base URL, model, and API key."
    bash = {"path": bash_path, "ok": bool(bash_path)}
    tel_report = telemetry_mod.status_report()
    tel_info = {**_location(Path(tel_report["telemetry_dir"])), "enabled": tel_report["enabled"],
                "source": tel_report["source"], "local_only": True, "ok": True}
    payload = {"schema": "steward.doctor.v1", "version": __version__, "platform": platform_info,
               "python": python, "bash": bash, "kernel_bridge": kernel, "state_dir": state, "config": cfg,
               'config_file': _location(cfg_path), 'auth': vault, 'store': state, 'blob_pool': pool,
               'telemetry': tel_info, 'cwd': _location(Path.cwd())}
    if args.output in {"json", "jsonl"}:
        print(json.dumps(payload, ensure_ascii=False))
    else:
        tty_out = bool(callable(getattr(sys.stdout, "isatty", None)) and sys.stdout.isatty())
        if tty_out:
            color = not bool(os.environ.get("NO_COLOR"))
            title = (f"\x1b[1;38;2;243;213;192mSteward {__version__}\x1b[0m"
                     if color else f"Steward {__version__}")
            sub = ("\x1b[2mCausal Snapshot Coding Microkernel\x1b[0m"
                   if color else "Causal Snapshot Coding Microkernel")
            print(_render_pixel_banner(_MARK_GRID, {0: title, 1: sub}, color=color, indent=""))
        else:
            print(f"Steward {__version__}")
        for name in ('platform', 'python', 'bash', 'kernel_bridge', 'config', 'auth', 'store', 'blob_pool', 'telemetry', 'cwd'):
            check = payload[name]
            if name == "config":
                status = "ready" if check["ready"] else "not ready"
                check = {**check, 'filesystem': payload['config_file']['filesystem']}
            else:
                status = "ok" if check.get('ok', True) else "failed"
            fields = ", ".join(f"{key}={value}" for key, value in check.items()
                               if key not in {"ok", "ready", "hint"} and value is not None)
            print(f"{name}: {status} ({fields})")
        for check in (state, cfg):
            if hint := check.get("hint"):
                print(hint)
    return 0 if platform_info["ok"] and all(check["ok"] for check in (python, bash, kernel, state)) else 1


def _cmd_trace(args) -> int:
    handle = _open_existing(args, read_only=True)
    if handle is None:
        return 1
    with handle:
        payload = trace.build_session_trace(handle.store, active_branch_id=handle.branch_id,
                                            entry=handle.entry, runs_path=config.runs_path())
    html_path: Path | None = None
    if getattr(args, "html", None):
        html_path = Path(args.html).expanduser().resolve()
        html_path.parent.mkdir(parents=True, exist_ok=True)
        html_path.write_text(trace.render_trace_html(payload), encoding="utf-8")
        if args.output == "json":
            print(f"wrote {html_path}", file=sys.stderr)
    if args.output == "json":
        print(json.dumps(payload, ensure_ascii=False))
    else:
        print(trace.render_trace_text(payload, html_path=html_path))
    return 0


def _cmd_repl(args) -> int:
    try:
        resolved = _resolved_for_run(args)
        handle, pack_checks = _open_session(args, resolved)
    except Exception as exc:
        print(f"steward: {exc}", file=sys.stderr)
        return 1
    store, entry = handle.store, handle.entry
    args.output = "text"
    progress = _TTYProgress(enabled=_progress_enabled(args))
    sink = _make_sink(args, progress)
    if bool(callable(getattr(sys.stderr, "isatty", None)) and sys.stderr.isatty()):
        color = not bool(os.environ.get("NO_COLOR"))
        title = (
            f"\x1b[1;38;2;243;213;192mSteward\x1b[0m \x1b[38;2;187;217;181mv{__version__}\x1b[0m"
            if color else f"Steward v{__version__}"
        )
        meta = f"{resolved['model']} · {handle.cwd}"
        hint = "/help for commands, /exit to leave."
        if color:
            meta = f"\x1b[2m{meta}\x1b[0m"
            hint = f"\x1b[2m{hint}\x1b[0m"
        print(_render_pixel_banner(_MASCOT_GRID, {1: title, 2: meta, 3: hint}, color=color), file=sys.stderr)
    else:
        print("Steward REPL. /help for commands, /exit to leave.", file=sys.stderr)
    try:
        while True:
            try:
                line = input("steward> ")
            except EOFError:
                break
            except _SigtermInterrupt:
                raise
            except KeyboardInterrupt:
                print(file=sys.stderr)
                continue
            text = line.strip()
            if not text:
                continue
            new_turn = text.startswith("/new ")
            if new_turn:
                text = text.removeprefix("/new ").strip()
                if not text:
                    continue
            if text.startswith("/") and not new_turn:
                command, _, rest = text.partition(" ")
                if command in {"/exit", "/quit"}:
                    break
                if command == "/help":
                    print("/review /diff /status /undo /effort <level|none> "
                          "/model <id> /permissions [mode] /new <prompt> /help /exit")
                elif command == "/diff":
                    print(session.diff_text(store, handle.branch_id, entry) or "No changes.")
                elif command == "/status":
                    payload = _status_payload(store, handle.branch_id, entry)
                    print(json.dumps(payload, ensure_ascii=False, default=str))
                elif command == "/review":
                    store.running_here.clear()
                    try:
                        review = _run_async(session.review_in_store(
                            store, handle.branch_id, entry, resolved, policy=handle.policy, model_factory=_make_model))
                        _review_notice(review, standalone=True)
                        print(f"{review.verdict}: {review.reason}")
                    except _SigtermInterrupt:
                        raise
                    except KeyboardInterrupt:
                        _mark_running_incomplete(store)
                        print("review interrupted", file=sys.stderr)
                    except Exception as exc:
                        print(f"review failed: {exc}", file=sys.stderr)
                elif command == "/undo":
                    try:
                        handle.branch_id, target = _undo_in_store(
                            store, handle.branch_id, entry, rest.strip() or None, handle.cwd, policy=handle.policy)
                        print(f"undid to {target}; active branch {handle.branch_id}")
                    except Exception as exc:
                        print(f"undo failed: {exc}", file=sys.stderr)
                        for note in getattr(exc, "__notes__", ()):
                            print(note, file=sys.stderr)
                elif command == "/effort":
                    try:
                        resolved["reasoning_effort"] = config.normalise_effort(rest.strip() or "none")
                        print(f"effort: {resolved['reasoning_effort']}")
                    except ValueError as exc:
                        print(str(exc), file=sys.stderr)
                elif command == "/permissions":
                    try:
                        resolved["permissions"] = normalise_permissions(rest.strip(), default=resolved["permissions"])
                        packs.apply_pack_checks(resolved, pack_checks)
                        print(f"permissions: {resolved['permissions']}")
                    except ValueError as exc:
                        print(exc, file=sys.stderr)
                elif command == "/model":
                    if rest.strip():
                        resolved["model"] = rest.strip()
                    print(f"model: {resolved.get('model')}")
                else:
                    print("unknown command; /help", file=sys.stderr)
                continue
            store.reconnect()
            started = time.monotonic()
            store.running_here.clear()
            telemetry = Telemetry(
                on_record=session.make_usage_sink(
                    handle.session_id, handle.cwd, resolved, main_branch_id=handle.branch_id, store_root=handle.store_root),
                on_error=session.make_error_sink(handle.session_id, handle.cwd, resolved),
            )
            try:
                with budget.budget_scope(_budget_from_args(args)):
                    result = _run_async(session.execute_turn(
                        handle, text, resolved, telemetry, review=args.review, max_steps=args.max_steps,
                        tools_factory=_cli_tools_factory(resolved['permissions']),
                        on_event=sink, new_turn=new_turn, model_factory=_make_model, policy=handle.policy,
                        attach_client=lambda client: _attach_progress(client, progress)))
                progress.clear()
            except _SigtermInterrupt:
                raise
            except KeyboardInterrupt:
                progress.clear()
                _mark_running_incomplete(store)
                print("interrupted; session preserved", file=sys.stderr)
                continue
            except Exception as exc:
                progress.clear()
                store.reconnect()
                print(f"steward: {type(exc).__name__}: {exc}", file=sys.stderr)
                continue
            finally:
                telemetry.on_record = None
            elapsed_ms = (time.monotonic() - started) * 1000.0
            session.record_run(handle, resolved, result, telemetry, elapsed_ms, review_enabled=args.review)
            _review_notice(result.review)
            if result.text:
                print(result.text)
    except _SigtermInterrupt as exc:
        _mark_running_incomplete(store)
        print("interrupted; session preserved", file=sys.stderr)
        return _interrupt_exit_code(exc)
    finally:
        progress.clear()
        handle.close()
    return 0


def _positive_int(value: str) -> int:
    n = int(value)
    if n < 1:
        raise argparse.ArgumentTypeError("must be a positive integer")
    return n


def _positive_seconds(value: str) -> float:
    try:
        seconds = float(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("timeout must be a positive number of seconds") from exc
    if not math.isfinite(seconds) or seconds <= 0:
        raise argparse.ArgumentTypeError("timeout must be a positive number of seconds")
    return seconds


def _add_review_args(parser: argparse.ArgumentParser, default=argparse.SUPPRESS) -> None:
    parser.add_argument('--review-max-steps', type=_positive_int, default=default,
                        help=f'Maximum review steps (default: {session.DEFAULT_REVIEW_MAX_STEPS}).')
    parser.add_argument('--review-effort', choices=config.EFFORT_ORDER, default=default,
                        help='Review reasoning effort (defaults to model effort).')


def _add_run_args(parser: argparse.ArgumentParser, *, top_level: bool,
                  include_review: bool = True) -> None:
    default = None if top_level else argparse.SUPPRESS
    flag_default = False if top_level else argparse.SUPPRESS
    if top_level:
        parser.add_argument("-p", "--prompt", help="Prompt text for a one-shot run.")
    else:
        parser.add_argument("prompt", nargs="?", default=argparse.SUPPRESS,
                            help="Prompt text.")
        parser.add_argument("-p", "--prompt", dest="prompt_option", default=None,
                            help="Prompt text (alias for the positional prompt).")
    parser.add_argument("--cwd", default=default, help="Workspace directory.")
    parser.add_argument("-c", "--continue", dest="continue_", action="store_true", default=flag_default,
                         help="Continue the most recent session for this workspace.")
    parser.add_argument("--session", default=default, help="Session id.")
    if include_review:
        parser.add_argument("--review", action="store_true", default=flag_default, help="Run blind review and repair.")
        _add_review_args(parser, default)
        parser.add_argument("--new-turn", action="store_true", default=flag_default,
                            help="Start an independent task in this session.")
    parser.add_argument("--check", action="append", dest="verification_commands", default=default,
                        help="Exact shell command required for verification. Repeat for multiple checks.")
    parser.add_argument("--mcp", action="append", dest="mcp_servers", default=default,
                        help="Attach a named MCP server. Repeatable.")
    parser.add_argument("--no-mcp", action="store_true", default=flag_default,
                         help="Disable MCP for this run.")
    parser.add_argument("--max-wall-ms", type=_positive_int, default=default,
                        help="Per-turn wall-clock budget in milliseconds.")
    parser.add_argument("--max-input-tokens", type=_positive_int, default=default,
                        help="Per-turn cumulative input token budget.")
    parser.add_argument("--max-total-tokens", type=_positive_int, default=default,
                        help="Per-turn cumulative total (input+output) token budget.")
    parser.add_argument("--max-model-calls", type=_positive_int, default=default,
                        help="Per-turn ordinary model call budget.")
    _add_model_args(parser, top_level=top_level)
    parser.add_argument("--output", choices=("text", "json", "jsonl"),
                        default="text" if top_level else argparse.SUPPRESS)


def _add_model_args(parser: argparse.ArgumentParser, *, top_level: bool = False) -> None:
    default = None if top_level else argparse.SUPPRESS
    flag_default = False if top_level else argparse.SUPPRESS
    parser.add_argument('--skill', dest='skills', action='append', default=default,
                        help='Select a skill name or directory. Repeatable.')
    parser.add_argument('--no-skills', action='store_true', default=flag_default, help='Disable all skills.')
    parser.add_argument("--read-dir", dest="read_dirs", action="append", default=default,
                        help="Mount a reference directory read-only.")
    parser.add_argument("--write-dir", dest="write_dirs", action="append", default=default,
                        help="Authorize an Off-Bonsai writable directory. Repeatable.")
    parser.add_argument("--pack", dest="packs", action="append", default=default, help="Mount a domain pack (pack.json).")
    parser.add_argument('--split', action='store_true', default=flag_default,
                        help='Offer independent workspace slices from step one.')
    parser.add_argument('--probe', action='store_true', default=flag_default, help='Offer diskless read-only research probes.')
    parser.add_argument('--max-worldlines', type=int, default=4 if top_level else argparse.SUPPRESS,
                        help='Maximum parallel slices (0 disables splitting).')
    parser.add_argument('--worldline-timeout', type=_positive_seconds, default=default,
                        help='Hard timeout in seconds for each child worldline slice.')
    parser.add_argument('--run-timeout', type=_positive_seconds, default=default,
                        help='Time budget in seconds for the trunk run, excluding host waits.')
    parser.add_argument("--permissions", choices=VALID_PERMISSIONS, default=default, help="File access and tool permissions.")
    parser.add_argument("--base-url", default=default, help="Override OpenAI-compatible base URL.")
    parser.add_argument("--api", default=default, help="Wire API protocol (chat, responses, anthropic, or gemini).")
    parser.add_argument("--service-tier", default=default, help="Request service_tier (e.g. fast, priority, flex, none).")
    parser.add_argument("--api-key", default=default, help="Override API key.")
    parser.add_argument("--model", default=default, help="Override model id.")
    parser.add_argument("--profile", default=default, help="Config profile name.")
    parser.add_argument("--effort", default=default,
                        help=f"Reasoning effort ({'/'.join(config.EFFORT_ORDER)}).")
    parser.add_argument("--max-tokens", type=_positive_int, default=default, help="Maximum model output tokens.")
    parser.add_argument("--fold-tokens", default=default,
                        help="Physical context window in tokens (e.g. 475k, 475000, none).")
    parser.add_argument("--soft-fold-tokens", default=default,
                        help="Context folding threshold in tokens (default: up to 250k).")
    parser.add_argument("--timeout", type=_positive_seconds, default=default,
                        help="Per-request total stream timeout in seconds (defaults by effort).")
    parser.add_argument("--idle-timeout", type=_positive_seconds, default=default,
                        help="Per-request SSE idle timeout in seconds (defaults by effort).")
    parser.add_argument("--max-steps", type=int, default=120 if top_level else argparse.SUPPRESS)
    parser.add_argument("--no-guide", action="store_true", default=flag_default)


class _Subcommand(argparse._SubParsersAction):
    def __call__(self, parser, namespace, values, option_string=None):
        # argparse overlays the subcommand namespace; mount lists must accumulate instead.
        leading = {key: vars(namespace).pop(key)
                   for key in (*config.MOUNT_FIELDS, "mcp_servers", "skills", "verification_commands")
                    if getattr(namespace, key, None)}
        super().__call__(parser, namespace, values, option_string)
        for key, paths in leading.items():
            setattr(namespace, key, paths + (getattr(namespace, key, None) or []))


class _McpSubcommand(argparse._SubParsersAction):
    def __call__(self, parser, namespace, values, option_string=None):
        command = []
        if values[0] == "add" and "--" in values:
            stop = values.index("--")
            values, command = values[:stop], values[stop + 1:]
        super().__call__(parser, namespace, values, option_string)
        namespace.mcp_argv = command


def _add_skill_commands(parser):
    sub = parser.add_subparsers(dest='skill_action', required=True)
    listing = sub.add_parser('list', help='Inventory available SKILL.md bundles.')
    listing.add_argument('--cwd', default=argparse.SUPPRESS)
    listing.add_argument('--discover-external', action='store_true')
    listing.add_argument('--output', choices=('text', 'json'), default=argparse.SUPPRESS)
    add = sub.add_parser('add', help='Register a skill without copying files.')
    add.add_argument('name', nargs='?')
    add.add_argument('dir_path')
    add.add_argument('--disabled', action='store_true')
    for action in ('remove', 'enable', 'disable'):
        sub.add_parser(action).add_argument('name')


def _add_mcp_commands(parser):
    sub = parser.add_subparsers(dest="mcp_action", required=True, action=_McpSubcommand)
    listing = sub.add_parser("list", help="List configured MCP servers without credentials.")
    listing.add_argument("--output", choices=("text", "json"), default=argparse.SUPPRESS)
    for action in ("add", "remove", "enable", "disable", "login", "logout"):
        child = sub.add_parser(action)
        child.add_argument("name")
        if action in ("add", "login"):
            child.add_argument("--client-id")
            child.add_argument("--scope", action="extend", nargs="+")
        if action == "add":
            child.usage = "%(prog)s NAME [options] [-- COMMAND [ARGS ...]]"
            child.add_argument("--url")
            child.add_argument("--header", action="append", default=[], metavar="NAME: VALUE")
            child.add_argument("--issuer")
            child.add_argument("--env", action="append", default=[], metavar="NAME=VALUE")
            child.add_argument("--disabled", action="store_true")
        if action == "login":
            child.add_argument("--no-browser", action="store_true")
            child.add_argument("--device", action="store_true")


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="steward")
    parser.add_argument("-V", "--version", action="version", version=f"%(prog)s {acp.VERSION}")
    _add_run_args(parser, top_level=True)
    sub = parser.add_subparsers(dest="command", action=_Subcommand)

    acp_parser = sub.add_parser("acp", help="Serve the Agent Client Protocol on stdio.")
    acp_parser.add_argument('--no-mcp', action='store_true', default=argparse.SUPPRESS, help='Disable MCP in ACP.')
    _add_model_args(acp_parser)
    _add_skill_commands(sub.add_parser('skill', help='Manage passive SKILL.md reference bundles.'))
    _add_mcp_commands(sub.add_parser("mcp", help="Manage MCP servers and OAuth credentials."))

    sub.add_parser("mcp-serve", help="Run Steward as a 4-tool stdio MCP server for outer coding harnesses.")

    connect_parser = sub.add_parser(
        "connect", help="Wire Steward into Claude Code, Codex, DSH, and Antigravity with compliant auth."
    )
    connect_parser.add_argument(
        "--harness", action="append", default=[],
        help="Target harness(es): claude, codex, dsh, antigravity, or all (repeatable or CSV).",
    )
    connect_parser.add_argument(
        "--uninstall", action="store_true",
        help="Cleanly remove Steward integration from selected harness(es).",
    )
    connect_parser.add_argument(
        "--login", choices=("chatgpt",), default=None,
        help="Authorize Steward via OpenAI official Sign in with ChatGPT (SIWC).",
    )
    connect_parser.add_argument(
        "--import-source", default=None,
        help="Apply a discovered compliant credential source (e.g. magpie, dsh-deepseek, env-openai, or auto).",
    )
    connect_parser.add_argument("--profile", default=None)
    connect_parser.add_argument("--model", default=None)
    connect_parser.add_argument("--no-browser", action="store_true")
    connect_parser.add_argument("--output", choices=("text", "json"), default="text")

    config_parser = sub.add_parser("config", help="Manage OpenAI-compatible profiles.")
    config_parser.add_argument("--profile", default=argparse.SUPPRESS)
    config_parser.add_argument("--permissions", choices=(*VALID_PERMISSIONS, "none"), default=argparse.SUPPRESS)
    config_parser.add_argument("--telemetry", choices=("on", "off"), default=None,
                               help="Enable or disable local-only telemetry and diagnostics collection.")
    for option in ("--base-url", "--api", "--service-tier", "--api-key", "--model", "--effort",
                   "--fold-tokens", "--soft-fold-tokens"):
        config_parser.add_argument(option, default=argparse.SUPPRESS)
    config_parser.add_argument("--run-timeout", type=_positive_seconds, default=argparse.SUPPRESS)
    config_parser.add_argument("--discover", action="store_true", help="Fetch this endpoint's model list.")
    config_parser.add_argument("--models", help="Replace whitelist: CSV, all (with --discover), or clear.")
    config_parser.add_argument("--add-model", action="append", default=[], help="Add model IDs (CSV).")
    config_parser.add_argument("--remove-model", action="append", default=[], help="Remove model IDs (CSV).")
    config_parser.add_argument("--for-model", help="Apply transport, token and effort settings to this model.")
    config_parser.add_argument("--efforts", help="Allowed thinking levels: CSV, empty, or auto.")
    config_parser.add_argument("--max-tokens", type=_positive_int, default=argparse.SUPPRESS)
    config_parser.add_argument("--set-default", action="store_true")
    config_parser.add_argument("--show", action="store_true")
    config_parser.add_argument("--check", action="store_true")

    doctor_parser = sub.add_parser("doctor", help="Check Steward runtime and configuration readiness.")
    doctor_parser.add_argument("--output", choices=("text", "json", "jsonl"), default=argparse.SUPPRESS)
    for option in ("--profile", "--base-url", "--api", "--api-key", "--model"):
        doctor_parser.add_argument(option, default=argparse.SUPPRESS)

    gc_parser = sub.add_parser('gc', help='Preview or apply offline session, spill and blob maintenance.')
    action = gc_parser.add_mutually_exclusive_group()
    action.add_argument('--dry-run', action='store_true', help='Preview without changing storage (default).')
    action.add_argument('--apply', action='store_true')
    gc_parser.add_argument('--prune-older-than', type=gc.days, metavar='Nd')
    gc_parser.add_argument('--migrate', action='store_true')
    gc_parser.add_argument('--export-inline', metavar='SESSION')
    gc_parser.add_argument('--out', type=Path)
    gc_parser.add_argument('--output', choices=('text', 'json'), default=argparse.SUPPRESS)

    run_parser = sub.add_parser("run", help="Run one turn in the current workspace.")
    _add_run_args(run_parser, top_level=False)

    race_parser = sub.add_parser(
        "race", help="Run parallel speculative candidates and materialize the winner.")
    _add_run_args(race_parser, top_level=False, include_review=False)
    race_parser.add_argument(
        "-n", "--candidates", type=int, default=None,
        help="Number of parallel candidates (defaults to len(--strategy) or 3; >= 2).")
    race_parser.add_argument(
        "--strategy", action="append", dest="strategies", default=None,
        help="Repeatable strategy hint for each candidate.")
    race_parser.add_argument(
        "--recon", action="store_true", default=False,
        help="Run a shared diskless read-only recon stage (6 steps) before forking candidates.")
    race_parser.add_argument(
        "--recon-steps", type=int, default=None, dest="recon_steps",
        help="Explicit step budget (>= 0) for shared read-only recon before forking candidates.")
    race_parser.add_argument(
        "--no-share-deps", action="store_true", dest="no_share_deps",
        help="Do not symlink node_modules/.venv into candidate workspaces.")

    trace_parser = sub.add_parser(
        "trace", help="Inspect causal graph or export a single-file offline HTML report.")
    trace_parser.add_argument("--session", default=argparse.SUPPRESS, help="Session id.")
    trace_parser.add_argument("--cwd", default=argparse.SUPPRESS, help="Workspace directory.")
    trace_parser.add_argument("--html", default=None, help="Write self-contained offline HTML report to PATH.")
    trace_parser.add_argument("--output", choices=("text", "json"), default=argparse.SUPPRESS)

    reap_parser = sub.add_parser(
        "reap", help="Reap orphaned process groups, verify fencing, and recover session state.")
    reap_parser.add_argument("--session", default=argparse.SUPPRESS, help="Target session id.")
    reap_parser.add_argument("--cwd", default=argparse.SUPPRESS, help="Target workspace directory.")
    reap_parser.add_argument("--all", dest="reap_all", action="store_true",
                             help="Reap all orphaned sessions (skips live owners).")
    reap_parser.add_argument("--force", action="store_true",
                             help="Terminate a live session owner before sweeping children.")
    reap_parser.add_argument("--grace", type=float, default=0.5,
                             help="Seconds between SIGTERM and SIGKILL (default 0.5).")
    reap_parser.add_argument("--undo", action="store_true",
                             help="After fencing, revert session edits while preserving concurrent user saves.")
    reap_parser.add_argument("--output", choices=("text", "json", "jsonl"), default=argparse.SUPPRESS)

    telemetry_parser = sub.add_parser(
        "telemetry", help="Manage local-only telemetry, diagnostics, and usage collection (never uploaded)."
    )
    telemetry_parser.add_argument(
        "telemetry_action", nargs="?", default="status",
        choices=("status", "on", "off", "enable", "disable", "summary", "errors", "clear", "migrate"),
        help="Telemetry action (default: status).",
    )
    telemetry_parser.add_argument("--limit", type=_positive_int, default=20,
                                  help="Maximum diagnostic error entries to return (default: 20).")
    telemetry_parser.add_argument("--session", default=argparse.SUPPRESS, help="Filter diagnostic errors by session id.")
    telemetry_parser.add_argument("-y", "--yes", action="store_true",
                                  help="Skip confirmation prompt when clearing local telemetry.")
    telemetry_parser.add_argument("--output", choices=("text", "json"), default=argparse.SUPPRESS)

    for name in ("review", "diff", "status", "sessions", "undo", "stats"):
        child = sub.add_parser(name)
        if name in {"review", "diff", "status", "undo"}:
            child.add_argument("--cwd", default=argparse.SUPPRESS)
            child.add_argument("--session", default=argparse.SUPPRESS)
        if name in {"review", "status", "sessions", "stats"}:
            child.add_argument("--output", choices=("text", "json"), default=argparse.SUPPRESS)
        if name == "review":
            _add_review_args(child)
        if name == "undo":
            child.add_argument("--to", default=None)
            child.add_argument('--workspace-only', action='store_true',
                               help='Restore workspace files even when irreversible external effects remain.')
    return parser


def _supported_main(argv: list[str] | None = None) -> int:
    if threading.current_thread() is not threading.main_thread():
        return _main(argv)
    previous = signal.signal(signal.SIGTERM, _SigtermHandler())
    try:
        return _main(argv)
    except _SigtermInterrupt as exc:
        return _interrupt_exit_code(exc)
    finally:
        signal.signal(signal.SIGTERM, previous)


def _main(argv: list[str] | None) -> int:
    parser = _parser()
    args = parser.parse_args(argv)
    if args.skills and args.no_skills:
        parser.error('--skill and --no-skills cannot be used together')
    if args.mcp_servers and getattr(args, "no_mcp", False):
        parser.error("--mcp and --no-mcp cannot be used together")
    if getattr(args, 'max_worldlines', 0) < 0:
        parser.error('--max-worldlines must be >= 0')
    if args.command is None:
        if args.prompt is None and not sys.stdin.isatty():
            args.prompt = sys.stdin.read().strip()
        if args.prompt:
            return _cmd_run(args)
        if sys.stdin.isatty() and sys.stdout.isatty():
            return _cmd_repl(args)
        print("steward: no prompt and no interactive terminal", file=sys.stderr)
        return 2
    if args.command == "acp":
        try:
            overlay.ensure_namespace()
        except ValueError:
            pass
        return _run_async(acp.run_acp_stdio(args))
    if args.command == "mcp-serve":
        return mcp_server.serve_stdio()
    if args.command == "connect":
        try:
            return _cmd_connect(args)
        except (ValueError, OSError, RuntimeError, auth.AuthError) as exc:
            print(f"steward connect: {exc}", file=sys.stderr)
            return 1
    if args.command == 'skill':
        try:
            return _cmd_skill(args)
        except (OSError, ValueError) as exc:
            print(f'steward skill: {exc}', file=sys.stderr)
            return 1
    if args.command == "mcp":
        if args.mcp_action == "add":
            http = args.url is not None
            if http == bool(args.mcp_argv):
                parser.error("mcp add requires either --url URL or -- COMMAND [ARGS ...], not both")
            if (http and args.env) or (not http and (args.header or args.client_id or args.scope or args.issuer)):
                parser.error("mcp add: --env is for stdio; header and OAuth options require --url")
        try:
            return _cmd_mcp(args)
        except (ValueError, OSError, auth.AuthError) as exc:
            print(f"steward mcp: {exc}", file=sys.stderr)
            return 1
    if args.command == "config":
        try:
            return _cmd_config(args)
        except (ValueError, RuntimeError) as exc:
            print(f"config: {exc}", file=sys.stderr)
            return 1
    if args.command == "doctor":
        return _cmd_doctor(args)
    if args.command == 'gc':
        return gc.command(args)
    if args.command == "run":
        return _cmd_run(args)
    if args.command == "race":
        return _cmd_race(args)
    if args.command == "trace":
        return _cmd_trace(args)
    if args.command == "review":
        return _cmd_review(args)
    if args.command == "diff":
        return _cmd_diff(args)
    if args.command == "status":
        return _cmd_status(args)
    if args.command == "sessions":
        return _cmd_sessions(args)
    if args.command == "reap":
        return _cmd_reap(args)
    if args.command == "undo":
        return _cmd_undo(args)
    if args.command == "stats":
        return _cmd_stats(args)
    if args.command == "telemetry":
        try:
            return _cmd_telemetry(args)
        except (ValueError, OSError) as exc:
            print(f"steward telemetry: {exc}", file=sys.stderr)
            return 1
    parser.error(f"unknown command: {args.command}")
    return 2


def _unsupported_main(argv: list[str] | None = None) -> int:
    """Serve only the diagnostic command when POSIX support is unavailable."""
    values = list(sys.argv[1:] if argv is None else argv)
    if "doctor" in values:
        output = "text"
        for index, value in enumerate(values):
            if value == "--output" and index + 1 < len(values):
                output = values[index + 1]
                break
            if value.startswith("--output="):
                output = value.partition("=")[2]
                break
        report = _platform.preflight()
        payload = {"schema": "steward.doctor.v1", "version": __version__, "platform": report}
        if output in {"json", "jsonl"}:
            print(json.dumps(payload, ensure_ascii=False))
        else:
            print(f"Steward {__version__}")
            status = "ok" if report["ok"] else "failed"
            fields = ", ".join(f"{key}={value}" for key, value in report.items() if key != "ok")
            print(f"platform: {status} ({fields})")
            if hint := report.get("hint"):
                print(hint)
        return 0 if report["ok"] else 1
    print(
        "steward: unsupported platform; Steward requires POSIX filesystem and "
        "process-group primitives. Windows users should run the Linux build inside WSL2.",
        file=sys.stderr,
    )
    return 1


def main(argv: list[str] | None = None) -> int:
    if not _PLATFORM["ok"]:
        return _unsupported_main(argv)
    return _supported_main(argv)


if __name__ == "__main__":
    raise SystemExit(main())
