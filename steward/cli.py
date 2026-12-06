"""Standard-library CLI for Steward: config, run, replay, review and sessions."""
from __future__ import annotations

import argparse
import asyncio
import getpass
import json
import os
import signal
import sys
import threading
import time
from collections.abc import Callable
from pathlib import Path

from agent_runtime.batch import BatchRunner

from . import acp, config, loop, session, trace
from .llm import Telemetry
from .paths import VALID_PERMISSIONS, normalise_permissions
from .session import (
    _LeaseHeartbeat, last_user_task as _last_user_task, mark_running_incomplete as _mark_running_incomplete,
    reconcile_session_liveness as _reconcile_session_liveness, status_payload as _status_payload,
    undo_in_store as _undo_in_store,
)

_TEXT_PREVIEW = 160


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
            "fold_tokens", "verification_commands", "permissions",
        )},
    )


def _cwd(args) -> Path:
    return Path(args.cwd or os.getcwd()).expanduser().resolve()


def _open_session(args) -> session.SessionHandle:
    return session.open_session(cwd=_cwd(args), session_id=args.session, continue_session=args.continue_,
                                explicit_cwd=args.cwd, no_guide=args.no_guide)


def _open_existing(args) -> session.SessionHandle | None:
    try:
        return session.open_existing(cwd=_cwd(args), session_id=args.session, explicit_cwd=args.cwd)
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
    if kind == "tool.finished":
        preview = str(event.get("preview", "")).splitlines()
        first = preview[0] if preview else ""
        return f"{prefix}  <- {event.get('name')} {first[:_TEXT_PREVIEW]}"
    if kind == "step.committed":
        return (f"{prefix}  [committed {str(event.get('node_id', ''))[:10]} "
                f"tree={str(event.get('tree_id', ''))[:10]} folded={event.get('folded')}]")
    return prefix + json.dumps(event, ensure_ascii=False)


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
        handle = _open_session(args)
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
                outcome = _run_async(run(
                    handle, prompt, resolved, **options, max_steps=args.max_steps,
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


def _print_config(cfg: dict) -> None:
    print(f"config: {config.config_path()}")
    print(f"default_profile: {cfg.get('default_profile', 'default')}")
    for name, profile in sorted((cfg.get("profiles") or {}).items()):
        if not isinstance(profile, dict):
            continue
        print(f"[{name}]")
        print(f"  base_url: {profile.get('base_url', '')}")
        if profile.get("api"):
            print(f"  api: {profile['api']}")
        print(f"  model: {profile.get('model', '')}")
        if profile.get("permissions"):
            print(f"  permissions: {profile['permissions']}")
        if profile.get("service_tier"):
            print(f"  service_tier: {profile['service_tier']}")
        if profile.get("max_tokens") is not None:
            print(f"  max_tokens: {profile['max_tokens']}")
        if profile.get("fold_tokens") is not None:
            print(f"  fold_tokens: {profile['fold_tokens']}")
        print(f"  reasoning_effort: {profile.get('reasoning_effort')}")
        print(f"  api_key: {config.mask_api_key(profile.get('api_key'))}")


def _interactive_config(cfg: dict, profile: str) -> int:
    name = input(f"Profile 名（默认 {profile}）: ").strip() or profile
    profile_cfg = cfg.setdefault("profiles", {}).setdefault(name, {})
    base_url = input(f"Base URL [{profile_cfg.get('base_url', '')}]: ").strip()
    if base_url:
        profile_cfg["base_url"] = config.normalise_base_url(base_url)
    key = getpass.getpass("API Key（不回显，留空保留）: ").strip()
    if key:
        profile_cfg["api_key"] = key
    models: list[str] = []
    if profile_cfg.get("base_url"):
        try:
            models = config.list_remote_models(profile_cfg["base_url"], profile_cfg.get("api_key", ""))
            if models:
                print("可选模型: " + ", ".join(models))
        except Exception as exc:
            print(f"模型列表获取失败（可稍后 --check）: {exc}", file=sys.stderr)
    model = input(f"Model [{profile_cfg.get('model', '')}]: ").strip()
    if model:
        profile_cfg["model"] = model
    effort = input("Reasoning Effort [none/minimal/low/medium/high/xhigh/max，留空不变]: ").strip()
    if effort:
        profile_cfg["reasoning_effort"] = _parse_effort(effort)
    cfg["default_profile"] = name
    path = config.save_config(cfg)
    print(f"saved {path}")
    return 0


def _parse_effort(value: str | None) -> str | None:
    if value is None or value == "none":
        return None
    if value not in config.VALID_EFFORTS:
        raise ValueError(f"invalid reasoning_effort: {value!r}")
    return value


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
                "model": args.model, "effort": args.effort,
            })
            if not resolved["base_url"]:
                raise ValueError("base_url is not configured")
            models = config.list_remote_models(resolved["base_url"], resolved["api_key"])
        except Exception as exc:
            print(f"config check failed: {exc}", file=sys.stderr)
            return 1
        print("\n".join(models) if models else "(no models returned)")
        return 0
    updates = any(
        value is not None
        for value in (args.base_url, args.api, args.service_tier, args.api_key,
                      args.model, args.effort, args.max_tokens, args.fold_tokens, args.permissions)
    )
    if not updates and not args.set_default:
        if sys.stdin.isatty() and sys.stdout.isatty():
            return _interactive_config(cfg, profile)
        print("no config changes requested; use --base-url/--model/--api-key or --show", file=sys.stderr)
        return 2
    profile_cfg = cfg.setdefault("profiles", {}).setdefault(profile, {})
    if args.permissions == "none":
        profile_cfg.pop("permissions", None)
    elif args.permissions is not None:
        profile_cfg["permissions"] = args.permissions
    if args.base_url:
        if args.base_url.strip().rstrip("/").endswith("/responses") and args.api is None:
            profile_cfg["api"] = "responses"
        profile_cfg["base_url"] = config.normalise_base_url(args.base_url)
    if args.api is not None:
        api = config.normalise_api(args.api)
        if api is None:
            profile_cfg.pop("api", None)
        else:
            profile_cfg["api"] = api
    if args.service_tier is not None:
        tier = config.normalise_service_tier(args.service_tier)
        if tier is None:
            profile_cfg.pop("service_tier", None)
        else:
            profile_cfg["service_tier"] = tier
    if args.api_key:
        profile_cfg["api_key"] = args.api_key
    if args.model:
        profile_cfg["model"] = args.model
    if args.effort is not None:
        profile_cfg["reasoning_effort"] = _parse_effort(args.effort)
    if args.max_tokens is not None:
        profile_cfg["max_tokens"] = args.max_tokens
    if args.fold_tokens is not None:
        ft = config.normalise_fold_tokens(args.fold_tokens)
        if ft is None:
            profile_cfg.pop("fold_tokens", None)
        else:
            profile_cfg["fold_tokens"] = ft
    if args.set_default:
        cfg["default_profile"] = profile
    path = config.save_config(cfg)
    print(f"saved {path}")
    if args.show:
        _print_config(cfg)
    return 0


def _review_notice(review, *, standalone=False) -> None:
    if review and review.verdict in {"ERROR", "NO_VERDICT"}:
        detail = review.error or "reviewer did not return a verdict"
        suffix = "" if standalone else "; no repair attempted (re-run with: steward review)"
        print(f"steward: review {review.verdict}: {detail}{suffix}", file=sys.stderr)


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
    handle = _open_existing(args)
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
    handle = _open_existing(args)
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
    index = config.load_index()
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


def _cmd_undo(args) -> int:
    handle = _open_existing(args)
    if handle is None:
        return 1
    with handle:
        try:
            new_branch, target = _undo_in_store(handle.store, handle.branch_id, handle.entry, args.to, handle.cwd)
            print(f"undid to {target}; active branch {new_branch}")
            return 0
        except (Exception, KeyboardInterrupt) as exc:
            print(f"steward: undo {type(exc).__name__}: {exc}", file=sys.stderr)
            for note in getattr(exc, "__notes__", ()):
                print(f"steward: {note}", file=sys.stderr)
            return _interrupt_exit_code(exc) if isinstance(exc, KeyboardInterrupt) else 1


def _cmd_stats(args) -> int:
    summary = config.summarise_runs()
    if args.output == "json":
        print(json.dumps(summary, ensure_ascii=False))
    else:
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
    return 0


def _cmd_trace(args) -> int:
    handle = _open_existing(args)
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
        handle = _open_session(args)
    except Exception as exc:
        print(f"steward: {exc}", file=sys.stderr)
        return 1
    store, entry = handle.store, handle.entry
    telemetry = Telemetry()
    args.output = "text"
    progress = _TTYProgress(enabled=_progress_enabled(args))
    sink = _make_sink(args, progress)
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
                            store, handle.branch_id, entry, resolved, model_factory=_make_model))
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
                            store, handle.branch_id, entry, rest.strip() or None, handle.cwd)
                        print(f"undid to {target}; active branch {handle.branch_id}")
                    except Exception as exc:
                        print(f"undo failed: {exc}", file=sys.stderr)
                        for note in getattr(exc, "__notes__", ()):
                            print(note, file=sys.stderr)
                elif command == "/effort":
                    try:
                        resolved["reasoning_effort"] = _parse_effort(rest.strip() or "none")
                        print(f"effort: {resolved['reasoning_effort']}")
                    except ValueError as exc:
                        print(str(exc), file=sys.stderr)
                elif command == "/permissions":
                    try:
                        resolved["permissions"] = normalise_permissions(rest.strip(), default=resolved["permissions"])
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
            telemetry.on_record = session.make_usage_sink(
                handle.session_id, handle.cwd, resolved, main_branch_id=handle.branch_id)
            try:
                result = _run_async(session.execute_turn(
                    handle, text, resolved, telemetry, review=args.review, max_steps=args.max_steps,
                    on_event=sink, new_turn=new_turn, model_factory=_make_model,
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


def _positive_tokens(value: str) -> int:
    n = int(value)
    if n < 1:
        raise argparse.ArgumentTypeError("max_tokens must be a positive integer")
    return n


def _add_run_args(parser: argparse.ArgumentParser, *, top_level: bool,
                  include_review: bool = True) -> None:
    if top_level:
        parser.add_argument("-p", "--prompt", help="Prompt text for a one-shot run.")
    else:
        parser.add_argument("prompt", nargs="?", default=argparse.SUPPRESS,
                            help="Prompt text.")
        parser.add_argument("-p", "--prompt", dest="prompt_option", default=None,
                            help="Prompt text (alias for the positional prompt).")
    parser.add_argument("--cwd", default=None, help="Workspace directory.")
    parser.add_argument("-c", "--continue", dest="continue_", action="store_true",
                        help="Continue the most recent session for this workspace.")
    parser.add_argument("--session", default=None, help="Session id.")
    if include_review:
        parser.add_argument("--review", action="store_true", help="Run blind review and repair.")
        parser.add_argument("--new-turn", action="store_true",
                            help="Start an independent task in this session.")
    parser.add_argument("--check", action="append", dest="verification_commands",
                        help="Exact shell command required for verification. Repeat for multiple checks.")
    _add_model_args(parser)
    parser.add_argument("--output", choices=("text", "json", "jsonl"), default="text")


def _add_model_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--permissions", choices=VALID_PERMISSIONS, help="File access and tool permissions.")
    parser.add_argument("--base-url", default=None, help="Override OpenAI-compatible base URL.")
    parser.add_argument("--api", default=None, help="Wire API protocol (chat or responses).")
    parser.add_argument("--service-tier", default=None, help="Request service_tier (e.g. fast, priority, flex, none).")
    parser.add_argument("--api-key", default=None, help="Override API key.")
    parser.add_argument("--model", default=None, help="Override model id.")
    parser.add_argument("--profile", default=None, help="Config profile name.")
    parser.add_argument("--effort", default=None,
                        help="Reasoning effort (none/minimal/low/medium/high/xhigh/max/ultra).")
    parser.add_argument("--max-tokens", type=_positive_tokens, help="Maximum model output tokens.")
    parser.add_argument("--fold-tokens", default=None,
                        help="Causal fold high-water mark in tokens (e.g. 475k, 475000, none).")
    parser.add_argument("--max-steps", type=int, default=120, dest="max_steps")
    parser.add_argument("--no-guide", action="store_true", dest="no_guide")


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="steward")
    parser.add_argument("-V", "--version", action="version", version=f"%(prog)s {acp.VERSION}")
    _add_run_args(parser, top_level=True)
    sub = parser.add_subparsers(dest="command")

    acp_parser = sub.add_parser("acp", help="Serve the Agent Client Protocol on stdio.")
    _add_model_args(acp_parser)

    config_parser = sub.add_parser("config", help="Manage OpenAI-compatible profiles.")
    config_parser.add_argument("--profile", default=None)
    config_parser.add_argument("--permissions", choices=(*VALID_PERMISSIONS, "none"))
    config_parser.add_argument("--base-url", default=None)
    config_parser.add_argument("--api", default=None)
    config_parser.add_argument("--service-tier", default=None)
    config_parser.add_argument("--api-key", default=None)
    config_parser.add_argument("--model", default=None)
    config_parser.add_argument("--effort", default=None)
    config_parser.add_argument("--max-tokens", type=_positive_tokens)
    config_parser.add_argument("--fold-tokens", default=None)
    config_parser.add_argument("--set-default", action="store_true")
    config_parser.add_argument("--show", action="store_true")
    config_parser.add_argument("--check", action="store_true")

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

    for name in ("review", "diff", "status", "sessions", "undo", "stats"):
        child = sub.add_parser(name)
        if name in {"review", "diff", "status", "undo"}:
            child.add_argument("--cwd", default=argparse.SUPPRESS)
            child.add_argument("--session", default=argparse.SUPPRESS)
        if name in {"review", "status", "sessions", "stats"}:
            child.add_argument("--output", choices=("text", "json"), default=argparse.SUPPRESS)
        if name == "undo":
            child.add_argument("--to", default=None)
    return parser


def main(argv: list[str] | None = None) -> int:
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
        return _run_async(acp.run_acp_stdio(args))
    if args.command == "config":
        return _cmd_config(args)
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
    if args.command == "undo":
        return _cmd_undo(args)
    if args.command == "stats":
        return _cmd_stats(args)
    parser.error(f"unknown command: {args.command}")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
