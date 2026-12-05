"""Standard-library CLI for Steward: config, run, replay, review and sessions."""
from __future__ import annotations

import argparse
import asyncio
import getpass
import json
import os
import shutil
import signal
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any

from agent_runtime.batch import BatchRunner

from . import acp, config, loop, snapshots, trace
from .dag import Store
from .llm import OpenAIStreamClient, Telemetry
from .race_apply import apply_tree_delta
from .tools import DEFAULT_SYSTEM_PROMPT
from .workflows import RECON_READ_PROMPT, ReviewResult, blind_review, run_turn_inplace, speculative_race

_TEXT_PREVIEW = 160
_RACE_DEFAULT_STRATEGIES = (
    "Minimal surgical fix: isolate the exact root cause, make the smallest targeted code change, and verify with focused tests.",
    "Test-first verification: reproduce the failure or edge case with a test first, implement a clean fix, and run the relevant suite.",
    "Defensive boundary audit: inspect callers, types, and adjacent invariants before patching, then verify no regressions.",
)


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
        loop = asyncio.get_running_loop()
        handler.task = asyncio.current_task()
        registered = False
        try:
            try:
                loop.add_signal_handler(signal.SIGTERM, handler)
                registered = True
            except NotImplementedError:
                pass
            return await coro
        finally:
            handler.task = None
            if registered:
                loop.remove_signal_handler(signal.SIGTERM)
                signal.signal(signal.SIGTERM, handler)

    try:
        result = asyncio.run(run())
    except asyncio.CancelledError:
        if handler.requested:
            raise _SigtermInterrupt from None
        raise
    if handler.requested:
        raise _SigtermInterrupt
    return result


def _interrupt_exit_code(exc: KeyboardInterrupt) -> int:
    return 128 + (signal.SIGTERM if isinstance(exc, _SigtermInterrupt) else signal.SIGINT)


class _LeaseHeartbeat(threading.Thread):
    """Renew the owner's lease even while tools or synchronous snapshots are running."""

    def __init__(self, flush):
        super().__init__(daemon=True)
        self.flush = flush
        self.done = threading.Event()

    def run(self) -> None:
        while not self.done.wait(loop.HEARTBEAT_INTERVAL_SECONDS):
            self.flush()

    def stop(self) -> None:
        self.done.set()
        if self.is_alive():
            self.join()


def _make_model(resolved: dict, telemetry: Telemetry):
    """Factory kept separate so offline tests can replace it without networking."""
    if not resolved.get("base_url") or not resolved.get("model"):
        raise ValueError("base_url and model are required; run `steward config` first")
    return OpenAIStreamClient(
        resolved["base_url"], resolved["model"],
        api_key=resolved.get("api_key", ""),
        api=resolved.get("api"),
        service_tier=resolved.get("service_tier"),
        telemetry=telemetry,
        max_tokens=resolved.get("max_tokens"),
        fold_tokens=resolved.get("fold_tokens"),
        reasoning_effort=resolved.get("reasoning_effort"),
    )


def _resolved_for_run(args) -> dict:
    cfg = config.load_config()
    return config.resolve_profile(
        cfg,
        getattr(args, "profile", None),
        {
            "base_url": getattr(args, "base_url", None),
            "api": getattr(args, "api", None),
            "service_tier": getattr(args, "service_tier", None),
            "api_key": getattr(args, "api_key", None),
            "model": getattr(args, "model", None),
            "effort": getattr(args, "effort", None),
            "max_tokens": getattr(args, "max_tokens", None),
            "fold_tokens": getattr(args, "fold_tokens", None),
            "verification_commands": getattr(args, "verification_commands", None),
        },
    )


def _cwd(args) -> Path:
    return Path(getattr(args, "cwd", None) or os.getcwd()).expanduser().resolve()


def _find_session_entry(session_id: str) -> tuple[Path, dict] | None:
    for workspace, entry in config.load_index().items():
        if isinstance(entry, dict) and entry.get("session_id") == session_id:
            live = config.read_live_state(session_id)
            return Path(workspace), ({**entry, **live} if live else dict(entry))
    return None


def _new_entry(cwd: Path, session_id: str, branch_id: str, head_id: str,
               tree_id: str | None) -> dict:
    return {
        "session_id": session_id,
        "branch_id": branch_id,
        "base_node": head_id,
        "base_tree": tree_id,
        "workspace": str(cwd),
        "updated_ms": int(time.time() * 1000),
    }


def _reconcile_session_liveness(store: Store, entry: dict, cwd: Path | None, *,
                                persist: bool = True) -> None:
    sid = entry.get("session_id")
    if isinstance(sid, str) and sid:
        live_extra = config.read_live_state(sid)
        if live_extra:
            entry.update(live_extra)
    owner_pid = entry.get("owner_pid")
    if owner_pid is not None:
        owner_ns = entry.get("owner_ns")
        if owner_ns is not None and owner_ns != config.pid_namespace_id():
            if int(time.time() * 1000) - entry.get("updated_ms", 0) < 30_000:
                return
        elif config.is_pid_alive(owner_pid, entry.get("owner_token")):
            return
    healed = False
    active_bid = entry.get("branch_id")
    for branch in store.branches():
        if branch.branch_id in store.running_here or branch.state != "RUNNING":
            continue
        is_owned = (
            branch.branch_id == active_bid
            or trace._is_race_workspace(branch.workspace)
            or (owner_pid is not None and branch.workspace is not None)
        )
        if is_owned:
            store.set_state(branch.branch_id, "INCOMPLETE")
            healed = True
    changed_entry = False
    if owner_pid is not None:
        entry["owner_pid"] = None
        entry["owner_ns"] = None
        entry["owner_token"] = None
        changed_entry = True
    live_tel = entry.get("live_telemetry")
    if isinstance(live_tel, dict) and live_tel.get("in_flight") is not None:
        live_tel["in_flight"] = None
        changed_entry = True
    if persist and (healed or changed_entry) and isinstance(sid, str) and sid:
        try:
            config.write_live_state(sid, {
                "owner_pid": None,
                "owner_ns": None,
                "owner_token": None,
                "live_unrecorded": bool(entry.get("live_unrecorded")),
                "live_steps": entry.get("live_steps"),
                "live_telemetry": live_tel,
                "updated_ms": int(time.time() * 1000),
            })
        except Exception:  # noqa: BLE001
            pass


def _create_race_root(cwd: Path) -> Path:
    try:
        target_dev = os.stat(cwd).st_dev
    except OSError:
        target_dev = None
    candidates: list[Path] = []
    try:
        state_race = config.state_dir() / "race"
        state_race.mkdir(mode=0o700, parents=True, exist_ok=True)
        candidates.append(state_race)
    except OSError:
        pass
    for staging in candidates:
        try:
            if target_dev is None or os.stat(staging).st_dev == target_dev:
                return Path(tempfile.mkdtemp(prefix="steward-race-", dir=staging)).resolve()
        except OSError:
            continue
    return Path(tempfile.mkdtemp(prefix="steward-race-")).resolve()


def _open_store(path: Path) -> Store:
    store = Store(path)
    store.__enter__()
    return store


def _open_session(args, resolved: dict) -> tuple[Store, str, dict, Path]:
    config.ensure_state_dir()
    cwd = _cwd(args)
    entry = None
    session_id = getattr(args, "session", None)
    if session_id:
        found = _find_session_entry(session_id)
        if found is not None:
            stored_cwd, entry = found
            explicit_cwd = getattr(args, "cwd", None)
            if explicit_cwd is not None:
                if stored_cwd.resolve() != Path(explicit_cwd).expanduser().resolve():
                    raise ValueError(
                        f"session {session_id} belongs to {stored_cwd}, not {explicit_cwd}"
                    )
            else:
                cwd = stored_cwd
    elif getattr(args, "continue_", False):
        entry = config.lookup_session(cwd)
        if entry:
            session_id = entry.get("session_id")
    if entry is None:
        session_id = session_id or config.new_session_id()
        entry = None
        db_path = config.session_db_path(session_id)
        store = _open_store(db_path)
        guide = config.load_workspace_guide(cwd, enabled=not getattr(args, "no_guide", False))
        prompt = DEFAULT_SYSTEM_PROMPT + (f"\n\n{guide}" if guide else "")
        branch_id = store.create_root(cwd, prompt)
        branch = store.branch(branch_id)
        entry = _new_entry(cwd, session_id, branch_id, branch.head_id, branch.tree_id)
        config.update_session_index(cwd, entry)
        return store, branch_id, entry, cwd

    db_path = config.session_db_path(session_id)
    if not db_path.is_file():
        raise FileNotFoundError(f"session database is missing: {db_path}")
    store = _open_store(db_path)
    branch_id = entry.get("branch_id")
    if not isinstance(branch_id, str) or not branch_id:
        store.close()
        raise ValueError("session index has no active branch")
    try:
        store.branch(branch_id)
    except (KeyError, ValueError):
        store.close()
        raise ValueError("session branch no longer exists") from None
    _reconcile_session_liveness(store, entry, cwd, persist=True)
    return store, branch_id, entry, cwd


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
                    if self.enabled:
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


def _attach_progress(client, progress: _TTYProgress | None) -> None:
    if progress is not None and progress.enabled and hasattr(client, "on_delta"):
        client.on_delta = progress.on_delta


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


def _mark_running_incomplete(store: Store) -> None:
    try:
        store.reconnect()
    except Exception:  # noqa: BLE001 - report interruption even if the store is unavailable
        return
    for branch_id in store.running_here:
        try:
            if store.branch(branch_id).state == "RUNNING":
                store.set_state(branch_id, "INCOMPLETE")
        except Exception:  # noqa: BLE001 - recover remaining owned branches
            pass
    store.running_here.clear()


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


def _resolve_race_strategies(candidates: int | None,
                             strategies: list[str] | None) -> list[str]:
    if strategies:
        if candidates is not None and len(strategies) != candidates:
            raise ValueError(
                f"steward race: --candidates ({candidates}) does not match "
                f"--strategy count ({len(strategies)})"
            )
        if len(strategies) < 2:
            raise ValueError("steward race: requires at least 2 candidates")
        return list(strategies)
    count = 3 if candidates is None else candidates
    if count < 2:
        raise ValueError("steward race: --candidates must be >= 2")
    if count <= len(_RACE_DEFAULT_STRATEGIES):
        return list(_RACE_DEFAULT_STRATEGIES[:count])
    result = list(_RACE_DEFAULT_STRATEGIES)
    for idx in range(len(_RACE_DEFAULT_STRATEGIES), count):
        base = _RACE_DEFAULT_STRATEGIES[idx % len(_RACE_DEFAULT_STRATEGIES)]
        result.append(f"{base} (variant {idx + 1})")
    return result


def _review_payload(review: ReviewResult | None) -> dict | None:
    if review is None:
        return None
    return {
        "branch_id": review.branch_id,
        "verdict": review.verdict,
        "reason": review.reason,
        "text": review.text,
        "steps": review.steps,
        "state": review.state,
        "skipped": review.skipped,
        "tool_counts": review.tool_counts,
    }


def _telemetry_payload(telemetry: Telemetry) -> dict:
    summary = telemetry.summary()
    summary["calls"] = summary.get("requests", 0)
    return summary


_RUN_TELEMETRY_KEYS = (
    "calls", "attempts", "failed_attempts", "retries", "last_error",
    "prompt_tokens", "cached_tokens", "uncached_tokens", "cache_hit_rate",
    "append_only_rate", "completion_tokens", "reasoning_tokens", "service_tier",
    "in_flight",
)


def _run_telemetry(telemetry: Telemetry) -> dict:
    summary = _telemetry_payload(telemetry)
    return {key: summary.get(key) for key in _RUN_TELEMETRY_KEYS}


def _record_run(*, session_id: str, branch_id: str, cwd: Path, resolved: dict,
                review_enabled: bool, result, telemetry: Telemetry,
                elapsed_ms: float) -> None:
    review = _review_payload(result.review) if result.review is not None else None
    config.append_run({
        "session_id": session_id,
        "branch_id": branch_id,
        "cwd": str(cwd),
        "model": resolved.get("model"),
        "reasoning_effort": resolved.get("reasoning_effort"),
        "review_enabled": bool(review_enabled),
        "state": result.state,
        "steps": result.steps,
        "elapsed_ms": round(elapsed_ms, 3),
        "error": result.error,
        "folded": result.folded,
        "tool_counts": result.tool_counts,
        "files_changed": result.files_changed,
        "review_verdict": review["verdict"] if review else None,
        "telemetry": _run_telemetry(telemetry),
    })


def _result_payload(*, session_id: str, result, elapsed_ms: float,
                    telemetry: Telemetry) -> dict:
    return {
        "schema": "steward.result.v1",
        "session_id": session_id,
        "branch_id": result.branch_id,
        "head_id": result.head_id,
        "tree_id": result.tree_id,
        "state": result.state,
        "steps": result.steps,
        "text": result.text,
        "error": result.error,
        "files_changed": result.files_changed,
        "review": _review_payload(result.review),
        "telemetry": _telemetry_payload(telemetry),
        "elapsed_ms": round(elapsed_ms, 3),
    }


async def _execute_turn(store: Store, branch_id: str, prompt: str, resolved: dict,
                        telemetry: Telemetry, args, sink,
                        baseline_tree: str | None = None,
                        progress: _TTYProgress | None = None, *,
                        new_turn: bool = False) -> tuple[Any, Path]:
    cwd = Path(store.branch(branch_id).workspace or _cwd(args)).resolve()
    client = _make_model(resolved, telemetry)
    _attach_progress(client, progress)
    result = await run_turn_inplace(
        store, branch_id, prompt, client, BatchRunner(4),
        baseline_tree=baseline_tree,
        review=bool(getattr(args, "review", False)),
        max_steps=int(getattr(args, "max_steps", 120)),
        env=None,
        spill_dir=config.state_dir() / "spill",
        on_event=sink,
        verification_commands=resolved.get("verification_commands", ()),
        new_turn=new_turn,
    )
    return result, cwd


def _cmd_run(args) -> int:
    prompt, code = _resolve_prompt(args, "steward run")
    if code != 0 or prompt is None:
        return code
    try:
        resolved = _resolved_for_run(args)
        store, branch_id, entry, cwd = _open_session(args, resolved)
    except Exception as exc:  # noqa: BLE001 - CLI reports cleanly
        print(f"steward: {exc}", file=sys.stderr)
        return 1
    session_id = entry["session_id"]
    index_lock = threading.Lock()
    steps_seen = [0]

    def flush_live(*, unrecorded: bool | None = None, clear_owner: bool = False) -> None:
        if clear_owner:
            heartbeat.stop()
        with index_lock:
            entry["live_steps"] = steps_seen[0]
            entry["live_telemetry"] = _run_telemetry(telemetry)
            if unrecorded is not None:
                entry["live_unrecorded"] = unrecorded
            if clear_owner:
                entry["owner_pid"] = entry["owner_ns"] = entry["owner_token"] = None
            now_ms = int(time.time() * 1000)
            entry["updated_ms"] = now_ms
            try:
                config.write_live_state(session_id, {
                    "owner_pid": entry.get("owner_pid"),
                    "owner_ns": entry.get("owner_ns"),
                    "owner_token": entry.get("owner_token"),
                    "live_unrecorded": bool(entry.get("live_unrecorded")),
                    "live_steps": entry["live_steps"],
                    "live_telemetry": entry["live_telemetry"],
                    "updated_ms": now_ms,
                })
            except Exception:  # noqa: BLE001
                pass

    heartbeat = _LeaseHeartbeat(flush_live)
    telemetry = Telemetry(on_change=flush_live)
    progress = _TTYProgress(enabled=_progress_enabled(args))
    raw_sink = _make_sink(args, progress)

    def sink(event: dict) -> None:
        etype = event.get("type")
        if etype == "step.committed":
            steps_seen[0] += 1
            flush_live()
        raw_sink(event)

    started = time.monotonic()
    try:
        entry["owner_pid"] = os.getpid()
        entry["owner_ns"] = config.pid_namespace_id()
        entry["owner_token"] = config.proc_start_token(os.getpid())
        entry["live_steps"] = 0
        flush_live(unrecorded=True)
        heartbeat.start()
        sink({"type": "session.started", "session_id": session_id,
              "branch_id": branch_id, "cwd": str(cwd),
              "model": resolved.get("model"), "review": bool(args.review)})
        result, cwd = _run_async(
            _execute_turn(store, branch_id, prompt, resolved, telemetry, args, sink,
                          baseline_tree=entry.get("base_tree"), progress=progress,
                          new_turn=args.new_turn))
        progress.clear()
        elapsed_ms = (time.monotonic() - started) * 1000.0
        entry["branch_id"] = result.branch_id
        steps_seen[0] = result.steps
        config.update_session_index(cwd, {
            k: v for k, v in entry.items()
            if k not in {"owner_pid", "owner_ns", "owner_token", "live_unrecorded"}
        })
        _record_run(session_id=session_id, branch_id=result.branch_id, cwd=cwd,
                    resolved=resolved, review_enabled=bool(args.review),
                    result=result, telemetry=telemetry, elapsed_ms=elapsed_ms)
        flush_live(unrecorded=False, clear_owner=True)
        if result.review is not None:
            sink({"type": "review.finished", "branch_id": result.review.branch_id,
                  "verdict": result.review.verdict, "reason": result.review.reason,
                  "steps": result.review.steps})
        sink({"type": "turn.completed", "session_id": session_id,
              "branch_id": result.branch_id, "state": result.state,
              "steps": result.steps, "files_changed": result.files_changed})
        progress.clear()
        if result.error:
            print(f"steward: run failed: {result.error}", file=sys.stderr)
        if args.output == "json":
            print(json.dumps(_result_payload(session_id=session_id, result=result,
                                             elapsed_ms=elapsed_ms, telemetry=telemetry),
                             ensure_ascii=False))
        elif args.output == "text":
            if result.text:
                print(result.text)
        return 0 if result.state == "COMPLETE" else 1
    except KeyboardInterrupt as exc:
        progress.clear()
        elapsed_ms = (time.monotonic() - started) * 1000.0
        _mark_running_incomplete(store)
        try:
            entry["updated_ms"] = int(time.time() * 1000)
            config.update_session_index(cwd, entry)
        except Exception:  # noqa: BLE001
            pass
        try:
            baseline = entry.get("base_tree")
            curr_tree = store.tree_id(branch_id)
            changed = (snapshots.changed_files(store.db, baseline, curr_tree)
                       if baseline and curr_tree else [])
        except Exception:  # noqa: BLE001
            changed = []
        try:
            config.append_run({
                "session_id": session_id, "branch_id": branch_id, "cwd": str(cwd),
                "model": resolved.get("model"),
                "reasoning_effort": resolved.get("reasoning_effort"),
                "review_enabled": bool(args.review), "state": "INCOMPLETE",
                "steps": steps_seen[0], "elapsed_ms": round(elapsed_ms, 3), "folded": 0,
                "tool_counts": {}, "files_changed": changed, "review_verdict": None,
                "telemetry": _run_telemetry(telemetry),
                "error": "SIGTERM" if isinstance(exc, _SigtermInterrupt) else "KeyboardInterrupt",
            })
            flush_live(unrecorded=False, clear_owner=True)
        except Exception:  # noqa: BLE001
            flush_live(clear_owner=True)
        print(
            f'steward: interrupted; session {session_id} saved as INCOMPLETE '
            '(resume with: steward -c -p "...")',
            file=sys.stderr,
        )
        return _interrupt_exit_code(exc)
    except Exception as exc:  # noqa: BLE001 - every failed run is still recorded
        progress.clear()
        elapsed_ms = (time.monotonic() - started) * 1000.0
        try:
            config.append_run({
                "session_id": session_id, "branch_id": branch_id, "cwd": str(cwd),
                "model": resolved.get("model"),
                "reasoning_effort": resolved.get("reasoning_effort"),
                "review_enabled": bool(args.review), "state": "FAILED",
                "steps": 0, "elapsed_ms": round(elapsed_ms, 3), "folded": 0,
                "tool_counts": {}, "files_changed": [], "review_verdict": None,
                "telemetry": _run_telemetry(telemetry),
                "error": f"{type(exc).__name__}: {exc}",
            })
            flush_live(unrecorded=False, clear_owner=True)
        except Exception:  # noqa: BLE001 - never mask the original error
            flush_live(clear_owner=True)
        print(f"steward: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    finally:
        heartbeat.stop()
        progress.clear()
        store.close()


def _cmd_race(args) -> int:
    prompt, code = _resolve_prompt(args, "steward race")
    if code != 0 or prompt is None:
        return code
    try:
        strategies = _resolve_race_strategies(
            getattr(args, "candidates", None),
            getattr(args, "strategies", None),
        )
    except ValueError as exc:
        print(str(exc), file=sys.stderr)
        return 2
    raw_recon_steps = getattr(args, "recon_steps", None)
    if raw_recon_steps is not None:
        if type(raw_recon_steps) is not int or raw_recon_steps < 0:
            print("steward race: --recon-steps must be an integer >= 0", file=sys.stderr)
            return 2
        recon_steps = raw_recon_steps
    else:
        recon_steps = 6 if bool(getattr(args, "recon", False)) else 0
    n = len(strategies)
    try:
        resolved = _resolved_for_run(args)
        store, branch_id, entry, cwd = _open_session(args, resolved)
    except Exception as exc:  # noqa: BLE001
        print(f"steward: {exc}", file=sys.stderr)
        return 1

    session_id = entry["session_id"]
    index_lock = threading.Lock()
    steps_seen = [0]

    def flush_live(*, unrecorded: bool | None = None, clear_owner: bool = False) -> None:
        if clear_owner:
            heartbeat.stop()
        with index_lock:
            entry["live_steps"] = steps_seen[0]
            entry["live_telemetry"] = _run_telemetry(telemetry)
            if unrecorded is not None:
                entry["live_unrecorded"] = unrecorded
            if clear_owner:
                entry["owner_pid"] = entry["owner_ns"] = entry["owner_token"] = None
            now_ms = int(time.time() * 1000)
            entry["updated_ms"] = now_ms
            try:
                config.write_live_state(session_id, {
                    "owner_pid": entry.get("owner_pid"),
                    "owner_ns": entry.get("owner_ns"),
                    "owner_token": entry.get("owner_token"),
                    "live_unrecorded": bool(entry.get("live_unrecorded")),
                    "live_steps": entry["live_steps"],
                    "live_telemetry": entry["live_telemetry"],
                    "updated_ms": now_ms,
                })
            except Exception:  # noqa: BLE001
                pass

    heartbeat = _LeaseHeartbeat(flush_live)
    telemetry = Telemetry(on_change=flush_live)
    progress = _TTYProgress(enabled=_progress_enabled(args))
    raw_sink = _make_sink(args, progress)

    def sink(event: dict) -> None:
        etype = event.get("type")
        if etype == "step.committed":
            steps_seen[0] += 1
            flush_live()
        raw_sink(event)

    started = time.monotonic()
    race_root: Path | None = None
    try:
        race_root = _create_race_root(cwd)
        entry["owner_pid"] = os.getpid()
        entry["owner_ns"] = config.pid_namespace_id()
        entry["owner_token"] = config.proc_start_token(os.getpid())
        entry["live_steps"] = 0
        flush_live(unrecorded=True)
        heartbeat.start()
        base_branch = store.branch(branch_id)
        base_node = base_branch.head_id
        baseline_tree = entry.get("base_tree") or base_branch.tree_id
        if baseline_tree is not None:
            baseline_tree = snapshots.race_base(store.db, baseline_tree)
        verification_commands = resolved.get("verification_commands", ())
        locked = store.verification_contract(branch_id)
        if locked is not None:
            verification_commands = locked.commands or verification_commands
            if not verification_commands:
                raise ValueError(
                    "the pending task requires verification; supply --check for the race "
                    "or start an independent session"
                )
        live_tree = snapshots.capture(
            store.db, cwd, base_tree_id=base_branch.tree_id,
            protected=snapshots.database_files(store.db),
        )
        workspaces = [race_root / f"c{i}" for i in range(n)]

        def _link_heavy_deps(candidate_ws: Path) -> None:
            for name in ("node_modules", ".venv"):
                src = cwd / name
                dst = candidate_ws / name
                if src.is_dir() and not dst.exists() and not dst.is_symlink():
                    dst.symlink_to(src.resolve(), target_is_directory=True)

        share_deps = not bool(getattr(args, "no_share_deps", False))
        sink({"type": "session.started", "session_id": session_id,
              "branch_id": branch_id, "cwd": str(cwd),
              "model": resolved.get("model"), "mode": "race",
              "candidates": n, "recon_steps": recon_steps})
        client = _make_model(resolved, telemetry)
        _attach_progress(client, progress)
        race = _run_async(speculative_race(
            store, base_node, prompt, client, BatchRunner(max(4, n * 2)),
            source_branch=branch_id,
            workspaces=workspaces,
            strategies=strategies,
            max_steps=int(getattr(args, "max_steps", 120)),
            recon_steps=recon_steps,
            env=None,
            spill_dir=config.state_dir() / "spill",
            cleanup_losers=True,
            setup_workspace=_link_heavy_deps if share_deps else None,
            on_event=sink,
            base_tree=live_tree,
            verification_commands=verification_commands,
            default_system_prompt=base_branch.system_prompt or DEFAULT_SYSTEM_PROMPT,
        ))
        progress.clear()
        elapsed_ms = (time.monotonic() - started) * 1000.0

        active_branch = branch_id
        winner_result = race.results.get(race.winner_branch) if race.winner_branch else None
        materialized = False
        final_tree = store.tree_id(active_branch)
        if race.winner_branch and race.winner_tree and race.winner_tree != live_tree:
            winner_branch_obj = store.branch(race.winner_branch)

            def publish(merged_tree: str) -> None:
                nonlocal active_branch, materialized
                merged_branch = store.fork_in_place(
                    winner_branch_obj.head_id, cwd,
                    system_prompt=base_branch.system_prompt,
                    source_branch=race.winner_branch, tree_id=merged_tree,
                )
                if verification_commands and merged_tree != race.winner_tree:
                    store.require_verification(merged_branch, live_tree, verification_commands, warned=False)
                    store.set_state(merged_branch, "INCOMPLETE")
                elif winner_branch_obj.state == "COMPLETE":
                    store.set_state(merged_branch, "COMPLETE")
                updated_entry = {**entry, "branch_id": merged_branch,
                                 "updated_ms": int(time.time() * 1000)}
                config.update_session_index(cwd, updated_entry)
                entry.update(updated_entry)
                active_branch = merged_branch
                materialized = True

            final_tree = apply_tree_delta(store.db, cwd, live_tree, race.winner_tree, publish)

        if materialized:
            final_state = store.branch(active_branch).state
        else:
            cand_states = [r.state for r in race.results.values()]
            final_state = (
                "FAILED" if cand_states and all(s == "FAILED" for s in cand_states)
                else "INCOMPLETE"
            )
        files_changed = (snapshots.changed_files(store.db, baseline_tree, final_tree)
                         if baseline_tree and final_tree else [])
        total_steps = race.recon_steps + sum(r.steps for r in race.results.values())
        total_folded = sum(r.folded for r in race.results.values())
        tool_counts: dict[str, int] = {}
        candidates_payload: list[dict[str, Any]] = []
        for cand_branch, cand_res in race.results.items():
            cand_tools = dict(cand_res.tool_counts)
            for name, count in cand_tools.items():
                tool_counts[name] = tool_counts.get(name, 0) + count
            cand_tree = cand_res.tree_id or store.tree_id(cand_branch)
            cand_files = (snapshots.changed_files(store.db, baseline_tree, cand_tree)
                          if baseline_tree and cand_tree else [])
            candidates_payload.append({
                "branch_id": cand_branch,
                "winner": cand_branch == race.winner_branch,
                "state": cand_res.state,
                "steps": cand_res.steps,
                "tree_id": cand_tree,
                "verification": race.verification.get(cand_branch, "unknown"),
                "files_changed": cand_files,
                "error": cand_res.error,
                "tool_counts": cand_tools,
            })

        winner_text = winner_result.text if winner_result is not None else ""
        winner_verification = race.verification.get(race.winner_branch, "unknown")
        active_verification = winner_verification if final_tree == race.winner_tree else "unknown"
        if materialized and verification_commands and active_verification != "passed":
            winner_error = "concurrent workspace changes require verification on the merged tree"
        elif winner_result is not None:
            winner_error = winner_result.error
        elif verification_commands:
            winner_error = "no complete candidate passed every configured verification command"
        else:
            winner_error = "no complete candidate"
        steps_seen[0] = total_steps
        entry["branch_id"] = active_branch
        config.append_run({
            "session_id": session_id,
            "branch_id": active_branch,
            "cwd": str(cwd),
            "mode": "race",
            "candidates": n,
            "recon_branch": race.recon_branch,
            "recon_steps": race.recon_steps,
            "winner_branch": race.winner_branch,
            "tree_id": final_tree,
            "verification": active_verification,
            "winner_verification": winner_verification,
            "model": resolved.get("model"),
            "reasoning_effort": resolved.get("reasoning_effort"),
            "review_enabled": False,
            "state": final_state,
            "steps": total_steps,
            "elapsed_ms": round(elapsed_ms, 3),
            "error": winner_error,
            "folded": total_folded,
            "tool_counts": tool_counts,
            "files_changed": files_changed,
            "review_verdict": None,
            "telemetry": _run_telemetry(telemetry),
        })
        flush_live(unrecorded=False, clear_owner=True)
        sink({"type": "turn.completed", "session_id": session_id,
              "branch_id": active_branch, "winner_branch": race.winner_branch,
              "state": final_state, "steps": total_steps,
              "files_changed": files_changed, "mode": "race"})
        progress.clear()
        if args.output == "json":
            print(json.dumps({
                "schema": "steward.race.v1",
                "session_id": session_id,
                "branch_id": active_branch,
                "recon_branch": race.recon_branch,
                "recon_steps": race.recon_steps,
                "winner_branch": race.winner_branch,
                "tree_id": final_tree,
                "verification": active_verification,
                "winner_verification": winner_verification,
                "state": final_state,
                "error": winner_error,
                "candidates": candidates_payload,
                "files_changed": files_changed,
                "text": winner_text,
                "telemetry": _telemetry_payload(telemetry),
                "elapsed_ms": round(elapsed_ms, 3),
            }, ensure_ascii=False))
        elif args.output == "text":
            print(
                f"steward race: winner={race.winner_branch or 'none'} "
                f"state={final_state} verification={active_verification} "
                f"candidates={n} files_changed={len(files_changed)}",
                file=sys.stderr,
            )
            if winner_error:
                print(f"steward: {winner_error}", file=sys.stderr)
            if winner_text:
                print(winner_text)
        return 0 if (materialized and final_state == "COMPLETE") else 1
    except KeyboardInterrupt as exc:
        progress.clear()
        for note in getattr(exc, "__notes__", ()):
            print(f"steward: {note}", file=sys.stderr)
        if entry.get("branch_id") != branch_id:
            flush_live(clear_owner=True)
            print(f"steward: interrupted after applying winner {entry['branch_id']}", file=sys.stderr)
            return _interrupt_exit_code(exc)
        elapsed_ms = (time.monotonic() - started) * 1000.0
        _mark_running_incomplete(store)
        try:
            baseline = entry.get("base_tree")
            curr_tree = store.tree_id(branch_id)
            changed = (snapshots.changed_files(store.db, baseline, curr_tree)
                       if baseline and curr_tree else [])
        except Exception:  # noqa: BLE001
            changed = []
        try:
            config.append_run({
                "session_id": session_id, "branch_id": branch_id, "cwd": str(cwd),
                "mode": "race", "candidates": n, "winner_branch": None,
                "model": resolved.get("model"),
                "reasoning_effort": resolved.get("reasoning_effort"),
                "review_enabled": False, "state": "INCOMPLETE",
                "steps": steps_seen[0], "elapsed_ms": round(elapsed_ms, 3), "folded": 0,
                "tool_counts": {}, "files_changed": changed, "review_verdict": None,
                "telemetry": _run_telemetry(telemetry),
                "error": "SIGTERM" if isinstance(exc, _SigtermInterrupt) else "KeyboardInterrupt",
            })
            flush_live(unrecorded=False, clear_owner=True)
        except Exception:  # noqa: BLE001
            flush_live(clear_owner=True)
        print(
            f'steward: interrupted; session {session_id} saved as INCOMPLETE '
            '(resume with: steward -c -p "...")',
            file=sys.stderr,
        )
        return _interrupt_exit_code(exc)
    except Exception as exc:  # noqa: BLE001
        progress.clear()
        elapsed_ms = (time.monotonic() - started) * 1000.0
        try:
            config.append_run({
                "session_id": session_id, "branch_id": branch_id, "cwd": str(cwd),
                "mode": "race", "candidates": n, "winner_branch": None,
                "model": resolved.get("model"),
                "reasoning_effort": resolved.get("reasoning_effort"),
                "review_enabled": False, "state": "FAILED",
                "steps": 0, "elapsed_ms": round(elapsed_ms, 3), "folded": 0,
                "tool_counts": {}, "files_changed": [], "review_verdict": None,
                "telemetry": _run_telemetry(telemetry),
                "error": f"{type(exc).__name__}: {exc}",
            })
            flush_live(unrecorded=False, clear_owner=True)
        except Exception:  # noqa: BLE001
            flush_live(clear_owner=True)
        print(f"steward: {type(exc).__name__}: {exc}", file=sys.stderr)
        for note in getattr(exc, "__notes__", ()):
            print(f"steward: {note}", file=sys.stderr)
        return 1
    finally:
        heartbeat.stop()
        progress.clear()
        if race_root is not None:
            shutil.rmtree(race_root, ignore_errors=True)
        store.close()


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
            models = config.list_remote_models(
                profile_cfg["base_url"], profile_cfg.get("api_key", ""))
            if models:
                print("可选模型: " + ", ".join(models))
        except Exception as exc:  # noqa: BLE001 - discovery is optional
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
        except Exception as exc:  # noqa: BLE001
            print(f"config check failed: {exc}", file=sys.stderr)
            return 1
        print("\n".join(models) if models else "(no models returned)")
        return 0
    updates = any(
        value is not None
        for value in (args.base_url, args.api, args.service_tier, args.api_key,
                      args.model, args.effort, args.max_tokens, args.fold_tokens)
    )
    if not updates and not args.set_default:
        if sys.stdin.isatty() and sys.stdout.isatty():
            return _interactive_config(cfg, profile)
        print("no config changes requested; use --base-url/--model/--api-key or --show",
              file=sys.stderr)
        return 2
    profile_cfg = cfg.setdefault("profiles", {}).setdefault(profile, {})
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


def _open_existing(args) -> tuple[Store, str, dict, Path]:
    session_id = getattr(args, "session", None)
    found = _find_session_entry(session_id) if session_id else None
    if session_id and found is None:
        try:
            db_path = config.session_db_path(session_id)
        except ValueError:
            db_path = None
        if db_path is not None and db_path.is_file():
            store = _open_store(db_path)
            branches = store.branches()
            if not branches:
                store.close()
                raise ValueError("session database has no branches")
            primary = [
                b for b in branches
                if b.workspace is not None and not trace._is_race_workspace(b.workspace)
            ]
            chosen = primary[-1] if primary else branches[-1]
            ws = Path(chosen.workspace) if chosen.workspace is not None else _cwd(args)
            explicit_cwd = getattr(args, "cwd", None)
            if chosen.workspace is not None and explicit_cwd is not None:
                if ws.resolve() != Path(explicit_cwd).expanduser().resolve():
                    store.close()
                    raise ValueError(
                        f"session {session_id} belongs to {ws}, not {explicit_cwd}"
                    )
            root_chain = store.raw_chain(branches[0].branch_id)
            entry = {
                "session_id": session_id,
                "branch_id": chosen.branch_id,
                "base_node": root_chain[0]["id"] if root_chain else chosen.head_id,
                "base_tree": store.root_tree(branches[0].branch_id),
                "workspace": str(ws),
                "updated_ms": chosen.created_ms or 0,
            }
            _reconcile_session_liveness(store, entry, ws.resolve(), persist=False)
            return store, chosen.branch_id, entry, ws.resolve()
        raise ValueError(f"unknown session: {session_id}")
    if found is None:
        cwd = _cwd(args)
        entry = config.lookup_session(cwd)
        if entry is None:
            raise ValueError("no session for this workspace; run `steward run` first")
    else:
        cwd, entry = found
        explicit_cwd = getattr(args, "cwd", None)
        if explicit_cwd is not None:
            if cwd.resolve() != Path(explicit_cwd).expanduser().resolve():
                raise ValueError(
                    f"session {session_id} belongs to {cwd}, not {explicit_cwd}"
                )
    sid = entry.get("session_id")
    if not isinstance(sid, str):
        raise ValueError("session index has no session_id")
    store = _open_store(config.session_db_path(sid))
    branch_id = entry.get("branch_id")
    if not isinstance(branch_id, str):
        store.close()
        raise ValueError("session index has no active branch")
    try:
        store.branch(branch_id)
    except (KeyError, ValueError):
        store.close()
        raise ValueError("session branch no longer exists") from None
    _reconcile_session_liveness(store, entry, cwd.resolve(), persist=True)
    return store, branch_id, entry, cwd.resolve()


def _last_user_task(store: Store, branch_id: str) -> str:
    for message in reversed(store.projection(branch_id)):
        text = str(message.get("content", ""))
        if (message.get("role") == "user"
                and text != RECON_READ_PROMPT
                and not text.startswith("[Earlier work folded:")
                and not text.startswith("[Race candidate ")):
            return text
    return "Review the current workspace changes."


def _cmd_review(args) -> int:
    try:
        store, branch_id, entry, cwd = _open_existing(args)
    except Exception as exc:  # noqa: BLE001
        print(f"steward: {exc}", file=sys.stderr)
        return 1
    try:
        branch = store.branch(branch_id)
        current_tree = branch.tree_id
        baseline = entry.get("base_tree")
        files = (snapshots.changed_files(store.db, baseline, current_tree)
                 if baseline and current_tree else [])
        if not files:
            print("No changes to review.")
            return 0
        resolved = _resolved_for_run(args)
        review = _run_async(blind_review(
            store, branch.head_id, _last_user_task(store, branch_id),
            _make_model(resolved, Telemetry()), BatchRunner(4),
            baseline_tree=baseline, max_steps=8,
            spill_dir=config.state_dir() / "spill",
        ))
        payload = _review_payload(review)
        if args.output == "json":
            print(json.dumps({"schema": "steward.review.v1", **payload},
                             ensure_ascii=False))
        else:
            print(f"{review.verdict}: {review.reason}")
        return 0 if review.verdict == "APPROVED" else 1
    except KeyboardInterrupt as exc:
        _mark_running_incomplete(store)
        print("steward: review interrupted", file=sys.stderr)
        return _interrupt_exit_code(exc)
    finally:
        store.close()


def _cmd_diff(args) -> int:
    try:
        store, branch_id, entry, _cwd = _open_existing(args)
    except Exception as exc:  # noqa: BLE001
        print(f"steward: {exc}", file=sys.stderr)
        return 1
    try:
        baseline = entry.get("base_tree")
        current = store.tree_id(branch_id)
        text = (snapshots.tree_diff(store.db, baseline, current)
                if baseline and current else "")
        if text:
            sys.stdout.write(text)
        else:
            print("No changes.")
        return 0
    finally:
        store.close()


def _status_payload(store: Store, branch_id: str, entry: dict) -> dict:
    branch = store.branch(branch_id)
    baseline = entry.get("base_tree")
    files = (snapshots.changed_files(store.db, baseline, branch.tree_id)
             if baseline and branch.tree_id else [])
    verification_required = store.verification_contract(branch_id) is not None
    candidates: list[dict[str, Any]] = []
    recon_running = False
    cand_idx = 0
    for item in store.branches():
        if item.branch_id == branch_id:
            continue
        chain = store.raw_chain(item.branch_id)
        ancestors = {node["id"] for node in chain}
        if item.workspace is None and item.state == "RUNNING" and branch.head_id in ancestors:
            recon_running = True
        if trace._classify_branch(item, chain, branch_id) != "candidate":
            continue
        if item.state != "RUNNING" and branch.head_id not in ancestors:
            continue
        last_ts = item.created_ms or 0
        fork_idx = None
        for idx, node in enumerate(chain):
            if node.get("created_ms"):
                last_ts = max(last_ts, int(node["created_ms"]))
            msgs = node.get("messages", [])
            if any(
                m.get("role") == "user"
                and (
                    str(m.get("content", "")).startswith("[Race candidate ")
                    or "\n\nStrategy: " in str(m.get("content", ""))
                )
                for m in msgs
            ):
                fork_idx = idx
        if fork_idx is None:
            base_idx = next(
                (i for i, node in enumerate(chain) if node["id"] == branch.head_id),
                -1,
            )
            for idx in range(base_idx + 1, len(chain)):
                if any(m.get("role") == "user" for m in chain[idx].get("messages", [])):
                    fork_idx = idx
                    break
        cand_slice = chain[(fork_idx + 1) if fork_idx is not None else 0:]
        cand_steps = sum(
            1 for node in cand_slice
            if any(m.get("role") == "assistant" for m in node.get("messages", []))
        )
        candidates.append({
            "candidate": cand_idx,
            "branch_id": item.branch_id,
            "state": item.state,
            "steps": cand_steps,
            "head_id": item.head_id,
            "tree_id": item.tree_id,
            "last_ts_ms": last_ts,
        })
        cand_idx += 1
    effective_state = (
        "RUNNING"
        if (recon_running or any(c["state"] == "RUNNING" for c in candidates))
        else branch.state
    )
    payload: dict[str, Any] = {
        "session_id": entry.get("session_id"),
        "branch_id": branch_id,
        "head_id": branch.head_id,
        "tree_id": branch.tree_id,
        "workspace": str(branch.workspace) if branch.workspace else None,
        "state": effective_state,
        "owner_pid": entry.get("owner_pid"),
        "verification_required": verification_required,
        "base_tree": baseline,
        "files_changed": files,
        "live_steps": entry.get("live_steps"),
        "live_telemetry": entry.get("live_telemetry"),
        "receipts": store.receipts(branch_id, limit=5),
    }
    if candidates:
        payload["candidates"] = candidates
    return payload


def _cmd_status(args) -> int:
    try:
        store, branch_id, entry, _cwd = _open_existing(args)
    except Exception as exc:  # noqa: BLE001
        print(f"steward: {exc}", file=sys.stderr)
        return 1
    try:
        payload = _status_payload(store, branch_id, entry)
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
    finally:
        store.close()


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


def _undo_in_store(store: Store, branch_id: str, entry: dict, target: str | None,
                   cwd: Path) -> tuple[str, str]:
    branch = store.branch(branch_id)
    chain = store.raw_chain(branch_id)
    chain_ids = {node["id"] for node in chain}
    if target is None:
        user_nodes = [
            node for node in chain
            if any(
                message.get("role") == "user"
                and str(message.get("content", "")) != RECON_READ_PROMPT
                and not str(message.get("content", "")).startswith("[Race candidate ")
                for message in node["messages"]
            )
        ]
        if not user_nodes:
            raise ValueError("no user turn to undo")
        target = user_nodes[-1].get("parent")
        if target is None:
            raise ValueError("the first user turn has no parent node")
    if target not in chain_ids:
        raise ValueError(f"node is not an ancestor of the current branch: {target}")
    target_tree = store.node(target)["tree_id"]
    current_tree = branch.tree_id
    if target_tree is None:
        raise ValueError("target node has no snapshot")
    if current_tree is None:
        raise ValueError("current branch has no snapshot")

    def publish(merged: str) -> None:
        new_branch = store.fork_in_place(target, cwd, source_branch=branch_id, tree_id=merged)
        updated = {**entry, "branch_id": new_branch, "updated_ms": int(time.time() * 1000)}
        config.update_session_index(cwd, updated)
        entry.update(updated)

    apply_tree_delta(store.db, cwd, current_tree, target_tree, publish)
    return entry["branch_id"], target


def _cmd_undo(args) -> int:
    try:
        store, branch_id, entry, cwd = _open_existing(args)
    except Exception as exc:  # noqa: BLE001
        print(f"steward: {exc}", file=sys.stderr)
        return 1
    try:
        new_branch, target = _undo_in_store(store, branch_id, entry, args.to, cwd)
        print(f"undid to {target}; active branch {new_branch}")
        return 0
    except (Exception, KeyboardInterrupt) as exc:
        print(f"steward: undo {type(exc).__name__}: {exc}", file=sys.stderr)
        for note in getattr(exc, "__notes__", ()):
            print(f"steward: {note}", file=sys.stderr)
        return _interrupt_exit_code(exc) if isinstance(exc, KeyboardInterrupt) else 1
    finally:
        store.close()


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
    try:
        store, branch_id, entry, _cwd = _open_existing(args)
    except Exception as exc:  # noqa: BLE001
        print(f"steward: {exc}", file=sys.stderr)
        return 1
    try:
        payload = trace.build_session_trace(
            store,
            active_branch_id=branch_id,
            entry=entry,
            runs_path=config.runs_path(),
        )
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
    finally:
        store.close()


def _review_in_store(store: Store, branch_id: str, entry: dict,
                     resolved: dict) -> ReviewResult:
    branch = store.branch(branch_id)
    baseline = entry.get("base_tree")
    review = _run_async(blind_review(
        store, branch.head_id, _last_user_task(store, branch_id),
        _make_model(resolved, Telemetry()), BatchRunner(4),
        baseline_tree=baseline, max_steps=8,
        spill_dir=config.state_dir() / "spill",
    ))
    return review


def _cmd_repl(args) -> int:
    try:
        resolved = _resolved_for_run(args)
        store, branch_id, entry, cwd = _open_session(args, resolved)
    except Exception as exc:  # noqa: BLE001
        print(f"steward: {exc}", file=sys.stderr)
        return 1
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
                          "/model <id> /new <prompt> /help /exit")
                elif command == "/diff":
                    current = store.tree_id(branch_id)
                    baseline = entry.get("base_tree")
                    diff = (snapshots.tree_diff(store.db, baseline, current)
                            if baseline and current else "")
                    print(diff or "No changes.")
                elif command == "/status":
                    payload = _status_payload(store, branch_id, entry)
                    print(json.dumps(payload, ensure_ascii=False, default=str))
                elif command == "/review":
                    store.running_here.clear()
                    try:
                        review = _review_in_store(store, branch_id, entry, resolved)
                        print(f"{review.verdict}: {review.reason}")
                    except _SigtermInterrupt:
                        raise
                    except KeyboardInterrupt:
                        _mark_running_incomplete(store)
                        print("review interrupted", file=sys.stderr)
                    except Exception as exc:  # noqa: BLE001
                        print(f"review failed: {exc}", file=sys.stderr)
                elif command == "/undo":
                    try:
                        branch_id, target = _undo_in_store(
                            store, branch_id, entry, rest.strip() or None, cwd)
                        print(f"undid to {target}; active branch {branch_id}")
                    except Exception as exc:  # noqa: BLE001
                        print(f"undo failed: {exc}", file=sys.stderr)
                        for note in getattr(exc, "__notes__", ()):
                            print(note, file=sys.stderr)
                elif command == "/effort":
                    try:
                        resolved["reasoning_effort"] = _parse_effort(rest.strip() or "none")
                        print(f"effort: {resolved['reasoning_effort']}")
                    except ValueError as exc:
                        print(str(exc), file=sys.stderr)
                elif command == "/model":
                    if not rest.strip():
                        print(f"model: {resolved.get('model')}")
                    else:
                        resolved["model"] = rest.strip()
                        print(f"model: {resolved['model']}")
                else:
                    print("unknown command; /help", file=sys.stderr)
                continue
            if not store.is_alive():
                store = _open_store(config.session_db_path(entry["session_id"]))
            started = time.monotonic()
            store.running_here.clear()
            try:
                result, cwd = _run_async(
                    _execute_turn(store, branch_id, text, resolved, telemetry, args, sink,
                                  baseline_tree=entry.get("base_tree"), progress=progress,
                                  new_turn=new_turn))
                progress.clear()
            except _SigtermInterrupt:
                raise
            except KeyboardInterrupt:
                progress.clear()
                _mark_running_incomplete(store)
                print("interrupted; session preserved", file=sys.stderr)
                continue
            except Exception as exc:  # noqa: BLE001
                progress.clear()
                if not store.is_alive():
                    store = _open_store(config.session_db_path(entry["session_id"]))
                print(f"steward: {type(exc).__name__}: {exc}", file=sys.stderr)
                continue
            elapsed_ms = (time.monotonic() - started) * 1000.0
            branch_id = result.branch_id
            entry["branch_id"] = branch_id
            entry["updated_ms"] = int(time.time() * 1000)
            config.update_session_index(cwd, entry)
            _record_run(session_id=entry["session_id"], branch_id=branch_id,
                        cwd=cwd, resolved=resolved, review_enabled=bool(args.review),
                        result=result, telemetry=telemetry, elapsed_ms=elapsed_ms)
            if result.text:
                print(result.text)
    except _SigtermInterrupt as exc:
        _mark_running_incomplete(store)
        print("interrupted; session preserved", file=sys.stderr)
        return _interrupt_exit_code(exc)
    finally:
        progress.clear()
        store.close()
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
    trace_parser.add_argument("--html", default=None,
                              help="Write self-contained offline HTML report to PATH.")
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
