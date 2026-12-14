"""Headless session lifecycle, execution and inspection."""
from __future__ import annotations

import asyncio
import os
import shutil
import tempfile
import threading
import time
from collections.abc import Callable
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

from . import auth, config, llm, loop, mcp, reap, snapshots, trace, worldline
from .context import is_genuine_user_task
from .dag import Store, effect_history
from .llm import OpenAIStreamClient, RequestRecord, Telemetry
from .paths import DEFAULT_PERMISSIONS, ExecutionPolicy
from .race_apply import apply_tree_delta
from .tools import DEFAULT_SYSTEM_PROMPT, Write
from .workflows import (
    DEFAULT_REVIEW_MAX_STEPS, InplaceResult, ReviewResult, blind_review, run_turn_inplace, speculative_race,
)


@dataclass
class SessionHandle:
    store: Store
    branch_id: str
    entry: dict[str, Any]
    cwd: Path
    policy: ExecutionPolicy = ExecutionPolicy()

    @property
    def session_id(self) -> str:
        return self.entry["session_id"]

    def close(self) -> None:
        self.store.close()

    def __enter__(self) -> SessionHandle:
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()


@dataclass
class TurnOutcome:
    result: InplaceResult
    elapsed_ms: float
    telemetry: Telemetry
    payload: dict[str, Any]


@dataclass
class RaceOutcome:
    session_id: str
    branch_id: str
    recon_branch: str | None
    recon_steps: int
    winner_branch: str | None
    tree_id: str | None
    verification: str
    winner_verification: str
    state: str
    error: str | None
    candidates: list[dict[str, Any]]
    files_changed: list[str]
    text: str
    materialized: bool
    total_steps: int
    telemetry: Telemetry
    elapsed_ms: float
    payload: dict[str, Any]


def make_model(resolved: dict, telemetry: Telemetry) -> OpenAIStreamClient:
    if not resolved.get("base_url") or not resolved.get("model"):
        raise ValueError("base_url and model are required; run `steward config` first")
    return OpenAIStreamClient(
        resolved["base_url"], resolved["model"], api_key=resolved.get("api_key", ""),
        auth_provider=auth.profile_bearer_provider(resolved),
        api=resolved.get("api"), service_tier=resolved.get("service_tier"),
        telemetry=telemetry, max_tokens=resolved.get("max_tokens"),
        fold_tokens=resolved.get("fold_tokens"), reasoning_effort=resolved.get("reasoning_effort"),
        timeout=resolved.get("timeout"), idle_timeout=resolved.get("idle_timeout"),
    )


def make_usage_sink(session_id: str, cwd: str | Path, resolved: dict, *,
                    main_branch_id: str | None = None) -> Callable[[RequestRecord], None]:
    """Bind transport records to one user turn, including its side branches."""
    lock = threading.Lock()
    turn_started = False

    def emit(record: RequestRecord) -> None:
        nonlocal turn_started
        is_main = main_branch_id is not None and record.branch_id == main_branch_id
        with lock:
            is_turn_start = not turn_started and (is_main or main_branch_id is None)
            turn_started |= is_turn_start
            row = {
                "schema": "steward.usage.v1", "ts_ms": record.ts_ms or int(time.time() * 1000),
                "request_id": record.request_id, "session_id": session_id, "branch_id": record.branch_id,
                "cwd": str(cwd), "model": record.model or resolved.get("model") or "",
                "api": record.api, "service_tier": record.service_tier, "reasoning_effort": record.reasoning_effort,
                "prompt_tokens": record.prompt_tokens, "uncached_tokens": record.uncached_tokens,
                "cached_tokens": record.cached_tokens, "cache_write_tokens": record.cache_write_tokens,
                "completion_tokens": record.completion_tokens, "reasoning_tokens": record.reasoning_tokens,
                "duration_ms": round(record.elapsed_ms, 3), "context_window": resolved.get("fold_tokens"),
                "is_main_branch": is_main, "is_turn_start": is_turn_start,
            }
            try:
                config.append_usage(session_id, row)
            except Exception:  # Usage reporting is best effort.
                pass

    return emit


def find_session_entry(session_id: str) -> tuple[Path, dict] | None:
    for workspace, entry in config.load_index().items():
        if isinstance(entry, dict) and entry.get("session_id") == session_id:
            return Path(workspace), {**entry, **config.read_live_state(session_id)}
    return None


def _write_live(session_id: str, entry: dict) -> None:
    fields = ('owner_pid', 'owner_ns', 'owner_token', 'live_steps', 'live_telemetry', 'updated_ms')
    reap.update_live_state(session_id, lambda state: state.update(
        {k: entry.get(k) for k in fields}, live_unrecorded=bool(entry.get('live_unrecorded'))))


def resume_entry(store: Store, sid: str, explicit_branch: str | None, index=None) -> dict:
    try:
        explicit = store.branch(explicit_branch) if explicit_branch else None
    except KeyError:
        raise FileNotFoundError(f"session branch is missing: {sid}") from None
    matches = [entry for entry in (config.load_index() if index is None else index).values()
               if isinstance(entry, dict) and entry.get("session_id") == sid]
    if matches:
        return max(reversed(matches), key=lambda entry: entry["updated_ms"])
    if explicit:
        candidates = (explicit,)
    else:
        real = [b for b in store.branches() if b.workspace is not None
                and not any(p.startswith(("steward-split-", "steward-race-")) for p in b.workspace.parts)]
        candidates = reversed([b for b in real if b.workspace == real[0].workspace]) if real else ()
    for branch in candidates:
        if branch.workspace is not None:
            chain = store.raw_chain(branch.branch_id)
            for parent, node in reversed(list(zip(chain, chain[1:]))):
                if any(message["role"] == "user" for message in node["messages"]):
                    break
            else:
                parent = node = chain[0]
            return {"session_id": sid, "branch_id": branch.branch_id,
                    "base_node": parent["id"], "base_tree": node["tree_id"],
                    "updated_ms": max(branch.created_ms, chain[-1]["created_ms"])}
    raise ValueError("session has no workspace branch")


def reconcile_session_liveness(store: Store, entry: dict, cwd: Path | None, *,
                               persist: bool = True) -> None:
    sid = entry.get("session_id")
    entry.update(config.read_live_state(sid))
    if reap._foreign_host(entry) and reap._has_live_processes(entry):
        return
    owner_pid = entry.get("owner_pid")
    if owner_pid is not None:
        owner_ns = entry.get("owner_ns")
        if owner_ns is not None and owner_ns != config.pid_namespace_id():
            if int(time.time() * 1000) - entry.get("updated_ms", 0) < 30_000:
                return
        elif config.is_pid_alive(owner_pid, entry.get("owner_token")):
            return
    changed = False
    for branch in store.branches():
        if branch.branch_id in store.running_here or branch.state != "RUNNING":
            continue
        if (branch.branch_id == entry.get("branch_id") or trace._is_race_workspace(branch.workspace)
                or (branch.workspace and any(p.startswith('steward-split-') for p in branch.workspace.parts))
                or (owner_pid is not None and branch.workspace is not None)):
            store.set_state(branch.branch_id, "INCOMPLETE")
            changed = True
    if owner_pid is not None:
        entry.update(owner_pid=None, owner_ns=None, owner_token=None)
        changed = True
    live_tel = entry.get("live_telemetry")
    if isinstance(live_tel, dict) and live_tel.get("in_flight") is not None:
        live_tel["in_flight"] = None
        changed = True
    if persist and changed and isinstance(sid, str) and sid:
        entry["updated_ms"] = int(time.time() * 1000)
        _write_live(sid, entry)


def mark_running_incomplete(store: Store) -> None:
    try:
        store.reconnect()
    except Exception:  # report interruption even if the store is unavailable
        return
    for branch_id in store.running_here:
        try:
            if store.branch(branch_id).state == "RUNNING":
                store.set_state(branch_id, "INCOMPLETE")
        except Exception:  # recover remaining owned branches
            pass
    store.running_here.clear()


def _check_workspace(session_id: str, workspace: Path, explicit_cwd: str | Path | None) -> None:
    if explicit_cwd is not None and workspace.resolve() != Path(explicit_cwd).expanduser().resolve():
        raise ValueError(f"session {session_id} belongs to {workspace}, not {explicit_cwd}")


@contextmanager
def _opening_store(path: Path):
    with ExitStack() as stack:
        yield stack.enter_context(Store(path))
        stack.pop_all()  # The newly constructed SessionHandle now owns the store.


def session_policy(entry: dict, policy: ExecutionPolicy | None = None) -> ExecutionPolicy:
    """Retain exclusions across resume/offline undo, never persist grants or env."""
    policy = policy or ExecutionPolicy()
    saved = tuple(entry.get('workspace_exclusions', ()))
    if saved and saved != policy.workspace_exclusions:
        policy = replace(policy, workspace_exclusions=saved + policy.workspace_exclusions)
    if policy.workspace_exclusions:
        entry['workspace_exclusions'] = list(policy.workspace_exclusions)
    return policy


def _indexed_handle(cwd: Path, entry: dict, *, require_exists: bool = False,
                    policy: ExecutionPolicy | None = None) -> SessionHandle:
    sid = entry.get("session_id")
    if not isinstance(sid, str):
        raise ValueError("session index has no session_id")
    db_path = config.session_db_path(sid)
    if require_exists and not db_path.is_file():
        raise FileNotFoundError(f"session database is missing: {db_path}")
    branch_id = entry.get("branch_id")
    if not isinstance(branch_id, str) or not branch_id:
        raise ValueError("session index has no active branch")
    with _opening_store(db_path) as store:
        try:
            store.branch(branch_id)
        except (KeyError, ValueError):
            raise ValueError("session branch no longer exists") from None
        reconcile_session_liveness(store, entry, cwd)
        return SessionHandle(store, branch_id, entry, cwd, session_policy(entry, policy))


def open_session(*, cwd: Path, session_id: str | None = None, continue_session: bool = False,
                 explicit_cwd: str | Path | None = None, no_guide: bool = False,
                 extra_system_notes: tuple[str, ...] = (), policy: ExecutionPolicy | None = None) -> SessionHandle:
    config.ensure_state_dir()
    cwd = cwd.expanduser().resolve()
    entry = None
    if session_id:
        found = find_session_entry(session_id)
        if found is not None:
            cwd, entry = found
            _check_workspace(session_id, cwd, explicit_cwd)
    elif continue_session:
        entry = config.lookup_session(cwd)
    policy = policy or ExecutionPolicy()
    policy.validate_workspace(cwd)
    if entry is not None:
        return _indexed_handle(cwd, entry, require_exists=True, policy=policy)

    session_id = session_id or config.new_session_id()
    guide = config.load_workspace_guide(cwd, enabled=not no_guide)
    prompt = "\n\n".join(filter(None, (DEFAULT_SYSTEM_PROMPT, guide, *extra_system_notes)))
    with _opening_store(config.session_db_path(session_id)) as store:
        branch_id = store.create_root(cwd, prompt, protected=policy.protected_for(cwd))
        branch = store.branch(branch_id)
        entry = {"session_id": session_id, "branch_id": branch_id, "base_node": branch.head_id,
                 "base_tree": branch.tree_id, "workspace": str(cwd), "updated_ms": int(time.time() * 1000)}
        session_policy(entry, policy)
        config.update_session_index(cwd, entry)
        return SessionHandle(store, branch_id, entry, cwd, policy)


def open_existing(*, cwd: Path, session_id: str | None = None,
                  explicit_cwd: str | Path | None = None) -> SessionHandle:
    cwd = cwd.expanduser().resolve()
    if not session_id:
        entry = config.lookup_session(cwd)
        if entry is None:
            raise ValueError("no session for this workspace; run `steward run` first")
        return _indexed_handle(cwd, entry)
    found = find_session_entry(session_id)
    if found is not None:
        cwd, entry = found
        _check_workspace(session_id, cwd, explicit_cwd)
        return _indexed_handle(cwd, entry)

    # A previous session can still be inspected after its workspace index was replaced.
    try:
        db_path = config.session_db_path(session_id)
    except ValueError:
        db_path = None
    if db_path is None or not db_path.is_file():
        raise ValueError(f"unknown session: {session_id}")
    with _opening_store(db_path) as store:
        branches = store.branches()
        if not branches:
            raise ValueError("session database has no branches")
        chosen = next((b for b in reversed(branches) if b.workspace is not None
                       and not trace._is_race_workspace(b.workspace)), branches[-1])
        if chosen.workspace is not None:
            cwd = Path(chosen.workspace).resolve()
            _check_workspace(session_id, cwd, explicit_cwd)
        root_chain = store.raw_chain(branches[0].branch_id)
        entry = {
            "session_id": session_id, "branch_id": chosen.branch_id,
            "base_node": root_chain[0]["id"] if root_chain else chosen.head_id,
            "base_tree": store.root_tree(branches[0].branch_id),
            "workspace": str(cwd), "updated_ms": chosen.created_ms or 0,
        }
        reconcile_session_liveness(store, entry, cwd, persist=False)
        return SessionHandle(store, chosen.branch_id, entry, cwd)


def review_payload(review: ReviewResult | None) -> dict | None:
    if review is None:
        return None
    return {"branch_id": review.branch_id, "verdict": review.verdict, "reason": review.reason,
            "text": review.text, "steps": review.steps, "state": review.state, "error": review.error,
            "skipped": review.skipped, "tool_counts": review.tool_counts}


def telemetry_payload(telemetry: Telemetry) -> dict:
    summary = telemetry.summary()
    summary["calls"] = summary.get("requests", 0)
    return summary


_RUN_TELEMETRY_KEYS = (
    "calls", "attempts", "failed_attempts", "retries", "last_error",
    "prompt_tokens", "cached_tokens", "uncached_tokens", "cache_hit_rate",
    "append_only_rate", "completion_tokens", "reasoning_tokens", "service_tier", "in_flight",
)


def run_telemetry(telemetry: Telemetry) -> dict:
    summary = telemetry_payload(telemetry)
    return {key: summary.get(key) for key in _RUN_TELEMETRY_KEYS}


def result_payload(*, session_id: str, result: InplaceResult, elapsed_ms: float,
                   telemetry: Telemetry) -> dict:
    return {
        "schema": "steward.result.v1", "session_id": session_id, "branch_id": result.branch_id,
        "head_id": result.head_id, "tree_id": result.tree_id, "state": result.state,
        "steps": result.steps, "text": result.text, "error": result.error,
        "files_changed": result.files_changed, "review": review_payload(result.review),
        "telemetry": telemetry_payload(telemetry), "elapsed_ms": round(elapsed_ms, 3),
    }


def _append_run(handle: SessionHandle, resolved: dict, telemetry: Telemetry, elapsed_ms: float, *,
                state: str, steps: int, error: str | None, files_changed: list[str],
                review_enabled: bool = False, folded: int = 0, tool_counts=None,
                review_verdict: str | None = None, branch_id: str | None = None, **metadata) -> None:
    config.append_run({
        "session_id": handle.session_id, "branch_id": branch_id or handle.branch_id,
        "cwd": str(handle.cwd), **metadata,
        "model": resolved.get("model"), "reasoning_effort": resolved.get("reasoning_effort"),
        "review_enabled": review_enabled, "state": state, "steps": steps,
        "elapsed_ms": round(elapsed_ms, 3), "error": error, "folded": folded,
        "tool_counts": tool_counts or {}, "files_changed": files_changed,
        "review_verdict": review_verdict, "telemetry": run_telemetry(telemetry),
    })


def record_run(handle: SessionHandle, resolved: dict, result: InplaceResult, telemetry: Telemetry,
               elapsed_ms: float, *, review_enabled: bool, leased: bool = False) -> None:
    entry = handle.entry
    handle.branch_id = entry["branch_id"] = result.branch_id
    if leased:
        # Ownership belongs to live state, not the durable workspace index.
        index_entry = {k: v for k, v in entry.items()
                       if k not in {"owner_pid", "owner_ns", "owner_token", "live_unrecorded"}}
    else:
        entry["updated_ms"] = int(time.time() * 1000)
        index_entry = entry
    config.update_session_index(handle.cwd, index_entry)
    _append_run(handle, resolved, telemetry, elapsed_ms, state=result.state, steps=result.steps,
                error=result.error, folded=result.folded, tool_counts=result.tool_counts,
                files_changed=result.files_changed, review_enabled=review_enabled,
                review_verdict=result.review.verdict if result.review else None)


class _LeaseHeartbeat(threading.Thread):
    """Renew the lease even while tools or synchronous snapshots are running."""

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


class SessionLease:
    def __init__(self, handle: SessionHandle, on_event, *, on_record=None):
        self.handle = handle
        self.on_event = on_event
        self.steps = 0
        self.lock = threading.Lock()
        self.heartbeat = _LeaseHeartbeat(self.flush)
        self.telemetry = Telemetry(on_change=self.flush, on_record=on_record)
        self.started = time.monotonic()

    def elapsed_ms(self) -> float:
        return (time.monotonic() - self.started) * 1000.0

    def start(self) -> None:
        pid = os.getpid()
        self.handle.entry.update(owner_pid=pid, owner_ns=config.pid_namespace_id(),
                                 owner_token=config.proc_start_token(pid))
        self.flush(unrecorded=True)
        self.heartbeat.start()

    def flush(self, *, unrecorded: bool | None = None, clear_owner: bool = False) -> None:
        if clear_owner:
            self.heartbeat.stop()
            self.telemetry.on_change = None
        with self.lock:
            entry = self.handle.entry
            if clear_owner:
                entry.update(owner_pid=None, owner_ns=None, owner_token=None)
            if unrecorded is not None:
                entry["live_unrecorded"] = unrecorded
            entry.update(live_steps=self.steps, live_telemetry=run_telemetry(self.telemetry),
                         updated_ms=int(time.time() * 1000))
            _write_live(self.handle.session_id, entry)

    def emit(self, event: dict) -> None:
        if event.get("type") == "step.committed":
            self.steps += 1
            self.flush()
        if self.on_event is not None:
            self.on_event(event)


def _changed(store: Store, baseline: str | None, current: str | None) -> list[str]:
    return snapshots.changed_files(store.db, baseline, current) if baseline and current else []


def files_changed(store: Store, branch_id: str, entry: dict) -> list[str]:
    return _changed(store, entry.get("base_tree"), store.tree_id(branch_id))


def _record_exception(lease: SessionLease, resolved: dict, exc: BaseException, interrupted_reason,
                      *, review_enabled: bool = False, **race) -> None:
    handle = lease.handle
    elapsed_ms = lease.elapsed_ms()
    interrupted = isinstance(exc, (KeyboardInterrupt, asyncio.CancelledError))
    changed = []
    if interrupted:
        mark_running_incomplete(handle.store)
        if not race:
            try:
                handle.entry["updated_ms"] = int(time.time() * 1000)
                config.update_session_index(handle.cwd, handle.entry)
            except Exception:
                pass
        try:
            changed = files_changed(handle.store, handle.branch_id, handle.entry)
        except Exception:
            pass
    try:
        if interrupted:
            error = interrupted_reason(exc) if interrupted_reason else type(exc).__name__
        else:
            error = f"{type(exc).__name__}: {exc}"
        _append_run(handle, resolved, lease.telemetry, elapsed_ms, error=error, files_changed=changed,
                    state="INCOMPLETE" if interrupted else "FAILED", steps=lease.steps if interrupted else 0,
                    review_enabled=review_enabled, **race)
    except Exception:  # never mask the original error
        lease.flush(clear_owner=True)
    else:
        lease.flush(unrecorded=False, clear_owner=True)


@contextmanager
def _attached_model(resolved, telemetry, model_factory, attach_client):
    """An attachment can return a cleanup callback for the end of model execution."""
    client = model_factory(resolved, telemetry)
    detach = attach_client(client) if attach_client is not None else None
    try:
        yield client
    finally:
        try:
            if detach is not None:
                detach()
        finally:
            if (close := getattr(client, "close", None)) is not None:
                close()


async def execute_turn(handle: SessionHandle, prompt: str, resolved: dict, telemetry: Telemetry, *,
                       policy: ExecutionPolicy | None = None, tools_factory=None,
                       review: bool = False, max_steps: int = 120, new_turn: bool = False,
                       on_event=None, model_factory=make_model, attach_client=None) -> InplaceResult:
    permissions = resolved.get('permissions', DEFAULT_PERMISSIONS)
    policy = session_policy(handle.entry, policy or handle.policy)
    sid = handle.entry.get('session_id')
    bus = mcp.McpBus(resolved.get('mcp_servers', {}), session_id=sid)
    turn = worldline.SplitTurn(handle.branch_id, explicit_split=resolved.get('explicit_split', False),
                               allow_split=permissions != 'read-only',
                               allow_probe=bool(policy.read_roots) or resolved.get('explicit_probe', False),
                               max_worldlines=resolved.get('max_worldlines', 4),
                               timeout=resolved.get('worldline_timeout'),
                               child_tools=mcp.bind_tools(tools_factory, bus))
    with (bus, llm.causal_scope(session=sid, branch=handle.branch_id, role="trunk", parent_branch=None),
          reap.TrackedBatchRunner(4, session_id=sid) as runner,
          worldline.trunk_scope(turn), _attached_model(resolved, telemetry, model_factory, attach_client) as client):
        return await run_turn_inplace(
            handle.store, handle.branch_id, prompt, client, runner,
            baseline_tree=handle.entry.get("base_tree"), review=review, max_steps=max_steps,
            spill_dir=config.session_spill_dir(sid) if sid else None, on_event=on_event,
            policy=policy, tools_factory=tools_factory,
            permissions=permissions,
            verification_commands=resolved.get("verification_commands", ()), new_turn=new_turn,
            prefix_context_notes=(mcp.MCP_NOTE,) if bus else (), mcp_bus=bus,
        )


async def run_turn(handle: SessionHandle, prompt: str, resolved: dict, *, review: bool = False,
                   policy: ExecutionPolicy | None = None, tools_factory=None,
                   max_steps: int = 120, new_turn: bool = False, on_event=None,
                   model_factory=make_model, attach_client=None, interrupted_reason=None) -> TurnOutcome:
    lease = SessionLease(handle, on_event, on_record=make_usage_sink(
        handle.session_id, handle.cwd, resolved, main_branch_id=handle.branch_id))
    telemetry = lease.telemetry
    try:
        lease.start()
        lease.emit({"type": "session.started", "session_id": handle.session_id,
                    "branch_id": handle.branch_id, "cwd": str(handle.cwd),
                    "model": resolved.get("model"), "review": review})
        result = await execute_turn(handle, prompt, resolved, telemetry, review=review,
                                    policy=policy, tools_factory=tools_factory,
                                    max_steps=max_steps, new_turn=new_turn, on_event=lease.emit,
                                    model_factory=model_factory, attach_client=attach_client)
        await asyncio.sleep(0)  # Honor cancellation before recording the finished turn.
        elapsed_ms = lease.elapsed_ms()
        lease.steps = result.steps
        record_run(handle, resolved, result, telemetry, elapsed_ms, review_enabled=review, leased=True)
        lease.flush(unrecorded=False, clear_owner=True)
        if result.review is not None:
            lease.emit({"type": "review.finished", "branch_id": result.review.branch_id,
                        "verdict": result.review.verdict, "reason": result.review.reason,
                        "steps": result.review.steps})
        lease.emit({"type": "turn.completed", "session_id": handle.session_id,
                    "branch_id": result.branch_id, "state": result.state,
                    "steps": result.steps, "files_changed": result.files_changed})
        return TurnOutcome(result, elapsed_ms, telemetry, result_payload(
            session_id=handle.session_id, result=result, elapsed_ms=elapsed_ms, telemetry=telemetry))
    except (Exception, KeyboardInterrupt, asyncio.CancelledError) as exc:
        _record_exception(lease, resolved, exc, interrupted_reason, review_enabled=review)
        raise
    finally:
        lease.heartbeat.stop()


_RACE_DEFAULT_STRATEGIES = (
    "Minimal surgical fix: isolate the exact root cause, make the smallest targeted code change, and verify with focused tests.",
    "Test-first verification: reproduce the failure or edge case with a test first, implement a clean fix, and run the relevant suite.",
    "Defensive boundary audit: inspect callers, types, and adjacent invariants before patching, then verify no regressions.",
)


def resolve_race_strategies(candidates: int | None, strategies: list[str] | None) -> list[str]:
    if strategies:
        if candidates is not None and len(strategies) != candidates:
            raise ValueError(f"steward race: --candidates ({candidates}) does not match "
                             f"--strategy count ({len(strategies)})")
        if len(strategies) < 2:
            raise ValueError("steward race: requires at least 2 candidates")
        return list(strategies)
    count = 3 if candidates is None else candidates
    if count < 2:
        raise ValueError("steward race: --candidates must be >= 2")
    defaults = _RACE_DEFAULT_STRATEGIES
    result = list(defaults[:count])
    for idx in range(len(defaults), count):
        result.append(f"{defaults[idx % len(defaults)]} (variant {idx + 1})")
    return result


def create_race_root(cwd: Path, *, prefix='steward-race-') -> Path:
    try:
        target_dev = cwd.stat().st_dev
    except OSError:
        target_dev = None
    try:
        staging = config.state_dir() / "race"
        staging.mkdir(mode=0o700, parents=True, exist_ok=True)
        if not staging.is_relative_to(cwd) and (target_dev is None or staging.stat().st_dev == target_dev):
            return Path(tempfile.mkdtemp(prefix=prefix, dir=staging)).resolve()
    except OSError:
        pass
    staging = Path(tempfile.gettempdir()).resolve()
    return Path(tempfile.mkdtemp(prefix=prefix, dir=cwd.parent if staging.is_relative_to(cwd) else staging)).resolve()


async def run_race(handle: SessionHandle, prompt: str, resolved: dict, *, strategies: list[str],
                   policy: ExecutionPolicy | None = None, tools_factory=None,
                   recon_steps: int = 0, max_steps: int = 120, share_deps: bool = True, on_event=None,
                   model_factory=make_model, attach_client=None, interrupted_reason=None) -> RaceOutcome:
    store, initial_branch_id, entry, cwd = handle.store, handle.branch_id, handle.entry, handle.cwd
    policy = session_policy(entry, policy or handle.policy)
    policy.validate_workspace(cwd)
    protected = policy.protected_for(cwd)
    n = len(strategies)
    lease = SessionLease(handle, on_event, on_record=make_usage_sink(handle.session_id, cwd, resolved))
    telemetry = lease.telemetry
    race_root = None
    try:
        race_root = create_race_root(cwd)
        lease.start()
        base = store.branch(initial_branch_id)
        baseline = entry.get("base_tree") or base.tree_id
        if baseline is not None:
            baseline = snapshots.race_base(store.db, baseline)
        checks = resolved.get("verification_commands", ())
        locked = store.verification_contract(initial_branch_id)
        permissions = resolved.get("permissions", DEFAULT_PERMISSIONS)
        if permissions == "read-only":
            checks = ()
        elif locked is not None:
            checks = locked.commands or checks
            if not checks:
                raise ValueError("the pending task requires verification; supply --check for the race "
                                 "or start an independent session")
        live_tree = snapshots.capture(store.db, cwd, base_tree_id=base.tree_id, protected=protected)

        def link_heavy_deps(candidate_ws: Path) -> None:
            for name in ("node_modules", ".venv"):
                src, dst = cwd / name, candidate_ws / name
                if src.is_dir() and not dst.exists() and not dst.is_symlink():
                    dst.symlink_to(src.resolve(), target_is_directory=True)

        lease.emit({"type": "session.started", "session_id": handle.session_id,
                    "branch_id": initial_branch_id, "cwd": str(cwd), "model": resolved.get("model"),
                    "mode": "race", "candidates": n, "recon_steps": recon_steps})
        with (mcp.McpBus(resolved.get("mcp_servers", {}), session_id=handle.session_id) as bus,
              llm.causal_scope(session=handle.session_id, branch=initial_branch_id, role="trunk", parent_branch=None),
              reap.TrackedBatchRunner(max(4, n * 2), session_id=handle.session_id) as runner,
              _attached_model(resolved, telemetry, model_factory, attach_client) as client):
            race = await speculative_race(
                store, base.head_id, prompt, client, runner,
                source_branch=initial_branch_id, workspaces=[race_root / f"c{i}" for i in range(n)],
                strategies=strategies, max_steps=max_steps, recon_steps=recon_steps,
                policy=policy, tools_factory=mcp.bind_tools(tools_factory, bus),
                spill_dir=config.session_spill_dir(handle.session_id), cleanup_losers=True,
                setup_workspace=link_heavy_deps if share_deps else None, on_event=lease.emit,
                base_tree=live_tree, permissions=permissions, verification_commands=checks,
                default_system_prompt=base.system_prompt or DEFAULT_SYSTEM_PROMPT,
                prefix_context_notes=(mcp.MCP_NOTE,) if bus else (),
            )
        # Deliver pending cancellation before publishing anything to the live workspace.
        await asyncio.sleep(0)
        elapsed_ms = lease.elapsed_ms()
        winner = race.winner_branch
        winner_result = race.results.get(winner)
        final_tree = store.tree_id(initial_branch_id)
        materialized = bool(winner and race.winner_tree and race.winner_tree != live_tree)
        if materialized:
            winner_branch = store.branch(winner)

            def publish(merged_tree: str) -> None:
                merged_branch = store.fork_in_place(
                    winner_branch.head_id, cwd, system_prompt=base.system_prompt,
                    source_branch=winner, tree_id=merged_tree,
                )
                if checks and merged_tree != race.winner_tree:
                    store.require_verification(merged_branch, live_tree, checks, warned=False)
                    store.set_state(merged_branch, "INCOMPLETE")
                elif winner_branch.state == "COMPLETE":
                    store.set_state(merged_branch, "COMPLETE")
                updated = {**entry, "branch_id": merged_branch, "updated_ms": int(time.time() * 1000)}
                config.update_session_index(cwd, updated)
                entry.update(updated)
                handle.branch_id = merged_branch

            final_tree = apply_tree_delta(store.db, cwd, live_tree, race.winner_tree, publish, protected=protected)
            await asyncio.sleep(0)  # Cancellation during atomic publication is post-publish.
            state = store.branch(handle.branch_id).state
        else:
            failed = race.results and all(r.state == "FAILED" for r in race.results.values())
            state = "FAILED" if failed else "INCOMPLETE"
        changed = _changed(store, baseline, final_tree)
        total_steps = race.recon_steps + sum(r.steps for r in race.results.values())
        tool_counts: dict[str, int] = {}
        candidates = []
        for branch_id, result in race.results.items():
            for name, count in result.tool_counts.items():
                tool_counts[name] = tool_counts.get(name, 0) + count
            tree = result.tree_id or store.tree_id(branch_id)
            candidates.append({
                "branch_id": branch_id, "winner": branch_id == winner, "state": result.state,
                "steps": result.steps, "tree_id": tree,
                "verification": race.verification.get(branch_id, "unknown"),
                "files_changed": _changed(store, baseline, tree), "error": result.error,
                "tool_counts": dict(result.tool_counts),
            })
        winner_verification = race.verification.get(winner, "unknown")
        verification = winner_verification if final_tree == race.winner_tree else "unknown"
        if materialized and checks and verification != "passed":
            error = "concurrent workspace changes require verification on the merged tree"
        elif winner_result is not None:
            error = winner_result.error
        elif checks:
            error = "no complete candidate passed every configured verification command"
        else:
            error = "no complete candidate"
        details = dict(recon_branch=race.recon_branch, recon_steps=race.recon_steps,
                       winner_branch=winner, tree_id=final_tree, verification=verification,
                       winner_verification=winner_verification)
        lease.steps = total_steps
        _append_run(handle, resolved, telemetry, elapsed_ms, mode="race", candidates=n, **details,
                    state=state, steps=total_steps, error=error, files_changed=changed,
                    folded=sum(r.folded for r in race.results.values()), tool_counts=tool_counts)
        lease.flush(unrecorded=False, clear_owner=True)
        lease.emit({"type": "turn.completed", "session_id": handle.session_id,
                    "branch_id": handle.branch_id, "winner_branch": winner, "state": state,
                    "steps": total_steps, "files_changed": changed, "mode": "race"})
        fields = dict(session_id=handle.session_id, branch_id=handle.branch_id, **details,
                      state=state, error=error, candidates=candidates, files_changed=changed,
                      text=winner_result.text if winner_result is not None else "")
        payload = {"schema": "steward.race.v1", **fields, "telemetry": telemetry_payload(telemetry),
                   "elapsed_ms": round(elapsed_ms, 3)}
        return RaceOutcome(**fields, materialized=materialized, total_steps=total_steps,
                           telemetry=telemetry, elapsed_ms=elapsed_ms, payload=payload)
    except (Exception, KeyboardInterrupt, asyncio.CancelledError) as exc:
        if (isinstance(exc, (KeyboardInterrupt, asyncio.CancelledError))
                and handle.entry.get("branch_id") != initial_branch_id):
            lease.flush(clear_owner=True)
            raise
        _record_exception(lease, resolved, exc, interrupted_reason, mode="race", candidates=n,
                          branch_id=initial_branch_id, winner_branch=None)
        raise
    finally:
        lease.heartbeat.stop()
        if race_root is not None:
            shutil.rmtree(race_root, ignore_errors=True)


def last_user_task(store: Store, branch_id: str) -> str:
    for node in reversed(store.raw_chain(branch_id)):
        for message in reversed(node["messages"]):
            if message["role"] == "user" and is_genuine_user_task(message.get("content")):
                return message["content"]
    return "Review the current workspace changes."


def status_payload(store: Store, branch_id: str, entry: dict) -> dict:
    branch = store.branch(branch_id)
    baseline = entry.get("base_tree")
    files = _changed(store, baseline, branch.tree_id)
    verification_required = store.verification_contract(branch_id) is not None
    candidates = []
    recon_running = False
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
            if any(m.get("role") == "user" and (str(m.get("content", "")).startswith("[Race candidate ")
                   or "\n\nStrategy: " in str(m.get("content", ""))) for m in node.get("messages", [])):
                fork_idx = idx
        if fork_idx is None:
            base_idx = next((i for i, node in enumerate(chain) if node["id"] == branch.head_id), -1)
            for idx in range(base_idx + 1, len(chain)):
                if any(m.get("role") == "user" for m in chain[idx].get("messages", [])):
                    fork_idx = idx
                    break
        cand_slice = chain[(fork_idx + 1) if fork_idx is not None else 0:]
        cand_steps = sum(1 for node in cand_slice
                         if any(m.get("role") == "assistant" for m in node.get("messages", [])))
        candidates.append({
            "candidate": len(candidates), "branch_id": item.branch_id, "state": item.state,
            "steps": cand_steps, "head_id": item.head_id, "tree_id": item.tree_id, "last_ts_ms": last_ts,
        })
    running = recon_running or any(c["state"] == "RUNNING" for c in candidates)
    history = store.effects(branch_id)
    payload = {
        "session_id": entry.get("session_id"), "branch_id": branch_id, "head_id": branch.head_id,
        "effect_id": history.effect_id, "external_effects": len(history.operations), "pending_effects": len(history.pending),
        "tree_id": branch.tree_id, "workspace": str(branch.workspace) if branch.workspace else None,
        "state": "RUNNING" if running else branch.state, "owner_pid": entry.get("owner_pid"),
        "verification_required": verification_required, "base_tree": baseline, "files_changed": files,
        "live_steps": entry.get("live_steps"), "live_telemetry": entry.get("live_telemetry"),
        "receipts": store.receipts(branch_id, limit=5),
    }
    if candidates:
        payload["candidates"] = candidates
    return payload


def diff_text(store: Store, branch_id: str, entry: dict) -> str:
    baseline = entry.get("base_tree")
    current = store.tree_id(branch_id)
    return snapshots.tree_diff(store.db, baseline, current) if baseline and current else ""


def undo_in_store(store: Store, branch_id: str, entry: dict, target: str | None,
                  cwd: Path, *, current_tree=None, target_tree=None, reset_base=False,
                  policy: ExecutionPolicy | None = None, workspace_only: bool = False) -> tuple[str, str]:
    protected = session_policy(entry, policy).protected_for(cwd)
    branch = store.branch(branch_id)
    chain = store.raw_chain(branch_id)
    by_id = {node["id"]: node for node in chain}
    if target is None:
        user_nodes = [node for node in chain if any(
            message.get("role") == "user" and is_genuine_user_task(message.get("content"))
            for message in node["messages"])]
        if not user_nodes:
            raise ValueError("no user turn to undo")
        target = user_nodes[-1].get("parent")
        target_tree = user_nodes[-1]['tree_id']  # The turn observed, did not author, this baseline.
        if target is None:
            raise ValueError("the first user turn has no parent node")
    if target not in by_id:
        raise ValueError(f"node is not an ancestor of the current branch: {target}")
    start = next(i for i, node in enumerate(chain, 1) if node['id'] == target)
    history = effect_history(chain[start:])
    if history.operations and not workspace_only:
        labels = ', '.join(op.get('title') or op.get('tool', 'edit') for op in history.operations[:5])
        raise ValueError(f'Cannot undo {len(history.operations)} irreversible external effects '
                         f'({labels}; pending={len(history.pending)}). To restore only workspace files, '
                         'use --workspace-only or workspaceOnly: true.')
    target_tree = target_tree or by_id[target]["tree_id"]
    if target_tree is None:
        raise ValueError("target node has no snapshot")
    if branch.tree_id is None:
        raise ValueError("current branch has no snapshot")

    def publish(merged: str) -> None:
        new_branch = store.fork_in_place(target, cwd, source_branch=branch_id, tree_id=merged,
                                         system_prompt=branch.system_prompt)
        if history.operations:
            # A fork copies receipts through the target. Fence them before publishing the branch.
            residual = dict(residual=True, writes=int(Write.EXTERNAL), effect_id=history.effect_id,
                            operations=history.operations, pending=[op['operation_id'] for op in history.pending])
            store.append_node(new_branch, [{
                'role': 'context', 'external_write_after': 0, '_steward_effect': residual,
                'content': (f'Workspace-only undo: {len(history.operations)} external effects remain '
                            f'(pending={len(history.pending)}). Earlier verification is stale.'),
            }], tree_id=merged)
        updated = {**entry, "branch_id": new_branch, "updated_ms": int(time.time() * 1000)}
        if reset_base:
            updated.update(base_node=store.branch(new_branch).head_id, base_tree=merged, undo_tree=None)
        config.update_session_index(cwd, updated)
        entry.update(updated)

    # A collapse observes P but owns only B_child → M. Group ordinary serial
    # work on either side. Nest publications so a conflict in an earlier
    # segment also rolls back the later segments, without advancing the head.
    deltas = []
    current = current_tree or branch.tree_id
    for node in reversed(chain):
        if node['id'] == target:
            break
        msgs = node['messages']
        if msgs and 'collapse_base' in msgs[0] and 'collapse_merged' in msgs[0]:
            deltas.extend(((current, node['tree_id']),
                           (msgs[0]['collapse_merged'], msgs[0]['collapse_base'])))
            current = by_id[node['parent']]['tree_id']
        elif any(m.get('worldline_split') for m in msgs):
            deltas.append((current, node['tree_id']))
            current = by_id[node['parent']]['tree_id']  # n_split only observed the live B.
    deltas.append((current, target_tree))
    actions = iter((a, b) for a, b in deltas if a != b)

    def reverse(live):
        pair = next(actions, None)
        if pair:
            apply_tree_delta(store.db, cwd, *pair, reverse, protected=protected)
        else:
            publish(live or snapshots.capture(store.db, cwd, base_tree_id=branch.tree_id, protected=protected))

    reverse(None)
    return entry["branch_id"], target


async def review_in_store(store: Store, branch_id: str, entry: dict, resolved: dict, *,
                          policy: ExecutionPolicy | None = None, tools_factory=None,
                          max_steps: int = DEFAULT_REVIEW_MAX_STEPS, model_factory=make_model) -> ReviewResult:
    branch = store.branch(branch_id)
    sid = entry.get("session_id")
    on_record = make_usage_sink(sid, entry.get("workspace") or branch.workspace or "", resolved) if sid else None
    with (llm.causal_scope(session=sid, role="review", parent_branch=branch_id),
          reap.TrackedBatchRunner(4, session_id=sid) as runner,
          _attached_model(resolved, Telemetry(on_record=on_record), model_factory, None) as client):
        return await blind_review(
            store, branch.head_id, last_user_task(store, branch_id),
            client, runner,
            baseline_tree=entry.get("base_tree"), max_steps=max_steps, spill_dir=config.session_spill_dir(sid) if sid else None,
            policy=session_policy(entry, policy), tools_factory=tools_factory,
            snapshot_root=entry.get("workspace") or branch.workspace,
        )
