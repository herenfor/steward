"""Native SSE streaming client with stall detection and cache telemetry.

The request always asks for ``stream: true`` and
``stream_options: {"include_usage": true}``.  Text and fragmented tool calls
are reassembled by index.  ``reasoning_content`` is replayed only for the
active user turn (assistant tool-call messages after the last user message),
so DeepSeek thinking + tool-call turns keep their plan without breaking the
append-only prefix.  A watchdog measures content *and* reasoning activity,
so a long thinking phase and empty keepalive comments are handled correctly.
Transient transport/stall failures are retried a bounded number of times.

Every request is recorded underwater with prompt/cached/uncached/completion
tokens, elapsed time, and the append-only prefix ratio against the previous
request on the same branch.
"""
from __future__ import annotations

import asyncio
import base64
from collections import deque
from contextlib import contextmanager
import contextvars
import hashlib
import http.client
import json
import os
import re
import socket
import ssl
import threading
import time
import uuid
from dataclasses import dataclass, field
from email.utils import parsedate_to_datetime
from typing import Any, Callable
from urllib.parse import SplitResult, unquote, urljoin, urlparse, urlsplit
from urllib.request import Request, getproxies, proxy_bypass

from . import budget


# -- Wire types, errors & telemetry ------------------------------------------

VALID_REASONING_EFFORTS = frozenset({"minimal", "low", "medium", "high", "xhigh", "max", "ultra", "persistent"})
VALID_REASONING_MODES = frozenset({"active_turn", "none", "all"})
SOFT_FOLD_TOKENS = 250_000
API_ALIASES = {
    "chat": "chat",
    "chat-completions": "chat",
    "openai-completions": "chat",
    "responses": "responses",
    "openai-responses": "responses",
    "anthropic": "anthropic",
    "messages": "anthropic",
    "anthropic-messages": "anthropic",
    "gemini": "gemini",
    "google": "gemini",
    "google-gemini": "gemini",
    "google-generative-ai": "gemini",
    "generate-content": "gemini",
}
_GEMINI_ENDPOINT_RE = re.compile(
    r"/models(?:/[^/?#]+)?(?::(?:streamGenerateContent|generateContent|countTokens))?(?:\?.*)?$",
    re.I,
)
VALID_CAUSAL_ROLES = frozenset({"trunk", "slice", "probe", "recon", "review"})
_SERVICE_TIER_RE = re.compile(r"[a-z][a-z0-9_-]{0,31}")
_ACTIVE_SESSION: contextvars.ContextVar[str | None] = contextvars.ContextVar("_ACTIVE_SESSION", default=None)
_ACTIVE_BRANCH: contextvars.ContextVar[str | None] = contextvars.ContextVar("_ACTIVE_BRANCH", default=None)
_ACTIVE_PARENT_BRANCH: contextvars.ContextVar[str | None] = contextvars.ContextVar("_ACTIVE_PARENT_BRANCH", default=None)
_ACTIVE_ROLE: contextvars.ContextVar[str | None] = contextvars.ContextVar("_ACTIVE_ROLE", default=None)
_ACTIVE_REQUEST: contextvars.ContextVar[str | None] = contextvars.ContextVar("_ACTIVE_REQUEST", default=None)
_ACTIVE_ABORT: contextvars.ContextVar["_AbortHandle | None"] = contextvars.ContextVar("_ACTIVE_ABORT", default=None)
_ACTIVE_TIMEOUTS: contextvars.ContextVar[tuple[float, float] | None] = contextvars.ContextVar("_ACTIVE_TIMEOUTS", default=None)
_ACTIVE_CLOSING: contextvars.ContextVar[bool] = contextvars.ContextVar("_ACTIVE_CLOSING", default=False)
_BUDGET_ADMITTED: contextvars.ContextVar[bool] = contextvars.ContextVar("_BUDGET_ADMITTED", default=False)
_UNSET = object()
HANDOFF_SUFFIX = ":handoff"
_LONG_WAIT_STALL_SECONDS = 180.0
_MID_STREAM_COST_SECONDS = 30.0
_HEAVY_RETRY_PROMPT_TOKENS = 64_000
_HEAVY_RETRY_PROMPT_BYTES = 256_000
_MAX_RETRY_AFTER_SECONDS = 120.0
_QUOTA_ERROR_RE = re.compile(r"insufficient[_ -]quota|quota[_ -]exceeded", re.I)
_RESPONSES_ACTIVITY_EVENTS = frozenset({
    "response.created",
    "response.in_progress",
    "response.reasoning_summary_part.added",
    "response.reasoning_summary_part.done",
    "response.content_part.added",
    "response.content_part.done",
    "response.output_text.done",
    "response.refusal.done",
})


def default_timeouts_for_effort(effort: str | None) -> tuple[float, float]:
    """Return ``(timeout, idle_timeout)`` scaled to the active reasoning effort."""
    if effort in {"xhigh", "max", "ultra", "persistent"}:
        return 2400.0, 600.0
    if effort == "high":
        return 1500.0, 360.0
    return 900.0, 240.0


@contextmanager
def causal_scope(*, session=_UNSET, branch=_UNSET, parent_branch=_UNSET, role=_UNSET):
    """Bind causal request correlation headers for the dynamic extent of a block."""
    if role is not _UNSET and role is not None and role not in VALID_CAUSAL_ROLES:
        raise ValueError(f"invalid causal role: {role!r}")
    bindings = ((_ACTIVE_SESSION, session), (_ACTIVE_BRANCH, branch),
                (_ACTIVE_PARENT_BRANCH, parent_branch), (_ACTIVE_ROLE, role))
    tokens = [(var, var.set(value)) for var, value in bindings if value is not _UNSET]
    try:
        yield
    finally:
        for var, tok in reversed(tokens):
            var.reset(tok)


def normalise_api(api: Any) -> str | None:
    if api is None or api == "":
        return None
    if isinstance(api, str):
        mapped = API_ALIASES.get(api.strip().lower())
        if mapped is not None:
            return mapped
    raise ValueError(f"invalid api: {api!r} (expected 'chat', 'responses', 'anthropic', or 'gemini')")


def infer_url_api_and_root(raw_url: str) -> tuple[str, str | None, bool]:
    text = raw_url.strip().rstrip("/")
    for suffix, proto in (
        ("/responses", "responses"),
        ("/chat/completions", "chat"),
        ("/messages", "anthropic"),
    ):
        if text.endswith(suffix):
            return text[:-len(suffix)].rstrip("/"), proto, True
    if re.search(r"/models/[^/?#]+:(?:streamGenerateContent|generateContent)(?:\?.*)?$", text, re.I):
        root = _GEMINI_ENDPOINT_RE.sub("", text).rstrip("/")
        return root, "gemini", True
    parsed = urlsplit(text)
    host = (parsed.hostname or "").lower()
    path = parsed.path.rstrip("/")
    if host == "api.anthropic.com" or host.endswith(".anthropic.com") or path.endswith(("/anthropic", "/anthropic/v1")):
        return text, "anthropic", False
    if (host == "generativelanguage.googleapis.com" or path.endswith(("/v1beta", "/v1alpha"))) and not path.endswith("/openai"):
        return text, "gemini", False
    return text, None, False


def normalise_service_tier(tier: Any) -> str | None:
    if tier is None or tier == "" or tier == "none":
        return None
    if isinstance(tier, str):
        clean = tier.strip().lower()
        if _SERVICE_TIER_RE.fullmatch(clean):
            return clean
    raise ValueError(f"invalid service_tier: {tier!r}")


def _validate_effort(effort: str | None) -> str | None:
    if effort is not None and effort not in VALID_REASONING_EFFORTS:
        raise ValueError(f"invalid reasoning_effort: {effort!r}")
    return effort


def _validate_reasoning_mode(mode: str) -> str:
    if mode not in VALID_REASONING_MODES:
        raise ValueError(f"invalid reasoning_mode: {mode!r}")
    return mode


def _integer(value: Any) -> int:
    return value if type(value) is int and value >= 0 else 0


class ModelTransportError(RuntimeError):
    """A request failed before a complete reply was assembled."""

    def __init__(self, message: str, *, retryable: bool = True,
                 ttft_ms: float | None = None, timed_out: bool = False,
                 mid_stream: bool = False) -> None:
        super().__init__(message)
        self.retryable = retryable
        self.ttft_ms = ttft_ms
        self.timed_out = timed_out
        self.mid_stream = mid_stream or ttft_ms is not None


class ModelHTTPError(ModelTransportError):
    def __init__(self, message: str, *, status: int, retryable: bool,
                 retry_after: float | None = None, quota_exhausted: bool | None = None) -> None:
        super().__init__(message, retryable=retryable)
        self.status = status
        self.retry_after = retry_after
        self.quota_exhausted = (
            status == 402 or (status in {403, 429} and bool(_QUOTA_ERROR_RE.search(message)))
            if quota_exhausted is None else quota_exhausted
        )


class ModelResponseError(ValueError):
    """The provider returned an incomplete or invalid response."""

    def __init__(self, *args: object, truncated: bool = False, part: str = "reply",
                 tool: str | None = None, usage: Any = None) -> None:
        super().__init__(*args)
        self.truncated = truncated
        self.part = part
        self.tool = tool
        self.usage = usage

    @classmethod
    def output_limit(cls, part: str, tool: str | None = None, *, usage: Any = None) -> ModelResponseError:
        return cls(f"model output was truncated during {part} (finish_reason=length)",
                   truncated=True, part=part, tool=tool, usage=usage)


class BudgetExhausted(Exception):
    """Raised when an active per-turn budget refuses or halts a model call."""


def _extract_usage_tokens(usage: Any) -> tuple[int | None, int | None, int | None]:
    if usage is None:
        return None, None, None
    if isinstance(usage, dict):
        inp = usage.get("prompt_tokens") if "prompt_tokens" in usage else usage.get("input_tokens")
        out = usage.get("completion_tokens") if "completion_tokens" in usage else usage.get("output_tokens")
        tot = usage.get("total_tokens")
        inp = int(inp) if inp is not None else None
        out = int(out) if out is not None else None
        tot = int(tot) if tot is not None else None
    else:
        prompt = int(getattr(usage, "prompt_tokens", 0) or 0)
        comp = int(getattr(usage, "completion_tokens", 0) or 0)
        total = int(getattr(usage, "total_tokens", 0) or 0)
        inp = prompt or None
        out = comp or None
        tot = total or None
    if inp is None and out is None and tot is None:
        return None, None, None
    if inp is None and out is not None and tot is not None and tot > out:
        inp = tot - out
    return inp, out, tot


def _charge_budget(active: budget.TurnBudget, reply_or_usage: Any, messages: list[dict]) -> None:
    usage = (reply_or_usage if reply_or_usage is None or isinstance(reply_or_usage, (Usage, dict))
             else getattr(reply_or_usage, "usage", None))
    inp, out, tot = _extract_usage_tokens(usage)
    est = max(1, sum(_token_budget_bytes(m) for m in messages) // 4) if inp is None else 0
    active.charge(inp, out, total_tokens=tot, estimated_input=est)


async def request_with_recovery(model, messages: list[dict], tools: list[dict] | None, *,
                                branch_id: str, closing: bool = False):
    """Return the successful request and reply, including any transient retry turns."""
    request = messages
    for attempt in range(3):
        active = budget.current_budget()
        if active is not None and not active.admit_call(closing=closing):
            raise BudgetExhausted(active.reached or "budget_reached")
        closing_tok = _ACTIVE_CLOSING.set(closing)
        admitted_tok = _BUDGET_ADMITTED.set(active is not None)
        try:
            if active is not None and (rem := active.remaining_wall_sec(closing=closing)) is not None:
                if rem <= 0:
                    active._latch("maxWallMs")
                    raise BudgetExhausted("maxWallMs")
                cm = asyncio.timeout(rem)
                try:
                    async with cm:
                        reply = await model.complete(request, tools=tools, branch_id=branch_id)
                except TimeoutError as exc:
                    if cm.expired():
                        active._latch("maxWallMs")
                        raise BudgetExhausted("maxWallMs") from exc
                    raise
            else:
                reply = await model.complete(request, tools=tools, branch_id=branch_id)
            if active is not None:
                _charge_budget(active, reply, request)
            return request, reply
        except ModelResponseError as exc:
            if active is not None and (exc.truncated or exc.usage is not None):
                _charge_budget(active, exc.usage, request)
            if not exc.truncated or attempt == 2:
                raise
            if exc.tool is not None:
                report = f"[Interrupted while generating {exc.tool} arguments. No tool ran.]"
                hint = ("Split the change into smaller edits. Send one small tool call."
                        if attempt == 0 else "Send one minimal operation of at most a few lines.")
            else:
                report = f"[Output limit reached during the assistant's {exc.part}.]"
                first = "Give a brief next step or concise answer." if tools else "Give a short final report."
                hint = first if attempt == 0 else "Finish in at most two sentences."
            request = [*request, {"role": "assistant", "content": report},
                       {"role": "context", "content": hint}]
        finally:
            _BUDGET_ADMITTED.reset(admitted_tok)
            _ACTIVE_CLOSING.reset(closing_tok)


async def complete_with_recovery(model, messages: list[dict], tools: list[dict] | None, *,
                                 branch_id: str, closing: bool = False):
    _, reply = await request_with_recovery(model, messages, tools, branch_id=branch_id, closing=closing)
    return reply


@dataclass
class Usage:
    prompt_tokens: int = 0
    cached_tokens: int = 0
    uncached_tokens: int = 0
    completion_tokens: int = 0
    total_tokens: int = 0
    reasoning_tokens: int = 0
    cache_write_tokens: int = 0

    @classmethod
    def from_payload(cls, payload: Any) -> "Usage":
        if not isinstance(payload, dict):
            return cls()
        prompt = _integer(payload.get("prompt_tokens")) or _integer(payload.get("input_tokens"))
        completion = _integer(payload.get("completion_tokens")) or _integer(payload.get("output_tokens"))
        details = payload.get("prompt_tokens_details") or payload.get("input_tokens_details")
        cache_read = _integer(payload.get("cache_read_input_tokens"))
        cache_write = (_integer(payload.get("cache_creation_input_tokens"))
                       or _integer(payload.get("cache_write_tokens")))
        if not cache_write and isinstance(details, dict):
            cache_write = (_integer(details.get("cache_creation_tokens"))
                           or _integer(details.get("cache_write_tokens")))
        if "input_tokens" in payload and "prompt_tokens" not in payload and (cache_read or cache_write):
            prompt = _integer(payload.get("input_tokens")) + cache_read + cache_write
        cached = (
            (_integer(details.get("cached_tokens")) if isinstance(details, dict) else 0)
            or cache_read
            or _integer(payload.get("cached_input_tokens"))
            or _integer(payload.get("prompt_cache_hit_tokens"))
        )
        cached = min(cached, prompt)
        total = _integer(payload.get("total_tokens")) or prompt + completion
        comp_details = payload.get("completion_tokens_details") or payload.get("output_tokens_details")
        reasoning_tokens = (
            (_integer(comp_details.get("reasoning_tokens")) if isinstance(comp_details, dict) else 0)
            or _integer(payload.get("reasoning_output_tokens"))
        )
        return cls(prompt, cached, max(0, prompt - cached), completion, total, reasoning_tokens, cache_write)


@dataclass
class ToolCall:
    call_id: str
    name: str
    arguments: dict


@dataclass
class ModelReply:
    text: str = ""
    tool_calls: list[ToolCall] = field(default_factory=list)
    usage: Usage = field(default_factory=Usage)
    finish_reason: str | None = None
    reasoning: str = ""
    ttft_ms: float | None = None
    service_tier: str | None = None
    response_items: list[dict] = field(default_factory=list)
    model: str = ""
    prefix_reproducible: bool = True  # Request-local; not part of the assistant message.


@dataclass
class AttemptRecord:
    branch_id: str | None
    attempt: int
    ok: bool
    elapsed_ms: float
    ttft_ms: float | None = None
    finish_reason: str | None = None
    http_status: int | None = None
    error_type: str | None = None
    error: str | None = None
    retryable: bool = False
    reasoning_effort: str | None = None
    api: str = "chat"
    service_tier: str | None = None
    mid_stream: bool = False


@dataclass
class RequestRecord:
    branch_id: str | None
    prompt_tokens: int
    cached_tokens: int
    uncached_tokens: int
    completion_tokens: int
    elapsed_ms: float
    attempts: int
    append_only: bool | None = None
    prefix_ratio: float | None = None
    finish_reason: str | None = None
    text_chars: int = 0
    tool_calls: int = 0
    reasoning_chars: int = 0
    reasoning_effort: str | None = None
    reasoning_tokens: int = 0
    api: str = "chat"
    service_tier: str | None = None
    prompt_bytes: int = 0
    request_id: str = ""
    ts_ms: int = 0
    model: str = ""
    cache_write_tokens: int = 0
    ttft_ms: float | None = None


def _visible_message_bytes(message: dict, reasoning_mode: str = "none") -> int:
    visible = {k: v for k, v in message.items()
               if k not in {"response_items", "response_model", "images"}
               and (k != "reasoning_content" or reasoning_mode == "all")}
    return len(json.dumps(visible, ensure_ascii=False).encode())


def _serialized_bytes(message: dict, reasoning_mode: str = "none") -> int:
    media_bytes = sum(len(image['data']) if 'data' in image else 24_000
                      for image in message.get('images') or ())
    return _visible_message_bytes(message, reasoning_mode) + media_bytes


def _token_budget_bytes(message: dict, reasoning_mode: str = "none") -> int:
    return _visible_message_bytes(message, reasoning_mode) + 24_000 * len(message.get("images") or ())


def _summarize_in_flight(items: list[dict], now: float) -> dict[str, Any] | None:
    if not items:
        return None
    oldest = min(items, key=lambda v: v["started_mono"])
    latest = max(items, key=lambda v: v["started_mono"])
    return {
        "count": len(items),
        "attempt": latest["attempt"],
        "phase": latest["phase"],
        "since_ms": oldest["since_ms"],
        "elapsed_ms": round(max(0.0, (now - oldest["started_mono"]) * 1000.0), 1),
        "stream_chars": sum(v["stream_chars"] for v in items),
    }


class Telemetry:
    """In-memory request ledger; one entry per successful model request."""

    def __init__(self, *, on_change: Callable[[], None] | None = None,
                 on_record: Callable[[RequestRecord], None] | None = None,
                 on_error: Callable[[AttemptRecord], None] | None = None) -> None:
        self._lock = threading.Lock()
        self.records: list[RequestRecord] = []
        self.attempts: list[AttemptRecord] = []
        self._last: dict[str, list[dict]] = {}
        self._gauge: dict[str, tuple[int, int]] = {}
        self._in_flight: dict[str, dict[str, Any]] = {}
        self._phases: dict[str, float] = {
            "tool_exec_ms": 0.0, "bash_exec_ms": 0.0, "snapshot_ms": 0.0, "scratch_fork_ms": 0.0,
        }
        self._overlay_mounts = 0
        self._copy_mounts = 0
        self.on_change = on_change
        self.on_record = on_record
        self.on_error = on_error

    def add_phase(self, phase: str, elapsed_ms: float) -> None:
        with self._lock:
            self._phases[phase] = self._phases.get(phase, 0.0) + elapsed_ms

    def add_scratch_mount(self, count: int, *, overlay: bool) -> None:
        with self._lock:
            if overlay:
                self._overlay_mounts += count
            else:
                self._copy_mounts += count

    def begin_attempt(self, req_id: str, branch_id: str | None, attempt: int) -> None:
        now_ms = int(time.time() * 1000)
        with self._lock:
            self._in_flight[req_id] = {
                "branch_id": branch_id,
                "attempt": attempt,
                "phase": "waiting",
                "since_ms": now_ms,
                "started_mono": time.monotonic(),
                "stream_chars": 0,
            }
        if self.on_change is not None:
            try:
                self.on_change()
            except Exception:  # noqa: BLE001
                pass

    def progress_attempt(self, req_id: str | None, phase: str, chars: int = 0) -> None:
        if not req_id:
            return
        with self._lock:
            state = self._in_flight.get(req_id)
            if state is not None:
                state["phase"] = phase
                if chars > 0:
                    state["stream_chars"] += chars

    def finish_attempt(self, req_id: str | None, record: AttemptRecord | None = None) -> None:
        with self._lock:
            if req_id:
                self._in_flight.pop(req_id, None)
            if record is not None:
                self.attempts.append(record)
        if record is not None and not record.ok and self.on_error is not None:
            try:
                self.on_error(record)
            except Exception:
                pass

    def in_flight_for(self, branch_id: str | None = None) -> dict[str, Any] | None:
        now = time.monotonic()
        with self._lock:
            items = [v for v in self._in_flight.values()
                     if branch_id is None or v.get("branch_id") == branch_id]
            return _summarize_in_flight(items, now)

    def observe_attempt(self, record: AttemptRecord) -> None:
        with self._lock:
            self.attempts.append(record)
        if not record.ok and self.on_error is not None:
            try:
                self.on_error(record)
            except Exception:
                pass

    def last_record(self, branch_id: str | None) -> RequestRecord | None:
        with self._lock:
            return next((r for r in reversed(self.records) if r.branch_id == branch_id), None)

    def token_gauge(self, branch_id: str | None) -> tuple[int, int] | None:
        with self._lock:
            return self._gauge.get(branch_id or "")

    def clear_gauge(self, branch_id: str | None) -> None:
        with self._lock:
            self._gauge.pop(branch_id or "", None)

    def observe(self, branch_id: str | None, messages: list[dict], record: RequestRecord, *,
                projection: list[dict] | None = None, reasoning_mode: str = "none") -> None:
        source = messages if projection is None else projection
        record.prompt_bytes = sum(_token_budget_bytes(m, reasoning_mode) for m in source)
        key = branch_id or ""
        with self._lock:
            if record.prompt_tokens > 0:
                self._gauge[key] = (record.prompt_tokens, record.prompt_bytes)
            previous = self._last.get(key)
            if previous is None:
                record.append_only = None
                record.prefix_ratio = None
            else:
                common = 0
                for left, right in zip(previous, messages):
                    if left == right:
                        common += 1
                    else:
                        break
                record.append_only = common == len(previous)
                record.prefix_ratio = (common / len(previous)) if previous else 1.0
            self.records.append(record)
            self._last[key] = list(messages)
        if self.on_record is not None:
            try:
                self.on_record(record)
            except Exception:  # A failing observer must not fail the model request.
                pass

    def summary(self) -> dict:
        now = time.monotonic()
        with self._lock:
            records = list(self.records)
            attempts_done = list(self.attempts)
            active = list(self._in_flight.values())
            in_flight = _summarize_in_flight(active, now)
            phases = dict(self._phases)
            ovl_mounts = self._overlay_mounts
            cpy_mounts = self._copy_mounts
        prompt = sum(record.prompt_tokens for record in records)
        cached = sum(record.cached_tokens for record in records)
        completion = sum(record.completion_tokens for record in records)
        compared = [record for record in records if record.append_only is not None]
        append_only = sum(1 for record in compared if record.append_only)
        failed = [attempt for attempt in attempts_done if not attempt.ok]
        last_failure = failed[-1] if failed else None
        last_error = None
        if last_failure is not None:
            last_error = (f"{last_failure.error_type}: {last_failure.error}"
                          if last_failure.error_type and last_failure.error
                          else last_failure.error or last_failure.error_type)
        return {
            "requests": len(records),
            "attempts": len(attempts_done) + len(active),
            "failed_attempts": len(failed),
            "retries": sum(1 for attempt in attempts_done if attempt.attempt > 1) + sum(
                1 for item in active if item["attempt"] > 1),
            "last_error": last_error,
            "prompt_tokens": prompt,
            "cached_tokens": cached,
            "uncached_tokens": sum(record.uncached_tokens for record in records),
            "completion_tokens": completion,
            "total_tokens": prompt + completion,
            "elapsed_ms": round(sum(record.elapsed_ms for record in records), 3),
            "cache_hit_rate": round(cached / prompt, 4) if prompt else 0.0,
            "append_only_checks": len(compared),
            "append_only_requests": append_only,
            "append_only_rate": round(append_only / len(compared), 4) if compared else None,
            "avg_prefix_ratio": (
                round(sum(record.prefix_ratio or 0.0 for record in compared) / len(compared), 4)
                if compared else None
            ),
            "tool_calls": sum(record.tool_calls for record in records),
            "reasoning_chars": sum(record.reasoning_chars for record in records),
            "reasoning_tokens": sum(record.reasoning_tokens for record in records),
            "service_tier": next((r.service_tier for r in reversed(records) if r.service_tier), None),
            "in_flight": in_flight,
            "timings_ms": {
                "llm_ms": round(sum(record.elapsed_ms for record in records), 3),
                **{k: round(v, 3) for k, v in phases.items()},
            },
            "scratch": {
                "overlay_mounts": ovl_mounts,
                "copy_mounts": cpy_mounts,
                "backend": ("overlay" if ovl_mounts and not cpy_mounts
                            else "copy" if cpy_mounts and not ovl_mounts
                            else "mixed" if (ovl_mounts and cpy_mounts) else None),
            },
        }


# -- Stateless wire codecs ---------------------------------------------------

_OnDelta = Callable[[str, str], None]
_OnProgress = Callable[[str, int], None]


def _reject_constant(value: str) -> None:
    raise ValueError(f"non-finite JSON constant: {value}")


def _image_url(image: dict[str, str]) -> str:
    return f"data:{image['mime_type']};base64,{image['data']}"


def _wire_order(messages: list[dict]):
    """Keep a multi-call assistant's tool results contiguous across write barriers."""
    pending = []
    for message in messages:
        if not isinstance(message, dict):
            raise ValueError('each message must be a JSON object')
        if message.get('tool_media'):
            pending.append(message)
            continue
        if pending and message.get('role') != 'tool':
            yield from pending
            pending.clear()
        yield message
    yield from pending


def _clean_messages(messages: list[dict], *,
                    reasoning_mode: str = "active_turn",
                    tool_free: bool = False,
                    _fill_missing_reasoning: bool = False) -> list[dict]:
    """Normalize outbound chat messages with adaptive ``reasoning_content`` rules.

    ``active_turn`` (default): keeps ``reasoning_content`` only on assistant
    tool-call messages after the last user message so DeepSeek thinking turns
    preserve in-flight plans without breaking the append-only prefix.
    ``none``: strips ``reasoning_content`` from every message for strict
    non-CoT OpenAI-schema endpoints.
    ``all``: preserves string ``reasoning_content`` on all historical assistant
    messages (filling ``""`` on assistant tool-call turns only after a provider
    explicitly reported ``missing reasoning_content``).
    """
    _validate_reasoning_mode(reasoning_mode)
    if not isinstance(messages, list):
        raise ValueError("messages must be a list")
    ordered = list(_wire_order(messages))
    last_user_idx = -1
    # A tool-free closing instruction continues this turn. Don't evict earlier
    # active-turn reasoning from the cached prefix as if it were a new task.
    history = ordered[:-1] if tool_free else ordered
    for index, message in enumerate(history):
        if isinstance(message, dict) and message.get("role") == "user":
            last_user_idx = index
    cleaned: list[dict] = []
    for index, message in enumerate(ordered):
        item = {key: value for key, value in message.items()
                if key not in {"reasoning", "response_items", "response_model", "tool_media"}}
        reasoning = message.get("reasoning_content")
        role = message.get("role")
        if role == "context":
            item["role"] = "user"
        if reasoning_mode == "none":
            item.pop("reasoning_content", None)
        elif reasoning_mode == "all":
            if role == "assistant" and isinstance(reasoning, str):
                item["reasoning_content"] = reasoning
            elif role == "assistant" and _fill_missing_reasoning:
                item["reasoning_content"] = ""
            else:
                item.pop("reasoning_content", None)
        else:
            active_tool_call = (
                last_user_idx >= 0
                and index > last_user_idx
                and role == "assistant"
                and bool(message.get("tool_calls"))
                and isinstance(reasoning, str)
            )
            if active_tool_call:
                item["reasoning_content"] = reasoning
            else:
                item.pop("reasoning_content", None)
        images = item.pop("images", None)
        if role in {"user", "context"} and images:
            text = item.get("content")
            item["content"] = ([{"type": "text", "text": text}] if text else []) + [
                {"type": "image_url", "image_url": {"url": _image_url(image)}} for image in images
            ]
        if "tool_calls" in item:
            calls = []
            for call in item.get("tool_calls") or []:
                if not isinstance(call, dict):
                    continue
                function = call.get("function") or {}
                arguments = function.get("arguments")
                if isinstance(arguments, dict):
                    arguments = json.dumps(arguments, ensure_ascii=False)
                calls.append({
                    "id": call.get("id"),
                    "type": call.get("type", "function"),
                    "function": {"name": function.get("name"), "arguments": arguments},
                })
            item["tool_calls"] = calls
        cleaned.append(item)
    return cleaned


def _response_fingerprint(items: list[dict]) -> str:
    return hashlib.sha256(_wire_json(items).encode()).hexdigest()


def _responses_input(messages: list[dict], model: str, *, rejected: set[str] | None = None) -> tuple[str, list[dict]]:
    if not isinstance(messages, list):
        raise ValueError("messages must be a list")
    instructions_parts: list[str] = []
    items: list[dict] = []
    leading_system = True
    for message in _wire_order(messages):
        role = message.get("role")
        if role == "system":
            text = str(message.get("content") or "")
            if text:
                if leading_system:
                    instructions_parts.append(text)
                else:
                    items.append({"role": "system", "content": text})
            continue
        leading_system = False
        if role in {"user", "context"}:
            text = str(message.get("content") or "")
            images = message.get("images") or ()
            content = [{"type": "input_text", "text": text}] if text or not images else []
            content.extend({"type": "input_image", "image_url": _image_url(image)} for image in images)
            items.append({"role": "user", "content": content})
        elif role == "assistant":
            stored = message.get("response_items")
            if (message.get("response_model") == model and isinstance(stored, list) and stored
                    and (not rejected or _response_fingerprint(stored) not in rejected)):
                items.extend(stored)
                continue
            text = message.get("content")
            if isinstance(text, str) and text:
                items.append({
                    "type": "message",
                    "role": "assistant",
                    "status": "completed",
                    "content": [{"type": "output_text", "text": text, "annotations": []}],
                })
            for call in message.get("tool_calls") or []:
                if not isinstance(call, dict):
                    continue
                fn = call.get("function") or {}
                args = fn.get("arguments")
                if isinstance(args, dict):
                    args = json.dumps(args, ensure_ascii=False)
                items.append({
                    "type": "function_call",
                    "call_id": str(call.get("id") or "call_0"),
                    "name": str(fn.get("name") or ""),
                    "arguments": str(args or "{}"),
                })
        elif role == "tool":
            items.append({
                "type": "function_call_output",
                "call_id": str(message.get("tool_call_id") or ""),
                "output": str(message.get("content") or ""),
            })
    return "\n\n".join(instructions_parts), items


def _responses_tools(definitions: list[dict]) -> list[dict]:
    return [{
        "type": "function",
        "name": (item.get("function") or {}).get("name", ""),
        "description": (item.get("function") or {}).get("description", ""),
        "strict": bool((item.get("function") or {}).get("strict", False)),
        "parameters": (item.get("function") or {}).get("parameters", {"type": "object", "properties": {}}),
    } for item in definitions]


def _wire_json(value) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def _build_responses_request(messages: list[dict], definitions: list[dict], *, model: str,
                             tool_choice: str, effort: str | None, max_tokens: int | None,
                             service_tier: str | None, cache_id: str | None,
                             rejected: set[str] | None = None) -> tuple[dict[str, Any], list[dict]]:
    instructions, items = _responses_input(messages, model, rejected=rejected)
    payload: dict[str, Any] = {
        "model": model,
        "store": False,
        "stream": True,
        "input": items,
        "parallel_tool_calls": True,
    }
    if instructions:
        payload["instructions"] = instructions
    if cache_id:
        payload["prompt_cache_key"] = cache_id
    if max_tokens is not None:
        payload["max_output_tokens"] = max(16, max_tokens)
    if service_tier is not None:
        payload["service_tier"] = service_tier
    if effort is not None:
        payload["reasoning"] = {"effort": effort, "summary": "auto"}
        payload["include"] = ["reasoning.encrypted_content"]
    if definitions:
        payload["tools"] = _responses_tools(definitions)
        payload["tool_choice"] = tool_choice
    observed = [{"role": "system", "content": instructions}, *items] if instructions else items
    return payload, observed


def _build_chat_request(messages: list[dict], definitions: list[dict], *, model: str,
                        tool_choice: str, effort: str | None, max_tokens: int | None,
                        service_tier: str | None,
                        sent_reasoning: tuple[str, bool]) -> tuple[dict[str, Any], list[dict]]:
    outbound = _clean_messages(messages, reasoning_mode=sent_reasoning[0], tool_free=(tool_choice == "none"),
                               _fill_missing_reasoning=sent_reasoning[1])
    payload: dict[str, Any] = {
        "model": model,
        "messages": outbound,
        "stream": True,
        "stream_options": {"include_usage": True},
    }
    if max_tokens is not None:
        payload["max_tokens"] = max_tokens
    if service_tier is not None:
        payload["service_tier"] = service_tier
    if effort is not None:
        payload["reasoning_effort"] = effort
    if definitions:
        payload["tools"] = definitions
        payload["tool_choice"] = tool_choice
    return payload, outbound


def _build_tool_calls(entries: list[tuple[str, str, str]], *,
                      require_id: bool = False) -> list[ToolCall]:
    calls: list[ToolCall] = []
    for index, (raw_id, name, raw_arguments) in enumerate(entries):
        call_id = raw_id or ("" if require_id else f"call_{index}")
        if not call_id or not name:
            raise ModelResponseError("invalid tool call" if require_id
                                     else "streamed tool call is missing a function name")
        try:
            arguments = json.loads(raw_arguments or "{}", parse_constant=_reject_constant)
        except ValueError as exc:
            raise ModelResponseError(f"tool call arguments are not valid JSON: {exc}") from exc
        if not isinstance(arguments, dict):
            raise ModelResponseError("tool call arguments must be a JSON object")
        calls.append(ToolCall(call_id, name, arguments))
    if len({call.call_id for call in calls}) != len(calls):
        raise ModelResponseError("duplicate tool call id")
    return calls


def _extract_http_error(raw: bytes) -> str:
    message = raw[:4000].decode("utf-8", errors="replace")
    if message.lstrip().lower().startswith(("<!doctype html", "<html")):
        title = re.search(r"<title\b[^>]*>(.*?)</title\s*>", message, re.I | re.S)
        return " ".join(title[1].split()) if title else "HTML error page"
    return message


def _iter_sse(response, *, started: float, timeout: float, idle_timeout: float,
              last_activity_fn: Callable[[], float], ttft_fn: Callable[[], float | None]):
    event_name = ""
    data_lines: list[str] = []
    for raw_line in response:
        now = time.monotonic()
        if now - started > timeout:
            raise ModelTransportError("model stream exceeded total timeout", ttft_ms=ttft_fn(), timed_out=True)
        if now - last_activity_fn() > idle_timeout:
            raise ModelTransportError("model stream stalled: no content activity", ttft_ms=ttft_fn(), timed_out=True)
        line = raw_line.decode("utf-8", errors="replace").rstrip("\r\n")
        if not line:
            if data_lines:
                yield event_name, "\n".join(data_lines)
                data_lines = []
            event_name = ""
            continue
        if line.startswith(":"):
            # Keepalive comment: deliberately does not count as activity.
            continue
        if line.startswith("event:"):
            event_name = line[6:].strip()
        elif line.startswith("data:"):
            data_lines.append(line[5:].lstrip())
    if data_lines:
        yield event_name, "\n".join(data_lines)


def _retry_after(header: str | None) -> float | None:
    if not header:
        return None
    if re.fullmatch(r"[0-9]+", header.strip()):
        return float(header)
    try:
        return max(0.0, parsedate_to_datetime(header).timestamp() - time.time())
    except (ValueError, OverflowError):
        return None  # Malformed server hint: use the client's backoff schedule.


def _provider_error(error, status=None, *, ttft_ms=None):
    fields = error if isinstance(error, dict) else {"message": str(error)}
    kind = " ".join(str(fields.get(key, "")) for key in ("code", "type", "status", "status_code"))
    detail = str(fields.get("message") or kind.strip() or "request failed")
    description = f"{status} {kind} {detail}".lower()
    permanent = (r"\b(?:400|401|403|404|422)\b|invalid[_ -](?:request|api[_ -]key)|authenticat|unauthori"
                 r"|permission.denied|schema|context[_ -]length")
    transient = (r"\b(?:5\d\d|429)\b|server[_ -]error|service[_ -]unavailable|rate[_ -]limit|overload"
                 r"|upstream.*(?:fail|reset|disconnect|timeout)|connection[_ -](?:reset|aborted)|econnreset|bad gateway|gateway timeout"
                 r"|temporarily[_ -]unavailable|http/2|stream[_ -](?:fail|reset|broke|closed|error)|broken pipe|try again")
    if not re.search(permanent, description) and re.search(transient, description):
        return ModelTransportError(f"provider error: {detail}", ttft_ms=ttft_ms)
    return ModelResponseError(f"provider error: {detail}")


def _sse_chunk(data: str, event_name: str, ttft_ms: float | None) -> dict:
    try:
        chunk = json.loads(data, parse_constant=_reject_constant)
    except ValueError as exc:
        raise ModelResponseError(f"invalid SSE JSON: {exc}") from exc
    if not isinstance(chunk, dict):
        raise ModelResponseError("SSE payload must be a JSON object")
    error_events = ("error", "response.failed")
    if chunk.get("error") or event_name in error_events or chunk.get("type") in error_events:
        response = chunk.get("response")
        error = response.get("error") if isinstance(response, dict) else None
        raise _provider_error(chunk.get("error") or error or chunk, chunk.get("status") or chunk.get("status_code"),
                              ttft_ms=ttft_ms)
    return chunk


def _response_object(raw: bytes) -> dict:
    try:
        payload = json.loads(raw.decode("utf-8"), parse_constant=_reject_constant)
    except (ValueError, UnicodeDecodeError) as exc:
        raise ModelResponseError(f"model response is not valid JSON: {exc}") from exc
    if not isinstance(payload, dict):
        raise ModelResponseError("model response must be a JSON object")
    return payload


def _parse_chat_sse(response, *, model: str, timeout: float, idle_timeout: float,
                    on_delta: _OnDelta | None = None, on_progress: _OnProgress | None = None) -> ModelReply:
    content: list[str] = []
    reasoning_parts: list[str] = []
    tool_calls: dict[int, dict] = {}
    usage = Usage()
    finish_reason: str | None = None
    service_tier: str | None = None
    started = time.monotonic()
    last_activity = started
    saw_done = False
    first_chunk_at: float | None = None

    def ttft_ms() -> float | None:
        return None if first_chunk_at is None else (first_chunk_at - started) * 1000.0

    for event_name, data in _iter_sse(response, started=started, timeout=timeout, idle_timeout=idle_timeout,
                                       last_activity_fn=lambda: last_activity, ttft_fn=ttft_ms):
        if data.strip() == "[DONE]":
            saw_done = True
            break
        chunk = _sse_chunk(data, event_name, ttft_ms())
        if first_chunk_at is None:
            first_chunk_at = time.monotonic()
        if isinstance(chunk.get("service_tier"), str) and chunk["service_tier"]:
            service_tier = chunk["service_tier"]
        activity = False
        if isinstance(chunk.get("usage"), dict):
            usage = Usage.from_payload(chunk["usage"])
            activity = True
        choices = chunk.get("choices")
        if choices is None:
            choices = []
        if not isinstance(choices, list):
            raise ModelResponseError("choices must be a list")
        for choice in choices:
            if not isinstance(choice, dict):
                continue
            delta = choice.get("delta")
            if not isinstance(delta, dict):
                delta = {}
            text = delta.get("content")
            if isinstance(text, str) and text:
                content.append(text)
                if on_progress is not None:
                    on_progress("text", len(text))
                if on_delta is not None:
                    on_delta("text", text)
                activity = True
            reasoning_piece = delta.get("reasoning_content")
            if not isinstance(reasoning_piece, str) or not reasoning_piece:
                reasoning_piece = delta.get("reasoning")
            if isinstance(reasoning_piece, str) and reasoning_piece:
                reasoning_parts.append(reasoning_piece)
                if on_progress is not None:
                    on_progress("reasoning", len(reasoning_piece))
                if on_delta is not None:
                    on_delta("reasoning", reasoning_piece)
                activity = True
            calls = delta.get("tool_calls")
            if isinstance(calls, list):
                for call in calls:
                    if not isinstance(call, dict):
                        continue
                    index = _integer(call.get("index", 0))
                    entry = tool_calls.setdefault(index, {"id": "", "name": "", "arguments": ""})
                    call_id = call.get("id")
                    if isinstance(call_id, str) and call_id and not entry["id"]:
                        entry["id"] = call_id
                    function = call.get("function")
                    if isinstance(function, dict):
                        name = function.get("name")
                        if isinstance(name, str) and name:
                            entry["name"] = name
                        arguments = function.get("arguments")
                        if isinstance(arguments, str):
                            entry["arguments"] += arguments
                            if on_progress is not None:
                                on_progress("tool_arguments", len(arguments))
                    activity = True
            finish = choice.get("finish_reason")
            if isinstance(finish, str) and finish:
                finish_reason = finish
        if activity:
            last_activity = time.monotonic()

    if finish_reason == "length":
        if tool_calls:
            raise ModelResponseError.output_limit(
                "tool arguments", tool_calls[max(tool_calls)]["name"] or "tool", usage=usage)
        raise ModelResponseError.output_limit("reply" if content else "reasoning", usage=usage)
    if not saw_done and finish_reason is None:
        raise ModelTransportError(
            "SSE stream ended prematurely before [DONE] or finish_reason",
            retryable=True, ttft_ms=ttft_ms())
    calls = _build_tool_calls(
        [(tool_calls[i]["id"], tool_calls[i]["name"], tool_calls[i]["arguments"])
         for i in sorted(tool_calls)])
    text = "".join(content)
    if not text and not calls:
        raise ModelResponseError("empty streamed reply")
    return ModelReply(text, calls, usage, finish_reason, "".join(reasoning_parts),
                      ttft_ms=ttft_ms(), service_tier=service_tier, model=model)


def _parse_chat_json(raw: bytes, *, model: str, on_delta: _OnDelta | None = None) -> ModelReply:
    payload = _response_object(raw)
    choices = payload.get("choices")
    if not isinstance(choices, list) or not choices:
        raise ModelResponseError("model response has no choices")
    choice = choices[0]
    if not isinstance(choice, dict):
        raise ModelResponseError("model choice must be an object")
    finish = choice.get("finish_reason")
    message = choice.get("message")
    if finish == "length":
        usage = Usage.from_payload(payload.get("usage"))
        partial = message if isinstance(message, dict) else {}
        calls = partial.get("tool_calls") or []
        if calls:
            function = calls[-1].get("function") or {}
            raise ModelResponseError.output_limit("tool arguments", function.get("name") or "tool", usage=usage)
        raise ModelResponseError.output_limit("reply" if partial.get("content") else "reasoning", usage=usage)
    if not isinstance(message, dict):
        raise ModelResponseError("model choice has no message")
    text = message.get("content")
    if text is None:
        text = ""
    if not isinstance(text, str):
        raise ModelResponseError("message content must be a string")
    entries: list[tuple[str, str, str]] = []
    for call in message.get("tool_calls") or []:
        if not isinstance(call, dict):
            continue
        function = call.get("function") or {}
        call_id = call.get("id")
        name = function.get("name")
        raw_args = function.get("arguments") or "{}"
        entries.append((
            call_id if isinstance(call_id, str) else "",
            name if isinstance(name, str) else "",
            raw_args if isinstance(raw_args, str) else "{}",
        ))
    calls = _build_tool_calls(entries, require_id=True)
    if not text and not calls:
        raise ModelResponseError("empty model reply")
    reasoning = message.get("reasoning_content")
    if not isinstance(reasoning, str):
        reasoning = message.get("reasoning")
    if not isinstance(reasoning, str):
        reasoning = ""
    if on_delta is not None:
        if reasoning:
            on_delta("reasoning", reasoning)
        if text:
            on_delta("text", text)
    tier = payload.get("service_tier") if isinstance(payload.get("service_tier"), str) else None
    return ModelReply(text, calls, Usage.from_payload(payload.get("usage")), finish, reasoning,
                      service_tier=tier, model=model)


def _finalize_response_item(idx: int, item: dict, content: list[str], reasoning_parts: list[str],
                            slots: dict[int, dict], done_items: dict[int, dict],
                            on_delta: _OnDelta | None, *, streamed: bool) -> None:
    """Complete one output slot without re-emitting text already delivered as deltas."""
    itype = item.get("type")
    if itype == "reasoning":
        summary = [s for s in (item.get("summary") or []) if isinstance(s, dict)]
        text = "\n\n".join(s["text"] for s in summary if isinstance(s.get("text"), str))
        if streamed and not text:
            text = "\n\n".join(c["text"] for c in (item.get("content") or [])
                               if isinstance(c, dict) and isinstance(c.get("text"), str))
        if not slots.get(idx, {}).get("deltas") and text:
            reasoning_parts.append(text)
            if on_delta is not None:
                on_delta("reasoning", text)
        stored: dict[str, Any] = {"type": "reasoning", "summary": summary}
        if isinstance(item.get("id"), str) and item["id"]:
            stored["id"] = item["id"]
        if isinstance(item.get("encrypted_content"), str) and item["encrypted_content"]:
            stored["encrypted_content"] = item["encrypted_content"]
    elif itype == "message":
        blocks = (c.get("text") or c.get("refusal") or "" for c in (item.get("content") or [])
                  if isinstance(c, dict) and c.get("type") in {"output_text", "refusal"})
        text = "".join(t for t in blocks if isinstance(t, str))
        if not slots.get(idx, {}).get("deltas") and text:
            content.append(text)
            if on_delta is not None:
                on_delta("text", text)
        stored = {
            "type": "message", "role": "assistant", "status": "completed",
            "content": [{"type": "output_text", "text": text, "annotations": []}],
        }
        # Non-streaming messages use the minimal replay shape (no id or phase).
        if streamed:
            item_id = item.get("id")
            if isinstance(item_id, str) and 0 < len(item_id) <= 64:
                stored["id"] = item_id
            if item.get("phase") in {"commentary", "final_answer"}:
                stored["phase"] = item["phase"]
    elif itype == "function_call":
        if streamed:
            slot = slots.setdefault(idx, {"type": "function_call", "id": "", "call_id": "", "name": "",
                                          "arguments": "", "done": False})
            item_id = item.get("id") if isinstance(item.get("id"), str) else slot["id"]
            call_id = (item["call_id"] if isinstance(item.get("call_id"), str) and item["call_id"]
                       else slot["call_id"] or item_id)
            name = item["name"] if isinstance(item.get("name"), str) and item["name"] else slot["name"]
            raw_args = (item["arguments"] if isinstance(item.get("arguments"), str) and item["arguments"]
                        else slot["arguments"])
        else:
            slot = slots[idx] = {"type": "function_call"}
            item_id = str(item.get("id") or "")
            call_id = str(item.get("call_id") or item_id)
            name = str(item.get("name") or "")
            raw_args = str(item.get("arguments") or "{}")
        slot.update(id=item_id, call_id=call_id, name=name, arguments=raw_args, done=True)
        stored = {"type": "function_call", "call_id": call_id or f"call_{idx}",
                  "name": name, "arguments": raw_args or "{}"}
        if item_id.startswith("fc_") and len(item_id) <= 64:
            stored["id"] = item_id
    else:
        return
    done_items[idx] = stored


def _finish_responses(model: str, content: list[str], reasoning_parts: list[str],
                      slots: dict[int, dict], done_items: dict[int, dict],
                      usage: Usage, service_tier: str | None,
                      status: str | None, incomplete_reason: str | None,
                      saw_terminal: bool, ttft: float | None) -> ModelReply:
    fc_slots = [slots[i] for i in sorted(slots) if slots[i].get("type") == "function_call"]
    if status == "incomplete":
        if incomplete_reason == "max_output_tokens":
            if fc_slots:
                raise ModelResponseError.output_limit("tool arguments", fc_slots[-1]["name"] or "tool", usage=usage)
            raise ModelResponseError.output_limit("reply" if content else "reasoning", usage=usage)
        raise ModelResponseError(f"response incomplete: {incomplete_reason or 'unknown'}", usage=usage)
    if not saw_terminal:
        raise ModelTransportError(
            "Responses SSE stream ended before response.completed",
            retryable=True, ttft_ms=ttft)
    if any(not entry.get("done") for entry in fc_slots):
        raise ModelResponseError("Responses stream completed with an unfinished tool call")
    calls = _build_tool_calls(
        [(entry["call_id"], entry["name"], entry["arguments"]) for entry in fc_slots])
    text = "".join(content)
    if not text and not calls:
        raise ModelResponseError("empty streamed reply")
    finish = "tool_calls" if calls else "stop"
    items = [done_items[i] for i in sorted(done_items)]
    return ModelReply(text, calls, usage, finish, "".join(reasoning_parts).strip(),
                      ttft_ms=ttft, service_tier=service_tier, response_items=items, model=model)


def _parse_responses_sse(response, *, model: str, timeout: float, idle_timeout: float,
                         on_delta: _OnDelta | None = None, on_progress: _OnProgress | None = None) -> ModelReply:
    content: list[str] = []
    reasoning_parts: list[str] = []
    slots: dict[int, dict] = {}
    done_items: dict[int, dict] = {}
    usage = Usage()
    service_tier: str | None = None
    status: str | None = None
    incomplete_reason: str | None = None
    saw_terminal = False
    started = time.monotonic()
    last_activity = started
    first_chunk_at: float | None = None

    def ttft_ms() -> float | None:
        return None if first_chunk_at is None else (first_chunk_at - started) * 1000.0

    for event_name, data in _iter_sse(response, started=started, timeout=timeout, idle_timeout=idle_timeout,
                                      last_activity_fn=lambda: last_activity, ttft_fn=ttft_ms):
        if data.strip() == "[DONE]":
            break
        chunk = _sse_chunk(data, event_name, ttft_ms())
        kind = chunk.get("type") if isinstance(chunk.get("type"), str) else event_name
        if first_chunk_at is None:
            first_chunk_at = time.monotonic()
        activity = kind in _RESPONSES_ACTIVITY_EVENTS
        idx = _integer(chunk.get("output_index", 0))
        if kind == "response.output_item.added":
            item = chunk.get("item") if isinstance(chunk.get("item"), dict) else {}
            itype = item.get("type")
            if itype == "function_call":
                slots[idx] = {
                    "type": "function_call",
                    "id": str(item.get("id") or ""),
                    "call_id": str(item.get("call_id") or item.get("id") or ""),
                    "name": str(item.get("name") or ""),
                    "arguments": str(item.get("arguments") or ""),
                    "done": False,
                }
                if on_progress is not None:
                    on_progress("tool_arguments", 0)
            elif itype in {"message", "reasoning"}:
                slots[idx] = {"type": itype, "deltas": 0}
                if on_progress is not None:
                    on_progress("reasoning" if itype == "reasoning" else "text", 0)
            activity = True
        elif kind in {"response.output_text.delta", "response.refusal.delta"}:
            delta = chunk.get("delta")
            if isinstance(delta, str) and delta:
                content.append(delta)
                entry = slots.setdefault(idx, {"type": "message", "deltas": 0})
                entry["deltas"] = entry.get("deltas", 0) + 1
                if on_progress is not None:
                    on_progress("text", len(delta))
                if on_delta is not None:
                    on_delta("text", delta)
                activity = True
        elif kind in {"response.reasoning_summary_text.delta", "response.reasoning_text.delta"}:
            delta = chunk.get("delta")
            if isinstance(delta, str) and delta:
                reasoning_parts.append(delta)
                entry = slots.setdefault(idx, {"type": "reasoning", "deltas": 0})
                entry["deltas"] = entry.get("deltas", 0) + 1
                if on_progress is not None:
                    on_progress("reasoning", len(delta))
                if on_delta is not None:
                    on_delta("reasoning", delta)
                activity = True
        elif kind == "response.reasoning_summary_part.done":
            if reasoning_parts and not "".join(reasoning_parts).endswith("\n\n"):
                reasoning_parts.append("\n\n")
                if on_delta is not None:
                    on_delta("reasoning", "\n\n")
        elif kind == "response.function_call_arguments.delta":
            delta = chunk.get("delta")
            if isinstance(delta, str):
                entry = slots.setdefault(idx, {"type": "function_call", "id": "", "call_id": "", "name": "",
                                               "arguments": "", "done": False})
                entry["arguments"] += delta
                if on_progress is not None:
                    on_progress("tool_arguments", len(delta))
                activity = True
        elif kind == "response.function_call_arguments.done":
            args = chunk.get("arguments")
            if idx in slots and isinstance(args, str):
                slots[idx]["arguments"] = args
                activity = True
        elif kind == "response.output_item.done":
            item = chunk.get("item")
            if isinstance(item, dict):
                _finalize_response_item(idx, item, content, reasoning_parts, slots, done_items, on_delta, streamed=True)
            activity = True
        elif kind in {"response.completed", "response.incomplete"}:
            saw_terminal = True
            resp = chunk.get("response") if isinstance(chunk.get("response"), dict) else {}
            if isinstance(resp.get("usage"), dict):
                usage = Usage.from_payload(resp["usage"])
            if isinstance(resp.get("service_tier"), str) and resp["service_tier"]:
                service_tier = resp["service_tier"]
            status = resp.get("status") if isinstance(resp.get("status"), str) else (
                "incomplete" if kind == "response.incomplete" else "completed")
            details = resp.get("incomplete_details")
            if isinstance(details, dict) and isinstance(details.get("reason"), str):
                incomplete_reason = details["reason"]
            for out_idx, out_item in enumerate(resp.get("output") or []):
                if not isinstance(out_item, dict):
                    continue
                if out_idx not in done_items:
                    _finalize_response_item(out_idx, out_item, content, reasoning_parts, slots, done_items,
                                            on_delta, streamed=True)
                elif (out_item.get("type") == "reasoning"
                      and isinstance(out_item.get("encrypted_content"), str)
                      and out_item["encrypted_content"]
                      and not done_items[out_idx].get("encrypted_content")):
                    done_items[out_idx]["encrypted_content"] = out_item["encrypted_content"]
            break
        if activity:
            last_activity = time.monotonic()

    return _finish_responses(model, content, reasoning_parts, slots, done_items, usage, service_tier,
                             status, incomplete_reason, saw_terminal, ttft_ms())


def _parse_responses_json(raw: bytes, *, model: str, on_delta: _OnDelta | None = None) -> ModelReply:
    resp = _response_object(raw)
    if resp.get("error"):
        raise _provider_error(resp["error"], resp.get("status_code"))
    content: list[str] = []
    reasoning_parts: list[str] = []
    slots: dict[int, dict] = {}
    done_items: dict[int, dict] = {}
    for idx, item in enumerate(resp.get("output") or []):
        if isinstance(item, dict):
            _finalize_response_item(idx, item, content, reasoning_parts, slots, done_items, on_delta, streamed=False)
    status = resp.get("status") if isinstance(resp.get("status"), str) else "completed"
    details = resp.get("incomplete_details")
    reason = details.get("reason") if isinstance(details, dict) and isinstance(details.get("reason"), str) else None
    tier = resp.get("service_tier") if isinstance(resp.get("service_tier"), str) else None
    return _finish_responses(model, content, reasoning_parts, slots, done_items, Usage.from_payload(resp.get("usage")),
                             tier, status, reason, True, None)


# -- Stateful caching & transport client -------------------------------------

def _is_loopback_url(url: str) -> bool:
    from .auth import is_loopback_host

    return is_loopback_host(urlparse(url).hostname or "")


class _AbortHandle:
    """Thread-safe socket/response abort latch for immediate HTTP stream cancellation."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._aborted = False
        self._sock: socket.socket | None = None

    def attach(self, sock: socket.socket) -> None:
        with self._lock:
            if not self._aborted:
                self._sock = sock
                return
        sock.close()
        raise ModelTransportError("model request aborted", retryable=False)

    def abort(self) -> None:
        with self._lock:
            self._aborted = True
            sock, self._sock = self._sock, None
        if sock is not None:
            # Wake getresponse()/readline(); the worker owns the buffered reader
            # and closes it. Closing that reader here would take its read lock.
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                sock.close()
            except OSError:
                pass

    def detach(self) -> bool:
        """Release ownership before another request can check out this socket."""
        with self._lock:
            self._sock = None
            return not self._aborted


_STALE_SOCKET = (http.client.BadStatusLine, ConnectionResetError, BrokenPipeError, EOFError, ssl.SSLEOFError)


@dataclass(frozen=True)
class _Route:
    scheme: str
    host: str
    port: int
    proxy: SplitResult | None

    @classmethod
    def for_url(cls, raw: str) -> _Route:
        url = urlsplit(raw)
        proxy = None
        if not (_is_loopback_url(raw) or proxy_bypass(url.netloc)):
            cfg = getproxies().get(url.scheme)
            if cfg:
                proxy = urlsplit(cfg if '://' in cfg else 'http://' + cfg)
                if proxy.scheme not in ('http', 'https') or url.scheme == proxy.scheme == 'https':
                    # HTTPSConnection uses plaintext CONNECT, then TLS to the target (not TLS-in-TLS).
                    raise ModelTransportError('unsupported proxy transport', retryable=False)
        return cls(url.scheme, url.hostname, url.port or (443 if url.scheme == 'https' else 80), proxy)

    def proxy_headers(self) -> dict[str, str]:
        if not self.proxy or self.proxy.username is None:
            return {}
        creds = f'{unquote(self.proxy.username)}:{unquote(self.proxy.password or "")}'.encode()
        return {'Proxy-Authorization': 'Basic ' + base64.b64encode(creds).decode('ascii')}

    def connection(self, timeout: float) -> http.client.HTTPConnection:
        host, port = self.host, self.port
        if self.proxy:
            host = self.proxy.hostname
            port = self.proxy.port or (443 if self.proxy.scheme == 'https' else 80)
        tls = self.scheme == 'https' or (self.proxy and self.proxy.scheme == 'https')
        cls = http.client.HTTPSConnection if tls else http.client.HTTPConnection
        conn = cls(host, port, timeout=timeout)
        if self.proxy and self.scheme == 'https':
            conn.set_tunnel(self.host, self.port, headers=self.proxy_headers())
        return conn


class _ConnectionPool:
    def __init__(self, idle_ttl: float) -> None:
        self.ttl = idle_ttl
        self.idle: dict[_Route, deque[tuple[float, http.client.HTTPConnection]]] = {}
        self.lock = threading.Lock()
        self.closed = False

    def close(self) -> None:
        with self.lock:
            self.closed = True
            for queue in self.idle.values():
                for _, conn in queue:
                    conn.close()
            self.idle.clear()

    def _checkout(self, route: _Route) -> http.client.HTTPConnection | None:
        with self.lock:
            if self.closed:
                raise ModelTransportError("model client is closed", retryable=False)
            queue = self.idle.get(route)
            cutoff = time.monotonic() - self.ttl
            while queue and queue[0][0] <= cutoff:
                queue.popleft()[1].close()
            return queue.pop()[1] if queue else None

    @contextmanager
    def response(self, request: Request, timeout: float, *, replayable: bool = True):
        route = _Route.for_url(request.full_url)
        target = request.selector or '/'
        headers = dict(request.header_items())
        if route.proxy and route.scheme == 'http':
            target = request.full_url
            headers.update(route.proxy_headers())

        abort = _ACTIVE_ABORT.get()
        conn = self._checkout(route)
        reused = conn is not None
        while True:
            if conn is None:
                conn = route.connection(timeout)
            clean = False
            try:
                try:
                    if not reused:
                        conn.connect()
                    else:
                        conn.sock.settimeout(timeout)
                    if abort:
                        abort.attach(conn.sock)
                    conn.request(request.get_method(), target, request.data, headers)
                    response = conn.getresponse()
                except _STALE_SOCKET:
                    if not reused or not replayable:
                        raise
                    reused = False
                    continue  # Retry only before headers, always on a fresh connection.

                with response:
                    yield response
                    if not response.will_close:
                        # SSE may finish at [DONE] before the HTTP message ends.
                        while response.read(65536):
                            pass
                        if response.length:
                            raise http.client.IncompleteRead(b'', response.length)
                clean = not response.will_close
                return
            finally:
                active = abort is None or abort.detach()
                with self.lock:
                    if clean and active and not self.closed:
                        self.idle.setdefault(route, deque()).append((time.monotonic(), conn))
                    else:
                        conn.close()
                conn = None
                if not active:
                    raise ModelTransportError('model request aborted', retryable=False)


async def _to_daemon_thread(fn: Callable[..., Any], *args: Any,
                            on_cancel: Callable[[], None] | None = None) -> Any:
    """Run blocking HTTP I/O on a daemon thread so SIGINT/SIGTERM never hangs Runner.close()."""
    loop = asyncio.get_running_loop()
    fut = loop.create_future()
    if on_cancel is not None:
        fut.add_done_callback(lambda f: on_cancel() if f.cancelled() else None)
    ctx = contextvars.copy_context()

    def _resolve(result: Any, exc: BaseException | None) -> None:
        if fut.done():
            return
        if exc is not None:
            fut.set_exception(exc)
        else:
            fut.set_result(result)

    def _worker() -> None:
        try:
            result = ctx.run(fn, *args)
        except BaseException as exc:  # noqa: BLE001
            if fut.done() or loop.is_closed():
                return
            try:
                loop.call_soon_threadsafe(_resolve, None, exc)
            except RuntimeError:
                return
        else:
            if fut.done() or loop.is_closed():
                return
            try:
                loop.call_soon_threadsafe(_resolve, result, None)
            except RuntimeError:
                return

    threading.Thread(target=_worker, name="steward-llm", daemon=True).start()
    return await fut


def _cache_session_id(branch_id: str | None) -> str | None:
    if not branch_id:
        return None
    return str(uuid.uuid5(uuid.NAMESPACE_OID, branch_id))


def _sorted_tools(tools: list[dict] | None) -> list[dict]:
    return sorted(tools or [], key=lambda item: item.get("function", {}).get("name", ""))


class OpenAIStreamClient:
    """Minimal OpenAI Chat Completions & Responses streaming client."""

    def __init__(self, base_url: str, model: str, *, api_key: str = "",
                 api: str | None = None, service_tier: str | None = None,
                 timeout: float | None = None, idle_timeout: float | None = None, idle_ttl: float = 45.0,
                 max_retries: int = 5, retry_backoff: float = 1.0, retry_max_backoff: float = 16.0,
                 max_tokens: int | None = None,
                 fold_tokens: int | None = None,
                 soft_fold_tokens: int | None = None,
                 telemetry: Telemetry | None = None,
                 user_agent: str = "steward-v2/1.0",
                 reasoning_effort: str | None = None,
                 on_delta: _OnDelta | None = None,
                 reasoning_mode: str = "active_turn",
                 auth_provider: Callable[[bool], str | None] | None = None,
                 quota_pool_retry: bool | None = None) -> None:
        if not isinstance(base_url, str) or not base_url.startswith(("http://", "https://")):
            raise ValueError("base_url must be an HTTP(S) URL")
        if not isinstance(model, str) or not model.strip():
            raise ValueError("model must not be empty")
        if timeout is not None and timeout <= 0:
            raise ValueError("timeout and idle_timeout must be positive")
        if idle_timeout is not None and idle_timeout <= 0:
            raise ValueError("timeout and idle_timeout must be positive")
        if type(max_retries) is not int or max_retries < 0:
            raise ValueError("max_retries must be a non-negative integer")
        explicit_api = normalise_api(api)
        self.base_url, inferred_api, explicit_url = infer_url_api_and_root(base_url)
        self.api = explicit_api or inferred_api or "chat"
        self._api_locked = explicit_api is not None or explicit_url or inferred_api is not None
        self.service_tier = normalise_service_tier(service_tier)
        self.model = model
        self.api_key = api_key
        self.auth_provider = auth_provider
        if auth_provider and not api_key:
            from .auth import validate_oauth_url

            validate_oauth_url(self.base_url, allow_private_target=True)
        self.reasoning_effort = _validate_effort(reasoning_effort)
        self._explicit_timeout = float(timeout) if timeout is not None else None
        self._explicit_idle_timeout = float(idle_timeout) if idle_timeout is not None else None
        default_total, default_idle = default_timeouts_for_effort(self.reasoning_effort)
        self.timeout = default_total if self._explicit_timeout is None else self._explicit_timeout
        self.idle_timeout = default_idle if self._explicit_idle_timeout is None else self._explicit_idle_timeout
        self._quota_pool_retry = _is_loopback_url(self.base_url) if quota_pool_retry is None else bool(quota_pool_retry)
        self._pool = _ConnectionPool(idle_ttl)
        if max_tokens is not None and (type(max_tokens) is not int or max_tokens < 1):
            raise ValueError("max_tokens must be a positive integer")
        self.max_tokens = max_tokens
        for name, tokens in (("fold_tokens", fold_tokens), ("soft_fold_tokens", soft_fold_tokens)):
            if tokens is not None and (type(tokens) is not int or tokens < 8_000):
                raise ValueError(f"{name} must be an integer >= 8000")
        self.fold_tokens = fold_tokens
        self._soft_fold_tokens = soft_fold_tokens
        self.max_retries = max_retries
        if retry_backoff < 0 or retry_max_backoff < 0:
            raise ValueError("retry backoff must be non-negative")
        self.retry_backoff = retry_backoff
        self.retry_max_backoff = retry_max_backoff
        self.telemetry = telemetry if telemetry is not None else Telemetry()
        self.user_agent = user_agent
        self.on_delta = on_delta
        self._reasoning_mode = _validate_reasoning_mode(reasoning_mode)
        self._fill_missing_reasoning = False
        self._branch_tools: dict[str, list[dict]] = {}
        self._cache_roots: dict[str, str] = {}
        self._rejected_response_items: dict[str, set[str]] = {}
        self._auth_header_mode: str | None = None
        self._anthropic_thinking_style: str | None = None
        self._anthropic_omit_none_choice = False
        self._gemini_thinking_style: str | None = None
        self._gemini_clamp_level: str | None = None
        self._gemini_force_v1beta = False

    def effective_timeouts(self, effort: str | None) -> tuple[float, float]:
        if effort == self.reasoning_effort:
            return float(self.timeout), float(self.idle_timeout)
        default_total, default_idle = default_timeouts_for_effort(effort)
        return (
            default_total if self._explicit_timeout is None else self._explicit_timeout,
            default_idle if self._explicit_idle_timeout is None else self._explicit_idle_timeout,
        )

    def close(self) -> None:
        self._pool.close()

    def bind_cache_group(self, branch_id: str, group_id: str) -> None:
        if branch_id and group_id:
            self._cache_roots[branch_id] = self._cache_roots.get(group_id, group_id)

    def inherit_rejections(self, parent: str, child: str) -> None:
        if rejected := self._rejected_response_items.get(parent):
            self._rejected_response_items.setdefault(child, set()).update(rejected)

    def _cache_key_for(self, branch_id: str | None) -> str | None:
        if not branch_id:
            return None
        return _cache_session_id(self._cache_roots.get(branch_id, branch_id))

    @property
    def url(self) -> str:
        if self.api == "anthropic":
            from . import protocols

            return protocols.anthropic_endpoint_url(self.base_url)
        if self.api == "gemini":
            from . import protocols

            return protocols.gemini_endpoint_url(
                self.base_url, self.model, stream=True, force_v1beta=self._gemini_force_v1beta
            )
        suffix = "/responses" if self.api == "responses" else "/chat/completions"
        return self.base_url + suffix

    @property
    def reasoning_mode(self) -> str:
        return self._reasoning_mode

    @property
    def hard_context_tokens(self) -> int | None:
        if self.fold_tokens is None:
            return None
        reserve = max(self.max_tokens or 0, 24_000)
        return max(6_000, self.fold_tokens - reserve)

    @property
    def soft_fold_tokens(self) -> int:
        hard = self.hard_context_tokens
        if self._soft_fold_tokens is not None:
            return min(self._soft_fold_tokens, hard) if hard is not None else self._soft_fold_tokens
        return SOFT_FOLD_TOKENS if hard is None else min(SOFT_FOLD_TOKENS, hard * 4 // 5)

    @property
    def soft_fold_low_tokens(self) -> int:
        return self.soft_fold_tokens * 18 // 25

    @property
    def fold_high_water_bytes(self) -> int:
        if self.fold_tokens is not None:
            return self.fold_tokens * 4
        return 720_000 if self.api == "responses" else 280_000

    def with_effort(self, reasoning_effort: str | None) -> "_EffortView":
        """Return a lightweight view sharing this client's telemetry ledger."""
        return _EffortView(self, reasoning_effort)

    def pin_tools(self, branch_id: str | None, tools: list[dict] | None) -> None:
        if branch_id and tools is not None:
            self._branch_tools[branch_id] = _sorted_tools(tools)

    def _build_request(self, messages: list[dict], tools: list[dict] | None,
                       effort: str | None, branch_id: str | None,
                       sent_reasoning: tuple[str, bool], *,
                       rejected: set[str] | None = None) -> tuple[dict[str, Any], list[dict]]:
        if branch_id:
            if tools:
                self.pin_tools(branch_id, tools)
            group = self._cache_roots.get(branch_id, "")
            definitions = self._branch_tools.get(branch_id, self._branch_tools.get(group, []))
        else:
            definitions = _sorted_tools(tools)
        tool_choice = "none" if definitions and not tools else "auto"
        if self.api == "responses":
            return _build_responses_request(
                messages, definitions, model=self.model, tool_choice=tool_choice, effort=effort,
                max_tokens=self.max_tokens, service_tier=self.service_tier,
                cache_id=self._cache_key_for(branch_id), rejected=rejected)
        if self.api == "anthropic":
            from . import protocols

            return protocols.build_anthropic_request(
                messages, definitions, model=self.model, tool_choice=tool_choice, effort=effort,
                max_tokens=self.max_tokens, thinking_style=self._anthropic_thinking_style,
                omit_none_tool_choice=self._anthropic_omit_none_choice, rejected=rejected)
        if self.api == "gemini":
            from . import protocols

            return protocols.build_gemini_request(
                messages, definitions, model=self.model, tool_choice=tool_choice, effort=effort,
                max_tokens=self.max_tokens, service_tier=self.service_tier,
                thinking_style=self._gemini_thinking_style, clamp_level=self._gemini_clamp_level,
                rejected=rejected)
        return _build_chat_request(
            messages, definitions, model=self.model, tool_choice=tool_choice, effort=effort,
            max_tokens=self.max_tokens, service_tier=self.service_tier, sent_reasoning=sent_reasoning)

    async def complete(self, messages: list[dict], tools: list[dict] | None = None, *,
                       branch_id: str | None = None,
                       reasoning_effort: str | None | object = _UNSET,
                       on_delta: _OnDelta | None = None) -> ModelReply:
        effort = self.reasoning_effort if reasoning_effort is _UNSET else reasoning_effort
        effort = _validate_effort(effort)  # type: ignore[arg-type]
        sent_reasoning = (self._reasoning_mode, self._fill_missing_reasoning)
        if branch_id and branch_id.endswith(HANDOFF_SUFFIX):
            self.inherit_rejections(branch_id.removesuffix(HANDOFF_SUFFIX), branch_id)
        prior_rejected = set(self._rejected_response_items.get(branch_id) or ()) if branch_id else None
        rejected = prior_rejected
        payload, outbound = self._build_request(
            messages, tools, effort, branch_id, sent_reasoning, rejected=rejected)
        eff_timeouts = self.effective_timeouts(effort)
        active_budget = budget.current_budget()
        is_closing = _ACTIVE_CLOSING.get()
        direct_budget = active_budget is not None and not _BUDGET_ADMITTED.get()
        if direct_budget and not active_budget.admit_call(closing=is_closing):
            raise BudgetExhausted(active_budget.reached or "budget_reached")

        attempts = 0
        total_attempts = 0  # Include protocol negotiations, which refund the normal retry budget.
        long_wait = False
        quota_retries = 0
        negotiated_reasoning = False
        fell_back_replay = False
        while True:
            attempt_timeouts = eff_timeouts
            if active_budget is not None:
                rem = active_budget.remaining_wall_sec(closing=is_closing)
                if rem is not None:
                    if rem <= 0:
                        active_budget._latch("maxWallMs")
                        raise BudgetExhausted("maxWallMs")
                    attempt_timeouts = (min(eff_timeouts[0], rem), min(eff_timeouts[1], rem))
            attempts += 1
            total_attempts += 1
            started = time.monotonic()
            req_id = uuid.uuid4().hex
            self.telemetry.begin_attempt(req_id, branch_id, attempts)
            try:
                callback = self.on_delta if on_delta is None else on_delta
                abort_handle = _AbortHandle()
                token = _ACTIVE_BRANCH.set(branch_id or _ACTIVE_BRANCH.get())
                req_token = _ACTIVE_REQUEST.set(req_id)
                abort_token = _ACTIVE_ABORT.set(abort_handle)
                timeout_token = _ACTIVE_TIMEOUTS.set(attempt_timeouts)
                try:
                    if callback is None:
                        reply = await _to_daemon_thread(self._stream_once, payload, on_cancel=abort_handle.abort)
                    else:
                        reply = await _to_daemon_thread(self._stream_once, payload, callback,
                                                        on_cancel=abort_handle.abort)
                finally:
                    _ACTIVE_TIMEOUTS.reset(timeout_token)
                    _ACTIVE_ABORT.reset(abort_token)
                    _ACTIVE_REQUEST.reset(req_token)
                    _ACTIVE_BRANCH.reset(token)
            except Exception as exc:
                if isinstance(exc, BudgetExhausted):
                    self.telemetry.finish_attempt(req_id)
                    raise
                if direct_budget and isinstance(exc, ModelResponseError) and (exc.truncated or exc.usage is not None):
                    _charge_budget(active_budget, exc.usage, messages)
                elapsed_ms = (time.monotonic() - started) * 1000.0
                # A usage-only streamed reply has no side effects; retry like a transport blip.
                retryable = (exc.retryable if isinstance(exc, ModelTransportError)
                             else isinstance(exc, ModelResponseError) and str(exc) == "empty streamed reply")
                mid_stream = (isinstance(exc, ModelTransportError)
                              and not isinstance(exc, ModelHTTPError)
                              and exc.mid_stream)
                self.telemetry.finish_attempt(req_id, AttemptRecord(
                    branch_id=branch_id, attempt=attempts, ok=False, elapsed_ms=elapsed_ms,
                    ttft_ms=exc.ttft_ms if isinstance(exc, ModelTransportError) else None,
                    http_status=exc.status if isinstance(exc, ModelHTTPError) else None,
                    error_type=type(exc).__name__, error=str(exc), retryable=retryable,
                    reasoning_effort=effort, api=self.api, service_tier=self.service_tier,
                    mid_stream=mid_stream,
                ))
                if active_budget is not None:
                    rem = active_budget.remaining_wall_sec(closing=is_closing)
                    if rem is not None and rem <= 0:
                        active_budget._latch("maxWallMs")
                        raise BudgetExhausted("maxWallMs") from exc
                gauge = self.telemetry.token_gauge(branch_id)
                heavy_prompt = (
                    (gauge is not None and gauge[0] >= _HEAVY_RETRY_PROMPT_TOKENS)
                    or sum(_serialized_bytes(m, sent_reasoning[0]) for m in outbound) >= _HEAVY_RETRY_PROMPT_BYTES
                )
                heavy_5xx = heavy_prompt and isinstance(exc, ModelHTTPError) and exc.status >= 500
                if (elapsed_ms >= _LONG_WAIT_STALL_SECONDS * 1000
                        or (mid_stream and (heavy_prompt or elapsed_ms >= _MID_STREAM_COST_SECONDS * 1000))
                        or heavy_5xx):
                    long_wait = True
                if long_wait and attempts >= 2:
                    raise
                if isinstance(exc, ModelHTTPError):
                    detail = str(exc).lower()
                    if (not self._api_locked and self.api == "chat"
                            and exc.status in {400, 404}
                            and ("/responses" in detail or "v1/responses" in detail)):
                        self.api = "responses"
                        self._api_locked = True
                        payload, outbound = self._build_request(
                            messages, tools, effort, branch_id, sent_reasoning, rejected=rejected)
                        attempts -= 1
                        continue
                    if (self.api == "responses" and exc.status == 400 and not fell_back_replay
                            and any(tok in detail for tok in ("encrypted_content", "decrypt", "reasoning", "rs_", "fc_"))):
                        rejected = (prior_rejected or set()) | {
                            _response_fingerprint(m["response_items"]) for m in messages
                            if m.get("role") == "assistant" and m.get("response_model") == self.model
                            and m.get("response_items")
                        }
                        fell_back_replay = True
                        payload, outbound = self._build_request(
                            messages, tools, effort, branch_id, sent_reasoning, rejected=rejected)
                        attempts -= 1
                        continue
                    if (self.api in {"anthropic", "gemini"} and exc.status == 400
                            and not fell_back_replay
                            and any(tok in detail for tok in (
                                "signature", "redacted_thinking", "thought_signature", "thoughtsignature"))):
                        candidate_rejected = {
                            _response_fingerprint(m["response_items"]) for m in messages
                            if m.get("role") == "assistant" and m.get("response_model") == self.model
                            and m.get("response_items")
                        }
                        if candidate_rejected - (prior_rejected or set()):
                            rejected = (prior_rejected or set()) | candidate_rejected
                            fell_back_replay = True
                            payload, outbound = self._build_request(
                                messages, tools, effort, branch_id, sent_reasoning, rejected=rejected)
                            attempts -= 1
                            continue
                    if self.api == "anthropic" and exc.status == 400:
                        if self._anthropic_thinking_style != "budget" and any(
                                tok in detail for tok in ("adaptive", "output_config")):
                            self._anthropic_thinking_style = "budget"
                            payload, outbound = self._build_request(
                                messages, tools, effort, branch_id, sent_reasoning, rejected=rejected)
                            attempts -= 1
                            continue
                        if self._anthropic_thinking_style != "adaptive" and "budget_tokens" in detail and (
                                "adaptive" in detail or "not supported" in detail):
                            self._anthropic_thinking_style = "adaptive"
                            payload, outbound = self._build_request(
                                messages, tools, effort, branch_id, sent_reasoning, rejected=rejected)
                            attempts -= 1
                            continue
                        if not self._anthropic_omit_none_choice and "tool_choice" in detail and not tools:
                            self._anthropic_omit_none_choice = True
                            payload, outbound = self._build_request(
                                messages, tools, effort, branch_id, sent_reasoning, rejected=rejected)
                            attempts -= 1
                            continue
                    if self.api == "gemini":
                        if exc.status == 404 and self.base_url.endswith("/v1") and not self._gemini_force_v1beta:
                            self._gemini_force_v1beta = True
                            attempts -= 1
                            continue
                        if exc.status == 400:
                            if self._gemini_thinking_style != "level" and re.search(
                                    r"thinking[ _]?budget is not supported", detail):
                                self._gemini_thinking_style = "level"
                                payload, outbound = self._build_request(
                                    messages, tools, effort, branch_id, sent_reasoning, rejected=rejected)
                                attempts -= 1
                                continue
                            if "thinkinglevel" in detail or "thinking_level" in detail or "thinking level" in detail:
                                if self._gemini_clamp_level is None and self._gemini_thinking_style != "budget":
                                    if "unknown name" in detail or "cannot find field" in detail:
                                        self._gemini_thinking_style = "budget"
                                    else:
                                        self._gemini_clamp_level = "high"
                                    payload, outbound = self._build_request(
                                        messages, tools, effort, branch_id, sent_reasoning, rejected=rejected)
                                    attempts -= 1
                                    continue
                    if self.api == "chat" and exc.status == 400 and not negotiated_reasoning and "reasoning_content" in detail:
                        requires_replay = ("missing" in detail or "must be passed back" in detail)
                        negotiated = ("all", True) if requires_replay else ("none", False)
                        if negotiated != sent_reasoning:
                            self._reasoning_mode, self._fill_missing_reasoning = negotiated
                            sent_reasoning = negotiated
                            payload, outbound = self._build_request(
                                messages, tools, effort, branch_id, sent_reasoning)
                            negotiated_reasoning = True
                            attempts -= 1
                            continue
                    if exc.quota_exhausted:
                        if not self._quota_pool_retry or quota_retries >= 2 or attempts > self.max_retries:
                            raise
                        quota_retries += 1
                        delay = (min(_MAX_RETRY_AFTER_SECONDS, exc.retry_after)
                                 if exc.retry_after is not None
                                 else min(2.0, self.retry_backoff * quota_retries))
                        if delay:
                            if active_budget is not None and (rem := active_budget.remaining_wall_sec(closing=is_closing)) is not None and delay >= rem:
                                active_budget._latch("maxWallMs")
                                raise BudgetExhausted("maxWallMs") from exc
                            await asyncio.sleep(delay)
                        continue
                if not retryable or attempts > self.max_retries:
                    raise
                backoff = min(self.retry_max_backoff, self.retry_backoff * 2**(attempts - 1))
                hint = exc.retry_after if isinstance(exc, ModelHTTPError) else None
                delay = max(backoff, min(_MAX_RETRY_AFTER_SECONDS, hint)) if hint is not None else backoff
                if delay:
                    if active_budget is not None and (rem := active_budget.remaining_wall_sec(closing=is_closing)) is not None and delay >= rem:
                        active_budget._latch("maxWallMs")
                        raise BudgetExhausted("maxWallMs") from exc
                    await asyncio.sleep(delay)
                continue
            except BaseException:
                self.telemetry.finish_attempt(req_id)
                raise
            elapsed_ms = (time.monotonic() - started) * 1000.0
            observed_tier = reply.service_tier or self.service_tier
            self.telemetry.finish_attempt(req_id, AttemptRecord(
                branch_id=branch_id, attempt=attempts, ok=True, elapsed_ms=elapsed_ms,
                ttft_ms=reply.ttft_ms, finish_reason=reply.finish_reason, http_status=200,
                reasoning_effort=effort, api=self.api, service_tier=observed_tier,
            ))
            record = RequestRecord(
                branch_id=branch_id,
                prompt_tokens=reply.usage.prompt_tokens,
                cached_tokens=reply.usage.cached_tokens,
                uncached_tokens=reply.usage.uncached_tokens,
                completion_tokens=reply.usage.completion_tokens,
                elapsed_ms=elapsed_ms,
                attempts=attempts,
                finish_reason=reply.finish_reason,
                text_chars=len(reply.text),
                tool_calls=len(reply.tool_calls),
                reasoning_chars=len(reply.reasoning),
                reasoning_effort=effort,
                reasoning_tokens=reply.usage.reasoning_tokens,
                api=self.api,
                service_tier=observed_tier,
                request_id=req_id,
                ts_ms=int(time.time() * 1000),
                model=reply.model or self.model,
                cache_write_tokens=reply.usage.cache_write_tokens,
                ttft_ms=reply.ttft_ms,
            )
            self.telemetry.observe(branch_id, outbound, record, projection=messages,
                                   reasoning_mode=sent_reasoning[0])
            if fell_back_replay and self.api in {"responses", "anthropic", "gemini"}:
                _, normal_outbound = self._build_request(
                    messages, tools, effort, branch_id, sent_reasoning, rejected=prior_rejected)
                reply.prefix_reproducible = _wire_json(outbound) == _wire_json(normal_outbound)
                if branch_id and rejected:
                    self._rejected_response_items.setdefault(branch_id, set()).update(rejected)
            if direct_budget:
                _charge_budget(active_budget, reply, messages)
            return reply

    def _headers(self, bearer_override: str | None = None) -> dict[str, str]:
        headers = {
            "Content-Type": "application/json",
            "Accept": "text/event-stream",
            "User-Agent": self.user_agent,
        }
        bearer = self.api_key or bearer_override or (self.auth_provider(False) if self.auth_provider else None)
        oauth = self.auth_provider is not None and not self.api_key
        if self.api == "anthropic":
            from . import protocols

            headers["anthropic-version"] = protocols.ANTHROPIC_VERSION
            if bearer:
                if oauth or self._auth_header_mode == "bearer":
                    headers["Authorization"] = f"Bearer {bearer}"
                else:
                    headers["x-api-key"] = bearer
        elif self.api == "gemini":
            if bearer:
                if oauth or self._auth_header_mode == "bearer":
                    headers["Authorization"] = f"Bearer {bearer}"
                else:
                    headers["x-goog-api-key"] = bearer
        elif bearer:
            headers["Authorization"] = f"Bearer {bearer}"
        cache_id = self._cache_key_for(_ACTIVE_BRANCH.get())
        if cache_id:
            headers["session_id"] = cache_id
            headers["session-id"] = cache_id
            headers["conversation_id"] = cache_id
            headers["x-client-request-id"] = cache_id
        if _is_loopback_url(self.url) or os.environ.get("STEWARD_CAUSAL_HEADERS") == "1":
            for header, value in (
                ("X-Steward-Session", _ACTIVE_SESSION.get()),
                ("X-Steward-Branch", _ACTIVE_BRANCH.get()),
                ("X-Steward-Parent-Branch", _ACTIVE_PARENT_BRANCH.get()),
                ("X-Steward-Role", _ACTIVE_ROLE.get()),
            ):
                if value:
                    headers[header] = value
        return headers

    def _stream_once(self, payload: dict, on_delta: _OnDelta | None = None) -> ModelReply:
        body = _wire_json(payload).encode("utf-8")
        headers = self._headers()
        try:
            return self._stream_request(body, headers, on_delta)
        except ModelHTTPError as exc:
            if exc.status == 401 and self.api in {"anthropic", "gemini"} and self.api_key and self._auth_header_mode is None:
                self._auth_header_mode = "bearer"
                return self._stream_request(body, self._headers(), on_delta)
            if exc.status != 401 or self.api_key or not self.auth_provider:
                raise
            bearer = self.auth_provider(True)
            if not bearer:
                raise
        return self._stream_request(body, self._headers(bearer), on_delta)

    def _stream_request(self, body: bytes, headers: dict[str, str], on_delta: _OnDelta | None) -> ModelReply:
        request = Request(self.url, body, method="POST")
        oauth = self.auth_provider is not None and not self.api_key
        for key, value in headers.items():
            # A loopback proxy can redirect. Do not forward causal IDs or credentials.
            if key.startswith('X-Steward-') or key in ('Authorization', 'x-api-key', 'x-goog-api-key'):
                request.add_unredirected_header(key, value)
            else:
                request.add_header(key, value)
        eff_timeout, eff_idle = _ACTIVE_TIMEOUTS.get() or (self.timeout, self.idle_timeout)
        socket_timeout = min(eff_timeout, eff_idle)
        received_headers = False
        stream_started = False
        try:
            for redirects in range(11):
                received_headers = False
                stream_started = False
                with self._pool.response(request, socket_timeout) as response:
                    received_headers = True
                    status = response.status
                    if not 200 <= status < 300:
                        location = response.headers.get('Location') or response.headers.get('URI')
                        if location and redirects < 10 and not oauth and (
                                status in (301, 302, 303) or
                                status in (307, 308) and request.get_method() == 'GET'):
                            dest = urljoin(request.full_url, location.replace(' ', '%20'))
                            if urlsplit(dest).scheme in ('http', 'https'):
                                request = Request(dest, headers={k: v for k, v in request.headers.items()
                                                                 if k.lower() != 'content-type'})
                                continue
                        message = 'unauthorized' if oauth and status == 401 else _extract_http_error(response.read(4000))
                        if authorization := headers.get('Authorization'):
                            message = message.replace(authorization[7:], '[redacted]')
                        for secret_hdr in ('x-api-key', 'x-goog-api-key'):
                            if secret_val := headers.get(secret_hdr):
                                message = message.replace(secret_val, '[redacted]')
                        quota_exhausted = status == 402 or (status in {403, 429} and bool(_QUOTA_ERROR_RE.search(message)))
                        retryable = (status in {408, 409, 425} or (status == 429 and not quota_exhausted)
                                     or status >= 500 or (quota_exhausted and self._quota_pool_retry))
                        raise ModelHTTPError(f"model HTTP {status}: {message}", status=status,
                                             retryable=retryable,
                                             retry_after=_retry_after(response.headers.get('Retry-After')),
                                             quota_exhausted=quota_exhausted)
                    stream_started = True
                    if 'text/event-stream' in response.headers.get('Content-Type', '').lower():
                        parse = {
                            'responses': self._parse_responses_sse,
                            'anthropic': self._parse_anthropic_sse,
                            'gemini': self._parse_gemini_sse,
                        }.get(self.api, self._parse_sse)
                        return parse(response, on_delta)
                    parse = {
                        'responses': self._parse_responses_json,
                        'anthropic': self._parse_anthropic_json,
                        'gemini': self._parse_gemini_json,
                    }.get(self.api, self._parse_nonstream)
                    return parse(response.read(), on_delta)
        except ModelTransportError as exc:
            if stream_started and not isinstance(exc, ModelHTTPError):
                exc.mid_stream = True
            raise
        except (http.client.HTTPException, OSError, EOFError) as exc:
            where = 'stream broke' if received_headers else 'transport error'
            timed_out = isinstance(exc, (TimeoutError, socket.timeout)) or 'timed out' in str(exc).lower()
            raise ModelTransportError(
                f"model {where}: {exc}", timed_out=timed_out, mid_stream=stream_started
            ) from None

    def _progress(self, phase: str, chars: int) -> None:
        self.telemetry.progress_attempt(_ACTIVE_REQUEST.get(), phase, chars)

    def _parse_sse(self, response, on_delta: _OnDelta | None = None) -> ModelReply:
        eff_timeout, eff_idle = _ACTIVE_TIMEOUTS.get() or (self.timeout, self.idle_timeout)
        return _parse_chat_sse(response, model=self.model, timeout=eff_timeout, idle_timeout=eff_idle,
                               on_delta=on_delta, on_progress=self._progress)

    def _parse_nonstream(self, raw: bytes, on_delta: _OnDelta | None = None) -> ModelReply:
        return _parse_chat_json(raw, model=self.model, on_delta=on_delta)

    def _parse_responses_sse(self, response, on_delta: _OnDelta | None = None) -> ModelReply:
        eff_timeout, eff_idle = _ACTIVE_TIMEOUTS.get() or (self.timeout, self.idle_timeout)
        return _parse_responses_sse(response, model=self.model, timeout=eff_timeout, idle_timeout=eff_idle,
                                    on_delta=on_delta, on_progress=self._progress)

    def _parse_responses_json(self, raw: bytes, on_delta: _OnDelta | None = None) -> ModelReply:
        return _parse_responses_json(raw, model=self.model, on_delta=on_delta)

    def _parse_anthropic_sse(self, response, on_delta: _OnDelta | None = None) -> ModelReply:
        from . import protocols

        eff_timeout, eff_idle = _ACTIVE_TIMEOUTS.get() or (self.timeout, self.idle_timeout)
        return protocols.parse_anthropic_sse(
            response, model=self.model, timeout=eff_timeout, idle_timeout=eff_idle,
            on_delta=on_delta, on_progress=self._progress)

    def _parse_anthropic_json(self, raw: bytes, on_delta: _OnDelta | None = None) -> ModelReply:
        from . import protocols

        return protocols.parse_anthropic_json(raw, model=self.model, on_delta=on_delta)

    def _parse_gemini_sse(self, response, on_delta: _OnDelta | None = None) -> ModelReply:
        from . import protocols

        eff_timeout, eff_idle = _ACTIVE_TIMEOUTS.get() or (self.timeout, self.idle_timeout)
        return protocols.parse_gemini_sse(
            response, model=self.model, timeout=eff_timeout, idle_timeout=eff_idle,
            on_delta=on_delta, on_progress=self._progress)

    def _parse_gemini_json(self, raw: bytes, on_delta: _OnDelta | None = None) -> ModelReply:
        from . import protocols

        return protocols.parse_gemini_json(raw, model=self.model, on_delta=on_delta)


class _EffortView:
    """Client view with a default reasoning effort and the shared telemetry ledger."""

    def __init__(self, client: OpenAIStreamClient, reasoning_effort: str | None) -> None:
        self._client = client
        self.telemetry = client.telemetry
        self.reasoning_effort = _validate_effort(reasoning_effort)

    async def complete(self, messages: list[dict], tools: list[dict] | None = None, *,
                       branch_id: str | None = None,
                       reasoning_effort: str | None | object = _UNSET,
                       on_delta: _OnDelta | None = None) -> ModelReply:
        if reasoning_effort is _UNSET:
            reasoning_effort = self.reasoning_effort
        return await self._client.complete(
            messages, tools=tools, branch_id=branch_id,
            reasoning_effort=reasoning_effort, on_delta=on_delta)

    @property
    def timeout(self) -> float:
        return self._client.effective_timeouts(self.reasoning_effort)[0]

    @property
    def idle_timeout(self) -> float:
        return self._client.effective_timeouts(self.reasoning_effort)[1]

    @property
    def reasoning_mode(self) -> str:
        return self._client.reasoning_mode

    @property
    def hard_context_tokens(self) -> int | None:
        return self._client.hard_context_tokens

    @property
    def soft_fold_tokens(self) -> int:
        return self._client.soft_fold_tokens

    @property
    def soft_fold_low_tokens(self) -> int:
        return self._client.soft_fold_low_tokens

    @property
    def fold_high_water_bytes(self) -> int:
        return self._client.fold_high_water_bytes

    def with_effort(self, reasoning_effort: str | None) -> "_EffortView":
        return self._client.with_effort(reasoning_effort)

    def bind_cache_group(self, branch_id: str, group_id: str) -> None:
        self._client.bind_cache_group(branch_id, group_id)

    def inherit_rejections(self, parent: str, child: str) -> None:
        self._client.inherit_rejections(parent, child)

    def pin_tools(self, branch_id: str | None, tools: list[dict] | None) -> None:
        self._client.pin_tools(branch_id, tools)
