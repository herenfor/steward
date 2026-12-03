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
import contextvars
import http.client
import json
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Callable
from urllib.error import HTTPError, URLError
from urllib.parse import urlparse
from urllib.request import ProxyHandler, Request, build_opener, urlopen


def _reject_constant(value: str) -> None:
    raise ValueError(f"non-finite JSON constant: {value}")


async def _to_daemon_thread(fn: Callable[..., Any], *args: Any) -> Any:
    """Run blocking HTTP I/O on a daemon thread so SIGINT/SIGTERM never hangs Runner.close()."""
    loop = asyncio.get_running_loop()
    fut = loop.create_future()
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


VALID_REASONING_EFFORTS = frozenset({"minimal", "low", "medium", "high", "xhigh", "max"})
VALID_REASONING_MODES = frozenset({"active_turn", "none", "all"})
_UNSET = object()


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
                 ttft_ms: float | None = None) -> None:
        super().__init__(message)
        self.retryable = retryable
        self.ttft_ms = ttft_ms


class ModelHTTPError(ModelTransportError):
    def __init__(self, message: str, *, status: int, retryable: bool) -> None:
        super().__init__(message, retryable=retryable)
        self.status = status


class ModelResponseError(ValueError):
    """The provider returned an incomplete or invalid response."""

    def __init__(self, *args: object, truncated: bool = False, part: str = "reply",
                 tool: str | None = None) -> None:
        super().__init__(*args)
        self.truncated = truncated
        self.part = part
        self.tool = tool

    @classmethod
    def output_limit(cls, part: str, tool: str | None = None) -> ModelResponseError:
        return cls(f"model output was truncated during {part} (finish_reason=length)",
                   truncated=True, part=part, tool=tool)


async def complete_with_recovery(model, messages: list[dict], tools: list[dict] | None, *,
                                 branch_id: str):
    request = messages
    for attempt in range(3):
        try:
            return await model.complete(request, tools=tools, branch_id=branch_id)
        except ModelResponseError as exc:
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
                       {"role": "user", "content": hint}]


@dataclass
class Usage:
    prompt_tokens: int = 0
    cached_tokens: int = 0
    uncached_tokens: int = 0
    completion_tokens: int = 0
    total_tokens: int = 0
    reasoning_tokens: int = 0

    @classmethod
    def from_payload(cls, payload: Any) -> "Usage":
        if not isinstance(payload, dict):
            return cls()
        prompt = _integer(payload.get("prompt_tokens"))
        completion = _integer(payload.get("completion_tokens"))
        details = payload.get("prompt_tokens_details")
        cached = 0
        if isinstance(details, dict):
            cached = _integer(details.get("cached_tokens"))
        if not cached:
            cached = _integer(payload.get("prompt_cache_hit_tokens"))
        cached = min(cached, prompt)
        total = _integer(payload.get("total_tokens")) or prompt + completion
        comp_details = payload.get("completion_tokens_details")
        reasoning_tokens = (
            _integer(comp_details.get("reasoning_tokens"))
            if isinstance(comp_details, dict) else 0
        )
        return cls(prompt, cached, max(0, prompt - cached), completion, total, reasoning_tokens)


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


class Telemetry:
    """In-memory request ledger; one entry per successful model request."""

    def __init__(self) -> None:
        self.records: list[RequestRecord] = []
        self.attempts: list[AttemptRecord] = []
        self._last: dict[str, list[dict]] = {}

    def observe_attempt(self, record: AttemptRecord) -> None:
        self.attempts.append(record)

    def observe(self, branch_id: str | None, messages: list[dict], record: RequestRecord) -> None:
        key = branch_id or ""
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

    def summary(self) -> dict:
        prompt = sum(record.prompt_tokens for record in self.records)
        cached = sum(record.cached_tokens for record in self.records)
        completion = sum(record.completion_tokens for record in self.records)
        compared = [record for record in self.records if record.append_only is not None]
        append_only = sum(1 for record in compared if record.append_only)
        failed = [attempt for attempt in self.attempts if not attempt.ok]
        last_failure = failed[-1] if failed else None
        last_error = None
        if last_failure is not None:
            last_error = (f"{last_failure.error_type}: {last_failure.error}"
                          if last_failure.error_type and last_failure.error
                          else last_failure.error or last_failure.error_type)
        return {
            "requests": len(self.records),
            "attempts": len(self.attempts),
            "failed_attempts": len(failed),
            "retries": sum(1 for attempt in self.attempts if attempt.attempt > 1),
            "last_error": last_error,
            "prompt_tokens": prompt,
            "cached_tokens": cached,
            "uncached_tokens": sum(record.uncached_tokens for record in self.records),
            "completion_tokens": completion,
            "total_tokens": prompt + completion,
            "elapsed_ms": round(sum(record.elapsed_ms for record in self.records), 3),
            "cache_hit_rate": round(cached / prompt, 4) if prompt else 0.0,
            "append_only_checks": len(compared),
            "append_only_requests": append_only,
            "append_only_rate": round(append_only / len(compared), 4) if compared else None,
            "avg_prefix_ratio": (
                round(sum(record.prefix_ratio or 0.0 for record in compared) / len(compared), 4)
                if compared else None
            ),
            "tool_calls": sum(record.tool_calls for record in self.records),
            "reasoning_chars": sum(record.reasoning_chars for record in self.records),
            "reasoning_tokens": sum(record.reasoning_tokens for record in self.records),
        }


def _clean_messages(messages: list[dict], *,
                    reasoning_mode: str = "active_turn",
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
    last_user_idx = -1
    for index, message in enumerate(messages):
        if isinstance(message, dict) and message.get("role") == "user":
            last_user_idx = index
    cleaned: list[dict] = []
    for index, message in enumerate(messages):
        if not isinstance(message, dict):
            raise ValueError("each message must be a JSON object")
        item = {key: value for key, value in message.items() if key != "reasoning"}
        reasoning = message.get("reasoning_content")
        role = message.get("role")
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


class OpenAIStreamClient:
    """Minimal OpenAI-compatible streaming client built on the standard library."""

    def __init__(self, base_url: str, model: str, *, api_key: str = "",
                 timeout: float = 900.0, idle_timeout: float = 180.0,
                 max_retries: int = 2, max_tokens: int | None = None, telemetry: Telemetry | None = None,
                 user_agent: str = "steward-v2/1.0",
                 reasoning_effort: str | None = None,
                 on_delta: Callable[[str, str], None] | None = None,
                 reasoning_mode: str = "active_turn") -> None:
        if not isinstance(base_url, str) or not base_url.startswith(("http://", "https://")):
            raise ValueError("base_url must be an HTTP(S) URL")
        if not isinstance(model, str) or not model.strip():
            raise ValueError("model must not be empty")
        if timeout <= 0 or idle_timeout <= 0:
            raise ValueError("timeout and idle_timeout must be positive")
        if type(max_retries) is not int or max_retries < 0:
            raise ValueError("max_retries must be a non-negative integer")
        url = base_url.rstrip("/")
        if not url.endswith("/chat/completions"):
            url += "/chat/completions"
        self.url = url
        self.model = model
        self.api_key = api_key
        self.timeout = float(timeout)
        self.idle_timeout = float(idle_timeout)
        if max_tokens is not None and (type(max_tokens) is not int or max_tokens < 1):
            raise ValueError("max_tokens must be a positive integer")
        self.max_tokens = max_tokens
        self.max_retries = max_retries
        self.telemetry = telemetry if telemetry is not None else Telemetry()
        self.user_agent = user_agent
        self.reasoning_effort = _validate_effort(reasoning_effort)
        self.on_delta = on_delta
        self._reasoning_mode = _validate_reasoning_mode(reasoning_mode)
        self._fill_missing_reasoning = False

    def with_effort(self, reasoning_effort: str | None) -> "_EffortView":
        """Return a lightweight view sharing this client's telemetry ledger."""
        return _EffortView(self, reasoning_effort)

    async def complete(self, messages: list[dict], tools: list[dict] | None = None, *,
                       branch_id: str | None = None,
                       reasoning_effort: str | None | object = _UNSET,
                       on_delta: Callable[[str, str], None] | None = None) -> ModelReply:
        effort = self.reasoning_effort if reasoning_effort is _UNSET else reasoning_effort
        effort = _validate_effort(effort)  # type: ignore[arg-type]
        sent_reasoning = (self._reasoning_mode, self._fill_missing_reasoning)
        cleaned = _clean_messages(
            messages,
            reasoning_mode=sent_reasoning[0],
            _fill_missing_reasoning=sent_reasoning[1],
        )
        definitions = sorted(tools or [], key=lambda item: item.get("function", {}).get("name", ""))
        payload: dict[str, Any] = {
            "model": self.model,
            "messages": cleaned,
            "stream": True,
            "stream_options": {"include_usage": True},
        }
        if self.max_tokens is not None:
            payload["max_tokens"] = self.max_tokens
        if effort is not None:
            payload["reasoning_effort"] = effort
        if definitions:
            payload["tools"] = definitions
            payload["tool_choice"] = "auto"

        attempts = 0
        negotiated_reasoning = False
        while True:
            attempts += 1
            started = time.monotonic()
            try:
                callback = self.on_delta if on_delta is None else on_delta
                if callback is None:
                    reply = await _to_daemon_thread(self._stream_once, payload)
                else:
                    reply = await _to_daemon_thread(self._stream_once, payload, callback)
            except ModelTransportError as exc:
                elapsed_ms = (time.monotonic() - started) * 1000.0
                self.telemetry.observe_attempt(AttemptRecord(
                    branch_id=branch_id,
                    attempt=attempts,
                    ok=False,
                    elapsed_ms=elapsed_ms,
                    ttft_ms=getattr(exc, "ttft_ms", None),
                    http_status=getattr(exc, "status", None),
                    error_type=type(exc).__name__,
                    error=str(exc),
                    retryable=exc.retryable,
                    reasoning_effort=effort,
                ))
                if isinstance(exc, ModelHTTPError) and exc.status == 400 and not negotiated_reasoning:
                    detail = str(exc).lower()
                    if "reasoning_content" in detail:
                        requires_replay = ("missing" in detail or "must be passed back" in detail)
                        negotiated = ("all", True) if requires_replay else ("none", False)
                        if negotiated != sent_reasoning:
                            self._reasoning_mode, self._fill_missing_reasoning = negotiated
                            sent_reasoning = negotiated
                            cleaned = _clean_messages(
                                messages, reasoning_mode=negotiated[0],
                                _fill_missing_reasoning=negotiated[1])
                            payload = {**payload, "messages": cleaned}
                            negotiated_reasoning = True
                            attempts -= 1
                            continue
                if not exc.retryable or attempts > self.max_retries:
                    raise
                await asyncio.sleep(min(2.0, 0.5 * attempts))
                continue
            except ModelResponseError as exc:
                elapsed_ms = (time.monotonic() - started) * 1000.0
                retryable = str(exc) == "empty streamed reply"
                self.telemetry.observe_attempt(AttemptRecord(
                    branch_id=branch_id,
                    attempt=attempts,
                    ok=False,
                    elapsed_ms=elapsed_ms,
                    error_type=type(exc).__name__,
                    error=str(exc),
                    retryable=retryable,
                    reasoning_effort=effort,
                ))
                # Providers occasionally end a stream with usage only.  An empty
                # reply has no side effects, so retry it like a transport blip.
                if not retryable or attempts > self.max_retries:
                    raise
                await asyncio.sleep(min(2.0, 0.5 * attempts))
                continue
            except Exception as exc:
                elapsed_ms = (time.monotonic() - started) * 1000.0
                self.telemetry.observe_attempt(AttemptRecord(
                    branch_id=branch_id,
                    attempt=attempts,
                    ok=False,
                    elapsed_ms=elapsed_ms,
                    error_type=type(exc).__name__,
                    error=str(exc),
                    retryable=False,
                    reasoning_effort=effort,
                ))
                raise
            elapsed_ms = (time.monotonic() - started) * 1000.0
            self.telemetry.observe_attempt(AttemptRecord(
                branch_id=branch_id,
                attempt=attempts,
                ok=True,
                elapsed_ms=elapsed_ms,
                ttft_ms=reply.ttft_ms,
                finish_reason=reply.finish_reason,
                http_status=200,
                reasoning_effort=effort,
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
            )
            self.telemetry.observe(branch_id, cleaned, record)
            return reply

    # -- transport ---------------------------------------------------------

    def _headers(self) -> dict[str, str]:
        headers = {
            "Content-Type": "application/json",
            "Accept": "text/event-stream",
            "User-Agent": self.user_agent,
        }
        if self.api_key:
            headers["Authorization"] = f"Bearer {self.api_key}"
        return headers

    def _stream_once(self, payload: dict,
                     on_delta: Callable[[str, str], None] | None = None) -> ModelReply:
        body = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        request = Request(self.url, body, self._headers(), method="POST")
        socket_timeout = min(self.timeout, self.idle_timeout)
        try:
            host = (urlparse(request.full_url).hostname or "").lower()
            if host in {"127.0.0.1", "localhost", "::1"}:
                response = build_opener(ProxyHandler({})).open(request, timeout=socket_timeout)
            else:
                response = urlopen(request, timeout=socket_timeout)
        except HTTPError as exc:
            try:
                raw = exc.read()[:4000]
            finally:
                exc.close()
            message = raw.decode("utf-8", errors="replace")
            retryable = exc.code in {408, 409, 425, 429} or exc.code >= 500
            raise ModelHTTPError(f"model HTTP {exc.code}: {message}",
                                 status=exc.code, retryable=retryable) from None
        except (URLError, TimeoutError, OSError) as exc:
            raise ModelTransportError(f"model transport error: {exc}") from None

        try:
            with response:
                content_type = response.headers.get("Content-Type", "")
                if "text/event-stream" not in content_type.lower():
                    return self._parse_nonstream(response.read(), on_delta)
                return self._parse_sse(response, on_delta)
        except (http.client.HTTPException, OSError, TimeoutError) as exc:
            raise ModelTransportError(f"model stream broke: {exc}") from None

    def _parse_sse(self, response,
                   on_delta: Callable[[str, str], None] | None = None) -> ModelReply:
        content: list[str] = []
        reasoning_parts: list[str] = []
        tool_calls: dict[int, dict] = {}
        usage = Usage()
        finish_reason: str | None = None
        data_lines: list[str] = []
        started = time.monotonic()
        last_activity = started
        saw_done = False
        first_chunk_at: float | None = None

        def ttft_ms() -> float | None:
            if first_chunk_at is None:
                return None
            return (first_chunk_at - started) * 1000.0

        def handle(data: str) -> bool:
            nonlocal usage, finish_reason, last_activity, saw_done, first_chunk_at
            if data.strip() == "[DONE]":
                saw_done = True
                return True
            try:
                chunk = json.loads(data, parse_constant=_reject_constant)
            except ValueError as exc:
                raise ModelResponseError(f"invalid SSE JSON: {exc}") from exc
            if not isinstance(chunk, dict):
                raise ModelResponseError("SSE payload must be a JSON object")
            if chunk.get("error"):
                error = chunk["error"]
                message = error.get("message") if isinstance(error, dict) else str(error)
                raise ModelResponseError(f"provider error: {message}")
            if first_chunk_at is None:
                first_chunk_at = time.monotonic()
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
                    if on_delta is not None:
                        on_delta("text", text)
                    activity = True
                reasoning_piece = delta.get("reasoning_content")
                if not isinstance(reasoning_piece, str) or not reasoning_piece:
                    reasoning_piece = delta.get("reasoning")
                if isinstance(reasoning_piece, str) and reasoning_piece:
                    reasoning_parts.append(reasoning_piece)
                    if on_delta is not None:
                        on_delta("reasoning", reasoning_piece)
                    activity = True
                calls = delta.get("tool_calls")
                if isinstance(calls, list):
                    for call in calls:
                        if not isinstance(call, dict):
                            continue
                        index = call.get("index", 0)
                        if type(index) is not int:
                            index = 0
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
                        activity = True
                finish = choice.get("finish_reason")
                if isinstance(finish, str) and finish:
                    finish_reason = finish
            if activity:
                last_activity = time.monotonic()
            return False

        for raw_line in response:
            now = time.monotonic()
            if now - started > self.timeout:
                raise ModelTransportError("model stream exceeded total timeout",
                                          ttft_ms=ttft_ms())
            if now - last_activity > self.idle_timeout:
                raise ModelTransportError("model stream stalled: no content activity",
                                          ttft_ms=ttft_ms())
            line = raw_line.decode("utf-8", errors="replace").rstrip("\r\n")
            if not line:
                if data_lines:
                    if handle("\n".join(data_lines)):
                        data_lines = []
                        break
                    data_lines = []
                continue
            if line.startswith(":"):
                # Keepalive comment: deliberately does not count as activity.
                continue
            if line.startswith("data:"):
                data_lines.append(line[5:].lstrip())
        if data_lines:
            handle("\n".join(data_lines))

        if finish_reason == "length":
            if tool_calls:
                raise ModelResponseError.output_limit(
                    "tool arguments", tool_calls[max(tool_calls)]["name"] or "tool")
            raise ModelResponseError.output_limit("reply" if content else "reasoning")
        if not saw_done and finish_reason is None:
            raise ModelTransportError(
                "SSE stream ended prematurely before [DONE] or finish_reason",
                retryable=True, ttft_ms=ttft_ms())
        calls: list[ToolCall] = []
        for index in sorted(tool_calls):
            entry = tool_calls[index]
            call_id = entry["id"] or f"call_{index}"
            name = entry["name"]
            if not name:
                raise ModelResponseError("streamed tool call is missing a function name")
            raw_arguments = entry["arguments"] or "{}"
            try:
                arguments = json.loads(raw_arguments, parse_constant=_reject_constant)
            except ValueError as exc:
                raise ModelResponseError(f"tool call arguments are not valid JSON: {exc}") from exc
            if not isinstance(arguments, dict):
                raise ModelResponseError("tool call arguments must be a JSON object")
            calls.append(ToolCall(call_id, name, arguments))
        if len({call.call_id for call in calls}) != len(calls):
            raise ModelResponseError("duplicate tool call id")
        text = "".join(content)
        if not text and not calls:
            raise ModelResponseError("empty streamed reply")
        return ModelReply(text, calls, usage, finish_reason, "".join(reasoning_parts),
                          ttft_ms=ttft_ms())

    def _parse_nonstream(self, raw: bytes,
                         on_delta: Callable[[str, str], None] | None = None) -> ModelReply:
        try:
            payload = json.loads(raw.decode("utf-8"), parse_constant=_reject_constant)
        except (ValueError, UnicodeDecodeError) as exc:
            raise ModelResponseError(f"model response is not valid JSON: {exc}") from exc
        if not isinstance(payload, dict):
            raise ModelResponseError("model response must be a JSON object")
        choices = payload.get("choices")
        if not isinstance(choices, list) or not choices:
            raise ModelResponseError("model response has no choices")
        choice = choices[0]
        if not isinstance(choice, dict):
            raise ModelResponseError("model choice must be an object")
        finish = choice.get("finish_reason")
        message = choice.get("message")
        if finish == "length":
            partial = message if isinstance(message, dict) else {}
            calls = partial.get("tool_calls") or []
            if calls:
                function = calls[-1].get("function") or {}
                raise ModelResponseError.output_limit("tool arguments", function.get("name") or "tool")
            raise ModelResponseError.output_limit("reply" if partial.get("content") else "reasoning")
        if not isinstance(message, dict):
            raise ModelResponseError("model choice has no message")
        text = message.get("content")
        if text is None:
            text = ""
        if not isinstance(text, str):
            raise ModelResponseError("message content must be a string")
        calls: list[ToolCall] = []
        for call in message.get("tool_calls") or []:
            if not isinstance(call, dict):
                continue
            function = call.get("function") or {}
            raw_arguments = function.get("arguments") or "{}"
            try:
                arguments = json.loads(raw_arguments, parse_constant=_reject_constant)
            except ValueError as exc:
                raise ModelResponseError(f"tool call arguments are not valid JSON: {exc}") from exc
            if not isinstance(arguments, dict):
                raise ModelResponseError("tool call arguments must be a JSON object")
            call_id = call.get("id")
            name = function.get("name")
            if not isinstance(call_id, str) or not call_id or not isinstance(name, str) or not name:
                raise ModelResponseError("invalid tool call")
            calls.append(ToolCall(call_id, name, arguments))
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
        return ModelReply(text, calls, Usage.from_payload(payload.get("usage")), finish, reasoning)


class _EffortView:
    """Client view with a default reasoning effort and the shared telemetry ledger."""

    def __init__(self, client: OpenAIStreamClient, reasoning_effort: str | None) -> None:
        self._client = client
        self.telemetry = client.telemetry
        self.reasoning_effort = _validate_effort(reasoning_effort)

    async def complete(self, messages: list[dict], tools: list[dict] | None = None, *,
                       branch_id: str | None = None,
                       reasoning_effort: str | None | object = _UNSET,
                       on_delta: Callable[[str, str], None] | None = None) -> ModelReply:
        if reasoning_effort is _UNSET:
            reasoning_effort = self.reasoning_effort
        return await self._client.complete(
            messages, tools=tools, branch_id=branch_id,
            reasoning_effort=reasoning_effort, on_delta=on_delta)

    def with_effort(self, reasoning_effort: str | None) -> "_EffortView":
        return self._client.with_effort(reasoning_effort)
