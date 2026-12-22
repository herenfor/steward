"""Native Anthropic Messages (/v1/messages) and Google Gemini wire codecs.

Keeps Steward's internal DAG and loop protocol-agnostic while preserving:
- Byte-0 append-only KV-cache prefix invariants (explicit ephemeral marks on
  Anthropic tools/system/tail; implicit prefix preservation on Gemini).
- Exact thinking & cryptographic signature replay (Anthropic ``thinking`` /
  ``redacted_thinking`` blocks; Gemini ``thought`` / ``thoughtSignature`` parts
  with ``skip_thought_signature_validator`` cross-model fallback).
- Zero external dependencies (pure Python standard library).
"""
from __future__ import annotations

import hashlib
import json
import re
import time
from typing import Any, Callable
from urllib.parse import quote, urlsplit

ANTHROPIC_VERSION = "2023-06-01"
EPHEMERAL_CACHE = {"type": "ephemeral"}
GEMINI_SKIP_SIGNATURE = "skip_thought_signature_validator"

_ANTHROPIC_SAFE_ID_RE = re.compile(r"[^A-Za-z0-9_-]")
_VERSION_SUFFIX_RE = re.compile(r"/v\d+[a-z0-9]*$", re.I)
_CLAUDE_VER_RE = re.compile(
    r"claude-(?:(?:opus|sonnet|haiku)-)?(\d+)[.-](\d+)|"
    r"claude-(\d+)-(?:opus|sonnet|haiku)(?:[.-](\d+))?",
    re.I,
)
_GEMINI_GEN_RE = re.compile(r"(?:^|[/.:-])gemini-(\d+)(?:\.(\d+))?", re.I)

_EFFORT_BUDGETS = {
    "minimal": 1024,
    "low": 4096,
    "medium": 8192,
    "high": 16384,
    "xhigh": 24576,
    "max": 31999,
    "ultra": 31999,
    "persistent": 31999,
}


def anthropic_endpoint_url(base_url: str) -> str:
    path = urlsplit(base_url).path.rstrip("/")
    if path.endswith("/messages"):
        return base_url
    if _VERSION_SUFFIX_RE.search(path):
        return f"{base_url}/messages"
    return f"{base_url}/v1/messages"


def gemini_model_path(model: str) -> str:
    clean = model.strip().removeprefix("models/")
    segments = clean.split("/")
    if any(seg in ("", ".", "..") for seg in segments):
        return quote(clean, safe="-._~")
    return "/".join(quote(seg, safe="-._~") for seg in segments)


def gemini_endpoint_url(base_url: str, model: str, *, stream: bool = True,
                        force_v1beta: bool = False) -> str:
    root = base_url.rstrip("/")
    if force_v1beta and root.endswith("/v1"):
        root = f"{root[:-3]}/v1beta"
    path = urlsplit(root).path.rstrip("/")
    method = "streamGenerateContent?alt=sse" if stream else "generateContent"
    model_seg = gemini_model_path(model)
    if path.endswith("/models"):
        return f"{root}/{model_seg}:{method}"
    if path:
        return f"{root}/models/{model_seg}:{method}"
    return f"{root}/v1beta/models/{model_seg}:{method}"


def _claude_version(model: str) -> tuple[int, int] | None:
    match = _CLAUDE_VER_RE.search(model or "")
    if not match:
        return None
    if match.group(1) is not None:
        return int(match.group(1)), int(match.group(2))
    return int(match.group(3)), int(match.group(4) or 0)


def is_claude_adaptive_model(model: str) -> bool:
    ver = _claude_version(model)
    return ver is not None and (ver[0] > 4 or (ver[0] == 4 and ver[1] >= 6))


def _claude_supports_xhigh(model: str) -> bool:
    ver = _claude_version(model)
    return ver is not None and (ver[0] > 4 or (ver[0] == 4 and ver[1] >= 7))


def gemini_generation(model: str) -> float:
    match = _GEMINI_GEN_RE.search(model or "")
    if not match:
        return 0.0
    major = int(match.group(1))
    minor = int(match.group(2) or 0)
    return major + (minor / 10.0 if minor < 10 else minor / 100.0)


def _anthropic_id_mapper() -> Callable[[str], str]:
    mapping: dict[str, str] = {}
    used: set[str] = set()

    def map_id(raw: str) -> str:
        key = str(raw or "")
        if key in mapping:
            return mapping[key]
        candidate = _ANTHROPIC_SAFE_ID_RE.sub("_", key) or "toolu_0"
        if candidate in used:
            digest = hashlib.sha1(key.encode("utf-8")).hexdigest()[:8]
            candidate = f"{candidate[:48]}_{digest}"
        used.add(candidate)
        mapping[key] = candidate
        return candidate

    return map_id


def _parse_args_dict(raw: Any) -> dict[str, Any]:
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, str) and raw.strip():
        try:
            parsed = json.loads(raw)
            if isinstance(parsed, dict):
                return parsed
        except ValueError:
            pass
    return {}


def _anthropic_image_block(image: dict[str, Any]) -> dict[str, Any]:
    mime = str(image.get("mime_type") or image.get("media_type") or "image/png")
    if "data" in image:
        return {
            "type": "image",
            "source": {"type": "base64", "media_type": mime, "data": str(image["data"])},
        }
    return {"type": "image", "source": {"type": "url", "url": str(image.get("url") or "")}}


def _gemini_image_part(image: dict[str, Any]) -> dict[str, Any]:
    mime = str(image.get("mime_type") or image.get("media_type") or "image/png")
    if "data" in image:
        return {"inlineData": {"mimeType": mime, "data": str(image["data"])}}
    return {"fileData": {"mimeType": mime, "fileUri": str(image.get("url") or "")}}


def strip_rolling_cache_marks(items: list[dict]) -> list[dict]:
    normalized: list[dict] = []
    for msg in items:
        content = msg.get("content")
        if isinstance(content, list):
            cleaned_blocks = [
                {k: v for k, v in block.items() if k != "cache_control"}
                if isinstance(block, dict) and "cache_control" in block else block
                for block in content
            ]
            normalized.append({**msg, "content": cleaned_blocks})
        else:
            normalized.append(msg)
    return normalized


_GEMINI_SCHEMA_DROP = frozenset({
    "$schema", "$id", "$defs", "definitions", "$comment",
    "additionalProperties", "unevaluatedProperties", "examples", "default",
    "title", "strict",
})


def sanitize_gemini_schema(schema: Any, *, is_root: bool = True) -> dict[str, Any]:
    if not isinstance(schema, dict):
        return {"type": "object", "properties": {}} if is_root else {"type": "string"}
    out: dict[str, Any] = {}
    nullable = bool(schema.get("nullable"))
    raw_type = schema.get("type")
    if isinstance(raw_type, list):
        non_null = [t for t in raw_type if isinstance(t, str) and t != "null"]
        if "null" in raw_type:
            nullable = True
        raw_type = non_null[0] if non_null else "string"
    for key, val in schema.items():
        if key in _GEMINI_SCHEMA_DROP or key.startswith("x-") or key in ("type", "nullable"):
            continue
        if key == "properties" and isinstance(val, dict):
            out["properties"] = {
                str(k): sanitize_gemini_schema(v, is_root=False)
                for k, v in val.items()
            }
        elif key == "items":
            if isinstance(val, dict):
                out["items"] = sanitize_gemini_schema(val, is_root=False)
            elif isinstance(val, list) and val:
                out["items"] = sanitize_gemini_schema(val[0], is_root=False)
        elif key in ("anyOf", "oneOf") and isinstance(val, list):
            branches = [b for b in val if not (isinstance(b, dict) and b.get("type") == "null")]
            if len(branches) < len(val):
                nullable = True
            if len(branches) == 1 and isinstance(branches[0], dict):
                merged = sanitize_gemini_schema(branches[0], is_root=False)
                if "description" in schema and "description" not in merged:
                    merged["description"] = schema["description"]
                if nullable:
                    merged["nullable"] = True
                return merged
            if branches:
                out[key] = [sanitize_gemini_schema(b, is_root=False) for b in branches]
        elif key == "required" and isinstance(val, list):
            props = schema.get("properties")
            valid = [str(r) for r in val if not isinstance(props, dict) or r in props]
            if valid:
                out["required"] = valid
        else:
            out[key] = val
    if isinstance(raw_type, str) and raw_type:
        if "anyOf" not in out and "oneOf" not in out:
            out["type"] = raw_type
    elif "anyOf" not in out and "oneOf" not in out:
        if "properties" in out or is_root:
            out["type"] = "object"
            out.setdefault("properties", {})
        elif "items" in out:
            out["type"] = "array"
        else:
            out["type"] = "string"
    if nullable and out.get("type") != "null":
        out["nullable"] = True
    return out


def _valid_anthropic_stored_blocks(stored: Any) -> bool:
    if not isinstance(stored, list) or not stored:
        return False
    allowed = {"thinking", "redacted_thinking", "text", "tool_use"}
    return all(isinstance(b, dict) and b.get("type") in allowed for b in stored)


def _pair_anthropic_messages(messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
    repaired: list[dict[str, Any]] = []
    expected_ids: list[str] = []
    for msg in messages:
        role = msg["role"]
        blocks = list(msg["content"])
        if role == "user":
            expected_set = set(expected_ids)
            seen: set[str] = set()
            results: list[dict[str, Any]] = []
            rest: list[dict[str, Any]] = []
            for block in blocks:
                if block.get("type") == "tool_result":
                    tid = str(block.get("tool_use_id") or "")
                    if tid in expected_set and tid not in seen:
                        seen.add(tid)
                        results.append(block)
                else:
                    rest.append(block)
            for missing in expected_ids:
                if missing not in seen:
                    results.append({
                        "type": "tool_result",
                        "tool_use_id": missing,
                        "content": "[tool execution interrupted]",
                        "is_error": True,
                    })
            expected_ids = []
            combined = results + rest
            if combined:
                repaired.append({"role": "user", "content": combined})
        else:
            if expected_ids:
                synth = [{
                    "type": "tool_result",
                    "tool_use_id": mid,
                    "content": "[tool execution interrupted]",
                    "is_error": True,
                } for mid in expected_ids]
                repaired.append({"role": "user", "content": synth})
                expected_ids = []
            expected_ids = [
                str(b["id"]) for b in blocks
                if b.get("type") == "tool_use" and b.get("id")
            ]
            if blocks:
                repaired.append({"role": "assistant", "content": blocks})
    if expected_ids:
        repaired.append({
            "role": "user",
            "content": [{
                "type": "tool_result",
                "tool_use_id": mid,
                "content": "[tool execution interrupted]",
                "is_error": True,
            } for mid in expected_ids],
        })
    return repaired


def build_anthropic_request(
    messages: list[dict],
    definitions: list[dict],
    *,
    model: str,
    tool_choice: str,
    effort: str | None,
    max_tokens: int | None,
    thinking_style: str | None = None,
    omit_none_tool_choice: bool = False,
    rejected: set[str] | None = None,
) -> tuple[dict[str, Any], list[dict]]:
    from . import llm

    if not isinstance(messages, list):
        raise ValueError("messages must be a list")
    map_id = _anthropic_id_mapper()
    system_parts: list[str] = []
    out_msgs: list[dict[str, Any]] = []
    leading_system = True

    def push(role: str, blocks: list[dict[str, Any]]) -> None:
        if not blocks:
            return
        if out_msgs and out_msgs[-1]["role"] == role:
            existing = out_msgs[-1]["content"]
            if role == "user":
                lead = [b for b in existing if b.get("type") == "tool_result"]
                tail = [b for b in existing if b.get("type") != "tool_result"]
                new_lead = [b for b in blocks if b.get("type") == "tool_result"]
                new_tail = [b for b in blocks if b.get("type") != "tool_result"]
                out_msgs[-1]["content"] = lead + new_lead + tail + new_tail
            else:
                existing.extend(blocks)
            return
        out_msgs.append({"role": role, "content": list(blocks)})

    for message in llm._wire_order(messages):
        role = message.get("role")
        if role == "system":
            text = str(message.get("content") or "")
            if text:
                if leading_system:
                    system_parts.append(text)
                else:
                    push("user", [{"type": "text", "text": text}])
            continue
        leading_system = False
        if role in {"user", "context"}:
            blocks: list[dict[str, Any]] = []
            text = str(message.get("content") or "")
            if text:
                blocks.append({"type": "text", "text": text})
            for image in message.get("images") or ():
                blocks.append(_anthropic_image_block(image))
            push("user", blocks)
        elif role == "assistant":
            stored = message.get("response_items")
            if (message.get("response_model") == model
                    and _valid_anthropic_stored_blocks(stored)
                    and (not rejected or llm._response_fingerprint(stored) not in rejected)):
                replayed: list[dict[str, Any]] = []
                for raw_block in stored:
                    block = {k: v for k, v in raw_block.items() if k != "cache_control"}
                    btype = block.get("type")
                    if btype == "thinking":
                        block["thinking"] = str(block.get("thinking") or "")
                        block["signature"] = str(block.get("signature") or "")
                    elif btype == "tool_use":
                        block["id"] = map_id(str(block.get("id") or "toolu_0"))
                        block["input"] = _parse_args_dict(block.get("input"))
                    replayed.append(block)
                push("assistant", replayed)
                continue
            blocks = []
            text = message.get("content")
            if isinstance(text, str) and text:
                blocks.append({"type": "text", "text": text})
            for idx, call in enumerate(message.get("tool_calls") or ()):
                if not isinstance(call, dict):
                    continue
                fn = call.get("function") or {}
                blocks.append({
                    "type": "tool_use",
                    "id": map_id(str(call.get("id") or f"toolu_{idx}")),
                    "name": str(fn.get("name") or ""),
                    "input": _parse_args_dict(fn.get("arguments")),
                })
            if blocks:
                push("assistant", blocks)
        elif role == "tool":
            tid = map_id(str(message.get("tool_call_id") or "toolu_0"))
            text = str(message.get("content") or "")
            images = message.get("images") or ()
            if images:
                content_val: Any = ([{"type": "text", "text": text}] if text else []) + [
                    _anthropic_image_block(img) for img in images
                ]
            else:
                content_val = text
            block = {"type": "tool_result", "tool_use_id": tid, "content": content_val}
            push("user", [block])

    out_msgs = _pair_anthropic_messages(out_msgs)
    system_text = "\n\n".join(system_parts)
    observed = strip_rolling_cache_marks(
        ([{"role": "system", "content": system_text}] if system_text else []) + out_msgs
    )

    # Apply rolling cache_control mark to the last non-thinking content block.
    if out_msgs:
        tail_content = out_msgs[-1]["content"]
        for idx in range(len(tail_content) - 1, -1, -1):
            if tail_content[idx].get("type") not in {"thinking", "redacted_thinking"}:
                tail_content[idx] = {**tail_content[idx], "cache_control": dict(EPHEMERAL_CACHE)}
                break

    payload: dict[str, Any] = {
        "model": model,
        "messages": out_msgs,
        "stream": True,
    }
    if system_text:
        payload["system"] = [{
            "type": "text",
            "text": system_text,
            "cache_control": dict(EPHEMERAL_CACHE),
        }]

    style = thinking_style
    if style is None and effort is not None:
        style = "adaptive" if is_claude_adaptive_model(model) else "budget"

    eff_max = max_tokens or 16384
    if effort is not None and style == "adaptive":
        eff_max = max_tokens or 32768
        mapped_effort = {
            "minimal": "low",
            "low": "low",
            "medium": "medium",
            "high": "high",
            "xhigh": "xhigh" if _claude_supports_xhigh(model) else "max",
        }.get(effort, "max")
        payload["thinking"] = {"type": "adaptive"}
        payload["output_config"] = {"effort": mapped_effort}
    elif effort is not None and style == "budget":
        budget = _EFFORT_BUDGETS.get(effort, 8192)
        if max_tokens is not None:
            if max_tokens > 1024:
                budget = max(1024, min(budget, max_tokens - 1024))
                eff_max = max_tokens
                payload["thinking"] = {"type": "enabled", "budget_tokens": budget}
            else:
                eff_max = max_tokens
        else:
            eff_max = max(16384, budget + 8192)
            payload["thinking"] = {"type": "enabled", "budget_tokens": budget}
    payload["max_tokens"] = eff_max

    if definitions:
        tools_out: list[dict[str, Any]] = []
        for item in definitions:
            fn = item.get("function") or {}
            tools_out.append({
                "name": str(fn.get("name") or ""),
                "description": str(fn.get("description") or ""),
                "input_schema": fn.get("parameters") or {"type": "object", "properties": {}},
            })
        tools_out[-1]["cache_control"] = dict(EPHEMERAL_CACHE)
        payload["tools"] = tools_out
        if tool_choice == "none":
            if not omit_none_tool_choice:
                payload["tool_choice"] = {"type": "none"}
        else:
            payload["tool_choice"] = {"type": "auto"}
    return payload, observed


_ANTHROPIC_STOP_MAP = {
    "end_turn": "stop",
    "stop_sequence": "stop",
    "tool_use": "tool_calls",
    "max_tokens": "length",
    "model_context_window_exceeded": "length",
    "refusal": "content_filter",
}


def _merge_anthropic_usage(state: dict[str, int], raw: Any) -> None:
    if not isinstance(raw, dict):
        return
    for key in (
        "input_tokens",
        "output_tokens",
        "cache_read_input_tokens",
        "cache_creation_input_tokens",
        "prompt_tokens",
        "completion_tokens",
    ):
        val = raw.get(key)
        if isinstance(val, (int, float)) and not isinstance(val, bool) and val >= 0:
            state[key] = int(val)


def _finalize_anthropic_usage(state: dict[str, int]):
    from . import llm

    if "input_tokens" not in state and "prompt_tokens" in state:
        return llm.Usage.from_payload(state)
    uncached_after = state.get("input_tokens", 0)
    cached = state.get("cache_read_input_tokens", 0)
    cache_write = state.get("cache_creation_input_tokens", 0)
    prompt = uncached_after + cached + cache_write
    completion = state.get("output_tokens", state.get("completion_tokens", 0))
    return llm.Usage(
        prompt_tokens=prompt,
        cached_tokens=cached,
        uncached_tokens=max(0, prompt - cached),
        completion_tokens=completion,
        total_tokens=prompt + completion,
        reasoning_tokens=0,
        cache_write_tokens=cache_write,
    )


def _finalize_anthropic_blocks(
    ordered_blocks: list[dict[str, Any]],
    *,
    finish_reason: str | None,
    usage,
    resp_model: str,
    ttft_ms: float | None,
    on_delta: Callable[[str, str], None] | None = None,
    emit_deltas: bool = False,
):
    from . import llm

    if finish_reason == "length":
        tool_blocks = [b for b in ordered_blocks if b.get("type") == "tool_use"]
        if tool_blocks:
            raise llm.ModelResponseError.output_limit(
                "tool arguments", str(tool_blocks[-1].get("name") or "tool")
            )
        has_text = any(b.get("type") == "text" and b.get("text") for b in ordered_blocks)
        raise llm.ModelResponseError.output_limit("reply" if has_text else "reasoning")

    text_parts: list[str] = []
    reasoning_parts: list[str] = []
    tool_entries: list[tuple[str, str, str]] = []
    response_items: list[dict[str, Any]] = []

    for idx, item in enumerate(ordered_blocks):
        btype = item.get("type")
        if btype == "thinking":
            thinking_text = str(item.get("thinking") or "")
            signature = str(item.get("signature") or "")
            if thinking_text:
                reasoning_parts.append(thinking_text)
                if emit_deltas and on_delta is not None:
                    on_delta("reasoning", thinking_text)
            response_items.append({
                "type": "thinking",
                "thinking": thinking_text,
                "signature": signature,
            })
        elif btype == "redacted_thinking":
            raw_copy = {k: v for k, v in item.items() if not k.startswith("_")}
            response_items.append(raw_copy)
        elif btype == "text":
            txt = str(item.get("text") or "")
            if txt:
                text_parts.append(txt)
                if emit_deltas and on_delta is not None:
                    on_delta("text", txt)
                response_items.append({"type": "text", "text": txt})
        elif btype == "tool_use":
            cid = str(item.get("id") or f"toolu_{idx}")
            name = str(item.get("name") or "")
            raw_json = item.get("_raw_json")
            if isinstance(raw_json, str) and raw_json.strip():
                arg_str = raw_json
            elif isinstance(item.get("input"), dict):
                arg_str = json.dumps(item["input"], ensure_ascii=False)
            else:
                arg_str = "{}"
            tool_entries.append((cid, name, arg_str))
            response_items.append({
                "type": "tool_use",
                "id": cid,
                "name": name,
                "_call_index": len(tool_entries) - 1,
            })

    calls = llm._build_tool_calls(tool_entries)
    for r_item in response_items:
        if r_item.get("type") == "tool_use" and "_call_index" in r_item:
            c_idx = r_item.pop("_call_index")
            r_item["id"] = calls[c_idx].call_id
            r_item["input"] = calls[c_idx].arguments

    full_text = "".join(text_parts)
    full_reasoning = "".join(reasoning_parts)
    if not full_text and not calls and not full_reasoning and not response_items:
        raise llm.ModelResponseError("empty streamed reply")
    if not full_text and not calls:
        # Anthropic thinking-only reply with no visible text or tool call is unusable.
        raise llm.ModelResponseError("empty streamed reply")
    return llm.ModelReply(
        text=full_text,
        tool_calls=calls,
        usage=usage,
        finish_reason=finish_reason or ("tool_calls" if calls else "stop"),
        reasoning=full_reasoning,
        ttft_ms=ttft_ms,
        response_items=response_items,
        model=resp_model,
    )


def parse_anthropic_sse(
    response,
    *,
    model: str,
    timeout: float,
    idle_timeout: float,
    on_delta: Callable[[str, str], None] | None = None,
    on_progress: Callable[[str, int], None] | None = None,
):
    from . import llm

    blocks: dict[int, dict[str, Any]] = {}
    usage_state: dict[str, int] = {}
    finish_reason: str | None = None
    resp_model = model
    started = time.monotonic()
    last_activity = started
    saw_stop = False
    first_chunk_at: float | None = None

    def ttft_ms() -> float | None:
        return None if first_chunk_at is None else (first_chunk_at - started) * 1000.0

    for event_name, data in llm._iter_sse(
        response, started=started, timeout=timeout, idle_timeout=idle_timeout,
        last_activity_fn=lambda: last_activity, ttft_fn=ttft_ms,
    ):
        if data.strip() == "[DONE]":
            saw_stop = True
            break
        chunk = llm._sse_chunk(data, event_name, ttft_ms())
        etype = str(chunk.get("type") or event_name or "")
        if etype == "ping":
            continue
        if first_chunk_at is None:
            first_chunk_at = time.monotonic()
        activity = False
        if etype == "message_start":
            msg = chunk.get("message")
            if isinstance(msg, dict):
                if isinstance(msg.get("model"), str) and msg["model"]:
                    resp_model = msg["model"]
                _merge_anthropic_usage(usage_state, msg.get("usage"))
            activity = True
        elif etype == "content_block_start":
            idx = int(chunk.get("index", len(blocks)))
            cb = chunk.get("content_block")
            if isinstance(cb, dict):
                entry = dict(cb)
                btype = entry.get("type")
                if btype == "text" and entry.get("text"):
                    txt = str(entry["text"])
                    if on_progress is not None:
                        on_progress("text", len(txt))
                    if on_delta is not None:
                        on_delta("text", txt)
                elif btype == "thinking" and entry.get("thinking"):
                    th = str(entry["thinking"])
                    if on_progress is not None:
                        on_progress("reasoning", len(th))
                    if on_delta is not None:
                        on_delta("reasoning", th)
                elif btype == "tool_use":
                    entry["_json_parts"] = []
                    if on_progress is not None and entry.get("name"):
                        on_progress("tool_call", len(str(entry["name"])))
                blocks[idx] = entry
                activity = True
        elif etype == "content_block_delta":
            idx = int(chunk.get("index", 0))
            delta = chunk.get("delta")
            entry = blocks.setdefault(idx, {"type": "text", "text": ""})
            if isinstance(delta, dict):
                dtype = delta.get("type")
                if dtype == "text_delta":
                    txt = str(delta.get("text") or "")
                    if txt:
                        entry["text"] = str(entry.get("text") or "") + txt
                        if on_progress is not None:
                            on_progress("text", len(txt))
                        if on_delta is not None:
                            on_delta("text", txt)
                        activity = True
                elif dtype == "thinking_delta":
                    th = str(delta.get("thinking") or "")
                    if th:
                        entry["type"] = "thinking"
                        entry["thinking"] = str(entry.get("thinking") or "") + th
                        if on_progress is not None:
                            on_progress("reasoning", len(th))
                        if on_delta is not None:
                            on_delta("reasoning", th)
                        activity = True
                elif dtype == "signature_delta":
                    sig = str(delta.get("signature") or "")
                    if sig:
                        entry["signature"] = str(entry.get("signature") or "") + sig
                        activity = True
                elif dtype == "input_json_delta":
                    part = str(delta.get("partial_json") or "")
                    if part:
                        entry.setdefault("_json_parts", []).append(part)
                        if on_progress is not None:
                            on_progress("tool_arguments", len(part))
                        activity = True
        elif etype == "content_block_stop":
            idx = int(chunk.get("index", 0))
            if idx in blocks and "_json_parts" in blocks[idx]:
                joined = "".join(blocks[idx].pop("_json_parts"))
                if joined:
                    blocks[idx]["_raw_json"] = joined
            activity = True
        elif etype == "message_delta":
            delta = chunk.get("delta")
            if isinstance(delta, dict):
                sr = delta.get("stop_reason")
                if isinstance(sr, str) and sr:
                    finish_reason = _ANTHROPIC_STOP_MAP.get(sr, sr)
            _merge_anthropic_usage(usage_state, chunk.get("usage"))
            activity = True
        elif etype == "message_stop":
            saw_stop = True
            activity = True
        if activity:
            last_activity = time.monotonic()

    for entry in blocks.values():
        if "_json_parts" in entry:
            joined = "".join(entry.pop("_json_parts"))
            if joined:
                entry["_raw_json"] = joined

    if not saw_stop and finish_reason is None:
        raise llm.ModelTransportError(
            "Anthropic SSE stream ended prematurely before message_stop",
            retryable=True, ttft_ms=ttft_ms(),
        )
    ordered = [blocks[i] for i in sorted(blocks)]
    return _finalize_anthropic_blocks(
        ordered,
        finish_reason=finish_reason,
        usage=_finalize_anthropic_usage(usage_state),
        resp_model=resp_model,
        ttft_ms=ttft_ms(),
    )


def parse_anthropic_json(
    raw: bytes,
    *,
    model: str,
    on_delta: Callable[[str, str], None] | None = None,
):
    from . import llm

    payload = llm._response_object(raw)
    if payload.get("type") == "error" or payload.get("error"):
        raise llm._provider_error(payload.get("error") or payload)
    content = payload.get("content")
    if not isinstance(content, list):
        raise llm.ModelResponseError("Anthropic response has no content block list")
    sr = payload.get("stop_reason")
    finish_reason = _ANTHROPIC_STOP_MAP.get(sr, sr) if isinstance(sr, str) and sr else None
    usage_state: dict[str, int] = {}
    _merge_anthropic_usage(usage_state, payload.get("usage"))
    resp_model = payload.get("model") if isinstance(payload.get("model"), str) and payload["model"] else model
    ordered = [dict(b) for b in content if isinstance(b, dict)]
    return _finalize_anthropic_blocks(
        ordered,
        finish_reason=finish_reason,
        usage=_finalize_anthropic_usage(usage_state),
        resp_model=resp_model,
        ttft_ms=None,
        on_delta=on_delta,
        emit_deltas=True,
    )


def _valid_gemini_stored_parts(stored: Any) -> bool:
    if not isinstance(stored, list) or not stored:
        return False
    gemini_keys = {"text", "thought", "thoughtSignature", "functionCall", "inlineData", "fileData"}
    return all(
        isinstance(p, dict) and "type" not in p and bool(gemini_keys & p.keys())
        for p in stored
    )


def _gemini_thinking_config(
    model: str,
    effort: str | None,
    *,
    thinking_style: str | None = None,
    clamp_level: str | None = None,
) -> dict[str, Any] | None:
    if effort is None or thinking_style == "off":
        return None
    gen = gemini_generation(model)
    lower = model.lower()
    is_flash = "flash" in lower
    use_level = thinking_style == "level" or (thinking_style is None and gen >= 3.0)
    if use_level:
        if clamp_level:
            level = clamp_level
        elif effort == "minimal":
            level = "minimal" if (is_flash or gen >= 4.0) else "low"
        elif effort == "low":
            level = "low"
        elif effort == "medium":
            level = "medium" if (is_flash or gen >= 4.0 or gen == 0.0) else "high"
        elif effort in {"xhigh", "max", "ultra", "persistent"}:
            level = "xhigh" if gen >= 4.0 else "high"
        else:
            level = "high"
        return {"includeThoughts": True, "thinkingLevel": level}
    budget = min(_EFFORT_BUDGETS.get(effort, 8192), 24576)
    return {"includeThoughts": True, "thinkingBudget": budget}


def build_gemini_request(
    messages: list[dict],
    definitions: list[dict],
    *,
    model: str,
    tool_choice: str,
    effort: str | None,
    max_tokens: int | None,
    service_tier: str | None = None,
    thinking_style: str | None = None,
    clamp_level: str | None = None,
    rejected: set[str] | None = None,
) -> tuple[dict[str, Any], list[dict]]:
    from . import llm

    if not isinstance(messages, list):
        raise ValueError("messages must be a list")
    system_parts: list[str] = []
    contents: list[dict[str, Any]] = []
    turn_is_tool: list[bool] = []
    call_meta: dict[str, tuple[str, bool]] = {}
    leading_system = True

    def push(role: str, parts: list[dict[str, Any]], *, is_tool: bool = False) -> None:
        if not parts:
            return
        if contents and contents[-1]["role"] == role:
            if role == "model" or turn_is_tool[-1] == is_tool:
                contents[-1]["parts"].extend(parts)
                return
        contents.append({"role": role, "parts": list(parts)})
        turn_is_tool.append(is_tool)

    for message in llm._wire_order(messages):
        role = message.get("role")
        if role == "system":
            text = str(message.get("content") or "")
            if text:
                if leading_system:
                    system_parts.append(text)
                else:
                    push("user", [{"text": text}], is_tool=False)
            continue
        leading_system = False
        if role in {"user", "context"}:
            is_media = bool(message.get("tool_media")) and bool(turn_is_tool and turn_is_tool[-1])
            parts: list[dict[str, Any]] = []
            text = str(message.get("content") or "")
            if text and not is_media:
                parts.append({"text": text})
            for image in message.get("images") or ():
                parts.append(_gemini_image_part(image))
            if text and is_media and not parts:
                parts.append({"text": text})
            push("user", parts, is_tool=is_media)
        elif role == "assistant":
            stored = message.get("response_items")
            tcalls = [c for c in (message.get("tool_calls") or ()) if isinstance(c, dict)]
            if (message.get("response_model") == model
                    and _valid_gemini_stored_parts(stored)
                    and (not rejected or llm._response_fingerprint(stored) not in rejected)):
                replayed = [{k: v for k, v in p.items() if not k.startswith("_")} for p in stored]
                fc_parts = [p["functionCall"] for p in replayed if isinstance(p.get("functionCall"), dict)]
                for idx, fc in enumerate(fc_parts):
                    fn_name = str(fc.get("name") or "")
                    had_id = isinstance(fc.get("id"), str) and bool(fc["id"])
                    if had_id:
                        call_meta[str(fc["id"])] = (fn_name, True)
                    if idx < len(tcalls) and tcalls[idx].get("id"):
                        call_meta[str(tcalls[idx]["id"])] = (fn_name, had_id)
                push("model", replayed)
                continue
            parts = []
            text = message.get("content")
            if isinstance(text, str) and text:
                parts.append({"text": text})
            for idx, call in enumerate(tcalls):
                fn = call.get("function") or {}
                fn_name = str(fn.get("name") or "tool")
                cid = str(call.get("id") or f"call_{idx}")
                fc: dict[str, Any] = {"name": fn_name, "args": _parse_args_dict(fn.get("arguments"))}
                if cid:
                    fc["id"] = cid
                call_meta[cid] = (fn_name, bool(cid))
                part: dict[str, Any] = {"functionCall": fc}
                if idx == 0:
                    part["thoughtSignature"] = GEMINI_SKIP_SIGNATURE
                parts.append(part)
            if parts:
                push("model", parts)
        elif role == "tool":
            cid = str(message.get("tool_call_id") or "")
            fn_name, had_id = call_meta.get(cid, (str(message.get("name") or "tool"), bool(cid)))
            text = str(message.get("content") or "")
            is_err = text.startswith(("Error:", "[command timed out", "[command cancelled", "[command failed"))
            resp_obj: dict[str, Any] = {
                "name": fn_name or "tool",
                "response": {"error" if is_err else "output": text},
            }
            if had_id and cid:
                resp_obj["id"] = cid
            t_parts: list[dict[str, Any]] = [{"functionResponse": resp_obj}]
            for image in message.get("images") or ():
                t_parts.append(_gemini_image_part(image))
            push("user", t_parts, is_tool=True)

    if contents and contents[0]["role"] == "model":
        contents.insert(0, {"role": "user", "parts": [{"text": "[Continuing from previous AI thoughts...]"}]})
    if contents and contents[-1]["role"] == "model":
        contents.append({"role": "user", "parts": [{"text": "Continue."}]})

    payload: dict[str, Any] = {"contents": contents}
    system_text = "\n\n".join(system_parts)
    if system_text:
        payload["systemInstruction"] = {"parts": [{"text": system_text}]}
    if service_tier is not None:
        payload["serviceTier"] = service_tier

    if definitions:
        decls: list[dict[str, Any]] = []
        for item in definitions:
            fn = item.get("function") or {}
            decl: dict[str, Any] = {"name": str(fn.get("name") or "")}
            if fn.get("description"):
                decl["description"] = str(fn["description"])
            decl["parameters"] = sanitize_gemini_schema(
                fn.get("parameters") or {"type": "object", "properties": {}},
                is_root=True,
            )
            decls.append(decl)
        payload["tools"] = [{"functionDeclarations": decls}]
        mode = "NONE" if tool_choice == "none" else "AUTO"
        payload["toolConfig"] = {"functionCallingConfig": {"mode": mode}}

    gen_cfg: dict[str, Any] = {}
    if max_tokens is not None:
        gen_cfg["maxOutputTokens"] = max_tokens
    thinking_cfg = _gemini_thinking_config(
        model, effort, thinking_style=thinking_style, clamp_level=clamp_level
    )
    if thinking_cfg is not None:
        gen_cfg["thinkingConfig"] = thinking_cfg
    if gen_cfg:
        payload["generationConfig"] = gen_cfg

    observed = ([{"role": "system", "content": system_text}] if system_text else []) + [
        {"role": item["role"], "parts": [dict(p) for p in item["parts"]]}
        for item in contents
    ]
    return payload, observed


_GEMINI_FINISH_MAP = {
    "STOP": "stop",
    "MAX_TOKENS": "length",
    "SAFETY": "content_filter",
    "RECITATION": "content_filter",
    "BLOCKLIST": "content_filter",
    "PROHIBITED_CONTENT": "content_filter",
    "SPII": "content_filter",
    "IMAGE_SAFETY": "content_filter",
}


def _gemini_usage(meta: Any):
    from . import llm

    if not isinstance(meta, dict):
        return llm.Usage()
    prompt = int(meta.get("promptTokenCount") or 0)
    cached = min(prompt, int(meta.get("cachedContentTokenCount") or 0))
    cand = int(meta.get("candidatesTokenCount") or 0)
    thoughts = int(meta.get("thoughtsTokenCount") or 0)
    total = int(meta.get("totalTokenCount") or 0)
    if thoughts > 0 and (total == 0 or total >= prompt + cand + thoughts):
        completion = cand + thoughts
    else:
        completion = cand
    return llm.Usage(
        prompt_tokens=prompt,
        cached_tokens=cached,
        uncached_tokens=max(0, prompt - cached),
        completion_tokens=completion,
        total_tokens=total or (prompt + completion),
        reasoning_tokens=thoughts,
        cache_write_tokens=0,
    )


def _ingest_gemini_chunk(
    chunk: dict[str, Any],
    *,
    content_parts: list[str],
    reasoning_parts: list[str],
    tool_entries: list[tuple[str, str, str]],
    response_items: list[dict[str, Any]],
    on_delta: Callable[[str, str], None] | None = None,
    on_progress: Callable[[str, int], None] | None = None,
) -> tuple[bool, str | None, Any, str | None]:
    from . import llm

    if chunk.get("error"):
        raise llm._provider_error(chunk["error"])
    activity = False
    usage = None
    if isinstance(chunk.get("usageMetadata"), dict):
        usage = _gemini_usage(chunk["usageMetadata"])
        activity = True
    resp_model = chunk.get("modelVersion") if isinstance(chunk.get("modelVersion"), str) else None
    finish_reason: str | None = None

    prompt_fb = chunk.get("promptFeedback")
    if isinstance(prompt_fb, dict) and prompt_fb.get("blockReason"):
        raise llm.ModelResponseError(f"Gemini prompt blocked: {prompt_fb['blockReason']}")

    candidates = chunk.get("candidates")
    if isinstance(candidates, list) and candidates:
        cand = candidates[0] if isinstance(candidates[0], dict) else {}
        raw_finish = cand.get("finishReason")
        if isinstance(raw_finish, str) and raw_finish:
            if raw_finish in ("MALFORMED_FUNCTION_CALL", "UNEXPECTED_TOOL_CALL"):
                raise llm.ModelResponseError(f"Gemini tool call error: {raw_finish}")
            finish_reason = _GEMINI_FINISH_MAP.get(raw_finish, raw_finish.lower())
            activity = True
        c_obj = cand.get("content")
        parts = c_obj.get("parts") if isinstance(c_obj, dict) else None
        if isinstance(parts, list):
            for part in parts:
                if not isinstance(part, dict):
                    continue
                is_thought = bool(part.get("thought"))
                sig = part.get("thoughtSignature") or part.get("thought_signature")
                fc = part.get("functionCall") or part.get("function_call")
                if isinstance(fc, dict):
                    name = str(fc.get("name") or "")
                    raw_id = str(fc.get("id") or "")
                    args_val = fc.get("args")
                    if args_val is None:
                        arg_str = "{}"
                        args_obj: dict[str, Any] = {}
                    elif isinstance(args_val, dict):
                        args_obj = args_val
                        arg_str = json.dumps(args_val, ensure_ascii=False)
                    elif isinstance(args_val, str):
                        arg_str = args_val
                        args_obj = _parse_args_dict(args_val)
                    else:
                        raise llm.ModelResponseError("tool call arguments must be a JSON object")
                    synth_id = raw_id or f"call_{len(tool_entries)}"
                    if synth_id in {e[0] for e in tool_entries}:
                        synth_id = f"{synth_id}_{len(tool_entries)}"
                    tool_entries.append((synth_id, name, arg_str))
                    stored_fc: dict[str, Any] = {"name": name, "args": args_obj}
                    if raw_id:
                        stored_fc["id"] = raw_id
                    stored_part: dict[str, Any] = {"functionCall": stored_fc}
                    if isinstance(sig, str) and sig:
                        stored_part["thoughtSignature"] = sig
                    response_items.append(stored_part)
                    if on_progress is not None:
                        on_progress("tool_call", len(name) + len(arg_str))
                    activity = True
                elif "text" in part or isinstance(sig, str):
                    txt = str(part.get("text") or "")
                    if is_thought:
                        if txt:
                            reasoning_parts.append(txt)
                            if on_progress is not None:
                                on_progress("reasoning", len(txt))
                            if on_delta is not None:
                                on_delta("reasoning", txt)
                    else:
                        if txt:
                            content_parts.append(txt)
                            if on_progress is not None:
                                on_progress("text", len(txt))
                            if on_delta is not None:
                                on_delta("text", txt)
                    if (response_items
                            and "functionCall" not in response_items[-1]
                            and bool(response_items[-1].get("thought")) == is_thought
                            and not response_items[-1].get("thoughtSignature")):
                        response_items[-1]["text"] = str(response_items[-1].get("text") or "") + txt
                        if isinstance(sig, str) and sig:
                            response_items[-1]["thoughtSignature"] = sig
                    else:
                        stored_t: dict[str, Any] = {"text": txt}
                        if is_thought:
                            stored_t["thought"] = True
                        if isinstance(sig, str) and sig:
                            stored_t["thoughtSignature"] = sig
                        response_items.append(stored_t)
                    if txt or sig:
                        activity = True
    return activity, finish_reason, usage, resp_model


def _finalize_gemini_reply(
    *,
    model: str,
    resp_model: str,
    content_parts: list[str],
    reasoning_parts: list[str],
    tool_entries: list[tuple[str, str, str]],
    response_items: list[dict[str, Any]],
    finish_reason: str | None,
    usage,
    ttft_ms: float | None,
):
    from . import llm

    if finish_reason == "length":
        if tool_entries:
            raise llm.ModelResponseError.output_limit("tool arguments", tool_entries[-1][1] or "tool")
        raise llm.ModelResponseError.output_limit("reply" if content_parts else "reasoning")
    calls = llm._build_tool_calls(tool_entries)
    text = "".join(content_parts)
    if not text and not calls:
        raise llm.ModelResponseError("empty streamed reply")
    eff_finish = "tool_calls" if calls and finish_reason in (None, "stop") else (finish_reason or "stop")
    return llm.ModelReply(
        text=text,
        tool_calls=calls,
        usage=usage,
        finish_reason=eff_finish,
        reasoning="".join(reasoning_parts),
        ttft_ms=ttft_ms,
        response_items=response_items,
        model=resp_model or model,
    )


def parse_gemini_sse(
    response,
    *,
    model: str,
    timeout: float,
    idle_timeout: float,
    on_delta: Callable[[str, str], None] | None = None,
    on_progress: Callable[[str, int], None] | None = None,
):
    from . import llm

    content_parts: list[str] = []
    reasoning_parts: list[str] = []
    tool_entries: list[tuple[str, str, str]] = []
    response_items: list[dict[str, Any]] = []
    usage = llm.Usage()
    finish_reason: str | None = None
    resp_model = model
    started = time.monotonic()
    last_activity = started
    saw_chunk = False
    first_chunk_at: float | None = None

    def ttft_ms() -> float | None:
        return None if first_chunk_at is None else (first_chunk_at - started) * 1000.0

    for event_name, data in llm._iter_sse(
        response, started=started, timeout=timeout, idle_timeout=idle_timeout,
        last_activity_fn=lambda: last_activity, ttft_fn=ttft_ms,
    ):
        if data.strip() == "[DONE]":
            break
        chunk = llm._sse_chunk(data, event_name, ttft_ms())
        if first_chunk_at is None:
            first_chunk_at = time.monotonic()
        saw_chunk = True
        act, fin, u, r_mod = _ingest_gemini_chunk(
            chunk,
            content_parts=content_parts,
            reasoning_parts=reasoning_parts,
            tool_entries=tool_entries,
            response_items=response_items,
            on_delta=on_delta,
            on_progress=on_progress,
        )
        if fin:
            finish_reason = fin
        if u is not None:
            usage = u
        if r_mod:
            resp_model = r_mod
        if act:
            last_activity = time.monotonic()

    if not saw_chunk or (finish_reason is None and not content_parts and not tool_entries):
        raise llm.ModelTransportError(
            "Gemini SSE stream ended prematurely before finishReason",
            retryable=True, ttft_ms=ttft_ms(),
        )
    return _finalize_gemini_reply(
        model=model,
        resp_model=resp_model,
        content_parts=content_parts,
        reasoning_parts=reasoning_parts,
        tool_entries=tool_entries,
        response_items=response_items,
        finish_reason=finish_reason,
        usage=usage,
        ttft_ms=ttft_ms(),
    )


def parse_gemini_json(
    raw: bytes,
    *,
    model: str,
    on_delta: Callable[[str, str], None] | None = None,
):
    from . import llm

    try:
        decoded = json.loads(raw.decode("utf-8"), parse_constant=llm._reject_constant)
    except (ValueError, UnicodeDecodeError) as exc:
        raise llm.ModelResponseError(f"model response is not valid JSON: {exc}") from exc
    chunks = decoded if isinstance(decoded, list) else [decoded]
    if not chunks or not all(isinstance(c, dict) for c in chunks):
        raise llm.ModelResponseError("model response must be a JSON object")

    content_parts: list[str] = []
    reasoning_parts: list[str] = []
    tool_entries: list[tuple[str, str, str]] = []
    response_items: list[dict[str, Any]] = []
    usage = llm.Usage()
    finish_reason: str | None = None
    resp_model = model
    for chunk in chunks:
        _, fin, u, r_mod = _ingest_gemini_chunk(
            chunk,
            content_parts=content_parts,
            reasoning_parts=reasoning_parts,
            tool_entries=tool_entries,
            response_items=response_items,
            on_delta=on_delta,
        )
        if fin:
            finish_reason = fin
        if u is not None:
            usage = u
        if r_mod:
            resp_model = r_mod
    return _finalize_gemini_reply(
        model=model,
        resp_model=resp_model,
        content_parts=content_parts,
        reasoning_parts=reasoning_parts,
        tool_entries=tool_entries,
        response_items=response_items,
        finish_reason=finish_reason,
        usage=usage,
        ttft_ms=None,
    )
