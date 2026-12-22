"""Contract tests for native Anthropic (/v1/messages) and Google Gemini wire protocols."""
from __future__ import annotations

import asyncio
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import threading
from typing import Any, Callable

import pytest

from steward import cli, config, loop, protocols
from steward.llm import OpenAIStreamClient, normalise_api


@contextmanager
def _mock_server(handler_fn: Callable[[BaseHTTPRequestHandler, bytes], None]):
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            length = int(self.headers.get("Content-Length") or 0)
            body = self.rfile.read(length) if length else b""
            handler_fn(self, body)

        def do_GET(self):
            handler_fn(self, b"")

        def log_message(self, fmt, *args):
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        host, port = server.server_address
        yield f"http://{host}:{port}"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


_SAMPLE_TOOLS = [
    {
        "type": "function",
        "function": {
            "name": "read",
            "description": "Read a file.",
            "strict": True,
            "parameters": {
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "type": "object",
                "additionalProperties": False,
                "properties": {
                    "path": {"type": "string", "description": "File path"},
                    "offset": {"anyOf": [{"type": "integer"}, {"type": "null"}]},
                    "meta": {},
                },
                "required": ["path", "ghost_field"],
            },
        },
    }
]


def test_api_aliases_url_inference_and_env_keys(monkeypatch):
    assert normalise_api("anthropic") == "anthropic"
    assert normalise_api("messages") == "anthropic"
    assert normalise_api("anthropic-messages") == "anthropic"
    assert normalise_api("gemini") == "gemini"
    assert normalise_api("google-generative-ai") == "gemini"

    assert config.normalise_base_url("https://api.anthropic.com/v1/messages") == "https://api.anthropic.com/v1"
    assert (
        config.normalise_base_url(
            "https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-pro:streamGenerateContent?alt=sse"
        )
        == "https://generativelanguage.googleapis.com/v1beta"
    )
    assert config.infer_url_api("https://api.anthropic.com") == "anthropic"
    assert config.infer_url_api("https://generativelanguage.googleapis.com") == "gemini"
    assert config.infer_url_api("https://generativelanguage.googleapis.com/v1beta") == "gemini"
    # Google's OpenAI-compatible shim path must stay on OpenAI chat!
    assert config.infer_url_api("https://generativelanguage.googleapis.com/v1beta/openai") is None

    assert protocols.anthropic_endpoint_url("https://api.anthropic.com") == "https://api.anthropic.com/v1/messages"
    assert protocols.anthropic_endpoint_url("https://api.anthropic.com/v1") == "https://api.anthropic.com/v1/messages"
    assert (
        protocols.gemini_endpoint_url("https://generativelanguage.googleapis.com", "models/gemini-2.5-pro")
        == "https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-pro:streamGenerateContent?alt=sse"
    )
    # Relay namespaced model IDs keep "/" unescaped while preventing traversal.
    assert (
        protocols.gemini_endpoint_url("http://127.0.0.1:3425", "google/gemini-3-flash")
        == "http://127.0.0.1:3425/v1beta/models/google/gemini-3-flash:streamGenerateContent?alt=sse"
    )
    assert ".." not in protocols.gemini_model_path("../secret").split("/")

    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.delenv("STEWARD_API_KEY", raising=False)
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-ant-env")
    monkeypatch.setenv("GEMINI_API_KEY", "gm-env-key")

    cfg = {
        "profiles": {
            "ant": {"base_url": "https://api.anthropic.com", "model": "claude-sonnet-4-6"},
            "gem": {"base_url": "https://generativelanguage.googleapis.com", "model": "gemini-2.5-pro"},
        }
    }
    res_ant = config.resolve_profile(cfg, "ant")
    assert (res_ant["api"], res_ant["api_key"]) == ("anthropic", "sk-ant-env")
    res_gem = config.resolve_profile(cfg, "gem")
    assert (res_gem["api"], res_gem["api_key"]) == ("gemini", "gm-env-key")


def test_native_and_gateway_model_discovery(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("STEWARD_HOME", str(tmp_path))

    def handle(req: BaseHTTPRequestHandler, _body: bytes):
        if req.path == "/v1beta/models?pageSize=1000":
            assert req.headers.get("x-goog-api-key") == "g-key"
            payload = {
                "models": [
                    {
                        "name": "models/gemini-2.5-pro",
                        "supportedGenerationMethods": ["generateContent", "countTokens"],
                    },
                    {
                        "name": "models/text-embedding-004",
                        "supportedGenerationMethods": ["embedContent"],
                    },
                ]
            }
        elif req.path == "/v1/models" and req.headers.get("anthropic-version") == "2023-06-01":
            if req.headers.get("x-api-key"):
                req.send_response(401)
                req.end_headers()
                req.wfile.write(b'{"error":"bearer token required by relay"}')
                return
            assert req.headers.get("Authorization") == "Bearer a-key"
            payload = {"data": [{"id": "claude-opus-4-6", "type": "model"}]}
        else:
            payload = {
                "data": [
                    {"id": "claude-sonnet-4-6", "magpie_prefers": "/v1/messages"},
                    {"id": "gemini-3-flash", "supported_endpoint_types": ["gemini"]},
                    {"id": "gpt-5.4", "supported_endpoint_types": ["responses"]},
                ]
            }
        raw = json.dumps(payload).encode("utf-8")
        req.send_response(200)
        req.send_header("Content-Type", "application/json")
        req.send_header("Content-Length", str(len(raw)))
        req.end_headers()
        req.wfile.write(raw)

    with _mock_server(handle) as url:
        gem = config.discover_remote_models(url, "g-key", api="gemini")
        assert gem == [{"id": "gemini-2.5-pro", "api": "gemini", "endpoint_types": ("gemini",)}]

        ant = config.discover_remote_models(url, "a-key", api="anthropic")
        assert ant == [{"id": "claude-opus-4-6", "api": "anthropic", "endpoint_types": ()}]

        assert cli.main(["config", "--base-url", f"{url}/v1", "--api-key", "gw-key"]) == 0
        capsys.readouterr()
        assert cli.main(["config", "--discover", "--models", "all"]) == 0
        saved = config.load_config()["profiles"]["default"]["models"]
        assert saved == {
            "claude-sonnet-4-6": {"api": "anthropic"},
            "gemini-3-flash": {"api": "gemini"},
            "gpt-5.4": {"api": "responses"},
        }


def test_anthropic_multiturn_streaming_cache_and_negotiation():
    captured_requests: list[tuple[str, dict[str, str], dict[str, Any]]] = []
    call_count = 0

    def sse_event(event: str, obj: dict[str, Any]) -> bytes:
        return f"event: {event}\ndata: {json.dumps(obj)}\n\n".encode("utf-8")

    def handle(req: BaseHTTPRequestHandler, body: bytes):
        nonlocal call_count
        call_count += 1
        payload = json.loads(body.decode("utf-8"))
        hdrs = {k.lower(): v for k, v in req.headers.items()}
        captured_requests.append((req.path, hdrs, payload))

        # 1st attempt: simulate a third-party Anthropic relay requiring Bearer auth.
        if call_count == 1:
            assert hdrs.get("x-api-key") == "ant-secret"
            req.send_response(401)
            req.end_headers()
            req.wfile.write(b'{"error":{"message":"missing bearer token"}}')
            return

        assert hdrs.get("authorization") == "Bearer ant-secret"
        assert hdrs.get("anthropic-version") == "2023-06-01"

        # 2nd attempt: simulate proxy rejecting Claude 4.6 adaptive thinking -> auto-fallback to budget_tokens.
        if call_count == 2:
            assert payload["thinking"] == {"type": "adaptive"}
            assert payload["output_config"] == {"effort": "max"}
            req.send_response(400)
            req.send_header("Content-Type", "application/json")
            req.end_headers()
            req.wfile.write(b'{"error":{"type":"invalid_request_error","message":"adaptive output_config unsupported"}}')
            return

        req.send_response(200)
        req.send_header("Content-Type", "text/event-stream")
        req.end_headers()

        if len(payload["messages"]) == 1:
            assert payload["thinking"]["type"] == "enabled"
            assert payload["thinking"]["budget_tokens"] == 24576
            assert payload["max_tokens"] > payload["thinking"]["budget_tokens"]
            chunks = [
                sse_event("message_start", {
                    "type": "message_start",
                    "message": {
                        "model": "claude-opus-4-6",
                        "usage": {
                            "input_tokens": 120,
                            "cache_creation_input_tokens": 500,
                            "cache_read_input_tokens": 4000,
                            "output_tokens": 1,
                        },
                    },
                }),
                sse_event("content_block_start", {
                    "type": "content_block_start",
                    "index": 0,
                    "content_block": {"type": "thinking", "thinking": ""},
                }),
                sse_event("content_block_delta", {
                    "type": "content_block_delta",
                    "index": 0,
                    "delta": {"type": "thinking_delta", "thinking": "Inspecting "},
                }),
                sse_event("content_block_delta", {
                    "type": "content_block_delta",
                    "index": 0,
                    "delta": {"type": "thinking_delta", "thinking": "target file."},
                }),
                sse_event("content_block_delta", {
                    "type": "content_block_delta",
                    "index": 0,
                    "delta": {"type": "signature_delta", "signature": "sig_part_1_"},
                }),
                sse_event("content_block_delta", {
                    "type": "content_block_delta",
                    "index": 0,
                    "delta": {"type": "signature_delta", "signature": "sig_part_2"},
                }),
                sse_event("content_block_stop", {"type": "content_block_stop", "index": 0}),
                sse_event("content_block_start", {
                    "type": "content_block_start",
                    "index": 1,
                    "content_block": {"type": "redacted_thinking", "data": "enc_blob"},
                }),
                sse_event("content_block_stop", {"type": "content_block_stop", "index": 1}),
                sse_event("content_block_start", {
                    "type": "content_block_start",
                    "index": 2,
                    "content_block": {"type": "tool_use", "id": "toolu_1", "name": "read", "input": {}},
                }),
                sse_event("content_block_delta", {
                    "type": "content_block_delta",
                    "index": 2,
                    "delta": {"type": "input_json_delta", "partial_json": '{"path":'},
                }),
                sse_event("content_block_delta", {
                    "type": "content_block_delta",
                    "index": 2,
                    "delta": {"type": "input_json_delta", "partial_json": '"app.py"}'},
                }),
                sse_event("content_block_stop", {"type": "content_block_stop", "index": 2}),
                sse_event("message_delta", {
                    "type": "message_delta",
                    "delta": {"stop_reason": "tool_use"},
                    "usage": {"output_tokens": 95},
                }),
                sse_event("message_stop", {"type": "message_stop"}),
            ]
        else:
            chunks = [
                sse_event("message_start", {
                    "type": "message_start",
                    "message": {
                        "model": "claude-opus-4-6",
                        "usage": {
                            "input_tokens": 40,
                            "cache_creation_input_tokens": 0,
                            "cache_read_input_tokens": 4620,
                            "output_tokens": 0,
                        },
                    },
                }),
                sse_event("content_block_start", {
                    "type": "content_block_start",
                    "index": 0,
                    "content_block": {"type": "text", "text": ""},
                }),
                sse_event("content_block_delta", {
                    "type": "content_block_delta",
                    "index": 0,
                    "delta": {"type": "text_delta", "text": "All verified."},
                }),
                sse_event("content_block_stop", {"type": "content_block_stop", "index": 0}),
                sse_event("message_delta", {
                    "type": "message_delta",
                    "delta": {"stop_reason": "end_turn"},
                    "usage": {"output_tokens": 12},
                }),
                sse_event("message_stop", {"type": "message_stop"}),
            ]
        for chunk in chunks:
            req.wfile.write(chunk)
            req.wfile.flush()

    async def run_flow(base_url: str):
        client = OpenAIStreamClient(
            base_url, "claude-opus-4-6", api_key="ant-secret", api="anthropic", reasoning_effort="xhigh"
        )
        try:
            client.pin_tools("b1", _SAMPLE_TOOLS)
            msgs: list[dict[str, Any]] = [
                {"role": "system", "content": "System instructions."},
                {"role": "user", "content": "Check app.py"},
            ]
            r1 = await client.complete(msgs, tools=_SAMPLE_TOOLS, branch_id="b1")
            assert r1.finish_reason == "tool_calls"
            assert r1.reasoning == "Inspecting target file."
            assert len(r1.tool_calls) == 1
            assert (r1.tool_calls[0].call_id, r1.tool_calls[0].name, r1.tool_calls[0].arguments) == (
                "toolu_1", "read", {"path": "app.py"}
            )
            assert (r1.usage.prompt_tokens, r1.usage.cached_tokens, r1.usage.cache_write_tokens) == (4620, 4000, 500)
            assert (r1.usage.uncached_tokens, r1.usage.completion_tokens) == (620, 95)

            msgs.append(loop._assistant_message(r1))
            msgs.append({
                "role": "context",
                "tool_media": True,
                "content": "[image preview]",
                "images": [{"mime_type": "image/png", "data": "QUJD"}],
            })
            msgs.append({"role": "tool", "tool_call_id": "toolu_1", "content": "1: print('ok')"})
            msgs.append({"role": "context", "content": "[steward: closing turn]"})

            # Tool-free closing turn keeps pinned tools in payload with tool_choice={"type": "none"}.
            r2 = await client.complete(msgs, tools=None, branch_id="b1")
            assert r2.text == "All verified."
            assert r2.finish_reason == "stop"

            last_path, _, last_payload = captured_requests[-1]
            assert last_path == "/v1/messages"
            assert last_payload["tool_choice"] == {"type": "none"}
            assert last_payload["tools"][-1]["cache_control"] == {"type": "ephemeral"}
            assert last_payload["system"][-1]["cache_control"] == {"type": "ephemeral"}

            # Verify assistant thinking + signature + redacted_thinking replayed without cache_control on thinking.
            replayed_assistant = last_payload["messages"][1]["content"]
            assert replayed_assistant[0] == {
                "type": "thinking",
                "thinking": "Inspecting target file.",
                "signature": "sig_part_1_sig_part_2",
            }
            assert replayed_assistant[1] == {"type": "redacted_thinking", "data": "enc_blob"}
            assert "cache_control" not in replayed_assistant[0]

            # Verify tool_result comes first in the user turn before tool_media and context blocks.
            replayed_user = last_payload["messages"][2]["content"]
            assert replayed_user[0]["type"] == "tool_result"
            assert replayed_user[-1]["cache_control"] == {"type": "ephemeral"}

            # Telemetry must see 100% append-only prefix despite rolling cache_control!
            assert len(client.telemetry.records) == 2
            assert client.telemetry.records[1].append_only is True
            assert client.telemetry.records[1].prefix_ratio == 1.0
        finally:
            client.close()

    with _mock_server(handle) as url:
        asyncio.run(run_flow(url))


def test_gemini_multiturn_streaming_signatures_schema_and_negotiation():
    captured_requests: list[tuple[str, dict[str, str], dict[str, Any]]] = []
    call_count = 0

    def sse_data(obj: dict[str, Any]) -> bytes:
        return f"data: {json.dumps(obj)}\n\n".encode("utf-8")

    def handle(req: BaseHTTPRequestHandler, body: bytes):
        nonlocal call_count
        call_count += 1
        payload = json.loads(body.decode("utf-8"))
        hdrs = {k.lower(): v for k, v in req.headers.items()}
        captured_requests.append((req.path, hdrs, payload))

        # 1st attempt on /v1/models/... returns 404 -> client auto-switches to /v1beta/models/...
        if req.path.startswith("/v1/models/"):
            req.send_response(404)
            req.end_headers()
            req.wfile.write(b'{"error":{"message":"use /v1beta for Gemini native"}}')
            return

        assert req.path == "/v1beta/models/custom/model-x:streamGenerateContent?alt=sse"

        # 2nd attempt: relay rejects x-goog-api-key with 401 -> client auto-switches to Bearer.
        if call_count == 2:
            assert hdrs.get("x-goog-api-key") == "gem-secret"
            req.send_response(401)
            req.end_headers()
            req.wfile.write(b'{"error":{"message":"missing_token"}}')
            return

        assert hdrs.get("authorization") == "Bearer gem-secret"

        # 3rd attempt: custom Gemini 4 alias without "gemini-4" in name rejects thinkingBudget -> auto-switches to thinkingLevel.
        t_cfg = payload.get("generationConfig", {}).get("thinkingConfig", {})
        if "thinkingBudget" in t_cfg:
            req.send_response(400)
            req.end_headers()
            req.wfile.write(
                b'{"error":{"code":400,"message":"Thinking budget is not supported for this model. Use thinking level instead."}}'
            )
            return

        assert t_cfg == {"includeThoughts": True, "thinkingLevel": "medium"}

        req.send_response(200)
        req.send_header("Content-Type", "text/event-stream")
        req.end_headers()

        if len(payload["contents"]) == 1:
            chunks = [
                sse_data({
                    "candidates": [{
                        "content": {
                            "role": "model",
                            "parts": [{"thought": True, "text": "Checking "}],
                        },
                    }],
                }),
                sse_data({
                    "candidates": [{
                        "content": {
                            "role": "model",
                            "parts": [
                                {"thought": True, "text": "app.py.", "thoughtSignature": "tsig_thought"},
                                {
                                    "functionCall": {"name": "read", "args": {"path": "app.py"}},
                                    "thoughtSignature": "tsig_call_0",
                                },
                            ],
                        },
                        "finishReason": "STOP",
                    }],
                    "usageMetadata": {
                        "promptTokenCount": 2000,
                        "cachedContentTokenCount": 1500,
                        "candidatesTokenCount": 30,
                        "thoughtsTokenCount": 70,
                        "totalTokenCount": 2100,
                    },
                    "modelVersion": "custom/model-x",
                }),
            ]
        else:
            chunks = [
                sse_data({
                    "candidates": [{
                        "content": {
                            "role": "model",
                            "parts": [{"text": "Done checking."}],
                        },
                        "finishReason": "STOP",
                    }],
                    "usageMetadata": {
                        "promptTokenCount": 2200,
                        "cachedContentTokenCount": 2000,
                        "candidatesTokenCount": 10,
                        "thoughtsTokenCount": 5,
                        "totalTokenCount": 2215,
                    },
                }),
            ]
        for chunk in chunks:
            req.wfile.write(chunk)
            req.wfile.flush()

    async def run_flow(base_url: str):
        # Configure with /v1 (like a shared OpenAI+Gemini gateway profile).
        client = OpenAIStreamClient(
            f"{base_url}/v1", "custom/model-x", api_key="gem-secret", api="gemini", reasoning_effort="medium"
        )
        try:
            client.pin_tools("gb1", _SAMPLE_TOOLS)
            msgs: list[dict[str, Any]] = [
                {"role": "system", "content": "Be concise."},
                {"role": "user", "content": "Read app.py"},
            ]
            r1 = await client.complete(msgs, tools=_SAMPLE_TOOLS, branch_id="gb1")
            assert r1.finish_reason == "tool_calls"
            assert r1.reasoning == "Checking app.py."
            assert len(r1.tool_calls) == 1
            assert (r1.tool_calls[0].call_id, r1.tool_calls[0].name, r1.tool_calls[0].arguments) == (
                "call_0", "read", {"path": "app.py"}
            )
            assert (r1.usage.prompt_tokens, r1.usage.cached_tokens, r1.usage.completion_tokens, r1.usage.reasoning_tokens) == (
                2000, 1500, 100, 70
            )

            # Verify sanitized tool declaration parameters.
            first_ok_payload = captured_requests[-1][2]
            params = first_ok_payload["tools"][0]["functionDeclarations"][0]["parameters"]
            assert "$schema" not in params and "additionalProperties" not in params
            assert params["required"] == ["path"]
            assert params["properties"]["offset"] == {"type": "integer", "nullable": True}
            assert params["properties"]["meta"] == {"type": "string"}
            assert first_ok_payload["systemInstruction"] == {"parts": [{"text": "Be concise."}]}

            msgs.append(loop._assistant_message(r1))
            msgs.append({"role": "tool", "tool_call_id": "call_0", "content": "1: x = 1"})
            msgs.append({"role": "context", "content": "[steward: closing turn]"})

            r2 = await client.complete(msgs, tools=None, branch_id="gb1")
            assert r2.text == "Done checking."
            assert r2.finish_reason == "stop"

            _, _, p2 = captured_requests[-1]
            assert p2["toolConfig"] == {"functionCallingConfig": {"mode": "NONE"}}
            assert "tools" in p2  # Pinned tools preserved for implicit KV cache!

            # Replayed model parts keep coalesced thought + thoughtSignature and id-less functionCall.
            assert p2["contents"][1] == {
                "role": "model",
                "parts": [
                    {"text": "Checking app.py.", "thought": True, "thoughtSignature": "tsig_thought"},
                    {"functionCall": {"name": "read", "args": {"path": "app.py"}}, "thoughtSignature": "tsig_call_0"},
                ],
            }
            # functionResponse turn is NOT mixed with the trailing context text turn (Gemini #1533 invariant).
            assert p2["contents"][2] == {
                "role": "user",
                "parts": [{"functionResponse": {"name": "read", "response": {"output": "1: x = 1"}}}],
            }
            assert p2["contents"][3] == {
                "role": "user",
                "parts": [{"text": "[steward: closing turn]"}],
            }

            # 100% append-only prefix preserved!
            assert len(client.telemetry.records) == 2
            assert client.telemetry.records[1].append_only is True
            assert client.telemetry.records[1].prefix_ratio == 1.0
        finally:
            client.close()

    with _mock_server(handle) as url:
        asyncio.run(run_flow(url))


def test_gemini_cross_model_history_injects_skip_thought_signature_validator():
    messages = [
        {"role": "system", "content": "Sys"},
        {"role": "user", "content": "Inspect"},
        {
            "role": "assistant",
            "content": None,
            "response_model": "claude-sonnet-4-6",
            "response_items": [{"type": "thinking", "thinking": "t", "signature": "s"}],
            "tool_calls": [
                {"id": "c1", "type": "function", "function": {"name": "read", "arguments": '{"path":"a.py"}'}},
                {"id": "c2", "type": "function", "function": {"name": "read", "arguments": '{"path":"b.py"}'}},
            ],
        },
        {"role": "tool", "tool_call_id": "c1", "content": "ok1"},
        {"role": "tool", "tool_call_id": "c2", "content": "Error: missing"},
    ]
    payload, _ = protocols.build_gemini_request(
        messages,
        _SAMPLE_TOOLS,
        model="gemini-3-pro",
        tool_choice="auto",
        effort="medium",
        max_tokens=4096,
    )
    # Gemini 3 Pro maps medium -> high thinkingLevel.
    assert payload["generationConfig"]["thinkingConfig"] == {"includeThoughts": True, "thinkingLevel": "high"}
    model_parts = payload["contents"][1]["parts"]
    assert model_parts[0]["thoughtSignature"] == protocols.GEMINI_SKIP_SIGNATURE
    assert "thoughtSignature" not in model_parts[1]
    resp_parts = payload["contents"][2]["parts"]
    assert resp_parts == [
        {"functionResponse": {"id": "c1", "name": "read", "response": {"output": "ok1"}}},
        {"functionResponse": {"id": "c2", "name": "read", "response": {"error": "Error: missing"}}},
    ]


def test_nonstream_json_truncation_and_signature_fallback():
    ant_reply = protocols.parse_anthropic_json(
        json.dumps({
            "id": "msg_1",
            "model": "claude-sonnet-4-5",
            "stop_reason": "end_turn",
            "content": [{"type": "text", "text": "Plain JSON ok"}],
            "usage": {"input_tokens": 10, "cache_read_input_tokens": 90, "output_tokens": 4},
        }).encode("utf-8"),
        model="claude-sonnet-4-5",
    )
    assert (ant_reply.text, ant_reply.usage.prompt_tokens, ant_reply.usage.cached_tokens) == ("Plain JSON ok", 100, 90)

    gem_reply = protocols.parse_gemini_json(
        json.dumps([{
            "candidates": [{
                "content": {"role": "model", "parts": [{"text": "Array JSON ok"}]},
                "finishReason": "STOP",
            }],
            "usageMetadata": {"promptTokenCount": 50, "candidatesTokenCount": 5, "totalTokenCount": 55},
        }]).encode("utf-8"),
        model="gemini-2.5-flash",
    )
    assert (gem_reply.text, gem_reply.usage.prompt_tokens, gem_reply.usage.completion_tokens) == ("Array JSON ok", 50, 5)

    with pytest.raises(Exception, match="truncated during tool arguments"):
        protocols.parse_anthropic_json(
            json.dumps({
                "stop_reason": "max_tokens",
                "content": [{"type": "tool_use", "id": "t1", "name": "write", "input": {}}],
                "usage": {"input_tokens": 10, "output_tokens": 100},
            }).encode("utf-8"),
            model="claude-sonnet-4-5",
        )

    # Verify 400 signature rejection falls back cleanly to unsigned reconstruction.
    calls = 0

    def handle(req: BaseHTTPRequestHandler, body: bytes):
        nonlocal calls
        calls += 1
        payload = json.loads(body.decode("utf-8"))
        if calls == 1:
            assert payload["messages"][1]["content"][0]["type"] == "thinking"
            req.send_response(400)
            req.end_headers()
            req.wfile.write(b'{"error":{"message":"Invalid signature in thinking block"}}')
            return
        assert all(b["type"] != "thinking" for b in payload["messages"][1]["content"])
        raw = json.dumps({
            "model": "claude-sonnet-4-5",
            "stop_reason": "end_turn",
            "content": [{"type": "text", "text": "Recovered"}],
            "usage": {"input_tokens": 20, "output_tokens": 3},
        }).encode("utf-8")
        req.send_response(200)
        req.send_header("Content-Type", "application/json")
        req.end_headers()
        req.wfile.write(raw)

    async def run_fallback(url: str):
        client = OpenAIStreamClient(url, "claude-sonnet-4-5", api_key="k", api="anthropic")
        try:
            history = [
                {"role": "user", "content": "Hi"},
                {
                    "role": "assistant",
                    "content": "Prev",
                    "response_model": "claude-sonnet-4-5",
                    "response_items": [
                        {"type": "thinking", "thinking": "old", "signature": "stale_sig"},
                        {"type": "text", "text": "Prev"},
                    ],
                },
                {"role": "user", "content": "Next"},
            ]
            reply = await client.complete(history, branch_id="fb1")
            assert reply.text == "Recovered"
            assert calls == 2
        finally:
            client.close()

    with _mock_server(handle) as url:
        asyncio.run(run_fallback(url))
