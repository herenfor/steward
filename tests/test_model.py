"""模型适配器的协议测试：手写响应 + 替身传输，禁止联网。循环仍用 FakeModel。"""
import asyncio
import copy
import io
import json
from urllib.error import HTTPError, URLError

import pytest

import agent.model as model_module
from agent.model import ModelResponseError, OpenAICompatibleModel, parse_openai_reply
from agent.model import FakeModel, ModelReply


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    def forbidden(*args, **kwargs):
        raise AssertionError("model tests must not access the network")
    monkeypatch.setattr(model_module, "urlopen", forbidden)


def response(*, calls=None, text="done", finish="stop"):
    message = {"role": "assistant", "content": text}
    if calls is not None:
        message["tool_calls"] = calls
    return {"choices": [{"finish_reason": finish, "message": message}]}


def tool_call(call_id="call-1", name="echo", arguments='{"text":"你好"}'):
    return {"id": call_id, "type": "function", "function": {"name": name, "arguments": arguments}}


def test_parse_text_and_multiple_tool_calls():
    assert parse_openai_reply(response()).text == "done"
    assert parse_openai_reply(response()).tool_calls == []
    reply = parse_openai_reply(response(calls=[tool_call(), tool_call("call-2")],
                                       text=None, finish="tool_calls"))
    assert reply.text == ""
    assert [(c.call_id, c.name, c.arguments) for c in reply.tool_calls] == [
        ("call-1", "echo", {"text": "你好"}), ("call-2", "echo", {"text": "你好"}),
    ]


@pytest.mark.parametrize("payload", [
    None, {}, {"error": {"message": "upstream error"}}, {"choices": []},
    {"choices": [None]}, {"choices": [{"message": {}}]},
    response(text=None), response(text=" "), response(text=[]),
    response(finish="length"), response(finish="content_filter"), response(finish=None),
    response(calls="broken"), response(calls=[{}], finish="tool_calls"),
    response(calls=[tool_call()], finish="stop"), response(finish="tool_calls"),
    response(calls=[tool_call(), tool_call()], finish="tool_calls"),
])
def test_malformed_or_incomplete_replies_never_look_like_completion(payload):
    # 防止缺字段、截断和错误响应被解析成 ModelReply()，使循环虚报 done。
    with pytest.raises(ModelResponseError):
        parse_openai_reply(payload)


@pytest.mark.parametrize("arguments", ['{bad', '[]', 'null', '1', '"text"', {}, None,
                                       '{"value":NaN}', '{"value":Infinity}'])
def test_tool_arguments_must_be_json_object_strings(arguments):
    with pytest.raises(ModelResponseError):
        parse_openai_reply(response(calls=[tool_call(arguments=arguments)], finish="tool_calls"))


@pytest.mark.parametrize("field,value", [("id", ""), ("id", 1), ("type", "custom")])
def test_invalid_tool_identity_is_rejected(field, value):
    call = tool_call()
    call[field] = value
    with pytest.raises(ModelResponseError):
        parse_openai_reply(response(calls=[call], finish="tool_calls"))


def test_refusal_and_wrong_role_are_not_completion():
    payload = response()
    payload["choices"][0]["message"]["refusal"] = "refused"
    with pytest.raises(ModelResponseError):
        parse_openai_reply(payload)
    payload["choices"][0]["message"] = {"role": "user", "content": "done"}
    with pytest.raises(ModelResponseError):
        parse_openai_reply(payload)


@pytest.mark.parametrize("api_key", ["", "test-secret"])
def test_request_uses_schema_auth_and_timeout_without_mutating_history(monkeypatch, api_key):
    tools = [{"type": "function", "function": {"name": "echo", "parameters": {"type": "object"}}}]
    messages = [{"role": "user", "content": "你好"}]
    before = copy.deepcopy(messages)

    def offline(request, *, timeout):
        assert request.full_url == "https://example.invalid/v1/chat/completions"
        assert request.method == "POST"
        assert timeout == 7
        assert request.get_header("Authorization") == (f"Bearer {api_key}" if api_key else None)
        assert request.get_header("Content-type") == "application/json"
        # neartoken 实测拒绝默认 urllib UA；不能删掉应用 UA 导致真实接口回到 403。
        assert request.get_header("User-agent") == "steward/0.1"
        assert json.loads(request.data) == {
            "model": "test-model", "messages": before, "stream": False,
            "tools": tools, "tool_choice": "auto",
        }
        return io.BytesIO(json.dumps(response()).encode())

    monkeypatch.setattr(model_module, "urlopen", offline)
    model = OpenAICompatibleModel("https://example.invalid/v1/", "test-model",
                                  api_key=api_key, tools=tools, timeout=7)
    assert asyncio.run(model.complete(messages)).text == "done"
    assert messages == before


def test_no_tools_request_omits_tool_fields(monkeypatch):
    def offline(request, *, timeout):
        assert "tools" not in json.loads(request.data)
        assert "tool_choice" not in json.loads(request.data)
        return io.BytesIO(json.dumps(response()).encode())
    monkeypatch.setattr(model_module, "urlopen", offline)
    model = OpenAICompatibleModel("http://example.invalid/v1", "test-model")
    assert asyncio.run(model.complete([])).text == "done"


@pytest.mark.parametrize("error", [
    HTTPError("https://example.invalid", 401, "test-secret", {}, None),
    URLError("test-secret"), TimeoutError("test-secret"),
])
def test_transport_errors_propagate_without_retry_or_response_body(monkeypatch, error):
    calls = []

    def offline(*args, **kwargs):
        calls.append(1)
        raise error
    monkeypatch.setattr(model_module, "urlopen", offline)
    model = OpenAICompatibleModel("https://example.invalid/v1", "test-model")
    with pytest.raises(RuntimeError) as caught:
        asyncio.run(model.complete([]))
    assert "test-secret" not in str(caught.value)
    assert len(calls) == 1


@pytest.mark.parametrize("body", [b"not json", b"\xff", b'{"error": "upstream"}'])
def test_invalid_http_body_raises_instead_of_returning_done(monkeypatch, body):
    monkeypatch.setattr(model_module, "urlopen", lambda *a, **kw: io.BytesIO(body))
    model = OpenAICompatibleModel("https://example.invalid/v1", "test-model")
    with pytest.raises(ModelResponseError):
        asyncio.run(model.complete([]))


@pytest.mark.parametrize("base_url,model,timeout", [
    ("file:///tmp/data", "model", 1), ("https://example.invalid/v1", " ", 1),
    ("https://example.invalid/v1", "model", 0),
])
def test_invalid_configuration_fails_before_any_request(base_url, model, timeout):
    with pytest.raises(ValueError):
        OpenAICompatibleModel(base_url, model, timeout=timeout)


def test_fake_model_records_call_time_snapshot_instead_of_future_messages():
    messages = [{"role": "user", "content": "original"}]
    model = FakeModel([ModelReply(text="done")])
    asyncio.run(model.complete(messages))
    messages[0]["content"] = "changed"
    messages.append({"role": "user", "content": "future"})
    assert model.calls == [[{"role": "user", "content": "original"}]]


def test_role_tool_view_does_not_change_shared_model_configuration():
    original = OpenAICompatibleModel("https://example.invalid/v1", "model", api_key="test-key",
                                      timeout=7, tools=[{"original": True}])
    view = original.with_tools([{"reader": True}])
    assert original.tools == [{"original": True}]
    assert view.tools == [{"reader": True}]
    assert (view.url, view.model, view.api_key, view.timeout) == (
        original.url, original.model, original.api_key, original.timeout)


def test_provider_usage_is_preserved_without_retaining_untrusted_extra_fields():
    payload = response()
    payload['usage'] = {'prompt_tokens': 100, 'completion_tokens': 20, 'total_tokens': 120,
        'prompt_tokens_details': {'cached_tokens': 80}, 'completion_tokens_details': {'reasoning_tokens': 5},
        'untrusted': 'test-secret'}
    usage = parse_openai_reply(payload).usage.metrics()
    assert usage == {'source': 'provider', 'status': 'available', 'input_tokens': 100,
        'output_tokens': 20, 'total_tokens': 120, 'cached_input_tokens': 80, 'reasoning_tokens': 5}
    assert 'test-secret' not in json.dumps(usage)


@pytest.mark.parametrize('usage,status,expected', [
    (None, 'unavailable', None), ({}, 'unavailable', None),
    ({'prompt_tokens': 0}, 'partial', 0),
    ({'prompt_tokens': True}, 'invalid', None),
    ({'prompt_tokens': -1}, 'invalid', None),
    ({'prompt_tokens': 'test-secret'}, 'invalid', None),
    ('test-secret', 'invalid', None),
])
def test_missing_or_malformed_usage_never_invents_tokens_or_discards_valid_reply(usage, status, expected):
    payload = response()
    payload['usage'] = usage
    reply = parse_openai_reply(payload)
    assert reply.text == 'done' and reply.usage.status == status
    assert reply.usage.input_tokens == expected
    assert 'test-secret' not in json.dumps(reply.usage.metrics())


def test_rejected_reply_still_exposes_provider_usage_for_the_failed_attempt():
    payload = response(finish='length')
    payload['usage'] = {'prompt_tokens': 10, 'completion_tokens': 7, 'total_tokens': 17}
    with pytest.raises(ModelResponseError) as caught:
        parse_openai_reply(payload)
    assert caught.value.usage.total_tokens == 17


def test_deepseek_cache_counter_and_zero_output_are_not_dropped():
    payload = response()
    payload['usage'] = {'prompt_tokens': 12, 'completion_tokens': 0, 'total_tokens': 12,
                        'prompt_cache_hit_tokens': 8, 'prompt_cache_miss_tokens': 4}
    reply = parse_openai_reply(payload)
    assert reply.usage.status == 'available' and reply.usage.cached_input_tokens == 8
    assert reply.usage.output_tokens == 0
