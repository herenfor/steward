"""模型接口：一次回复里带文本和零个或多个工具调用。

真实模型和 FakeModel 都实现 `Model` 协议。测试里只用 FakeModel（录好的回复），
循环的行为就不依赖网络和模型的随机性。
"""
from __future__ import annotations

import asyncio
import copy
import json
from dataclasses import dataclass, field
from typing import Any, Protocol
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from .usage import ModelUsage


class ModelResponseError(ValueError):
    """模型响应不完整或不符合协议；不能把它当成任务完成。"""


class ModelTransportError(RuntimeError):
    """The model request failed; no tool call has been delivered to the caller."""


def _reject_constant(value: str) -> None:
    raise ValueError(f"non-finite JSON constant: {value}")


def parse_openai_reply(payload: Any) -> ModelReply:
    """只接受完整的文本或函数调用；拒绝截断、拒答及损坏的参数。"""
    try:
        choices = payload["choices"]
        if not isinstance(choices, list) or len(choices) != 1:
            raise ValueError("expected exactly one choice")
        choice = choices[0]
        message = choice["message"]
        if message["role"] != "assistant" or message.get("refusal"):
            raise ValueError("expected an assistant reply without refusal")
        text = message.get("content")
        if text is not None and not isinstance(text, str):
            raise ValueError("content must be a string or null")
        calls = message.get("tool_calls", [])
        if not isinstance(calls, list):
            raise ValueError("tool_calls must be a list")
        finish = choice["finish_reason"]
        if finish != ("tool_calls" if calls else "stop"):
            raise ValueError("incomplete or inconsistent finish_reason")
        if not calls and not (text and text.strip()):
            raise ValueError("empty reply is not completion")
        parsed, ids = [], set()
        for call in calls:
            call_id, function = call["id"], call["function"]
            name, arguments = function["name"], function["arguments"]
            if call["type"] != "function":
                raise ValueError("unsupported tool call type")
            if not isinstance(call_id, str) or not call_id.strip() or call_id in ids:
                raise ValueError("missing or duplicate tool call id")
            if not isinstance(name, str) or not name.strip() or not isinstance(arguments, str):
                raise ValueError("invalid function name or arguments")
            decoded = json.loads(arguments, parse_constant=_reject_constant)
            if not isinstance(decoded, dict):
                raise ValueError("function arguments must be a JSON object")
            ids.add(call_id)
            parsed.append(ToolCall(call_id, name, decoded))
        return ModelReply(text or "", parsed, ModelUsage.from_provider(payload.get("usage")))
    except (KeyError, TypeError, ValueError) as exc:
        error = ModelResponseError(f"Invalid chat completion response: {exc}")
        error.usage = ModelUsage.from_provider(payload.get("usage") if isinstance(payload, dict) else None)
        raise error from exc


@dataclass
class ToolCall:
    call_id: str
    name: str
    arguments: dict[str, Any]


@dataclass
class ModelReply:
    text: str = ""
    tool_calls: list[ToolCall] = field(default_factory=list)
    usage: ModelUsage = field(default_factory=ModelUsage)


class Model(Protocol):
    async def complete(self, messages: list[dict]) -> ModelReply: ...


class FakeModel:
    """按顺序返回录好的回复；用完之后再被调用就报错，防止循环跑飞。"""

    def __init__(self, replies: list[ModelReply]) -> None:
        self._replies = list(replies)
        self.calls: list[list[dict]] = []      # 每次调用收到的上下文，测试用来断言

    async def complete(self, messages: list[dict]) -> ModelReply:
        self.calls.append(copy.deepcopy(messages))
        if not self._replies:
            raise RuntimeError("FakeModel 的回复用完了：循环比预期多走了一步")
        return self._replies.pop(0)


class OpenAICompatibleModel:
    """非流式 Chat Completions 适配器，兼容云端 API 和 Ollama /v1。

    tools 使用接口的 function schema；同步 HTTP 放在线程中，避免阻塞工具循环。
    不自动重试：调用失败要让调用方看到，不能伪造一个完成回复。
    """

    def __init__(self, base_url: str, model: str, *, api_key: str = "",
                 tools: list[dict] | None = None, timeout: float = 60.0) -> None:
        if not base_url.startswith(("http://", "https://")) or not model.strip():
            raise ValueError("base_url must be HTTP(S) and model must not be empty")
        if timeout <= 0:
            raise ValueError("timeout must be positive")
        self.url = base_url.rstrip("/") + "/chat/completions"
        self.model = model
        self.api_key = api_key
        self.tools = tools or []
        self.timeout = timeout

    async def complete(self, messages: list[dict]) -> ModelReply:
        return parse_openai_reply(await asyncio.to_thread(self._post, self.request_payload(messages)))

    def request_payload(self, messages):
        payload = {"model": self.model, "messages": messages, "stream": False}
        if self.tools:
            payload["tools"] = self.tools
            payload["tool_choice"] = "auto"
        return payload

    def with_tools(self, tools: list[dict]) -> OpenAICompatibleModel:
        """轻量配置视图，避免并行分支和收敛阶段相互修改工具声明。"""
        return OpenAICompatibleModel(self.url.removesuffix("/chat/completions"), self.model,
                                     api_key=self.api_key, tools=tools, timeout=self.timeout)

    def _post(self, payload: dict) -> Any:
        headers = {"Content-Type": "application/json", "Accept": "application/json",
                   "User-Agent": "steward/0.1"}
        if self.api_key:
            headers["Authorization"] = f"Bearer {self.api_key}"
        request = Request(self.url, json.dumps(payload).encode("utf-8"), headers, method="POST")
        try:
            with urlopen(request, timeout=self.timeout) as response:
                return json.load(response)
        except HTTPError as exc:
            raise ModelTransportError(f"Model HTTP request failed: status {exc.code}") from None
        except (URLError, TimeoutError):
            raise ModelTransportError("Model HTTP request failed or timed out") from None
        except (ValueError, UnicodeError) as exc:
            raise ModelResponseError("Model response is not valid JSON") from exc
