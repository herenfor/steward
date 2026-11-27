"""Deterministic, lossless request projection; metadata contains no message bodies."""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass


def encode(value):
    return json.dumps(value, ensure_ascii=False, allow_nan=False)


def digest(text):
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class PacketItem:
    encoded: str
    origin: str

    @classmethod
    def create(cls, message, origin):
        return cls(encode(message), encode(origin))

    def manifest(self, index):
        return {"index": index, "role": json.loads(self.encoded)["role"],
                "bytes": len(self.encoded.encode("utf-8")), "sha256": digest(self.encoded),
                "origin": json.loads(self.origin)}


@dataclass(frozen=True)
class ContextPacket:
    items: tuple[PacketItem, ...]
    encoded_tools: str
    encoded_state: str
    policy: str = "preserve_all_v1"

    @classmethod
    def from_messages(cls, messages, tools=(), *, state=None, origins=None, policy="preserve_all_v1"):
        if origins is None:
            origins = [{"kind": "request_history", "message_index": i} for i in range(len(messages))]
        if len(origins) != len(messages):
            raise ValueError("every packet message requires an origin")
        return cls(tuple(PacketItem.create(message, origin) for message, origin in zip(messages, origins)),
                   encode(list(tools)), encode(state or {}), policy)

    @classmethod
    def from_context(cls, context, tools, *, step):
        from .probes import request_regime
        cursor = context.store.branch(context.branch_id)
        if hasattr(context, "request_parts"):
            parts = context.request_parts()
            policy = context.packet_policy
        else:
            parts = [(context.reference(), {"kind": "reference", "context_id": cursor.head_id}),
                     *context.message_parts()]
            policy = "preserve_all_v1"
        return cls.from_messages([message for message, _ in parts], tools,
            origins=[origin for _, origin in parts], state={"execution_id": context.branch_id,
                "context_id": cursor.head_id, "step": step, "phase": "ACTIVE",
                "regime": request_regime(context.store, context.branch_id)}, policy=policy)

    def compile(self):
        """Return fresh messages, identical in content and order to the previous request path."""
        return [json.loads(item.encoded) for item in self.items]

    def tools(self):
        return json.loads(self.encoded_tools)

    def manifest(self):
        messages = encode(self.compile())
        return {"version": 1, "policy": self.policy, "state": json.loads(self.encoded_state),
                "encoding": "json_utf8_ensure_ascii_false", "message_count": len(self.items),
                "messages_bytes": len(messages.encode("utf-8")), "messages_sha256": digest(messages),
                "tool_count": len(self.tools()), "tools_bytes": len(self.encoded_tools.encode("utf-8")),
                "tools_sha256": digest(self.encoded_tools),
                "parts": [item.manifest(index) for index, item in enumerate(self.items)],
                "omitted": [], "token_estimate": None}
