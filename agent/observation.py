"""One correlated observation per model attempt, including failures and cancellations."""
import time
import uuid

from .usage import ModelUsage
from .cache import configuration
from .packet import digest, encode


async def complete(model, packet, trace, **scope):
    messages = packet.compile()
    request_id = uuid.uuid4().hex
    wire_bytes = None
    payload = None
    if hasattr(model, "request_payload"):
        import json
        payload = model.request_payload(messages)
        wire_bytes = len(json.dumps(payload).encode("utf-8"))
    trace.record("model_request", request_id=request_id, **scope,
                 packet=packet.manifest(), request_body_bytes=wire_bytes,
                 cache_configuration_sha256=configuration(model, payload),
                 cache_tools_sha256=digest(encode(payload.get("tools", []))) if payload is not None
                     else packet.manifest()["tools_sha256"])
    started = time.monotonic()
    try:
        reply = await model.complete(messages)
    except BaseException as error:
        usage = getattr(error, "usage", ModelUsage())
        trace.record("model_response", request_id=request_id, **scope, outcome="raised",
                     error_type=type(error).__name__, elapsed=time.monotonic() - started,
                     usage=usage.metrics())
        raise
    trace.record("model_response", request_id=request_id, **scope, outcome="returned",
                 elapsed=time.monotonic() - started, usage=reply.usage.metrics(),
                 tool_calls=[{"call_id": call.call_id, "name": call.name} for call in reply.tool_calls])
    return reply
