"""Allowlisted provider counters; unavailable usage is never estimated from characters."""
from dataclasses import asdict, dataclass


@dataclass(frozen=True)
class ModelUsage:
    status: str = "unavailable"
    input_tokens: int | None = None
    output_tokens: int | None = None
    total_tokens: int | None = None
    cached_input_tokens: int | None = None
    reasoning_tokens: int | None = None

    def metrics(self):
        return {"source": "provider" if self.status != "unavailable" else None, **asdict(self)}

    @classmethod
    def from_provider(cls, usage):
        if usage is None:
            return cls()
        if not isinstance(usage, dict):
            return cls(status="invalid")
        prompt = usage.get("prompt_tokens_details")
        completion = usage.get("completion_tokens_details")
        values = [usage.get("prompt_tokens"), usage.get("completion_tokens"), usage.get("total_tokens"),
                  prompt.get("cached_tokens") if isinstance(prompt, dict) else usage.get("prompt_cache_hit_tokens"),
                  completion.get("reasoning_tokens") if isinstance(completion, dict) else None]
        invalid = any(value is not None and (type(value) is not int or value < 0) for value in values)
        clean = [value if type(value) is int and value >= 0 else None for value in values]
        status = "invalid" if invalid else "available" if all(v is not None for v in clean[:3]) else "partial"
        if not any(value is not None for value in values):
            status = "unavailable"
        return cls(status, *clean)
