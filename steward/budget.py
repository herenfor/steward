"""Per-turn admission budget meter for unattended bot execution."""
from __future__ import annotations

import threading
import time
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field

BUDGET_KEYS = frozenset({"maxWallMs", "maxInputTokens", "maxTotalTokens", "maxModelCalls"})
_ACTIVE_BUDGET: ContextVar[TurnBudget | None] = ContextVar("steward_turn_budget", default=None)


def _pos_int(raw: dict, key: str) -> int | None:
    if key not in raw or raw[key] is None:
        return None
    val = raw[key]
    if isinstance(val, bool) or not isinstance(val, int) or val <= 0:
        raise ValueError(f"budget.{key} must be a positive integer")
    return val


@dataclass
class TurnBudget:
    max_wall_ms: int | None = None
    max_input_tokens: int | None = None
    max_total_tokens: int | None = None
    max_model_calls: int | None = None
    started_mono: float = field(default_factory=time.monotonic)
    input_tokens: int = 0
    output_tokens: int = 0
    total_tokens: int = 0
    model_calls: int = 0
    reached: str | None = None
    closing_used: bool = False
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def _latch(self, reason: str) -> str:
        if self.reached is None:
            self.reached = reason
        return self.reached

    def elapsed_ms(self) -> float:
        return max(0.0, (time.monotonic() - self.started_mono) * 1000.0)

    def remaining_wall_sec(self, *, closing: bool = False) -> float | None:
        if self.max_wall_ms is None:
            return None
        limit_sec = self.max_wall_ms / 1000.0
        effective = limit_sec - min(60.0, limit_sec * 0.08) if not closing and limit_sec > 2.0 else limit_sec
        return max(0.0, effective - (time.monotonic() - self.started_mono))

    def _wall_expired(self) -> bool:
        rem = self.remaining_wall_sec(closing=False)
        if rem is not None and rem <= 0:
            with self._lock:
                self._latch("maxWallMs")
            return True
        return False

    @property
    def exhausted(self) -> bool:
        return self.reached is not None or self._wall_expired()

    def wall_exhausted(self) -> bool:
        return self._wall_expired() or self.reached == "maxWallMs"

    def admit_call(self, *, closing: bool = False) -> bool:
        with self._lock:
            if closing:
                if self.closing_used:
                    return False
                rem = self.remaining_wall_sec(closing=True)
                if rem is not None and rem <= 0:
                    self._latch("maxWallMs")
                    return False
                self.closing_used = True
                return True
            if self.reached is not None:
                return False
            rem = self.remaining_wall_sec(closing=False)
            if rem is not None and rem <= 0:
                self._latch("maxWallMs")
                return False
            if self.max_model_calls is not None and self.model_calls >= self.max_model_calls:
                self._latch("maxModelCalls")
                return False
            if self.max_input_tokens is not None and self.input_tokens >= self.max_input_tokens:
                self._latch("maxInputTokens")
                return False
            if self.max_total_tokens is not None and self.total_tokens >= self.max_total_tokens:
                self._latch("maxTotalTokens")
                return False
            self.model_calls += 1
            return True

    def charge(self, input_tokens: int | None, output_tokens: int | None, *,
               total_tokens: int | None = None, estimated_input: int = 0) -> None:
        with self._lock:
            tot_reported = max(0, int(total_tokens)) if total_tokens is not None else 0
            if (self.max_input_tokens is not None
                    or (self.max_total_tokens is not None and tot_reported == 0)) and input_tokens is None:
                inp = max(1, int(estimated_input))
            else:
                inp = max(0, int(input_tokens or 0))
            out = max(0, int(output_tokens or 0))
            if tot_reported > inp + out:
                out += tot_reported - (inp + out)
            self.input_tokens += inp
            self.output_tokens += out
            self.total_tokens += inp + out
            if self.max_input_tokens is not None and self.input_tokens >= self.max_input_tokens:
                self._latch("maxInputTokens")
            elif self.max_total_tokens is not None and self.total_tokens >= self.max_total_tokens:
                self._latch("maxTotalTokens")
            elif self.max_model_calls is not None and self.model_calls >= self.max_model_calls:
                self._latch("maxModelCalls")
            else:
                rem = self.remaining_wall_sec(closing=False)
                if rem is not None and rem <= 0:
                    self._latch("maxWallMs")

    def summary(self) -> dict:
        with self._lock:
            return {
                "reached": self.reached,
                "inputTokens": self.input_tokens,
                "outputTokens": self.output_tokens,
                "totalTokens": self.total_tokens,
                "modelCalls": self.model_calls,
                "elapsedMs": round(self.elapsed_ms(), 3),
            }


def parse_budget(raw: dict | None) -> TurnBudget | None:
    if raw is None:
        return None
    if not isinstance(raw, dict):
        raise ValueError("budget must be an object")
    if unknown := set(raw) - BUDGET_KEYS:
        raise ValueError(f"unknown budget keys: {', '.join(sorted(unknown))}")
    wall = _pos_int(raw, "maxWallMs")
    inp = _pos_int(raw, "maxInputTokens")
    tot = _pos_int(raw, "maxTotalTokens")
    calls = _pos_int(raw, "maxModelCalls")
    if wall is None and inp is None and tot is None and calls is None:
        return None
    return TurnBudget(max_wall_ms=wall, max_input_tokens=inp, max_total_tokens=tot, max_model_calls=calls)


def current_budget() -> TurnBudget | None:
    return _ACTIVE_BUDGET.get()


@contextmanager
def budget_scope(budget: TurnBudget | None):
    token = _ACTIVE_BUDGET.set(budget)
    try:
        yield budget
    finally:
        _ACTIVE_BUDGET.reset(token)
