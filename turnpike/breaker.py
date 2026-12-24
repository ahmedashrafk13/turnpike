"""Circuit breaker for one upstream target.

State is local to the process. Each pod finds an outage on its own within a few requests, and in
exchange the hot path needs no shared state.
"""

from __future__ import annotations

import time
from collections import deque
from collections.abc import Callable
from typing import Literal

from turnpike.config import BreakerSpec

State = Literal["closed", "open", "half_open"]
Outcome = Literal["success", "failure", "neutral"]


class Breaker:
    def __init__(self, spec: BreakerSpec, clock: Callable[[], float] = time.monotonic) -> None:
        self._spec = spec
        self._clock = clock
        self._calls: deque[tuple[float, bool]] = deque()
        self._opened_at: float | None = None
        self._probing = False

    @property
    def state(self) -> State:
        if self._opened_at is None:
            return "closed"
        cooled = self._clock() - self._opened_at >= self._spec.cooldown_s
        return "half_open" if cooled else "open"

    def acquire(self) -> Permit | None:
        """Return a permit to call the target, or None if it should be skipped."""
        state = self.state
        if state == "open" or (state == "half_open" and self._probing):
            return None
        probe = state == "half_open"
        if probe:
            self._probing = True
        return Permit(self, probe)

    def _record(self, outcome: Outcome, probe: bool) -> None:
        if probe:
            self._probing = False
            if outcome == "success":
                self._opened_at = None
                self._calls.clear()
            elif outcome == "failure":
                self._opened_at = self._clock()
            return
        if outcome == "neutral" or self._opened_at is not None:
            # Calls that began before the breaker opened say nothing about recovery.
            return
        now = self._clock()
        self._calls.append((now, outcome == "failure"))
        while self._calls and self._calls[0][0] < now - self._spec.window_s:
            self._calls.popleft()
        failures = sum(failed for _, failed in self._calls)
        if len(self._calls) >= self._spec.min_calls and failures >= self._spec.failure_rate * len(
            self._calls
        ):
            self._opened_at = now


class Permit:
    """Must be closed exactly once with an outcome, or a half-open breaker stays stuck."""

    __slots__ = ("_breaker", "_closed", "_probe")

    def __init__(self, breaker: Breaker, probe: bool) -> None:
        self._breaker = breaker
        self._probe = probe
        self._closed = False

    def close(self, outcome: Outcome) -> None:
        if not self._closed:
            self._closed = True
            self._breaker._record(outcome, self._probe)
