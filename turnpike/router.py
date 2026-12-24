"""Chooses targets for one request: fallback, retries with jitter, breakers and hedging.

Everything here happens before the client has received a byte. Once a target has produced a
response or the first chunk of a stream, the request is committed to it and never switches.
"""

from __future__ import annotations

import asyncio
import random
from collections.abc import Awaitable, Callable, Iterator
from contextlib import AbstractContextManager
from dataclasses import dataclass
from typing import Generic, Protocol, TypeVar

from turnpike.breaker import Breaker
from turnpike.upstream import AttemptError, Target

R = TypeVar("R")


class Funds(Protocol):
    """Pays for attempts. One hold covers one attempt whose cost will become known."""

    async def cover(self, target: Target) -> bool:
        """Set aside the most this attempt can cost. False if the budget has no room."""

    def forfeit(self, target: Target) -> None:
        """The attempt was abandoned after it reached the provider. Charge its full bound."""

    def refund(self, target: Target) -> None:
        """The attempt is known to have cost nothing."""


class AttemptObserver(Protocol):
    def attempt(self, target: Target, number: int) -> AbstractContextManager[None]: ...


@dataclass(frozen=True, slots=True)
class Won(Generic[R]):
    target: Target
    result: R
    attempts: int
    hedged: bool


class NoTargetAvailable(Exception):
    def __init__(self, last_error: AttemptError | None, *, over_budget: bool) -> None:
        super().__init__(str(last_error) if last_error else "every circuit breaker is open")
        self.last_error = last_error
        self.over_budget = over_budget


@dataclass(frozen=True, slots=True)
class Policy:
    rounds: int
    hedge_after_s: float | None
    backoff_base_s: float
    backoff_max_s: float


class Route(Generic[R]):
    """The state of one request while it looks for a target. Used once."""

    def __init__(
        self,
        targets: list[Target],
        breakers: dict[str, Breaker],
        policy: Policy,
        funds: Funds,
        observer: AttemptObserver,
        call: Callable[[Target], Awaitable[R]],
        discard: Callable[[R], None],
    ) -> None:
        self._breakers = breakers
        self._policy = policy
        self._funds = funds
        self._observer = observer
        self._call = call
        self._discard = discard
        # Every target gets a turn before any gets a second one: trying another provider costs
        # nothing extra in latency, while retrying the same one needs a pause to be useful.
        self._plan: Iterator[tuple[int, Target]] = iter(
            [(turn, target) for turn in range(policy.rounds) for target in targets]
        )
        self._attempts = 0
        self._last_error: AttemptError | None = None
        self._over_budget = False
        self._hedging = False

    async def run(self) -> Won[R]:
        lanes = {asyncio.create_task(self._lane())}
        try:
            if self._policy.hedge_after_s is not None:
                done, _ = await asyncio.wait(lanes, timeout=self._policy.hedge_after_s)
                if not done:
                    self._hedging = True
                    lanes.add(asyncio.create_task(self._lane()))
            pending = set(lanes)
            while pending:
                done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
                for lane in done:
                    if (won := lane.result()) is not None:
                        lanes.discard(lane)
                        return won
            raise NoTargetAvailable(self._last_error, over_budget=self._over_budget)
        finally:
            await self._stop(lanes)

    async def _stop(self, lanes: set[asyncio.Task[Won[R] | None]]) -> None:
        for lane in lanes:
            lane.cancel()
        for outcome in await asyncio.gather(*lanes, return_exceptions=True):
            # Both lanes can win in the same loop iteration. The second result is paid for but
            # unused, so it is closed and charged like any other abandoned attempt.
            if isinstance(outcome, Won):
                self._funds.forfeit(outcome.target)
                self._discard(outcome.result)

    async def _lane(self) -> Won[R] | None:
        for turn, target in self._plan:
            breaker = self._breakers[target.label]
            if breaker.state == "open":
                continue
            if turn:
                await asyncio.sleep(self._jitter(turn))
            permit = breaker.acquire()
            if permit is None:
                continue
            try:
                if not await self._funds.cover(target):
                    self._over_budget = True
                    return None
                self._attempts += 1
                number = self._attempts
                try:
                    with self._observer.attempt(target, number):
                        result = await self._call(target)
                except AttemptError as exc:
                    (self._funds.forfeit if exc.billed else self._funds.refund)(target)
                    permit.close("failure" if exc.fallback else "success")
                    if not exc.fallback:
                        raise
                    self._last_error = exc
                    continue
                except asyncio.CancelledError:
                    self._funds.forfeit(target)
                    # Losing to a hedge means this target was slower than the hedge delay. Without
                    # counting that, hedging would hide a hanging provider from its breaker.
                    if self._hedging and number == 1:
                        permit.close("failure")
                    raise
                permit.close("success")
                return Won(target, result, number, self._hedging)
            finally:
                permit.close("neutral")
        return None

    def _jitter(self, turn: int) -> float:
        ceiling = min(self._policy.backoff_max_s, self._policy.backoff_base_s * 2 ** (turn - 1))
        return random.uniform(0, ceiling)
