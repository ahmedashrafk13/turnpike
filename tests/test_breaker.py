from __future__ import annotations

import pytest

from turnpike.breaker import Breaker, Outcome
from turnpike.config import BreakerSpec

SPEC = BreakerSpec(
    window_s=30, min_calls=4, failure_rate=0.5, consecutive_failures=6, cooldown_s=10
)


class Clock:
    now = 100.0

    def __call__(self) -> float:
        return self.now


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def breaker(clock: Clock) -> Breaker:
    return Breaker(SPEC, clock)


def call(breaker: Breaker, outcome: Outcome) -> None:
    permit = breaker.acquire()
    assert permit is not None
    permit.close(outcome)


def state(breaker: Breaker) -> str:
    return breaker.state


def trip(breaker: Breaker) -> None:
    for _ in range(4):
        call(breaker, "failure")
    assert state(breaker) == "open"


def test_opens_on_the_failure_rate_and_not_before_enough_calls(breaker: Breaker) -> None:
    for outcome in ("failure", "failure", "success"):
        call(breaker, outcome)
    assert state(breaker) == "closed"
    call(breaker, "success")
    assert state(breaker) == "open"
    assert breaker.acquire() is None


def test_a_dead_provider_is_noticed_however_long_it_was_healthy(breaker: Breaker) -> None:
    for _ in range(1000):
        call(breaker, "success")
    for _ in range(5):
        call(breaker, "failure")
    assert state(breaker) == "closed"
    call(breaker, "failure")
    assert state(breaker) == "open"


def test_a_success_ends_the_run_of_failures(breaker: Breaker) -> None:
    for _ in range(100):
        call(breaker, "success")
    for outcome in ("failure",) * 5 + ("success",) + ("failure",) * 5:
        call(breaker, outcome)
    assert state(breaker) == "closed"


def test_old_failures_leave_the_window(breaker: Breaker, clock: Clock) -> None:
    for _ in range(3):
        call(breaker, "failure")
    clock.now += 31
    call(breaker, "failure")
    assert state(breaker) == "closed"


def test_half_open_lets_one_probe_through(breaker: Breaker, clock: Clock) -> None:
    trip(breaker)
    clock.now += 10
    probe = breaker.acquire()
    assert probe is not None
    assert breaker.acquire() is None
    probe.close("success")
    assert state(breaker) == "closed"
    # Failures from before the outage must not count towards opening it again.
    call(breaker, "failure")
    assert state(breaker) == "closed"


def test_a_failed_probe_starts_a_new_cooldown(breaker: Breaker, clock: Clock) -> None:
    trip(breaker)
    clock.now += 10
    call(breaker, "failure")
    clock.now += 9.9
    assert breaker.acquire() is None
    clock.now += 0.2
    assert breaker.acquire() is not None


def test_an_abandoned_probe_frees_its_slot(breaker: Breaker, clock: Clock) -> None:
    trip(breaker)
    clock.now += 10
    call(breaker, "neutral")  # for example, the client hung up
    assert breaker.acquire() is not None


def test_late_results_do_not_close_or_extend_an_open_breaker(
    breaker: Breaker, clock: Clock
) -> None:
    slow = breaker.acquire()
    assert slow is not None
    trip(breaker)
    clock.now += 9
    slow.close("failure")
    clock.now += 1
    assert state(breaker) == "half_open"


def test_a_permit_counts_once(breaker: Breaker) -> None:
    permits = [breaker.acquire() for _ in range(3)]
    for permit in permits:
        assert permit is not None
        permit.close("failure")
        permit.close("failure")
    assert state(breaker) == "closed"
