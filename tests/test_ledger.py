from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import UTC, datetime
from typing import Any

import pytest
from hypothesis import HealthCheck, settings
from hypothesis import strategies as st
from hypothesis.stateful import (
    Bundle,
    RuleBasedStateMachine,
    consumes,
    initialize,
    invariant,
    multiple,
    rule,
)
from redis.asyncio import Redis

from tests.conftest import fresh_redis
from turnpike.ledger import Ledger, LedgerState, Reservation, Team, hash_key
from turnpike.pricing import usd_to_nano

LEASE_MS = 60_000


class Clock:
    def __init__(self) -> None:
        self.ms = 1_700_000_000_000

    def __call__(self) -> int:
        return self.ms


def make_ledger(redis: Redis, clock: Clock) -> Ledger:
    return Ledger(redis, LEASE_MS / 1000, now_ms=clock)


TEAM = Team("acme", rpm=60, tpm=6_000, budget_usd=1.0)


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
async def ledger(redis: Redis, clock: Clock) -> Ledger:
    ledger = make_ledger(redis, clock)
    await ledger.put_team(TEAM)
    return ledger


async def test_keys_are_stored_hashed_and_can_be_revoked(ledger: Ledger, redis: Redis) -> None:
    key_id, key = await ledger.create_key("acme")
    stored = [k.decode() async for k in redis.scan_iter("tp:key:*")]
    assert stored == [f"tp:key:{hash_key(key)}"]
    assert key not in stored[0]
    principal = await ledger.authenticate(key)
    assert principal is not None
    assert principal.team == TEAM
    assert await ledger.authenticate(key + "x") is None
    assert await ledger.revoke_key(key_id) == 1
    assert await ledger.authenticate(key) is None


async def test_revoking_needs_a_full_id(ledger: Ledger) -> None:
    _, key = await ledger.create_key("acme")
    for bad in ("", "*", "a*", "************"):
        with pytest.raises(ValueError, match="key id"):
            await ledger.revoke_key(bad)
    assert await ledger.authenticate(key) is not None


async def test_request_bucket_refills_at_the_configured_rate(ledger: Ledger, clock: Clock) -> None:
    verdicts = [(await ledger.admit(TEAM, 0, 1)).verdict for _ in range(61)]
    assert verdicts == ["ok"] * 60 + ["requests"]
    denied = await ledger.admit(TEAM, 0, 1)
    assert denied.retry_after_s == pytest.approx(1.0, abs=0.01)
    clock.ms += 1_000
    assert (await ledger.admit(TEAM, 0, 1)).verdict == "ok"
    assert (await ledger.admit(TEAM, 0, 1)).verdict == "requests"


async def test_unused_tokens_go_back_and_overuse_is_paid_later(
    ledger: Ledger, clock: Clock
) -> None:
    first = await ledger.admit(TEAM, 0, 6_000)
    assert first.reservation is not None
    assert (await ledger.admit(TEAM, 0, 1)).verdict == "tokens"
    await ledger.settle(first.reservation, 0, 1_000)
    second = await ledger.admit(TEAM, 0, 5_000)
    assert second.reservation is not None
    await ledger.settle(second.reservation, 0, 5_600)  # 600 more than were taken
    clock.ms += 6_000  # refills exactly the 600 that are owed
    assert (await ledger.admit(TEAM, 0, 1)).verdict == "tokens"
    clock.ms += 1_000
    assert (await ledger.admit(TEAM, 0, 1)).verdict == "ok"


async def test_a_rejected_request_takes_nothing(ledger: Ledger) -> None:
    before = await ledger.admit(TEAM, 0, 0)
    assert (await ledger.admit(TEAM, usd_to_nano(2), 10)).verdict == "budget"
    assert (await ledger.admit(TEAM, 0, 6_001)).verdict == "too_large"
    after = await ledger.admit(TEAM, 0, 0)
    assert after.requests_left == before.requests_left - 1
    assert after.tokens_left == before.tokens_left


async def test_budget_held_by_others_is_told_apart_from_budget_spent(ledger: Ledger) -> None:
    half = usd_to_nano(0.6)
    first = await ledger.admit(TEAM, half, 0)
    assert first.reservation is not None
    held = await ledger.admit(TEAM, half, 0)
    assert (held.verdict, held.retry_after_s) == ("budget_held", 1.0)
    await ledger.settle(first.reservation, half, 0)
    assert (await ledger.admit(TEAM, half, 0)).verdict == "budget"


async def test_expired_lease_charges_the_whole_hold(ledger: Ledger, clock: Clock) -> None:
    dead = await ledger.admit(TEAM, 700, 0)
    assert dead.reservation is not None
    clock.ms += LEASE_MS + 1
    await ledger.admit(TEAM, 0, 0)
    assert await ledger.state(TEAM) == LedgerState(spent=700, reserved=0, expired=700, open_holds=1)
    # A gateway that was only slow comes back. The money is already accounted for.
    assert await ledger.settle(dead.reservation, 100, 0) is False
    assert await ledger.extend(dead.reservation, 100) is False
    assert (await ledger.state(TEAM)).spent == 700


async def test_resent_commands_have_no_second_effect(
    ledger: Ledger, monkeypatch: pytest.MonkeyPatch
) -> None:
    class FixedId:
        hex = "same"

    monkeypatch.setattr("turnpike.ledger.uuid.uuid4", FixedId)
    first = await ledger.admit(TEAM, 500, 10)
    again = await ledger.admit(TEAM, 500, 10)
    assert again.verdict == "ok"
    assert (await ledger.state(TEAM)).reserved == 500
    assert first.reservation is not None
    assert await ledger.settle(first.reservation, 200, 10) is True
    assert await ledger.settle(first.reservation, 200, 10) is False
    assert await ledger.state(TEAM) == LedgerState(200, 0, 0, 0)


async def test_a_new_period_starts_with_a_full_budget(redis: Redis, clock: Clock) -> None:
    day = datetime(2026, 1, 31, 23, 59, tzinfo=UTC)
    ledger = Ledger(redis, 60, now_ms=clock, today=lambda: day)
    team = replace(TEAM, period="month")
    await ledger.put_team(team)
    old = await ledger.admit(team, usd_to_nano(1), 0)
    assert (await ledger.admit(team, 1, 0)).verdict == "budget_held"
    day = datetime(2026, 2, 1, tzinfo=UTC)
    assert (await ledger.admit(team, usd_to_nano(1), 0)).verdict == "ok"
    # A request that spans midnight is charged to the period it was admitted in.
    assert old.reservation is not None
    await ledger.settle(old.reservation, 123, 0)
    assert (await ledger.state(team)).spent == 0


async def test_concurrent_admissions_never_pass_the_budget(ledger: Ledger) -> None:
    team = replace(TEAM, rpm=10_000, tpm=10_000)
    await ledger.put_team(team)
    hold = usd_to_nano(0.03)
    results = await asyncio.gather(*(ledger.admit(team, hold, 1) for _ in range(200)))
    assert sum(r.verdict == "ok" for r in results) == 33
    assert (await ledger.state(team)).reserved == 33 * hold


class LedgerMachine(RuleBasedStateMachine):
    """Random interleavings of everything a fleet of gateways does, checked against a model."""

    open = Bundle("open")

    @initialize()
    def start(self) -> None:
        self.loop = asyncio.new_event_loop()
        self.redis = self.run(fresh_redis())
        self.clock = Clock()
        self.ledger = make_ledger(self.redis, self.clock)
        self.team = Team("acme", rpm=1_000_000, tpm=1_000_000, budget_usd=0.00001)  # 10_000 nano
        self.run(self.ledger.put_team(self.team))
        self.holds: dict[str, tuple[int, int]] = {}
        self.spent = 0

    def run(self, work: Any) -> Any:
        return self.loop.run_until_complete(work)

    def teardown(self) -> None:
        if hasattr(self, "loop"):
            self.run(self.redis.aclose())
            self.loop.close()

    @rule(target=open, hold=st.integers(0, 6_000), tokens=st.integers(0, 5_000))
    def admit(self, hold: int, tokens: int) -> Any:
        for key, (amount, expires) in list(self.holds.items()):
            if expires <= self.clock.ms:
                self.spent += amount
                del self.holds[key]
        reserved = sum(amount for amount, _ in self.holds.values())
        result = self.run(self.ledger.admit(self.team, hold, tokens))
        if result.verdict == "tokens":
            return multiple()
        assert (result.verdict == "ok") == (self.spent + reserved + hold <= 10_000)
        if result.reservation is None:
            return multiple()
        self.holds[result.reservation.id] = (hold, self.clock.ms + LEASE_MS)
        return result.reservation

    @rule(reservation=open, extra=st.integers(0, 3_000))
    def extend(self, reservation: Reservation, extra: int) -> None:
        reserved = sum(amount for amount, _ in self.holds.values())
        granted = self.run(self.ledger.extend(reservation, extra))
        known = reservation.id in self.holds
        assert granted == (known and self.spent + reserved + extra <= 10_000)
        if granted:
            amount, expires = self.holds[reservation.id]
            self.holds[reservation.id] = (amount + extra, expires)

    @rule(reservation=consumes(open), share=st.floats(0, 1), used=st.integers(0, 9_000))
    def settle(self, reservation: Reservation, share: float, used: int) -> None:
        amount, _ = self.holds.pop(reservation.id, (None, 0))
        cost = int((amount or 0) * share)
        assert self.run(self.ledger.settle(reservation, cost, used)) == (amount is not None)
        self.spent += cost

    @rule(ms=st.integers(0, LEASE_MS))
    def wait(self, ms: int) -> None:
        self.clock.ms += ms

    @invariant()
    def books_balance(self) -> None:
        if not hasattr(self, "holds"):
            return
        state = self.run(self.ledger.state(self.team))
        reserved = sum(amount for amount, _ in self.holds.values())
        assert (state.spent, state.reserved) == (self.spent, reserved)
        assert state.open_holds == len(self.holds)
        assert state.spent + state.reserved <= 10_000


LedgerMachine.TestCase.settings = settings(
    max_examples=60,
    stateful_step_count=30,
    deadline=None,
    suppress_health_check=[HealthCheck.too_slow],
)
TestLedgerMachine = LedgerMachine.TestCase
