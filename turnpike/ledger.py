"""Teams, virtual keys, rate limits and budgets, all kept in Redis.

Every decision that two gateways could race on is one Lua script, because Redis runs a script
without interleaving anything else.
"""

from __future__ import annotations

import hashlib
import secrets
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from importlib import resources
from typing import Any, Literal, cast, get_args

from redis.asyncio import Redis

from turnpike.pricing import nano_to_usd, usd_to_nano

Period = Literal["day", "month", "total"]
Verdict = Literal["ok", "no_team", "too_large", "requests", "tokens", "budget", "budget_held"]

_PERIOD_FORMAT: dict[str, str] = {"day": "%Y-%m-%d", "month": "%Y-%m", "total": "total"}
_KEY_PREFIX = "tp-"


@dataclass(frozen=True, slots=True)
class Team:
    name: str
    rpm: int
    tpm: int
    budget_usd: float
    period: Period = "month"
    redact: bool = False


@dataclass(frozen=True, slots=True)
class Principal:
    key_id: str
    team: Team


@dataclass(frozen=True, slots=True)
class Reservation:
    id: str
    team: str
    period_key: str
    tokens: int


@dataclass(frozen=True, slots=True)
class Admission:
    verdict: Verdict
    retry_after_s: float
    requests_left: int
    tokens_left: int
    reservation: Reservation | None


@dataclass(frozen=True, slots=True)
class LedgerState:
    spent: int
    reserved: int
    expired: int
    open_holds: int

    def as_usd(self) -> dict[str, float | int]:
        return {
            "spent_usd": nano_to_usd(self.spent),
            "reserved_usd": nano_to_usd(self.reserved),
            "expired_usd": nano_to_usd(self.expired),
            "open_holds": self.open_holds,
        }


def hash_key(key: str) -> str:
    # The key carries 256 random bits, so there is nothing to guess and a slow, salted password
    # hash would add latency to each request without adding protection.
    return hashlib.sha256(key.encode()).hexdigest()


def _script(name: str) -> str:
    return resources.files("turnpike.lua").joinpath(name).read_text(encoding="utf-8")


def _utcnow() -> datetime:
    return datetime.now(UTC)


class Ledger:
    def __init__(
        self,
        redis: Redis,
        lease_s: float,
        *,
        now_ms: Callable[[], int] | None = None,
        today: Callable[[], datetime] = _utcnow,
    ) -> None:
        self._redis = redis
        self._lease_ms = int(lease_s * 1000)
        # Without an override the scripts read the Redis clock, so pods with skewed clocks agree.
        self._now_ms = now_ms or (lambda: 0)
        self._today = today
        self._admit = redis.register_script(_script("admit.lua"))
        self._extend = redis.register_script(_script("extend.lua"))
        self._settle = redis.register_script(_script("settle.lua"))

    # Administration

    async def put_team(self, team: Team) -> None:
        if not team.name or not team.name.replace("-", "").replace("_", "").isalnum():
            raise ValueError("team names may contain letters, digits, '-' and '_'")
        if team.rpm < 1 or team.tpm < 1 or team.budget_usd < 0:
            raise ValueError("rpm and tpm must be at least 1, and the budget cannot be negative")
        await cast(
            Any,
            self._redis.hset(
                f"tp:{{{team.name}}}:policy",
                mapping={
                    "rpm": team.rpm,
                    "tpm": team.tpm,
                    "budget": usd_to_nano(team.budget_usd),
                    "period": team.period,
                    "redact": int(team.redact),
                },
            ),
        )

    async def get_team(self, name: str) -> Team | None:
        raw = await cast(Any, self._redis.hgetall(f"tp:{{{name}}}:policy"))
        if not raw:
            return None
        period = raw[b"period"].decode()
        if period not in get_args(Period):
            raise ValueError(f"team {name} has unknown period {period}")
        return Team(
            name=name,
            rpm=int(raw[b"rpm"]),
            tpm=int(raw[b"tpm"]),
            budget_usd=nano_to_usd(int(raw[b"budget"])),
            period=cast(Period, period),
            redact=raw[b"redact"] == b"1",
        )

    async def create_key(self, team: str) -> tuple[str, str]:
        """Return (key id, key). The key itself is never stored and cannot be shown again."""
        if await self.get_team(team) is None:
            raise ValueError(f"no team named {team}")
        key = _KEY_PREFIX + secrets.token_urlsafe(32)
        digest = hash_key(key)
        await self._redis.set(f"tp:key:{digest}", team)
        return digest[:12], key

    async def revoke_key(self, key_id: str) -> int:
        if len(key_id) < 12 or not key_id.isalnum():
            raise ValueError("expected the 12-character key id")
        found = [k async for k in self._redis.scan_iter(match=f"tp:key:{key_id}*", count=1000)]
        return int(await self._redis.delete(*found)) if found else 0

    async def authenticate(self, key: str) -> Principal | None:
        if not key.startswith(_KEY_PREFIX):
            return None
        digest = hash_key(key)
        team_name = await self._redis.get(f"tp:key:{digest}")
        if team_name is None:
            return None
        team = await self.get_team(cast(bytes, team_name).decode())
        return Principal(digest[:12], team) if team else None

    # The request path

    def _keys(self, team: str, period_key: str) -> dict[str, str]:
        prefix = f"tp:{{{team}}}"
        return {
            "policy": f"{prefix}:policy",
            "bucket": f"{prefix}:bucket",
            "ledger": f"{prefix}:ledger:{period_key}",
            "leases": f"{prefix}:leases:{period_key}",
            "holds": f"{prefix}:holds:{period_key}",
        }

    def _period_key(self, team: Team) -> str:
        return self._today().strftime(_PERIOD_FORMAT[team.period])

    async def admit(self, team: Team, hold: int, tokens: int) -> Admission:
        period_key = self._period_key(team)
        k = self._keys(team.name, period_key)
        reservation = Reservation(uuid.uuid4().hex, team.name, period_key, tokens)
        verdict, retry_ms, requests_left, tokens_left = await self._admit(
            keys=[k["policy"], k["bucket"], k["ledger"], k["leases"], k["holds"]],
            args=[self._now_ms(), self._lease_ms, reservation.id, hold, tokens],
        )
        name = cast(Verdict, verdict.decode())
        return Admission(
            verdict=name,
            retry_after_s=int(retry_ms) / 1000,
            requests_left=int(requests_left),
            tokens_left=int(tokens_left),
            reservation=reservation if name == "ok" else None,
        )

    async def extend(self, reservation: Reservation, extra: int) -> bool:
        k = self._keys(reservation.team, reservation.period_key)
        result = await self._extend(
            keys=[k["policy"], k["ledger"], k["holds"]], args=[reservation.id, extra]
        )
        return int(result) == 1

    async def settle(self, reservation: Reservation, cost: int, tokens_used: int) -> bool:
        k = self._keys(reservation.team, reservation.period_key)
        result = await self._settle(
            keys=[k["bucket"], k["ledger"], k["leases"], k["holds"]],
            args=[reservation.id, cost, reservation.tokens - tokens_used],
        )
        return int(result) == 1

    async def state(self, team: Team) -> LedgerState:
        k = self._keys(team.name, self._period_key(team))
        values = await cast(Any, self._redis.hmget(k["ledger"], ["spent", "reserved", "expired"]))
        spent, reserved, expired = (int(v or 0) for v in values)
        return LedgerState(spent, reserved, expired, await cast(Any, self._redis.hlen(k["holds"])))
