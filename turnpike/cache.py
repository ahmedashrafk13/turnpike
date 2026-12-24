"""Response cache. Entries are scoped to a team, so no team can read another team's replies."""

from __future__ import annotations

import asyncio
import hashlib
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal, Protocol, cast

import orjson
from redis.asyncio import Redis

from turnpike.config import CacheSpec, SemanticCacheSpec

if TYPE_CHECKING:
    import numpy as np
    from numpy.typing import NDArray

# These change how a reply is delivered or labelled, not what it says.
_IGNORED = {"stream", "stream_options", "user", "metadata", "store", "safety_identifier"}


class Embedder(Protocol):
    def embed(self, text: str) -> NDArray[np.float32]:
        """Return a unit vector. Runs in a worker thread."""


@dataclass(frozen=True, slots=True)
class Hit:
    kind: Literal["exact", "semantic"]
    completion: dict[str, Any]


def _digest(value: Any) -> str:
    return hashlib.sha256(orjson.dumps(value, option=orjson.OPT_SORT_KEYS)).hexdigest()


def _identity(body: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in body.items() if k not in _IGNORED and v is not None}


class ResponseCache:
    def __init__(self, redis: Redis, embedder: Embedder | None = None) -> None:
        self._redis = redis
        self._embedder = embedder

    async def get(self, team: str, spec: CacheSpec, body: dict[str, Any]) -> Hit | None:
        raw = await self._redis.get(self._entry_key(team, body))
        if raw is not None:
            return Hit("exact", orjson.loads(raw))
        if spec.semantic is None or (question := _question(body)) is None:
            return None
        return await self._nearest(team, spec.semantic, body, question)

    async def put(
        self, team: str, spec: CacheSpec, body: dict[str, Any], completion: dict[str, Any]
    ) -> None:
        entry = self._entry_key(team, body)
        await self._redis.set(entry, orjson.dumps(completion), ex=spec.ttl_s)
        if spec.semantic is None or (question := _question(body)) is None:
            return
        vector = await self._embed(question)
        index = self._index_key(team, body)
        async with self._redis.pipeline(transaction=True) as pipe:
            pipe.lpush(index, entry.encode() + b"|" + vector.tobytes())
            pipe.ltrim(index, 0, spec.semantic.max_entries - 1)
            pipe.expire(index, spec.ttl_s)
            await pipe.execute()

    async def _nearest(
        self, team: str, spec: SemanticCacheSpec, body: dict[str, Any], question: str
    ) -> Hit | None:
        import numpy as np

        rows = await cast(Any, self._redis.lrange(self._index_key(team, body), 0, -1))
        if not rows:
            return None
        vector = await self._embed(question)
        # Bounded by max_entries, so a scan is cheaper to run than a vector index.
        parts = [row.split(b"|", 1) for row in rows]
        matrix = np.frombuffer(b"".join(p[1] for p in parts), dtype=np.float32)
        scores = matrix.reshape(len(parts), -1) @ vector
        best = int(np.argmax(scores))
        if scores[best] < spec.threshold:
            return None
        raw = await self._redis.get(parts[best][0])
        return Hit("semantic", orjson.loads(raw)) if raw is not None else None

    async def _embed(self, text: str) -> NDArray[np.float32]:
        if self._embedder is None:
            raise RuntimeError("a semantic cache is configured but no embedder is loaded")
        return await asyncio.to_thread(self._embedder.embed, text)

    def _entry_key(self, team: str, body: dict[str, Any]) -> str:
        return f"tp:{{{team}}}:cache:{_digest(_identity(body))}"

    def _index_key(self, team: str, body: dict[str, Any]) -> str:
        # Everything except the last question must match exactly: the system prompt, the earlier
        # turns and the parameters.
        context = _identity(body) | {"messages": body["messages"][:-1]}
        return f"tp:{{{team}}}:similar:{_digest(context)}"


def _question(body: dict[str, Any]) -> str | None:
    """The text to compare by meaning, or None if the request is not a plain question."""
    last = body["messages"][-1]
    if body.get("tools") or last.get("role") != "user" or not isinstance(last.get("content"), str):
        return None
    return cast(str, last["content"])


class FastEmbedder:
    """BGE-small through ONNX Runtime. Needs the 'semantic' extra."""

    MODEL = "BAAI/bge-small-en-v1.5"

    def __init__(self) -> None:
        from fastembed import TextEmbedding

        self._model = TextEmbedding(self.MODEL)

    def embed(self, text: str) -> NDArray[np.float32]:
        import numpy as np

        vector = next(iter(self._model.embed([text]))).astype(np.float32)
        return cast("NDArray[np.float32]", vector / np.linalg.norm(vector))
