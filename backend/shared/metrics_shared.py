"""Distributed-friendly counters (Redis) with in-process fallback."""

from __future__ import annotations

import os
import time
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import redis.asyncio as aioredis

_redis: aioredis.Redis | None = None

KEY_INGESTED = "rt:metrics:events_ingested_total"
KEY_PROCESSED = "rt:metrics:events_processed_total"
KEY_FAILED = "rt:metrics:events_failed_total"
KEY_LATENCY_LIST = "rt:metrics:processing_latency_ms"
KEY_TYPES_HASH = "rt:metrics:event_types"


def _redis_url() -> str | None:
    return os.getenv("REDIS_URL") or None


async def get_redis():
    global _redis
    url = _redis_url()
    if not url:
        return None
    if _redis is None:
        import redis.asyncio as redis

        _redis = redis.from_url(url, decode_responses=True)
    return _redis


class LocalCounters:
    ingested = 0
    processed = 0
    failed = 0
    latencies: list[float] = []


_local = LocalCounters()
_type_counts: dict[str, int] = {}


async def incr_ingested() -> None:
    r = await get_redis()
    if r:
        await r.incr(KEY_INGESTED)
    else:
        _local.ingested += 1


async def incr_processed(latency_ms: float | None = None) -> None:
    r = await get_redis()
    if r:
        await r.incr(KEY_PROCESSED)
        if latency_ms is not None:
            await r.lpush(KEY_LATENCY_LIST, str(latency_ms))
            await r.ltrim(KEY_LATENCY_LIST, 0, 999)
    else:
        _local.processed += 1
        if latency_ms is not None:
            _local.latencies.append(latency_ms)
            _local.latencies = _local.latencies[-1000:]


async def incr_event_type(event_type: str) -> None:
    r = await get_redis()
    if r:
        await r.hincrby(KEY_TYPES_HASH, event_type, 1)
    else:
        _type_counts[event_type] = _type_counts.get(event_type, 0) + 1


async def incr_failed() -> None:
    r = await get_redis()
    if r:
        await r.incr(KEY_FAILED)
    else:
        _local.failed += 1


async def event_type_counts() -> dict[str, int]:
    r = await get_redis()
    if r:
        raw = await r.hgetall(KEY_TYPES_HASH)
        return {k: int(v) for k, v in raw.items()}
    return dict(_type_counts)


async def snapshot() -> dict[str, float]:
    """Return counter totals and simple latency stats."""
    r = await get_redis()
    now = time.time()
    if r:
        ing = int(await r.get(KEY_INGESTED) or 0)
        proc = int(await r.get(KEY_PROCESSED) or 0)
        fail = int(await r.get(KEY_FAILED) or 0)
        raw = await r.lrange(KEY_LATENCY_LIST, 0, 499)
        latencies = [float(x) for x in raw if x]
    else:
        ing = _local.ingested
        proc = _local.processed
        fail = _local.failed
        latencies = list(_local.latencies)
    latencies_sorted = sorted(latencies)
    p50 = latencies_sorted[len(latencies_sorted) // 2] if latencies_sorted else 0.0
    p95 = latencies_sorted[int(len(latencies_sorted) * 0.95)] if len(latencies_sorted) > 1 else p50
    avg = sum(latencies) / len(latencies) if latencies else 0.0
    return {
        "events_ingested_total": float(ing),
        "events_processed_total": float(proc),
        "events_failed_total": float(fail),
        "processing_latency_ms_avg": avg,
        "processing_latency_ms_p50": p50,
        "processing_latency_ms_p95": p95,
        "_ts": now,
    }
