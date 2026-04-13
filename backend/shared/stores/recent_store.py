from __future__ import annotations

import asyncio
from collections import deque
from datetime import datetime
from typing import Any

from shared.schemas.base_event import ProcessedEventRecord

_MAX = 200
_store: RecentEventStore | None = None


class RecentEventStore:
    """Recent processed events as observed on the `events.processed` topic."""

    def __init__(self, maxlen: int = _MAX) -> None:
        self._items: deque[ProcessedEventRecord] = deque(maxlen=maxlen)
        self._lock = asyncio.Lock()

    async def add(self, record: ProcessedEventRecord) -> None:
        async with self._lock:
            self._items.appendleft(record)

    async def list_recent(self, limit: int = 50) -> list[ProcessedEventRecord]:
        async with self._lock:
            return list(self._items)[:limit]


def get_recent_store() -> RecentEventStore:
    global _store
    if _store is None:
        _store = RecentEventStore()
    return _store


def record_to_api_dict(rec: ProcessedEventRecord) -> dict[str, Any]:
    return {
        "event_id": rec.event_id,
        "event_type": rec.event_type,
        "user_id": rec.user_id,
        "status": rec.status,
        "timestamp": rec.timestamp.isoformat(),
        "detail": rec.detail,
    }
