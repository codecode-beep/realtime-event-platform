from __future__ import annotations

import asyncio
from collections import deque
from datetime import datetime, timezone
from typing import Any

from shared.schemas.base_event import DLQRecord

_MAX = 500
_store: DLQStore | None = None


class DLQStore:
    """In-memory DLQ view populated by the API gateway from the DLQ Kafka topic."""

    def __init__(self, maxlen: int = _MAX) -> None:
        self._items: deque[DLQRecord] = deque(maxlen=maxlen)
        self._lock = asyncio.Lock()

    async def add(
        self,
        *,
        event_id: str | None,
        original_topic: str,
        error: str,
        raw_message: str,
        retry_count: int = 0,
    ) -> None:
        rec = DLQRecord(
            event_id=event_id,
            original_topic=original_topic,
            error=error,
            raw_message=raw_message,
            failed_at=datetime.now(timezone.utc),
            retry_count=retry_count,
        )
        async with self._lock:
            self._items.appendleft(rec)

    async def list_items(self, limit: int = 100) -> list[DLQRecord]:
        async with self._lock:
            return list(self._items)[:limit]

    async def pop_for_retry(self, index: int) -> DLQRecord | None:
        async with self._lock:
            items = list(self._items)
            if index < 0 or index >= len(items):
                return None
            # deque is newest-first; map index to position
            target = items[index]
            self._items = deque(
                [x for i, x in enumerate(items) if i != index],
                maxlen=self._items.maxlen,
            )
            return target


def get_dlq_store() -> DLQStore:
    global _store
    if _store is None:
        _store = DLQStore()
    return _store


def dlq_record_to_api_dict(rec: DLQRecord) -> dict[str, Any]:
    return {
        "event_id": rec.event_id,
        "original_topic": rec.original_topic,
        "error": rec.error,
        "raw_message": rec.raw_message,
        "failed_at": rec.failed_at.isoformat(),
        "retry_count": rec.retry_count,
    }
