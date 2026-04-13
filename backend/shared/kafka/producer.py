from __future__ import annotations

import asyncio
import json
import random
from typing import Any

from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError

from shared.schemas.base_event import BaseEvent, EventEnvelope
from shared.kafka import topics as topic_config
from shared.utils.logger import get_logger, log_event

logger = get_logger(__name__)


class KafkaEventProducer:
    """Async Kafka producer with exponential backoff retries."""

    def __init__(self, bootstrap_servers: str) -> None:
        self._bootstrap = bootstrap_servers
        self._producer: AIOKafkaProducer | None = None
        self._lock = asyncio.Lock()

    async def start(self) -> None:
        async with self._lock:
            if self._producer is not None:
                return
            self._producer = AIOKafkaProducer(
                bootstrap_servers=self._bootstrap,
                value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
                compression_type="gzip",
            )
            await self._producer.start()

    async def stop(self) -> None:
        async with self._lock:
            if self._producer is not None:
                await self._producer.stop()
                self._producer = None

    async def publish_event(self, event: BaseEvent, *, correlation_id: str | None = None) -> str:
        topic = topic_config.topic_for_event_type(event.event_type)
        envelope = EventEnvelope(event=event, correlation_id=correlation_id)
        payload: dict[str, Any] = envelope.model_dump(mode="json")
        await self._publish_with_retry(topic, payload, key=str(event.event_id).encode("utf-8"))
        return topic

    async def publish_raw(self, topic: str, value: dict[str, Any], *, key: bytes | None = None) -> None:
        await self._publish_with_retry(topic, value, key=key)

    async def _publish_with_retry(
        self,
        topic: str,
        value: dict[str, Any],
        *,
        key: bytes | None,
        max_attempts: int = 6,
    ) -> None:
        if self._producer is None:
            await self.start()
        assert self._producer is not None

        delay = 0.5
        last_err: Exception | None = None
        for attempt in range(1, max_attempts + 1):
            try:
                await self._producer.send_and_wait(topic, value, key=key)
                return
            except KafkaError as e:
                last_err = e
                log_event(
                    logger,
                    "kafka_publish_retry",
                    event_id=str(value.get("event", {}).get("event_id", "")),
                    status="retry",
                    error=str(e),
                )
                jitter = random.uniform(0, 0.2)
                await asyncio.sleep(delay + jitter)
                delay = min(delay * 2, 10.0)
        assert last_err is not None
        raise last_err
