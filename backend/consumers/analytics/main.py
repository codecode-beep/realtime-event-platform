"""
Analytics consumer: aggregates per-type counts and publishes processed events for non-task topics.

Run:
  cd backend && PYTHONPATH=. python -m consumers.analytics.main
"""

from __future__ import annotations

import asyncio
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

_BACKEND = Path(__file__).resolve().parents[2]
if str(_BACKEND) not in sys.path:
    sys.path.insert(0, str(_BACKEND))

from shared.kafka import topics as topic_config
from shared.kafka.consumer import run_consumer_group
from shared.kafka.producer import KafkaEventProducer
from shared.metrics_shared import incr_event_type, incr_processed
from shared.schemas.base_event import EventEnvelope, ProcessedEventRecord
from shared.utils.logger import get_logger, log_event

logger = get_logger(__name__)

_ANALYTICS_TOPICS = [
    "events.tasks",
    "events.general",
    "events.analytics",
    "events.notifications",
]


async def _handle(producer: KafkaEventProducer, value: dict[str, Any], ctx: dict[str, Any]) -> None:
    env = EventEnvelope.model_validate(value)
    await incr_event_type(env.event.event_type)
    topic = str(ctx.get("_kafka_topic", ""))
    if topic == "events.tasks":
        return
    start = time.perf_counter()
    await asyncio.sleep(0.002)
    latency_ms = (time.perf_counter() - start) * 1000
    record = ProcessedEventRecord(
        event_id=str(env.event.event_id),
        event_type=env.event.event_type,
        user_id=env.event.user_id,
        status="processed",
        timestamp=datetime.now(timezone.utc),
        detail="analytics=observed",
    )
    await producer.publish_raw(topic_config.PROCESSED_TOPIC, record.model_dump(mode="json"))
    await incr_processed(latency_ms)
    log_event(logger, "analytics_observed", event_id=str(env.event.event_id), status="processed")


async def main() -> None:
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    producer = KafkaEventProducer(bootstrap)
    await producer.start()

    async def handle(value: dict[str, Any], ctx: dict[str, Any]) -> None:
        await _handle(producer, value, ctx)

    try:
        await run_consumer_group(
            bootstrap_servers=bootstrap,
            group_id="analytics-processor",
            topics=_ANALYTICS_TOPICS,
            handler=handle,
        )
    finally:
        await producer.stop()


if __name__ == "__main__":
    asyncio.run(main())
