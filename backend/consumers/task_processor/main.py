"""
Task processor consumer: simulates persistence and task state updates.

Run from repo root:
  cd backend && PYTHONPATH=. python -m consumers.task_processor.main
"""

from __future__ import annotations

import asyncio
import os
import random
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
from shared.metrics_shared import incr_processed
from shared.schemas.base_event import EventEnvelope, ProcessedEventRecord
from shared.utils.logger import get_logger, log_event

logger = get_logger(__name__)

_task_store: dict[str, dict[str, Any]] = {}


def _failure_rate() -> float:
    return float(os.getenv("SIMULATE_TASK_FAILURE_RATE", "0"))


async def _handle(producer: KafkaEventProducer, value: dict[str, Any], ctx: dict[str, Any]) -> None:
    if ctx.get("_kafka_topic") != "events.tasks":
        return
    start = time.perf_counter()
    env = EventEnvelope.model_validate(value)
    tid = str(env.event.payload.get("task_id", env.event.event_id))
    if _failure_rate() > 0 and random.random() < _failure_rate():
        raise RuntimeError("simulated_task_processor_failure")
    _task_store[tid] = {
        "task_id": tid,
        "last_event_type": env.event.event_type,
        "user_id": env.event.user_id,
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }
    await asyncio.sleep(0.01)
    latency_ms = (time.perf_counter() - start) * 1000
    record = ProcessedEventRecord(
        event_id=str(env.event.event_id),
        event_type=env.event.event_type,
        user_id=env.event.user_id,
        status="processed",
        timestamp=datetime.now(timezone.utc),
        detail=f"task_state=done task_id={tid}",
    )
    await producer.publish_raw(topic_config.PROCESSED_TOPIC, record.model_dump(mode="json"))
    await incr_processed(latency_ms)
    log_event(logger, "task_processed", event_id=str(env.event.event_id), status="processed")


async def main() -> None:
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    producer = KafkaEventProducer(bootstrap)
    await producer.start()

    async def handle(value: dict[str, Any], ctx: dict[str, Any]) -> None:
        await _handle(producer, value, ctx)

    try:
        await run_consumer_group(
            bootstrap_servers=bootstrap,
            group_id="task-processor",
            topics=["events.tasks"],
            handler=handle,
        )
    finally:
        await producer.stop()


if __name__ == "__main__":
    asyncio.run(main())
