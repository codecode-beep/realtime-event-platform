from __future__ import annotations

import asyncio
import json
import time
from collections.abc import Awaitable, Callable
from typing import Any

from aiokafka import AIOKafkaConsumer
from aiokafka.errors import KafkaError

from shared.kafka import topics as topic_config
from shared.metrics_shared import incr_failed
from shared.utils.logger import get_logger, log_event

logger = get_logger(__name__)

MessageHandler = Callable[[dict[str, Any], dict[str, Any]], Awaitable[None]]


async def run_consumer_group(
    *,
    bootstrap_servers: str,
    group_id: str,
    topics: list[str],
    handler: MessageHandler,
    auto_offset_reset: str = "earliest",
) -> None:
    consumer = AIOKafkaConsumer(
        *topics,
        bootstrap_servers=bootstrap_servers,
        group_id=group_id,
        enable_auto_commit=False,
        auto_offset_reset=auto_offset_reset,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )
    await consumer.start()
    log_event(logger, "consumer_started", status="ok")
    try:
        async for msg in consumer:
            start = time.perf_counter()
            value = msg.value
            if not isinstance(value, dict):
                value = {}
            headers = {k: (v.decode("utf-8") if isinstance(v, bytes) else v) for k, v in (msg.headers or [])}
            ctx = {
                **headers,
                "_kafka_topic": msg.topic,
                "_kafka_partition": msg.partition,
                "_kafka_offset": msg.offset,
            }
            try:
                await handler(value, ctx)
                await consumer.commit()
            except Exception as e:  # noqa: BLE001 — surface to DLQ
                log_event(
                    logger,
                    "consumer_handler_failed",
                    event_id=str(value.get("event", {}).get("event_id", "")),
                    status="failed",
                    error=str(e),
                )
                await _send_to_dlq(bootstrap_servers, msg.topic, value, str(e))
                await consumer.commit()
    except asyncio.CancelledError:
        raise
    except KafkaError as e:
        log_event(logger, "consumer_kafka_error", status="failed", error=str(e))
        raise
    finally:
        await consumer.stop()
        log_event(logger, "consumer_stopped", status="ok")


async def _send_to_dlq(bootstrap_servers: str, original_topic: str, value: dict[str, Any], error: str) -> None:
    from aiokafka import AIOKafkaProducer

    producer = AIOKafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
    )
    await producer.start()
    try:
        event_id = None
        ev = value.get("event")
        if isinstance(ev, dict):
            event_id = ev.get("event_id")
        dlq_body = {
            "original_topic": original_topic,
            "error": error,
            "original": value,
            "event_id": event_id,
        }
        await producer.send_and_wait(topic_config.DLQ_TOPIC, dlq_body)
        await incr_failed()
    finally:
        await producer.stop()
