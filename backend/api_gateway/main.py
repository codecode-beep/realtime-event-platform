from __future__ import annotations

import asyncio
import json
import os
import sys
from contextlib import asynccontextmanager
from pathlib import Path

from aiokafka import AIOKafkaConsumer
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from prometheus_client import Counter, REGISTRY

# Ensure `backend` is on sys.path when running from repo root or this package
_BACKEND_ROOT = Path(__file__).resolve().parents[1]
if str(_BACKEND_ROOT) not in sys.path:
    sys.path.insert(0, str(_BACKEND_ROOT))

from api_gateway.config import get_settings
from api_gateway.routes import events, health, metrics
from shared.kafka import topics as topic_config
from shared.kafka.producer import KafkaEventProducer
from shared.schemas.base_event import ProcessedEventRecord
from shared.stores.dlq_store import get_dlq_store
from shared.stores.recent_store import get_recent_store
from shared.utils.logger import get_logger, log_event

logger = get_logger(__name__)


def _ingested_counter() -> Counter:
    for coll, names in REGISTRY._collector_to_names.items():
        if "events_ingested_total" in names:
            return coll  # type: ignore[return-value]
    return Counter(
        "events_ingested_total",
        "Total events accepted and published by the API gateway",
        registry=REGISTRY,
    )


async def _consume_dlq(bootstrap: str) -> None:
    consumer = AIOKafkaConsumer(
        topic_config.DLQ_TOPIC,
        bootstrap_servers=bootstrap,
        group_id="api-gateway-dlq-view",
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )
    await consumer.start()
    try:
        async for msg in consumer:
            v = msg.value or {}
            original = v.get("original", v)
            raw = json.dumps(original, default=str)
            await get_dlq_store().add(
                event_id=v.get("event_id"),
                original_topic=str(v.get("original_topic", "")),
                error=str(v.get("error", "")),
                raw_message=raw,
            )
            await consumer.commit()
    except asyncio.CancelledError:
        raise
    finally:
        await consumer.stop()


async def _consume_processed(bootstrap: str) -> None:
    consumer = AIOKafkaConsumer(
        topic_config.PROCESSED_TOPIC,
        bootstrap_servers=bootstrap,
        group_id="api-gateway-recent-events",
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )
    await consumer.start()
    try:
        async for msg in consumer:
            try:
                rec = ProcessedEventRecord.model_validate(msg.value)
                await get_recent_store().add(rec)
            except Exception as e:  # noqa: BLE001
                log_event(logger, "processed_parse_failed", status="failed", error=str(e))
            await consumer.commit()
    except asyncio.CancelledError:
        raise
    finally:
        await consumer.stop()


async def _consume_dlq_resilient(bootstrap: str) -> None:
    delay = 1.0
    while True:
        try:
            await _consume_dlq(bootstrap)
            delay = 1.0
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001
            log_event(logger, "dlq_tail_backoff", status="retry", error=str(e))
            await asyncio.sleep(delay)
            delay = min(delay * 2, 30.0)


async def _consume_processed_resilient(bootstrap: str) -> None:
    delay = 1.0
    while True:
        try:
            await _consume_processed(bootstrap)
            delay = 1.0
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001
            log_event(logger, "processed_tail_backoff", status="retry", error=str(e))
            await asyncio.sleep(delay)
            delay = min(delay * 2, 30.0)


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = get_settings()
    if settings.redis_url:
        os.environ.setdefault("REDIS_URL", settings.redis_url)

    app.state.events_ingested_counter = _ingested_counter()
    app.state.service_name = settings.service_name

    producer = KafkaEventProducer(settings.kafka_bootstrap_servers)
    try:
        await producer.start()
        app.state.producer = producer
        app.state.producer_started = True
    except Exception as e:  # noqa: BLE001
        log_event(logger, "kafka_producer_start_failed", status="degraded", error=str(e))
        app.state.producer = None
        app.state.producer_started = False
        await producer.stop()

    tasks = [
        asyncio.create_task(_consume_dlq_resilient(settings.kafka_bootstrap_servers)),
        asyncio.create_task(_consume_processed_resilient(settings.kafka_bootstrap_servers)),
    ]
    app.state.bg_tasks = tasks

    log_event(logger, "api_started", status="ok")
    try:
        yield
    finally:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if app.state.producer is not None:
            await app.state.producer.stop()
        app.state.producer_started = False
        log_event(logger, "api_stopped", status="ok")


def create_app() -> FastAPI:
    app = FastAPI(title="Event Platform API", lifespan=lifespan)
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )
    app.include_router(health.router)
    app.include_router(metrics.router)
    app.include_router(events.router)
    return app


app = create_app()
