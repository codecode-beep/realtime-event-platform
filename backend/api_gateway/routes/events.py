from __future__ import annotations

import json

from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel, Field

from api_gateway.services import event_service
from shared.kafka import topics as topic_config
from shared.kafka.producer import KafkaEventProducer
from shared.schemas.base_event import IngestEventRequest, IngestEventResponse
from shared.stores.dlq_store import dlq_record_to_api_dict, get_dlq_store
from shared.stores.recent_store import get_recent_store, record_to_api_dict
from shared.utils.logger import get_logger, log_event

router = APIRouter(prefix="/events", tags=["events"])
logger = get_logger(__name__)


def _producer(request: Request) -> KafkaEventProducer:
    p = getattr(request.app.state, "producer", None)
    if p is None:
        raise HTTPException(status_code=503, detail="Kafka producer not ready")
    return p


@router.post("", response_model=IngestEventResponse)
async def post_event(request: Request, body: IngestEventRequest) -> IngestEventResponse:
    counter = getattr(request.app.state, "events_ingested_counter", None)
    producer = _producer(request)
    try:
        resp = await event_service.ingest_event(
            producer, body, correlation_id=request.headers.get("x-correlation-id")
        )
    except Exception as e:  # noqa: BLE001
        log_event(logger, "event_ingest_failed", status="failed", error=str(e))
        raise HTTPException(status_code=502, detail=f"Failed to publish event: {e}") from e
    if counter is not None:
        counter.inc()
    return resp


@router.get("/recent")
async def recent_events(limit: int = 50) -> dict:
    lim = max(1, min(limit, 200))
    items = await get_recent_store().list_recent(lim)
    return {"items": [record_to_api_dict(x) for x in items]}


@router.get("/dlq")
async def list_dlq(limit: int = 50) -> dict:
    lim = max(1, min(limit, 200))
    items = await get_dlq_store().list_items(lim)
    return {"items": [dlq_record_to_api_dict(x) for x in items]}


class RetryBody(BaseModel):
    index: int = Field(..., ge=0, description="Index in the DLQ list returned by GET /events/dlq")


@router.post("/dlq/retry")
async def retry_dlq(request: Request, body: RetryBody) -> dict:
    store = get_dlq_store()
    rec = await store.pop_for_retry(body.index)
    if rec is None:
        raise HTTPException(status_code=404, detail="DLQ entry not found")
    producer = _producer(request)
    try:
        original = json.loads(rec.raw_message)
    except json.JSONDecodeError as e:
        await store.add(
            event_id=rec.event_id,
            original_topic=rec.original_topic,
            error=f"invalid_json: {e}",
            raw_message=rec.raw_message,
            retry_count=rec.retry_count + 1,
        )
        raise HTTPException(status_code=400, detail="Stored message is not valid JSON") from e
    if not isinstance(original, dict):
        raise HTTPException(status_code=400, detail="Original message must be a JSON object")
    topic = rec.original_topic or topic_config.DEFAULT_TOPIC
    try:
        await producer.publish_raw(topic, original)
    except Exception as e:  # noqa: BLE001
        await store.add(
            event_id=rec.event_id,
            original_topic=rec.original_topic,
            error=str(e),
            raw_message=rec.raw_message,
            retry_count=rec.retry_count + 1,
        )
        raise HTTPException(status_code=502, detail=f"Retry publish failed: {e}") from e
    log_event(logger, "dlq_retry_published", event_id=rec.event_id, status="queued")
    return {"status": "requeued", "topic": topic}
