from __future__ import annotations

from datetime import datetime, timezone

from shared.kafka.producer import KafkaEventProducer
from shared.schemas.base_event import BaseEvent, IngestEventRequest, IngestEventResponse
from shared.utils.id_generator import new_event_id
from shared.utils.logger import get_logger, log_event

logger = get_logger(__name__)


async def ingest_event(
    producer: KafkaEventProducer,
    body: IngestEventRequest,
    *,
    correlation_id: str | None = None,
) -> IngestEventResponse:
    eid = new_event_id()
    event = BaseEvent(
        event_id=eid,
        event_type=body.event_type,
        user_id=body.user_id,
        payload=body.payload,
        timestamp=datetime.now(timezone.utc),
        version="1.0",
    )
    await producer.publish_event(event, correlation_id=correlation_id)
    log_event(
        logger,
        "event_queued",
        event_id=str(eid),
        status="queued",
    )
    return IngestEventResponse(event_id=eid, status="queued")
