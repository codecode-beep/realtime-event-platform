from __future__ import annotations

from datetime import datetime, timezone
from typing import Any
from uuid import UUID

from pydantic import BaseModel, Field, field_validator


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


class BaseEvent(BaseModel):
    """Canonical event shape after enrichment at the API gateway."""

    event_id: UUID
    event_type: str = Field(..., min_length=1, max_length=128)
    user_id: str = Field(..., min_length=1, max_length=256)
    payload: dict[str, Any] = Field(default_factory=dict)
    timestamp: datetime
    version: str = Field(default="1.0", min_length=1, max_length=32)

    model_config = {"extra": "allow"}

    @field_validator("timestamp", mode="before")
    @classmethod
    def ensure_tz(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v


class EventEnvelope(BaseModel):
    """Wire format published to Kafka (JSON)."""

    event: BaseEvent
    correlation_id: str | None = None


class IngestEventRequest(BaseModel):
    event_type: str = Field(..., min_length=1)
    user_id: str = Field(..., min_length=1)
    payload: dict[str, Any] = Field(default_factory=dict)


class IngestEventResponse(BaseModel):
    event_id: UUID
    status: str = "queued"


class ProcessedEventRecord(BaseModel):
    event_id: str
    event_type: str
    user_id: str
    status: str
    timestamp: datetime
    detail: str | None = None


class DLQRecord(BaseModel):
    event_id: str | None
    original_topic: str
    error: str
    raw_message: str
    failed_at: datetime
    retry_count: int = 0
