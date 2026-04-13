from __future__ import annotations

from fastapi import APIRouter, Request

router = APIRouter(tags=["health"])


@router.get("/health")
async def health(request: Request) -> dict:
    producer_ok = getattr(request.app.state, "producer_started", False)
    return {
        "status": "ok" if producer_ok else "degraded",
        "service": getattr(request.app.state, "service_name", "api-gateway"),
        "kafka_producer": "up" if producer_ok else "down",
    }
