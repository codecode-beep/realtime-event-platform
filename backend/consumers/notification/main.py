"""
Notification consumer: simulates outbound notifications (structured logs).

Run:
  cd backend && PYTHONPATH=. python -m consumers.notification.main
"""

from __future__ import annotations

import asyncio
import os
import sys
from pathlib import Path
from typing import Any

_BACKEND = Path(__file__).resolve().parents[2]
if str(_BACKEND) not in sys.path:
    sys.path.insert(0, str(_BACKEND))

from shared.kafka.consumer import run_consumer_group
from shared.schemas.base_event import EventEnvelope
from shared.utils.logger import get_logger, log_event

logger = get_logger(__name__)

_TOPICS = ["events.notifications", "events.tasks"]


async def handle(value: dict[str, Any], ctx: dict[str, Any]) -> None:
    try:
        env = EventEnvelope.model_validate(value)
    except Exception as e:  # noqa: BLE001
        log_event(logger, "notification_skipped_invalid", status="failed", error=str(e))
        return
    topic = str(ctx.get("_kafka_topic", ""))
    log_event(
        logger,
        "notification_simulated",
        event_id=str(env.event.event_id),
        status="sent",
    )


async def main() -> None:
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    await run_consumer_group(
        bootstrap_servers=bootstrap,
        group_id="notification-service",
        topics=_TOPICS,
        handler=handle,
    )


if __name__ == "__main__":
    asyncio.run(main())
