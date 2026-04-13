"""Topic names and routing from event_type."""

from __future__ import annotations

DEFAULT_TOPIC = "events.general"
DLQ_TOPIC = "events.dlq"
PROCESSED_TOPIC = "events.processed"
NOTIFICATION_TOPIC = "events.notifications"

# Route by event_type prefix / known types
EVENT_TYPE_TO_TOPIC: dict[str, str] = {
    "TASK_CREATED": "events.tasks",
    "TASK_UPDATED": "events.tasks",
    "TASK_COMPLETED": "events.tasks",
    "TASK_FAILED": "events.tasks",
    "USER_LOGIN": "events.analytics",
    "USER_ACTION": "events.analytics",
    "NOTIFICATION_REQUEST": "events.notifications",
}


def topic_for_event_type(event_type: str) -> str:
    if event_type in EVENT_TYPE_TO_TOPIC:
        return EVENT_TYPE_TO_TOPIC[event_type]
    if event_type.startswith("TASK_"):
        return "events.tasks"
    if event_type.startswith("USER_"):
        return "events.analytics"
    return DEFAULT_TOPIC


def all_routed_topics() -> list[str]:
    return sorted(set(EVENT_TYPE_TO_TOPIC.values()) | {DEFAULT_TOPIC, NOTIFICATION_TOPIC})
