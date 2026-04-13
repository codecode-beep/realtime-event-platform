from __future__ import annotations

from fastapi import APIRouter, Response

from shared.metrics_shared import event_type_counts, snapshot

router = APIRouter(tags=["metrics"])

# Lazy import to avoid registry side effects on import order
def _lines() -> list[str]:
    from prometheus_client import REGISTRY, generate_latest

    return [generate_latest(REGISTRY).decode("utf-8")]


@router.get("/metrics")
async def prometheus_metrics() -> Response:
    snap = await snapshot()
    types = await event_type_counts()
    type_lines = []
    if types:
        type_lines.append("# HELP events_by_type_total Events observed by analytics consumer")
        type_lines.append("# TYPE events_by_type_total counter")
        for k in sorted(types.keys()):
            # Prometheus exposition: escape quotes in label values
            label = str(k).replace("\\", "\\\\").replace('"', '\\"')
            type_lines.append(f'events_by_type_total{{event_type="{label}"}} {types[k]}')
        type_lines.append("")
    extra = "\n".join(
        [
            "# HELP events_processed_total Total events successfully processed by consumers",
            "# TYPE events_processed_total counter",
            f"events_processed_total {int(snap['events_processed_total'])}",
            "# HELP events_failed_total Total consumer failures (DLQ handoff)",
            "# TYPE events_failed_total counter",
            f"events_failed_total {int(snap['events_failed_total'])}",
            "# HELP processing_latency_ms_avg Average processing latency in milliseconds",
            "# TYPE processing_latency_ms_avg gauge",
            f"processing_latency_ms_avg {snap['processing_latency_ms_avg']:.6f}",
            "# HELP processing_latency_ms_p50 Processing latency p50 (ms)",
            "# TYPE processing_latency_ms_p50 gauge",
            f"processing_latency_ms_p50 {snap['processing_latency_ms_p50']:.6f}",
            "# HELP processing_latency_ms_p95 Processing latency p95 (ms)",
            "# TYPE processing_latency_ms_p95 gauge",
            f"processing_latency_ms_p95 {snap['processing_latency_ms_p95']:.6f}",
            "",
        ]
    )
    body = "\n".join(_lines()) + "\n" + "\n".join(type_lines) + extra
    return Response(content=body, media_type="text/plain; version=0.0.4; charset=utf-8")
