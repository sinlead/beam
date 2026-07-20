"""Builds the dashboard's left-side explanation rail from real telemetry.

Every entry here is derived from actual sanitized telemetry -- local
telemetry.jsonl in local mode, or telemetry received over the sanitized
Pub/Sub telemetry topic in future cloud mode. Nothing here is a
browser-timer simulation.
"""
from __future__ import annotations

from datetime import datetime
from typing import Any

from demo.app.api_models import ExplanationEntry
from demo.pipeline.event_schema import (
    STAGE_AGGREGATE,
    STAGE_FILTER,
    STAGE_METRICS,
    STAGE_PARSE_NORMALIZE,
    STAGE_RECONCILIATION,
    STAGE_SOURCE_READ,
    STAGE_VALIDATE,
)

_STAGE_COPY: dict[str, tuple[str, str, str, str]] = {
    STAGE_SOURCE_READ: (
        "Source batch received",
        "A synthetic event batch entered the source transform.",
        "Source throughput becomes a real, visible Dataflow metric once "
        "this runs on DataflowRunner against a live Pub/Sub subscription.",
        "Pub/Sub source + Beam PCollection.",
    ),
    STAGE_PARSE_NORMALIZE: (
        "Events parsed and normalized",
        "Raw JSON messages were parsed and coerced into typed fields.",
        "Malformed messages are isolated here before they can reach "
        "business logic.",
        "ParDo parsing + schema normalization.",
    ),
    STAGE_VALIDATE: (
        "Validation completed",
        "Events were checked for structural and business-rule validity, "
        "including duplicate synthetic session-day keys.",
        "Bad data is isolated before it can affect aggregate metrics, and "
        "is never forwarded downstream as a raw record.",
        "ParDo validation + aggregate invalid branch.",
    ),
    STAGE_FILTER: (
        "Order filter applied",
        "Synthetic orders were classified as DBT-compatible-eligible or "
        "excluded (cancelled, unsupported return status, non-eligible "
        "user marker).",
        "Only eligible orders contribute to revenue and order_count, "
        "mirroring a realistic reporting eligibility contract.",
        "ParDo filtering + custom Beam counters.",
    ),
    STAGE_AGGREGATE: (
        "Records aggregated by key",
        "Valid records were grouped by run_id + synthetic_shop_id + "
        "metric_date.",
        "This is the keyed grouping step that turns individual events "
        "into one daily aggregate.",
        "GroupByKey + windowed aggregation.",
    ),
    STAGE_METRICS: (
        "Metric row emitted",
        "The grouped records became one sandbox x1-x6 style daily metric "
        "row.",
        "This is the reporting-ready business contract the dashboard and "
        "BigQuery sink both consume.",
        "Keyed aggregation + metric sink.",
    ),
    STAGE_RECONCILIATION: (
        "Reconciliation checked",
        "The computed metric row was compared against this scenario's "
        "reconciliation expectations.",
        "Reconciliation surfaces whether a run's output matches its "
        "expected reporting contract.",
        "Post-aggregation reconciliation check.",
    ),
}


def build_explanation_rail(telemetry_events: list[dict[str, Any]]) -> list[ExplanationEntry]:
    """Builds ordered, human-readable explanation entries from real telemetry events."""
    if not telemetry_events:
        return []

    ordered = sorted(telemetry_events, key=lambda event: event.get("sequence", 0))
    first_time = _parse_time(ordered[0]["event_time"])

    entries: list[ExplanationEntry] = []
    for event in ordered:
        stage = event.get("stage", "")
        headline, what_happened, why_it_matters, concept = _STAGE_COPY.get(
            stage, (stage.title(), "", "", "")
        )
        if event.get("reason_code"):
            what_happened = f"{what_happened} (reason: {event['reason_code']})"
        elapsed = (_parse_time(event["event_time"]) - first_time).total_seconds()
        entries.append(
            ExplanationEntry(
                elapsed_seconds=max(elapsed, 0.0),
                stage=stage,
                headline=headline,
                what_happened=what_happened,
                why_it_matters=why_it_matters,
                concept=concept,
                status=event.get("status", ""),
            )
        )
    return entries


def _parse_time(value: str) -> datetime:
    """Parses an ISO-8601 event timestamp."""
    return datetime.fromisoformat(value)
