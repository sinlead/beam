"""Sanitized stage telemetry construction, shared by local and cloud sinks.

A telemetry event never carries a raw synthetic event, a raw invalid
record, or any Pub/Sub/BigQuery transport metadata. It only ever carries
the sanitized shape below.
"""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Optional

from demo.pipeline.event_schema import ALLOWED_STAGES, ALLOWED_STATUSES
from demo.shared.safety import assert_safe

#: Sanitized telemetry event fields, matching the dashboard explanation rail.
TELEMETRY_FIELDS = (
    "run_id",
    "scenario",
    "stage",
    "event_type",
    "count_delta",
    "status",
    "reason_code",
    "event_time",
    "sequence",
)


def build_telemetry_event(
    *,
    run_id: str,
    scenario: str,
    stage: str,
    event_type: Optional[str],
    count_delta: int,
    status: str,
    reason_code: Optional[str] = None,
    sequence: int,
    event_time: Optional[str] = None,
) -> dict[str, Any]:
    """Build and safety-check one sanitized telemetry event."""
    if stage not in ALLOWED_STAGES:
        raise ValueError(f"Unknown telemetry stage: {stage}")
    if status not in ALLOWED_STATUSES:
        raise ValueError(f"Unknown telemetry status: {status}")

    event = {
        "run_id": run_id,
        "scenario": scenario,
        "stage": stage,
        "event_type": event_type,
        "count_delta": count_delta,
        "status": status,
        "reason_code": reason_code,
        "event_time": event_time or datetime.now(timezone.utc).isoformat(),
        "sequence": sequence,
    }
    assert_safe(event)
    return event
