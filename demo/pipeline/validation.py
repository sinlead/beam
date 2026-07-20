"""VALIDATE stage: structural checks on normalized synthetic events.

Only structural / range checks happen here (schema shape, shop id range,
date validity, non-negative session counts, decimal amount format).
Duplicate synthetic session-day detection needs a grouped view of events
sharing a key, so it happens later in ``pipeline.aggregation`` where
events are already keyed by (run_id, synthetic_shop_id, metric_date).

Invalid records are NEVER forwarded downstream as raw records. Only a
sanitized aggregate invalid-count delta is emitted.
"""
from __future__ import annotations

from datetime import date
from decimal import Decimal, InvalidOperation
from typing import Iterable

import apache_beam as beam
from apache_beam.pvalue import TaggedOutput

from demo.pipeline.event_schema import (
    METRICS_NAMESPACE,
    REASON_INVALID_AMOUNT,
    REASON_INVALID_DATE,
    REASON_INVALID_SESSION_COUNT,
    REASON_INVALID_SHOP_ID,
    REASON_MISSING_FIELD,
    REQUIRED_EVENT_FIELDS,
)
from demo.shared.safety import ALLOWED_SYNTHETIC_SHOP_IDS

TAG_VALID = "valid"
TAG_INVALID = "invalid"


def validate_event(event: dict) -> tuple[bool, str | None]:
    """Pure structural validation. Returns (is_valid, reason_code_or_none)."""
    for field in REQUIRED_EVENT_FIELDS:
        if field not in event or event[field] is None:
            return False, REASON_MISSING_FIELD

    shop_id = event.get("synthetic_shop_id")
    if shop_id not in ALLOWED_SYNTHETIC_SHOP_IDS:
        return False, REASON_INVALID_SHOP_ID

    try:
        date.fromisoformat(event["metric_date"])
    except (ValueError, TypeError):
        return False, REASON_INVALID_DATE

    if event.get("event_type") == "session":
        session_count = event.get("session_count")
        if session_count is None or session_count < 0:
            return False, REASON_INVALID_SESSION_COUNT

    if event.get("event_type") == "order":
        amount = event.get("amount")
        if amount is None:
            return False, REASON_INVALID_AMOUNT
        try:
            Decimal(str(amount))
        except InvalidOperation:
            return False, REASON_INVALID_AMOUNT

    return True, None


_VALID_COUNTER_NAMES = {
    "session": "session_events_valid",
    "order": "order_events_valid",
    "customer": "customer_events_valid",
}
_INVALID_COUNTER_NAMES = {
    "session": "session_events_invalid",
    "order": "order_events_invalid",
    "customer": "customer_events_invalid",
}


class ValidateDoFn(beam.DoFn):
    """Runs structural validation on each event, routing failures to TAG_INVALID."""

    def __init__(self) -> None:
        self._valid_counters = {
            event_type: beam.metrics.Metrics.counter(METRICS_NAMESPACE, name)
            for event_type, name in _VALID_COUNTER_NAMES.items()
        }
        self._invalid_counters = {
            event_type: beam.metrics.Metrics.counter(METRICS_NAMESPACE, name)
            for event_type, name in _INVALID_COUNTER_NAMES.items()
        }

    def process(self, event: dict) -> Iterable[TaggedOutput]:
        """Validate one event, emitting it on the main output or a sanitized TAG_INVALID record."""
        is_valid, reason_code = validate_event(event)
        event_type = event.get("event_type")
        if is_valid:
            counter = self._valid_counters.get(event_type)
            if counter is not None:
                counter.inc()
            # Bare yield: TAG_VALID is only an alias for the untagged main
            # output (see the `main=` kwarg on with_outputs below).
            yield event
        else:
            counter = self._invalid_counters.get(event_type)
            if counter is not None:
                counter.inc()
            yield TaggedOutput(
                TAG_INVALID,
                {
                    "run_id": event.get("run_id"),
                    "scenario": event.get("scenario"),
                    "event_type": event.get("event_type"),
                    "reason_code": reason_code,
                    # Kept only so downstream aggregation can still key this
                    # invalid record to the right run/shop/day for telemetry.
                    # Both fields are part of the allowed sandbox schema, not
                    # raw/sensitive content.
                    "synthetic_shop_id": event.get("synthetic_shop_id"),
                    "metric_date": event.get("metric_date"),
                },
            )


class Validate(beam.PTransform):
    """Composite VALIDATE transform with tagged valid/invalid output."""

    def expand(self, pcoll):
        """Apply ValidateDoFn, exposing valid (main) and invalid (tagged) outputs."""
        return pcoll | "ValidateDoFn" >> beam.ParDo(ValidateDoFn()).with_outputs(
            TAG_INVALID, main=TAG_VALID
        )
