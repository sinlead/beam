"""FILTER stage: sandbox DBT-compatible order filter.

This is a demo semantic contract only. It is not a claim of connection to
any real Cyberbiz production dbt model -- it merely gives the sandbox
pipeline a realistic "eligible vs excluded" business rule to demonstrate
Beam ParDo filtering and custom counters.

Eligible synthetic order:
    user_marker == "None"
    AND order_status != "cancelled"
    AND return_status IN ("no_need", "refused")
"""
from __future__ import annotations

from typing import Iterable

import apache_beam as beam
from apache_beam.pvalue import TaggedOutput

from demo.pipeline.event_schema import (
    EXCLUSION_CANCELLED,
    EXCLUSION_RETURN_STATUS,
    EXCLUSION_USER_MARKER,
    METRICS_NAMESPACE,
)

TAG_ELIGIBLE = "eligible"
TAG_EXCLUDED = "excluded"

_ELIGIBLE_RETURN_STATUSES = frozenset({"no_need", "refused"})


def classify_order(event: dict) -> tuple[bool, str | None]:
    """Pure function: is this synthetic order DBT-compatible-eligible?"""
    if event.get("order_status") == "cancelled":
        return False, EXCLUSION_CANCELLED
    if event.get("return_status") not in _ELIGIBLE_RETURN_STATUSES:
        return False, EXCLUSION_RETURN_STATUS
    if event.get("user_marker") != "None":
        return False, EXCLUSION_USER_MARKER
    return True, None


class OrderFilterDoFn(beam.DoFn):
    """Splits order events into DBT-compatible-eligible and excluded, passing others through."""

    def __init__(self) -> None:
        self._dbt_compatible_counter = beam.metrics.Metrics.counter(
            METRICS_NAMESPACE, "orders_dbt_compatible"
        )
        self._excluded_counter = beam.metrics.Metrics.counter(
            METRICS_NAMESPACE, "orders_excluded"
        )

    def process(self, event: dict) -> Iterable[TaggedOutput]:
        """Classify one event: non-orders and eligible orders go to main output, else TAG_EXCLUDED."""
        # Bare yields below: TAG_ELIGIBLE is only an alias for the untagged
        # main output (see the `main=` kwarg on with_outputs below).
        if event.get("event_type") != "order":
            yield event
            return

        is_eligible, reason = classify_order(event)
        if is_eligible:
            self._dbt_compatible_counter.inc()
            yield event
        else:
            self._excluded_counter.inc()
            excluded_event = dict(event)
            excluded_event["exclusion_reason"] = reason
            yield TaggedOutput(TAG_EXCLUDED, excluded_event)


class OrderFilter(beam.PTransform):
    """Composite FILTER transform.

    Non-order events pass through on the ``eligible`` tag unchanged so
    downstream aggregation sees one unified stream of session/customer
    events plus DBT-compatible-eligible orders. Excluded orders are
    still available (tagged separately) purely for sanitized exclusion
    telemetry counts -- they are never written to a metrics sink as if
    they were eligible.
    """

    def expand(self, pcoll):
        """Apply OrderFilterDoFn, exposing eligible (main) and excluded (tagged) outputs."""
        return pcoll | "OrderFilterDoFn" >> beam.ParDo(OrderFilterDoFn()).with_outputs(
            TAG_EXCLUDED, main=TAG_ELIGIBLE
        )
