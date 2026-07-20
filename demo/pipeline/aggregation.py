"""AGGREGATE / METRICS / RECONCILIATION stages.

Keys every surviving record (valid sessions, valid customers, DBT-eligible
orders, DBT-excluded orders, and structurally-invalid records) by
``(run_id, synthetic_shop_id, metric_date)``, groups them, and produces:

1. exactly one sanitized x1-x6 style metric row per key group
2. an ordered, sanitized telemetry timeline for that run
3. a sanitized invalid-record summary for the local run manifest

No raw event ever appears in any of the three outputs above -- only
counts, statuses, and computed aggregates.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any, Iterable

import apache_beam as beam
from apache_beam.pvalue import TaggedOutput

from demo.pipeline.event_schema import (
    METRICS_NAMESPACE,
    REASON_DUPLICATE_SESSION_DAY,
    RECONCILIATION_FULL_MATCH,
    RECONCILIATION_SIMULATED_MISMATCH,
    RUN_STATE_COMPLETED,
    RUN_STATE_COMPLETED_WITH_WARNING,
    STAGE_AGGREGATE,
    STAGE_FILTER,
    STAGE_METRICS,
    STAGE_PARSE_NORMALIZE,
    STAGE_RECONCILIATION,
    STAGE_SOURCE_READ,
    STAGE_VALIDATE,
    STATUS_COMPLETED,
    STATUS_PASS,
    STATUS_WARNING,
)
from demo.pipeline.metrics import compute_metrics, serialize_metric_row
from demo.pipeline.telemetry import build_telemetry_event
from demo.shared.safety import assert_safe
from demo.shared.synthetic_events import get_expected_reporting_contract
from demo.shared.scenario_models import ScenarioName

# All three are TaggedOutput side outputs, accessed via with_outputs by tag.
TAG_METRICS = "metrics"
TAG_TELEMETRY = "telemetry"
TAG_INVALID_SUMMARY = "invalid_summary"

ORIGIN_SESSION = "session"
ORIGIN_CUSTOMER = "customer"
ORIGIN_ORDER_ELIGIBLE = "order_eligible"
ORIGIN_ORDER_EXCLUDED = "order_excluded"
ORIGIN_INVALID_STRUCTURAL = "invalid_structural"
ORIGIN_RUN_MARKER = "run_marker"

_UNKNOWN_KEY_PART = "UNKNOWN"


def tag_origin(event: dict, origin: str) -> dict:
    """Return a copy of ``event`` tagged with its aggregation origin (ORIGIN_*)."""
    tagged = dict(event)
    tagged["_origin"] = origin
    return tagged


def key_for_event(event: dict) -> tuple[str, Any, str]:
    """Build the (run_id, synthetic_shop_id, metric_date) aggregation key for an event."""
    return (
        event.get("run_id", _UNKNOWN_KEY_PART),
        event.get("synthetic_shop_id", _UNKNOWN_KEY_PART),
        event.get("metric_date", _UNKNOWN_KEY_PART),
    )


class KeyByRunShopDateDoFn(beam.DoFn):
    """Keys each event by (run_id, synthetic_shop_id, metric_date) for GroupByKey."""

    def process(self, event: dict) -> Iterable[tuple]:
        yield key_for_event(event), event


def _day_window(metric_date: str) -> tuple[str, str]:
    """Return the (start, end) ISO timestamps for the UTC day of ``metric_date``."""
    start = datetime.fromisoformat(metric_date).replace(tzinfo=timezone.utc)
    end = start + timedelta(days=1)
    return start.isoformat(), end.isoformat()


class BuildDailyOutcomeDoFn(beam.DoFn):
    """Consumes one (key, grouped-records) pair and emits metrics + telemetry."""

    def __init__(self) -> None:
        self._daily_metric_rows_emitted = beam.metrics.Metrics.counter(
            METRICS_NAMESPACE, "daily_metric_rows_emitted"
        )
        self._telemetry_events_emitted = beam.metrics.Metrics.counter(
            METRICS_NAMESPACE, "telemetry_events_emitted"
        )
        self._duplicate_session_days = beam.metrics.Metrics.counter(
            METRICS_NAMESPACE, "duplicate_session_days"
        )

    def process(self, keyed_group: tuple) -> Iterable[TaggedOutput]:
        """Build one metric row, its telemetry timeline, and an invalid summary for one key group."""
        (run_id, synthetic_shop_id, metric_date), records = keyed_group
        records = list(records)

        sessions = sorted(
            (r for r in records if r.get("_origin") == ORIGIN_SESSION),
            key=lambda r: r.get("sequence", 0),
        )
        customers = [r for r in records if r.get("_origin") == ORIGIN_CUSTOMER]
        orders_eligible = [r for r in records if r.get("_origin") == ORIGIN_ORDER_ELIGIBLE]
        orders_excluded = [r for r in records if r.get("_origin") == ORIGIN_ORDER_EXCLUDED]
        invalid_structural = [
            r for r in records if r.get("_origin") == ORIGIN_INVALID_STRUCTURAL
        ]

        scenario = _first_scenario(records)

        duplicate_sessions = sessions[1:]
        kept_session = sessions[:1]
        duplicate_count = len(duplicate_sessions)
        if duplicate_count:
            self._duplicate_session_days.inc(duplicate_count)

        sessions_count = sum(int(s.get("session_count") or 0) for s in kept_session)
        registered_members = len(customers)
        order_count = len(orders_eligible)
        # str() first: Decimal(float) would bake in binary floating-point error.
        revenue = sum(
            (Decimal(str(o["amount"])) for o in orders_eligible), Decimal("0")
        )

        invalid_record_count = duplicate_count + len(invalid_structural)

        metrics = compute_metrics(
            sessions_count=sessions_count,
            order_count=order_count,
            revenue=revenue,
            registered_members=registered_members,
        )

        expected_contract = get_expected_reporting_contract(ScenarioName(scenario))
        if expected_contract is not None and expected_contract.expected_order_count != order_count:
            reconciliation_status = RECONCILIATION_SIMULATED_MISMATCH
        else:
            reconciliation_status = RECONCILIATION_FULL_MATCH

        run_state = (
            RUN_STATE_COMPLETED_WITH_WARNING if invalid_record_count > 0 else RUN_STATE_COMPLETED
        )

        window_start, window_end = _day_window(metric_date)

        metric_row = {
            "run_id": run_id,
            "scenario": scenario,
            "synthetic_shop_id": synthetic_shop_id,
            "metric_date": metric_date,
            "window_start": window_start,
            "window_end": window_end,
            **metrics,
            "invalid_record_count": invalid_record_count,
            "reconciliation_status": reconciliation_status,
            "run_state": run_state,
            "processed_at": datetime.now(timezone.utc).isoformat(),
        }
        metric_row = serialize_metric_row(metric_row)
        assert_safe(metric_row)
        self._daily_metric_rows_emitted.inc()
        yield TaggedOutput(TAG_METRICS, metric_row)

        total_records = len(records)
        valid_records = total_records - invalid_structural.__len__()

        seq = 1
        telemetry_events = [
            build_telemetry_event(
                run_id=run_id,
                scenario=scenario,
                stage=STAGE_SOURCE_READ,
                event_type=None,
                count_delta=total_records,
                status=STATUS_PASS,
                sequence=seq,
            )
        ]
        seq += 1
        telemetry_events.append(
            build_telemetry_event(
                run_id=run_id,
                scenario=scenario,
                stage=STAGE_PARSE_NORMALIZE,
                event_type=None,
                count_delta=total_records,
                status=STATUS_PASS,
                sequence=seq,
            )
        )
        seq += 1
        telemetry_events.append(
            build_telemetry_event(
                run_id=run_id,
                scenario=scenario,
                stage=STAGE_VALIDATE,
                event_type="session" if duplicate_count else None,
                count_delta=valid_records,
                status=STATUS_WARNING if invalid_record_count else STATUS_PASS,
                reason_code=REASON_DUPLICATE_SESSION_DAY if duplicate_count else None,
                sequence=seq,
            )
        )
        seq += 1
        telemetry_events.append(
            build_telemetry_event(
                run_id=run_id,
                scenario=scenario,
                stage=STAGE_FILTER,
                event_type="order",
                count_delta=len(orders_excluded),
                status=STATUS_PASS,
                sequence=seq,
            )
        )
        seq += 1
        telemetry_events.append(
            build_telemetry_event(
                run_id=run_id,
                scenario=scenario,
                stage=STAGE_AGGREGATE,
                event_type=None,
                count_delta=order_count + len(kept_session) + registered_members,
                status=STATUS_PASS,
                sequence=seq,
            )
        )
        seq += 1
        telemetry_events.append(
            build_telemetry_event(
                run_id=run_id,
                scenario=scenario,
                stage=STAGE_METRICS,
                event_type=None,
                count_delta=1,
                status=STATUS_COMPLETED,
                sequence=seq,
            )
        )
        seq += 1
        telemetry_events.append(
            build_telemetry_event(
                run_id=run_id,
                scenario=scenario,
                stage=STAGE_RECONCILIATION,
                event_type=None,
                count_delta=1 if reconciliation_status == RECONCILIATION_SIMULATED_MISMATCH else 0,
                status=(
                    "MISMATCH"
                    if reconciliation_status == RECONCILIATION_SIMULATED_MISMATCH
                    else STATUS_PASS
                ),
                reason_code=(
                    RECONCILIATION_SIMULATED_MISMATCH
                    if reconciliation_status == RECONCILIATION_SIMULATED_MISMATCH
                    else None
                ),
                sequence=seq,
            )
        )

        for telemetry_event in telemetry_events:
            self._telemetry_events_emitted.inc()
            yield TaggedOutput(TAG_TELEMETRY, telemetry_event)

        invalid_summary = {
            "run_id": run_id,
            "scenario": scenario,
            "invalid_record_count": invalid_record_count,
            "duplicate_session_day_count": duplicate_count,
            "structural_invalid_count": len(invalid_structural),
            "run_state": run_state,
        }
        assert_safe(invalid_summary)
        yield TaggedOutput(TAG_INVALID_SUMMARY, invalid_summary)


def _first_scenario(records: list[dict]) -> str:
    """Return the scenario name found on the first record that has one."""
    for record in records:
        scenario = record.get("scenario")
        if scenario:
            return scenario
    return _UNKNOWN_KEY_PART


class AggregateAndEmit(beam.PTransform):
    """Composite AGGREGATE + METRICS + RECONCILIATION transform.

    Expects a single flattened PCollection of dicts already tagged with
    ``_origin`` (see ORIGIN_* constants), keys them, groups them, and
    emits metric rows / telemetry / invalid summaries on separate tags.
    """

    def expand(self, pcoll):
        """Key, group, and fan out records into metrics/telemetry/invalid_summary tags."""
        return (
            pcoll
            | "KeyByRunShopDate" >> beam.ParDo(KeyByRunShopDateDoFn())
            | "GroupByRunShopDate" >> beam.GroupByKey()
            | "BuildDailyOutcome" >> beam.ParDo(BuildDailyOutcomeDoFn()).with_outputs(
                TAG_METRICS, TAG_TELEMETRY, TAG_INVALID_SUMMARY
            )
        )
