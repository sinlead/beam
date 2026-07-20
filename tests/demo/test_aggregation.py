from decimal import Decimal

from demo.pipeline.aggregation import (
    ORIGIN_CUSTOMER,
    ORIGIN_ORDER_ELIGIBLE,
    ORIGIN_SESSION,
    BuildDailyOutcomeDoFn,
    tag_origin,
)
from demo.pipeline.event_schema import (
    RECONCILIATION_FULL_MATCH,
    RECONCILIATION_SIMULATED_MISMATCH,
    RUN_STATE_COMPLETED,
    RUN_STATE_COMPLETED_WITH_WARNING,
)
from demo.pipeline.metrics import compute_metrics


def test_compute_metrics_healthy_shadow_run_values():
    result = compute_metrics(
        sessions_count=2400,
        order_count=43,
        revenue=Decimal("12061.50"),
        registered_members=6,
    )
    assert result["sessions_count"] == 2400
    assert result["order_count"] == 43
    assert result["revenue"] == Decimal("12061.50")
    assert result["average_order_value"] == Decimal("280.50")
    assert result["conversion_rate"] == Decimal("0.0179166667")
    assert result["registered_members"] == 6


def test_compute_metrics_handles_zero_orders_and_sessions():
    result = compute_metrics(
        sessions_count=0, order_count=0, revenue=Decimal("0"), registered_members=0
    )
    assert result["average_order_value"] == Decimal("0.00")
    assert result["conversion_rate"] == Decimal("0")


def _run_build_daily_outcome(records):
    dofn = BuildDailyOutcomeDoFn()
    key = ("run-x", 90001, "2026-07-01")
    outputs = list(dofn.process((key, records)))
    metrics = [o.value for o in outputs if o.tag == "metrics"]
    telemetry = [o.value for o in outputs if o.tag == "telemetry"]
    invalid_summary = [o.value for o in outputs if o.tag == "invalid_summary"]
    return metrics[0], telemetry, invalid_summary[0]


def _session(sequence, count, scenario="healthy_shadow_run"):
    return tag_origin(
        {
            "run_id": "run-x",
            "scenario": scenario,
            "event_type": "session",
            "sequence": sequence,
            "session_count": count,
        },
        ORIGIN_SESSION,
    )


def _order(sequence, amount, scenario="healthy_shadow_run"):
    return tag_origin(
        {
            "run_id": "run-x",
            "scenario": scenario,
            "event_type": "order",
            "sequence": sequence,
            "amount": amount,
        },
        ORIGIN_ORDER_ELIGIBLE,
    )


def _customer(sequence, scenario="healthy_shadow_run"):
    return tag_origin(
        {"run_id": "run-x", "scenario": scenario, "event_type": "customer", "sequence": sequence},
        ORIGIN_CUSTOMER,
    )


def test_duplicate_session_day_detected_and_dropped():
    records = [
        _session(1, 1500, scenario="validation_rejection"),
        _session(2, 1500, scenario="validation_rejection"),  # duplicate
        _customer(3, scenario="validation_rejection"),
    ]
    metric_row, telemetry, invalid_summary = _run_build_daily_outcome(records)

    assert metric_row["sessions_count"] == 1500  # only first session kept
    assert metric_row["invalid_record_count"] == 1
    assert metric_row["run_state"] == RUN_STATE_COMPLETED_WITH_WARNING
    assert invalid_summary["duplicate_session_day_count"] == 1

    validate_events = [t for t in telemetry if t["stage"] == "VALIDATE"]
    assert validate_events[0]["status"] == "WARNING"
    assert validate_events[0]["reason_code"] == "DUPLICATE_SESSION_DAY"


def test_no_duplicates_yields_full_match_and_completed():
    records = [_session(1, 2400), *[_order(i, "280.50") for i in range(2, 45)], _customer(45)]
    metric_row, _telemetry, invalid_summary = _run_build_daily_outcome(records)

    assert metric_row["invalid_record_count"] == 0
    assert metric_row["run_state"] == RUN_STATE_COMPLETED
    assert metric_row["reconciliation_status"] == RECONCILIATION_FULL_MATCH
    assert invalid_summary["duplicate_session_day_count"] == 0


def test_reconciliation_mismatch_scenario_flagged_as_simulated():
    records = [
        _session(1, 800, scenario="reconciliation_mismatch"),
        *[_order(i, "60.00", scenario="reconciliation_mismatch") for i in range(2, 17)],
        _customer(17, scenario="reconciliation_mismatch"),
    ]
    metric_row, telemetry, _invalid_summary = _run_build_daily_outcome(records)

    assert metric_row["order_count"] == 15
    assert metric_row["reconciliation_status"] == RECONCILIATION_SIMULATED_MISMATCH

    reconciliation_events = [t for t in telemetry if t["stage"] == "RECONCILIATION"]
    assert reconciliation_events[0]["status"] == "MISMATCH"
    assert reconciliation_events[0]["reason_code"] == RECONCILIATION_SIMULATED_MISMATCH
