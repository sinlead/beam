import json
from pathlib import Path

import pytest

from demo.pipeline.event_schema import (
    RECONCILIATION_FULL_MATCH,
    RECONCILIATION_SIMULATED_MISMATCH,
    RUN_STATE_COMPLETED,
    RUN_STATE_COMPLETED_WITH_WARNING,
)
from demo.pipeline.main import run_local
from demo.pipeline.sinks import read_jsonl, write_jsonl
from demo.shared.scenario_models import ScenarioName
from demo.shared.synthetic_events import generate_scenario_events


def _run_scenario(tmp_path: Path, scenario: ScenarioName, run_id: str):
    input_path = tmp_path / "input_events.jsonl"
    output_dir = tmp_path / "out"
    events = generate_scenario_events(scenario, run_id)
    write_jsonl(input_path, (event.model_dump(mode="json") for event in events))
    run_local(input_jsonl=input_path, output_dir=output_dir)
    return output_dir


def test_local_run_produces_expected_artifacts(tmp_path):
    output_dir = _run_scenario(tmp_path, ScenarioName.HEALTHY_SHADOW_RUN, "test-healthy")
    assert (output_dir / "metrics.jsonl").is_file()
    assert (output_dir / "telemetry.jsonl").is_file()
    assert (output_dir / "invalid_summary.json").is_file()


def test_healthy_shadow_run_expected_metrics(tmp_path):
    output_dir = _run_scenario(tmp_path, ScenarioName.HEALTHY_SHADOW_RUN, "test-healthy-2")
    metrics = read_jsonl(output_dir / "metrics.jsonl")
    assert len(metrics) == 1
    row = metrics[0]
    assert row["sessions_count"] == 2400
    assert row["order_count"] == 43
    assert row["revenue"] == "12061.50"
    assert row["average_order_value"] == "280.50"
    assert row["conversion_rate"] == "0.0179166667"
    assert row["registered_members"] == 6
    assert row["invalid_record_count"] == 0
    assert row["reconciliation_status"] == RECONCILIATION_FULL_MATCH
    assert row["run_state"] == RUN_STATE_COMPLETED


def test_validation_rejection_expected_outcome(tmp_path):
    output_dir = _run_scenario(tmp_path, ScenarioName.VALIDATION_REJECTION, "test-rejection")
    metrics = read_jsonl(output_dir / "metrics.jsonl")
    row = metrics[0]
    assert row["invalid_record_count"] == 1
    assert row["run_state"] == RUN_STATE_COMPLETED_WITH_WARNING
    assert row["reconciliation_status"] == RECONCILIATION_FULL_MATCH

    invalid_summary = json.loads((output_dir / "invalid_summary.json").read_text())
    assert invalid_summary["duplicate_session_day_count"] == 1

    telemetry = read_jsonl(output_dir / "telemetry.jsonl")
    validate_events = [t for t in telemetry if t["stage"] == "VALIDATE"]
    assert validate_events[0]["reason_code"] == "DUPLICATE_SESSION_DAY"


def test_order_filter_exclusions_expected_outcome(tmp_path):
    output_dir = _run_scenario(
        tmp_path, ScenarioName.ORDER_FILTER_EXCLUSIONS, "test-order-filter"
    )
    metrics = read_jsonl(output_dir / "metrics.jsonl")
    row = metrics[0]
    assert row["order_count"] == 10
    assert row["revenue"] == "500.00"

    telemetry = read_jsonl(output_dir / "telemetry.jsonl")
    filter_events = [t for t in telemetry if t["stage"] == "FILTER"]
    assert filter_events[0]["count_delta"] == 3


def test_reconciliation_mismatch_expected_outcome(tmp_path):
    output_dir = _run_scenario(
        tmp_path, ScenarioName.RECONCILIATION_MISMATCH, "test-reconciliation"
    )
    metrics = read_jsonl(output_dir / "metrics.jsonl")
    row = metrics[0]
    assert row["order_count"] == 15
    assert row["reconciliation_status"] == RECONCILIATION_SIMULATED_MISMATCH

    telemetry = read_jsonl(output_dir / "telemetry.jsonl")
    reconciliation_events = [t for t in telemetry if t["stage"] == "RECONCILIATION"]
    assert reconciliation_events[0]["status"] == "MISMATCH"
