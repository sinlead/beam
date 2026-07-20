"""Pipeline-level tests: the PII hash demo branch never leaks source_value,
and it never affects the four scenarios' own validation/aggregation/metrics
when its mock records ride alongside a real scenario's events."""
from __future__ import annotations

import itertools
from pathlib import Path

from pipeline.event_schema import (
    PII_KIND_PERSON_NAME,
    PII_KIND_PHONE_NUMBER,
    RECONCILIATION_FULL_MATCH,
    RUN_STATE_COMPLETED,
)
from pipeline.main import run_local
from pipeline.pii_hash import ALGORITHM_SHA256
from pipeline.pii_hash_demo import generate_pii_demo_records
from pipeline.sinks import read_jsonl, write_jsonl
from shared.safety import assert_safe
from shared.scenario_models import SCENARIO_METRIC_DATE, SCENARIO_SHOP_ID, ScenarioName
from shared.synthetic_events import generate_scenario_events


def test_generate_pii_demo_records_shape():
    records = generate_pii_demo_records(
        run_id="test-pii-run",
        scenario="healthy_shadow_run",
        synthetic_shop_id=90001,
        metric_date="2026-07-01",
    )
    assert len(records) == 2
    kinds = {record["pii_kind"] for record in records}
    assert kinds == {PII_KIND_PHONE_NUMBER, PII_KIND_PERSON_NAME}
    for record in records:
        assert record["hash_algorithm"] == ALGORITHM_SHA256
        assert "source_value" in record  # raw value present on the way IN
        assert_safe(record)


def _run_scenario_with_pii_demo(tmp_path: Path, scenario: ScenarioName, run_id: str) -> Path:
    input_path = tmp_path / "input_events.jsonl"
    output_dir = tmp_path / "out"
    events = generate_scenario_events(scenario, run_id)
    pii_records = generate_pii_demo_records(
        run_id=run_id,
        scenario=scenario.value,
        synthetic_shop_id=SCENARIO_SHOP_ID[scenario],
        metric_date=SCENARIO_METRIC_DATE[scenario],
    )
    write_jsonl(
        input_path,
        itertools.chain(
            (event.model_dump(mode="json") for event in events),
            pii_records,
        ),
    )
    run_local(input_jsonl=input_path, output_dir=output_dir)
    return output_dir


def test_pii_hash_demo_output_never_contains_source_value(tmp_path):
    output_dir = _run_scenario_with_pii_demo(
        tmp_path, ScenarioName.HEALTHY_SHADOW_RUN, "test-pii-hash-flow"
    )
    records = read_jsonl(output_dir / "pii_hash_demo.jsonl")
    assert len(records) == 2
    for record in records:
        assert "source_value" not in record
        assert "hash_value" in record and len(record["hash_value"]) == 64
        assert_safe(record)


def test_pii_hash_demo_records_do_not_affect_scenario_metrics(tmp_path):
    """Mixing in the 2 mock PII records must not change the scenario's own
    metrics/telemetry -- the split happens before Validate/Aggregate."""
    output_dir = _run_scenario_with_pii_demo(
        tmp_path, ScenarioName.HEALTHY_SHADOW_RUN, "test-pii-hash-no-side-effect"
    )
    metrics = read_jsonl(output_dir / "metrics.jsonl")
    assert len(metrics) == 1
    row = metrics[0]
    # Same expected values as the plain (no-PII-demo) healthy_shadow_run case.
    assert row["sessions_count"] == 2400
    assert row["order_count"] == 43
    assert row["revenue"] == "12061.50"
    assert row["registered_members"] == 6
    assert row["invalid_record_count"] == 0
    assert row["reconciliation_status"] == RECONCILIATION_FULL_MATCH
    assert row["run_state"] == RUN_STATE_COMPLETED
