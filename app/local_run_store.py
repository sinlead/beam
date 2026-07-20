"""Creates and reads back local DirectRunner sandbox runs.

Every run's true state lives on disk under ``runtime/<run_id>/`` -- this
module never keeps its own shadow copy of run results. The dashboard's
"Local DirectRunner Evidence" view is a direct read of these files, not
a simulation.
"""
from __future__ import annotations

import itertools
import json
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from app.api_models import RunSummary
from app.settings import RUNTIME_DIR
from pipeline.event_schema import RUN_STATE_FAILED
from pipeline.main import run_local
from pipeline.pii_hash_demo import generate_pii_demo_records
from pipeline.run_manifest import RunManifest
from pipeline.sinks import read_jsonl, write_jsonl
from shared.scenario_models import SCENARIO_METRIC_DATE, SCENARIO_SHOP_ID, RunMode, ScenarioName
from shared.synthetic_events import generate_scenario_events


def _new_run_id(scenario: ScenarioName) -> str:
    return f"run-{scenario.value}-{uuid.uuid4().hex[:12]}"


def _run_dir(run_id: str) -> Path:
    return RUNTIME_DIR / run_id


def create_local_run(scenario: ScenarioName) -> RunSummary:
    """Generates synthetic events, runs the real Beam pipeline (DirectRunner),
    and persists sanitized artifacts under runtime/<run_id>/."""
    run_id = _new_run_id(scenario)
    started_at = datetime.now(timezone.utc).isoformat()
    run_dir = _run_dir(run_id)
    run_dir.mkdir(parents=True, exist_ok=True)

    events = generate_scenario_events(scenario, run_id)
    pii_demo_records = generate_pii_demo_records(
        run_id=run_id,
        scenario=scenario.value,
        synthetic_shop_id=SCENARIO_SHOP_ID[scenario],
        metric_date=SCENARIO_METRIC_DATE[scenario],
    )
    input_path = run_dir / "input_events.jsonl"
    write_jsonl(
        input_path,
        itertools.chain(
            (event.model_dump(mode="json") for event in events),
            pii_demo_records,
        ),
    )

    status = RUN_STATE_FAILED
    metric_row_count = 0
    invalid_record_count = 0
    try:
        run_local(input_jsonl=input_path, output_dir=run_dir)
        metrics = _read_metrics(run_id) or []
        metric_row_count = len(metrics)
        if metrics:
            status = metrics[0]["run_state"]
            invalid_record_count = metrics[0]["invalid_record_count"]
    finally:
        completed_at = datetime.now(timezone.utc).isoformat()
        manifest = RunManifest(
            run_id=run_id,
            scenario=scenario.value,
            mode=RunMode.LOCAL.value,
            runner="DirectRunner",
            synthetic_shop_id=SCENARIO_SHOP_ID[scenario],
            metric_date=SCENARIO_METRIC_DATE[scenario],
            started_at=started_at,
            completed_at=completed_at,
            status=status,
            metric_row_count=metric_row_count,
            invalid_record_count=invalid_record_count,
        )
        (run_dir / "run_manifest.json").write_text(
            json.dumps(manifest.to_dict(), sort_keys=True, indent=2), encoding="utf-8"
        )

    return _manifest_to_summary(manifest.to_dict())


def _manifest_to_summary(manifest: dict) -> RunSummary:
    return RunSummary(**manifest)


def list_local_runs() -> list[RunSummary]:
    if not RUNTIME_DIR.exists():
        return []
    summaries = []
    for run_dir in sorted(RUNTIME_DIR.iterdir()):
        manifest_path = run_dir / "run_manifest.json"
        if manifest_path.is_file():
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            summaries.append(_manifest_to_summary(manifest))
    summaries.sort(key=lambda summary: summary.started_at, reverse=True)
    return summaries


def get_local_run(run_id: str) -> Optional[RunSummary]:
    manifest_path = _run_dir(run_id) / "run_manifest.json"
    if not manifest_path.is_file():
        return None
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    return _manifest_to_summary(manifest)


def _read_metrics(run_id: str) -> Optional[list[dict]]:
    path = _run_dir(run_id) / "metrics.jsonl"
    if not path.is_file():
        return None
    return read_jsonl(path)


def get_local_metrics(run_id: str) -> Optional[list[dict]]:
    return _read_metrics(run_id)


def get_local_telemetry(run_id: str) -> Optional[list[dict]]:
    path = _run_dir(run_id) / "telemetry.jsonl"
    if not path.is_file():
        return None
    events = read_jsonl(path)
    events.sort(key=lambda event: event.get("sequence", 0))
    return events


def get_local_pii_hash_demo(run_id: str) -> Optional[list[dict]]:
    path = _run_dir(run_id) / "pii_hash_demo.jsonl"
    if not path.is_file():
        return None
    records = read_jsonl(path)
    records.sort(key=lambda record: record.get("sequence", 0))
    return records
