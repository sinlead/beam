"""Cross-cutting checks that forbidden fields never appear anywhere in the
sandbox's public surfaces: API response models, telemetry, metrics, and
locally persisted artifacts."""
from __future__ import annotations

import json

from pydantic import BaseModel

import demo.app.api_models as api_models
import demo.app.cloud_evidence_models as cloud_evidence_models
from demo.shared.safety import FORBIDDEN_KEY_SUBSTRINGS, assert_safe
from demo.shared.scenario_models import ScenarioName
from demo.shared.synthetic_events import generate_scenario_events


def _model_classes():
    for module in (api_models, cloud_evidence_models):
        for name in dir(module):
            obj = getattr(module, name)
            if isinstance(obj, type) and issubclass(obj, BaseModel) and obj is not BaseModel:
                yield f"{module.__name__}.{name}", obj


def test_no_forbidden_field_names_in_any_api_model():
    offenders = []
    for model_name, model_cls in _model_classes():
        for field_name in model_cls.model_fields:
            lowered = field_name.lower()
            if lowered in ("scenario", "name", "job_name", "namespace"):
                continue
            for banned in FORBIDDEN_KEY_SUBSTRINGS:
                if banned in lowered:
                    offenders.append(f"{model_name}.{field_name}")
    assert offenders == []


def test_all_generated_scenario_events_are_safe_when_serialized():
    for scenario in ScenarioName:
        events = generate_scenario_events(scenario, run_id="forbidden-data-check")
        for event in events:
            serialized = json.loads(json.dumps(event.model_dump(mode="json")))
            assert_safe(serialized)


def test_local_pipeline_output_artifacts_are_safe(tmp_path):
    from demo.pipeline.main import run_local
    from demo.pipeline.sinks import read_jsonl, write_jsonl

    events = generate_scenario_events(ScenarioName.HEALTHY_SHADOW_RUN, run_id="forbidden-run")
    input_path = tmp_path / "input_events.jsonl"
    output_dir = tmp_path / "out"
    write_jsonl(input_path, (event.model_dump(mode="json") for event in events))
    run_local(input_jsonl=input_path, output_dir=output_dir)

    for filename in ("metrics.jsonl", "telemetry.jsonl", "invalid_summary.json"):
        for record in read_jsonl(output_dir / filename):
            assert_safe(record)
