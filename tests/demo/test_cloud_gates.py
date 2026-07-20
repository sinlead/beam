import importlib
import sys
from pathlib import Path
from unittest import mock

import pytest

from demo.app.settings import Settings
from demo.shared.safety import (
    REQUIRED_CLOUD_CONFIRMATION,
    CloudGateError,
    assert_cloud_gates_open,
)

SCRIPTS_DIR = Path(__file__).resolve().parent.parent.parent / "demo" / "scripts"


def _settings(**overrides) -> Settings:
    base = dict(
        gcp_project_id=None,
        gcp_region=None,
        gcs_bucket=None,
        pubsub_input_subscription=None,
        pubsub_telemetry_topic=None,
        pubsub_telemetry_subscription=None,
        bq_dataset=None,
        bq_metrics_table=None,
        bq_run_events_table=None,
        dataflow_worker_service_account=None,
        enable_cloud_mode=False,
        execute_cloud_pipeline=False,
        confirm_synthetic_sandbox_only=None,
        enable_live_dataflow_demo_ui=False,
        live_demo_confirmation=None,
        live_demo_max_runtime_minutes=15,
    )
    base.update(overrides)
    return Settings(**base)


def test_assert_cloud_gates_open_requires_all_three():
    with pytest.raises(CloudGateError):
        assert_cloud_gates_open(
            enable_cloud_mode=False,
            execute_cloud_pipeline=False,
            confirm_synthetic_sandbox_only=None,
        )


def test_assert_cloud_gates_open_requires_exact_confirmation_string():
    with pytest.raises(CloudGateError):
        assert_cloud_gates_open(
            enable_cloud_mode=True,
            execute_cloud_pipeline=True,
            confirm_synthetic_sandbox_only="close-but-not-exact",
        )


def test_assert_cloud_gates_open_passes_with_all_three():
    assert_cloud_gates_open(
        enable_cloud_mode=True,
        execute_cloud_pipeline=True,
        confirm_synthetic_sandbox_only=REQUIRED_CLOUD_CONFIRMATION,
    )


def test_publish_service_refuses_without_configuration():
    from demo.app.cloud_publish_service import CloudPublishNotConfigured, publish_scenario_events
    from demo.shared.scenario_models import ScenarioName

    with mock.patch("google.cloud.pubsub_v1.PublisherClient") as client:
        with pytest.raises(CloudPublishNotConfigured):
            publish_scenario_events(
                ScenarioName.HEALTHY_SHADOW_RUN, "run-1", _settings()
            )
        client.assert_not_called()


def test_publish_service_refuses_without_gates_even_if_configured():
    from demo.app.cloud_publish_service import publish_scenario_events
    from demo.shared.safety import CloudGateError
    from demo.shared.scenario_models import ScenarioName

    configured_settings = _settings(
        gcp_project_id="sandbox-project",
        gcp_region="us-central1",
        gcs_bucket="sandbox-bucket",
        pubsub_input_subscription="sandbox-synthetic-events-sub",
        pubsub_telemetry_topic="sandbox-pipeline-telemetry",
        pubsub_telemetry_subscription="sandbox-dashboard-telemetry-sub",
        bq_dataset="beam_sandbox_demo",
        bq_metrics_table="demo_metrics",
        bq_run_events_table="demo_run_events",
    )
    with mock.patch("google.cloud.pubsub_v1.PublisherClient") as client:
        with pytest.raises(CloudGateError):
            publish_scenario_events(
                ScenarioName.HEALTHY_SHADOW_RUN, "run-1", configured_settings
            )
        client.assert_not_called()


def test_telemetry_store_rejects_forbidden_keys():
    from demo.app.cloud_telemetry_service import InMemoryTelemetryStore
    import json

    store = InMemoryTelemetryStore()
    bad_message = json.dumps({"run_id": "r1", "sequence": 1, "customer_id": "123"}).encode()
    assert store.ingest(bad_message) is False


def test_telemetry_store_deduplicates_by_sequence():
    from demo.app.cloud_telemetry_service import InMemoryTelemetryStore
    import json

    store = InMemoryTelemetryStore()
    message = json.dumps(
        {
            "run_id": "r1",
            "scenario": "healthy_shadow_run",
            "stage": "SOURCE_READ",
            "event_type": None,
            "count_delta": 1,
            "status": "PASS",
            "reason_code": None,
            "event_time": "2026-07-01T00:00:00+00:00",
            "sequence": 1,
        }
    ).encode()
    assert store.ingest(message) is True
    assert store.ingest(message) is True  # redelivery
    events = store.get_run_telemetry("r1")
    assert len(events) == 1


def _import_script(name: str):
    if str(SCRIPTS_DIR) not in sys.path:
        sys.path.insert(0, str(SCRIPTS_DIR))
    if name in sys.modules:
        return importlib.reload(sys.modules[name])
    return importlib.import_module(name)


def test_submit_dataflow_refuses_missing_env(monkeypatch, capsys):
    submit_dataflow = _import_script("submit_dataflow")
    monkeypatch.setattr(sys, "argv", ["submit_dataflow.py"])
    exit_code = submit_dataflow.main()
    assert exit_code == 1
    assert "Missing required cloud configuration" in capsys.readouterr().out


def test_submit_dataflow_refuses_bad_confirmation_string(monkeypatch, capsys):
    submit_dataflow = _import_script("submit_dataflow")
    for name, value in {
        "GCP_PROJECT_ID": "sandbox-project",
        "GCP_REGION": "us-central1",
        "GCS_BUCKET": "sandbox-bucket",
        "PUBSUB_INPUT_SUBSCRIPTION": "sandbox-synthetic-events-sub",
        "PUBSUB_TELEMETRY_TOPIC": "sandbox-pipeline-telemetry",
        "BQ_DATASET": "beam_sandbox_demo",
        "BQ_METRICS_TABLE": "demo_metrics",
        "BQ_RUN_EVENTS_TABLE": "demo_run_events",
    }.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "submit_dataflow.py",
            "--enable-cloud-mode",
            "--execute-dataflow-job",
            "--confirm-synthetic-sandbox-only",
            "WRONG_STRING",
        ],
    )
    exit_code = submit_dataflow.main()
    assert exit_code == 1
    assert "REFUSED" in capsys.readouterr().out


def test_stop_dataflow_refuses_without_confirmation(monkeypatch, capsys):
    stop_dataflow = _import_script("stop_dataflow")
    monkeypatch.setattr(sys, "argv", ["stop_dataflow.py", "--job-id", "some-job"])
    exit_code = stop_dataflow.main()
    assert exit_code == 1
    assert "REFUSED" in capsys.readouterr().out
