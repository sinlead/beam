"""API-level tests for /api/cloud/language-benchmark/*.

All cloud services are mocked; no real Dataflow/Pub/Sub/BigQuery call
happens in this test suite. Mirrors tests/test_throughput_benchmark_api.py.
"""
from __future__ import annotations

from unittest import mock

import pytest
from fastapi.testclient import TestClient

from app.language_benchmark_models import Language, LanguageBenchmarkState
from app.language_benchmark_registry import LanguageBenchmarkSession
from app.main import app
from shared.safety import assert_safe

client = TestClient(app)


@pytest.fixture(autouse=True)
def _isolated_language_benchmark_registries(tmp_path, monkeypatch):
    """These registries compute their file path at module-import time, so
    the generic conftest RUNTIME_DIR patch (applied per-test, after import)
    never reaches them -- isolate explicitly here instead."""
    import app.language_benchmark_job_registry as job_registry
    import app.language_benchmark_registry as session_registry
    import app.language_benchmark_timing_registry as timing_registry

    monkeypatch.setattr(job_registry, "REGISTRY_PATH", tmp_path / "language_benchmark_job_registry.json")
    monkeypatch.setattr(session_registry, "SESSION_PATH", tmp_path / "language_benchmark_session.json")
    monkeypatch.setattr(timing_registry, "TIMING_PATH", tmp_path / "language_benchmark_timing.json")
    yield


def _set_full_cloud_env(monkeypatch):
    for name, value in {
        "GCP_PROJECT_ID": "sandbox-project",
        "GCP_REGION": "northamerica-northeast2",
        "GCS_BUCKET": "sandbox-bucket",
        "PUBSUB_INPUT_SUBSCRIPTION": "sandbox-synthetic-events-sub",
        "PUBSUB_TELEMETRY_TOPIC": "sandbox-pipeline-telemetry",
        "PUBSUB_TELEMETRY_SUBSCRIPTION": "sandbox-dashboard-telemetry-sub",
        "BQ_DATASET": "beam_sandbox_demo",
        "BQ_METRICS_TABLE": "demo_metrics",
        "BQ_RUN_EVENTS_TABLE": "demo_run_events",
        "DATAFLOW_WORKER_SERVICE_ACCOUNT": "beam-sandbox-dataflow-worker@sandbox-project.iam.gserviceaccount.com",
        "ENABLE_CLOUD_MODE": "true",
        "EXECUTE_CLOUD_PIPELINE": "true",
        "CONFIRM_SYNTHETIC_SANDBOX_ONLY": "I_CONFIRM_SYNTHETIC_SANDBOX_ONLY",
        "PUBSUB_LANGUAGE_BENCHMARK_TOPIC": "sandbox-language-benchmark-events",
        "PUBSUB_LANGUAGE_BENCHMARK_SUBSCRIPTION": "sandbox-language-benchmark-events-sub",
        "BQ_LANGUAGE_BENCHMARK_TABLE": "demo_language_benchmark_results",
    }.items():
        monkeypatch.setenv(name, value)


def _arm(monkeypatch):
    _set_full_cloud_env(monkeypatch)
    monkeypatch.setenv("ENABLE_LANGUAGE_BENCHMARK_UI", "true")
    monkeypatch.setenv("LANGUAGE_BENCHMARK_CONFIRMATION", "I_CONFIRM_SYNTHETIC_SANDBOX_ONLY")


def test_status_reports_disarmed_by_default():
    response = client.get("/api/cloud/language-benchmark/status")
    assert response.status_code == 200
    body = response.json()
    assert_safe(body)
    assert body["armed"] is False
    assert body["lifecycle_state"] == "DISARMED"
    assert body["active"] is False
    assert body["runner_reached_running"] is False


def test_status_requires_both_exact_arming_settings(monkeypatch):
    _set_full_cloud_env(monkeypatch)
    monkeypatch.setenv("ENABLE_LANGUAGE_BENCHMARK_UI", "true")
    response = client.get("/api/cloud/language-benchmark/status")
    assert response.json()["armed"] is False

    monkeypatch.setenv("LANGUAGE_BENCHMARK_CONFIRMATION", "wrong-string")
    response = client.get("/api/cloud/language-benchmark/status")
    assert response.json()["armed"] is False


def test_status_armed_when_fully_configured(monkeypatch):
    _arm(monkeypatch)
    response = client.get("/api/cloud/language-benchmark/status")
    body = response.json()
    assert body["armed"] is True
    assert body["lifecycle_state"] == "ARMED"


def test_start_rejected_when_disarmed(monkeypatch):
    _set_full_cloud_env(monkeypatch)  # cloud gates open, but benchmark arming vars unset
    response = client.post("/api/cloud/language-benchmark/start", json={"language": "PYTHON"})
    assert response.status_code == 409
    assert response.json()["detail"]["category"] == "LANGUAGE_BENCHMARK_NOT_ARMED"


def test_start_rejects_unknown_language(monkeypatch):
    _arm(monkeypatch)
    response = client.post("/api/cloud/language-benchmark/start", json={"language": "RUST"})
    assert response.status_code == 422  # pydantic enum validation


def test_start_rejects_extra_browser_fields(monkeypatch):
    """The browser may submit only `language` -- nothing else, ever."""
    _arm(monkeypatch)
    response = client.post(
        "/api/cloud/language-benchmark/start",
        json={
            "language": "PYTHON",
            "project": "some-other-project",
            "job_id": "attacker-chosen-job-id",
            "table": "arbitrary-table",
            "command": "rm -rf /",
        },
    )
    assert response.status_code == 422  # pydantic extra="forbid" rejects the body outright


def test_start_submits_and_reports_submitting_state(monkeypatch):
    _arm(monkeypatch)
    with mock.patch("threading.Thread"):
        response = client.post("/api/cloud/language-benchmark/start", json={"language": "JAVA"})
    assert response.status_code == 202
    body = response.json()
    assert_safe(body)
    assert body["lifecycle_state"] == "SUBMITTING_DATAFLOW_JOB"
    assert body["language"] == "JAVA"

    client.post("/api/cloud/language-benchmark/stop")


def test_second_start_rejected_while_session_active_even_for_different_language(monkeypatch):
    _arm(monkeypatch)
    with mock.patch("threading.Thread"):
        first = client.post("/api/cloud/language-benchmark/start", json={"language": "PYTHON"})
        assert first.status_code == 202
        second = client.post("/api/cloud/language-benchmark/start", json={"language": "GO"})
    assert second.status_code == 409
    assert second.json()["detail"]["category"] == "LANGUAGE_BENCHMARK_ALREADY_ACTIVE"

    client.post("/api/cloud/language-benchmark/stop")


def test_stop_rejected_when_no_active_session(monkeypatch):
    _arm(monkeypatch)
    response = client.post("/api/cloud/language-benchmark/stop")
    assert response.status_code == 409
    assert response.json()["detail"]["category"] == "LANGUAGE_BENCHMARK_NOT_STARTED"


def test_stop_endpoint_accepts_no_body_and_no_job_id(monkeypatch):
    _arm(monkeypatch)
    with mock.patch("threading.Thread"):
        client.post("/api/cloud/language-benchmark/start", json={"language": "GO"})

    response = client.post(
        "/api/cloud/language-benchmark/stop", json={"job_id": "attacker-supplied"}
    )
    assert response.status_code == 200
    assert response.json()["lifecycle_state"] in ("STOPPING_RUNNER", "RUNNER_STOPPED")


def test_runner_endpoint_requires_active_session(monkeypatch):
    _arm(monkeypatch)
    assert client.get("/api/cloud/language-benchmark/runner").status_code == 409


def test_runner_endpoint_reports_live_bigquery_requery(monkeypatch):
    _arm(monkeypatch)
    from app.cloud_job_registry import JobRegistryEntry
    from app.language_benchmark_job_registry import append_job_registry_entry
    from app.language_benchmark_registry import try_start_session

    try_start_session(
        LanguageBenchmarkSession(
            run_id="run-language-benchmark-python-runnertest",
            language=Language.PYTHON,
            state=LanguageBenchmarkState.WAITING_FOR_CLOUD_EVIDENCE,
            started_at="2026-01-01T00:00:00+00:00",
            watchdog_deadline="2026-01-01T00:10:00+00:00",
            job_id="job-runner-test",
            published_message_count=5,
        )
    )
    append_job_registry_entry(
        JobRegistryEntry(
            job_id="job-runner-test",
            job_name="sandbox-language-benchmark-python-x",
            region="northamerica-northeast2",
            submitted_at="2026-01-01T00:00:00+00:00",
            job_state_at_submission="SUBMITTED",
            runner="DataflowRunner",
            mode="language_benchmark_python",
            linked_run_ids=["run-language-benchmark-python-runnertest"],
        )
    )

    from app.dataflow_evidence_service import DataflowMetadataUnavailable

    with mock.patch(
        "app.dataflow_evidence_service.get_dataflow_job_summary",
        side_effect=DataflowMetadataUnavailable("not needed for this test"),
    ), mock.patch(
        "app.dataflow_evidence_service.get_dataflow_job_metrics",
        side_effect=DataflowMetadataUnavailable("not needed for this test"),
    ), mock.patch(
        "app.language_benchmark_evidence_service.count_benchmark_rows", return_value=3
    ):
        response = client.get("/api/cloud/language-benchmark/runner")

    assert response.status_code == 200
    body = response.json()
    assert_safe(body)
    assert body["rows_confirmed_in_bigquery"] == 3
    assert body["expected_row_count"] == 5

    client.post("/api/cloud/language-benchmark/stop")


def test_results_endpoint_returns_empty_list_when_unconfigured():
    response = client.get("/api/cloud/language-benchmark/results")
    assert response.status_code == 200
    body = response.json()
    assert_safe(body)
    assert body["data_points"] == []
    assert "estimate" in body["disclaimer"].lower()


def test_results_endpoint_returns_empty_list_when_armed_but_no_runs_yet(monkeypatch):
    _arm(monkeypatch)
    response = client.get("/api/cloud/language-benchmark/results")
    assert response.status_code == 200
    assert response.json()["data_points"] == []


def test_no_language_benchmark_endpoint_permits_unexpected_mutation_methods():
    allowed_by_path = {
        "/api/cloud/language-benchmark/status": {"GET"},
        "/api/cloud/language-benchmark/start": {"POST"},
        "/api/cloud/language-benchmark/stop": {"POST"},
        "/api/cloud/language-benchmark/runner": {"GET"},
        "/api/cloud/language-benchmark/results": {"GET"},
    }
    seen = set()
    for route in app.routes:
        path = getattr(route, "path", "")
        if path in allowed_by_path:
            methods = route.methods - {"HEAD", "OPTIONS"}
            assert methods == allowed_by_path[path], f"{path} allows {methods}"
            seen.add(path)
    assert seen == set(allowed_by_path)
