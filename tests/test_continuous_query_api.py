"""API-level tests for /api/cloud/continuous-query/*.

All cloud services are mocked; no real BigQuery/reservation call happens
in this test suite. Mirrors tests/test_language_benchmark_api.py.
"""
from __future__ import annotations

from unittest import mock

import pytest
from fastapi.testclient import TestClient

from app.main import app
from shared.safety import assert_safe

client = TestClient(app)


@pytest.fixture(autouse=True)
def _isolated_continuous_query_registries(tmp_path, monkeypatch):
    import app.continuous_query_registry as session_registry
    import app.continuous_query_timing_registry as timing_registry

    monkeypatch.setattr(session_registry, "SESSION_PATH", tmp_path / "continuous_query_session.json")
    monkeypatch.setattr(timing_registry, "TIMING_PATH", tmp_path / "continuous_query_timing.json")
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
        "BQ_CONTINUOUS_QUERY_RAW_TABLE": "demo_continuous_query_raw",
        "BQ_CONTINUOUS_QUERY_RESULTS_TABLE": "demo_continuous_query_results",
        "CONTINUOUS_QUERY_RESERVATION_ID": "sandbox-continuous-query-reservation",
    }.items():
        monkeypatch.setenv(name, value)


def _arm(monkeypatch):
    _set_full_cloud_env(monkeypatch)
    monkeypatch.setenv("ENABLE_CONTINUOUS_QUERY_UI", "true")
    monkeypatch.setenv("CONTINUOUS_QUERY_CONFIRMATION", "I_CONFIRM_SYNTHETIC_SANDBOX_ONLY")


def test_status_reports_disarmed_by_default():
    response = client.get("/api/cloud/continuous-query/status")
    assert response.status_code == 200
    body = response.json()
    assert_safe(body)
    assert body["armed"] is False
    assert body["lifecycle_state"] == "DISARMED"
    assert body["active"] is False


def test_status_requires_both_exact_arming_settings(monkeypatch):
    _set_full_cloud_env(monkeypatch)
    monkeypatch.setenv("ENABLE_CONTINUOUS_QUERY_UI", "true")
    response = client.get("/api/cloud/continuous-query/status")
    assert response.json()["armed"] is False

    monkeypatch.setenv("CONTINUOUS_QUERY_CONFIRMATION", "wrong-string")
    response = client.get("/api/cloud/continuous-query/status")
    assert response.json()["armed"] is False


def test_status_armed_when_fully_configured(monkeypatch):
    _arm(monkeypatch)
    response = client.get("/api/cloud/continuous-query/status")
    body = response.json()
    assert body["armed"] is True
    assert body["lifecycle_state"] == "ARMED"


def test_start_rejected_when_disarmed(monkeypatch):
    _set_full_cloud_env(monkeypatch)
    response = client.post("/api/cloud/continuous-query/start")
    assert response.status_code == 409
    assert response.json()["detail"]["category"] == "CONTINUOUS_QUERY_NOT_ARMED"


def test_start_submits_and_reports_starting_state(monkeypatch):
    _arm(monkeypatch)
    with mock.patch("threading.Thread"):
        response = client.post("/api/cloud/continuous-query/start")
    assert response.status_code == 202
    body = response.json()
    assert_safe(body)
    assert body["lifecycle_state"] == "STARTING_QUERY"

    client.post("/api/cloud/continuous-query/stop")


def test_second_start_rejected_while_session_active(monkeypatch):
    _arm(monkeypatch)
    with mock.patch("threading.Thread"):
        first = client.post("/api/cloud/continuous-query/start")
        assert first.status_code == 202
        second = client.post("/api/cloud/continuous-query/start")
    assert second.status_code == 409
    assert second.json()["detail"]["category"] == "CONTINUOUS_QUERY_ALREADY_ACTIVE"

    client.post("/api/cloud/continuous-query/stop")


def test_stop_rejected_when_no_active_session(monkeypatch):
    _arm(monkeypatch)
    response = client.post("/api/cloud/continuous-query/stop")
    assert response.status_code == 409
    assert response.json()["detail"]["category"] == "CONTINUOUS_QUERY_NOT_STARTED"


def test_results_endpoint_returns_empty_when_no_session(monkeypatch):
    _arm(monkeypatch)
    with mock.patch(
        "app.language_benchmark_evidence_service.list_language_benchmark_data_points", return_value=[]
    ):
        response = client.get("/api/cloud/continuous-query/results")
    assert response.status_code == 200
    body = response.json()
    assert_safe(body)
    assert body["rows"] == []
    assert body["data_point"] is None
    assert "opposite" in body["disclaimer"].lower()


def test_no_continuous_query_endpoint_permits_unexpected_mutation_methods():
    allowed_by_path = {
        "/api/cloud/continuous-query/status": {"GET"},
        "/api/cloud/continuous-query/start": {"POST"},
        "/api/cloud/continuous-query/stop": {"POST"},
        "/api/cloud/continuous-query/results": {"GET"},
    }
    seen = set()
    for route in app.routes:
        path = getattr(route, "path", "")
        if path in allowed_by_path:
            methods = route.methods - {"HEAD", "OPTIONS"}
            assert methods == allowed_by_path[path], f"{path} allows {methods}"
            seen.add(path)
    assert seen == set(allowed_by_path)
