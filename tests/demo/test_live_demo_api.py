"""API-level tests for /api/cloud/live-demo/*.

All cloud services are mocked; no real Dataflow/Pub/Sub/BigQuery call
happens in this test suite.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from unittest import mock

import pytest
from fastapi.testclient import TestClient

from demo.app.live_demo_models import LiveDemoState
from demo.app.live_demo_registry import LiveDemoSession
from demo.app.main import app
from demo.shared.safety import assert_safe

client = TestClient(app)


@pytest.fixture(autouse=True)
def _isolated_live_demo_registries(tmp_path, monkeypatch):
    """These registries compute their file path at module-import time, so
    the generic conftest RUNTIME_DIR patch (applied per-test, after import)
    never reaches them -- isolate explicitly here instead."""
    import demo.app.cloud_job_registry as job_registry
    import demo.app.live_demo_registry as session_registry

    monkeypatch.setattr(job_registry, "REGISTRY_PATH", tmp_path / "cloud_job_registry.json")
    monkeypatch.setattr(session_registry, "SESSION_PATH", tmp_path / "live_demo_session.json")
    yield


def _set_full_cloud_env(monkeypatch):
    for name, value in {
        "GCP_PROJECT_ID": "sandbox-project",
        "GCP_REGION": "us-central1",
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
    }.items():
        monkeypatch.setenv(name, value)


def _arm(monkeypatch):
    _set_full_cloud_env(monkeypatch)
    monkeypatch.setenv("ENABLE_LIVE_DATAFLOW_DEMO_UI", "true")
    monkeypatch.setenv("LIVE_DEMO_CONFIRMATION", "I_CONFIRM_SYNTHETIC_SANDBOX_ONLY")


def test_status_reports_disarmed_by_default():
    response = client.get("/api/cloud/live-demo/status")
    assert response.status_code == 200
    body = response.json()
    assert_safe(body)
    assert body["armed"] is False
    assert body["lifecycle_state"] == "DISARMED"
    assert body["active"] is False


def test_status_requires_both_exact_arming_settings(monkeypatch):
    _set_full_cloud_env(monkeypatch)
    # Only one of the two live-demo-specific settings set -- must stay disarmed.
    monkeypatch.setenv("ENABLE_LIVE_DATAFLOW_DEMO_UI", "true")
    response = client.get("/api/cloud/live-demo/status")
    assert response.json()["armed"] is False

    monkeypatch.setenv("LIVE_DEMO_CONFIRMATION", "wrong-string")
    response = client.get("/api/cloud/live-demo/status")
    assert response.json()["armed"] is False


def test_status_armed_when_fully_configured(monkeypatch):
    _arm(monkeypatch)
    response = client.get("/api/cloud/live-demo/status")
    body = response.json()
    assert body["armed"] is True
    assert body["lifecycle_state"] == "ARMED"


def test_start_rejected_when_disarmed(monkeypatch):
    _set_full_cloud_env(monkeypatch)  # cloud gates open, but live-demo arming vars unset
    response = client.post("/api/cloud/live-demo/start", json={"scenario": "healthy_shadow_run"})
    assert response.status_code == 409
    assert response.json()["detail"]["category"] == "LIVE_DEMO_NOT_ARMED"


def test_start_rejects_unknown_scenario(monkeypatch):
    _arm(monkeypatch)
    response = client.post("/api/cloud/live-demo/start", json={"scenario": "not_a_real_scenario"})
    assert response.status_code == 422
    assert response.json()["detail"]["category"] == "INVALID_SCENARIO"


def test_start_rejects_extra_browser_fields(monkeypatch):
    """The browser may submit only `scenario` -- nothing else, ever."""
    _arm(monkeypatch)
    response = client.post(
        "/api/cloud/live-demo/start",
        json={
            "scenario": "healthy_shadow_run",
            "project": "some-other-project",
            "region": "us-east1",
            "job_id": "attacker-chosen-job-id",
            "topic": "arbitrary-topic",
            "table": "arbitrary-table",
            "service_account": "attacker@example.com",
            "payload": {"malicious": "data"},
            "sql": "DROP TABLE demo_metrics",
            "command": "rm -rf /",
        },
    )
    assert response.status_code == 422  # pydantic extra="forbid" rejects the body outright


def test_start_submits_and_reports_submitting_state(monkeypatch):
    _arm(monkeypatch)
    with mock.patch("threading.Thread"):
        response = client.post(
            "/api/cloud/live-demo/start", json={"scenario": "healthy_shadow_run"}
        )
    assert response.status_code == 202
    body = response.json()
    assert_safe(body)
    assert body["lifecycle_state"] == "SUBMITTING_DATAFLOW_JOB"
    assert body["scenario"] == "healthy_shadow_run"

    # Clean up the session this test created so later tests start fresh.
    client.post("/api/cloud/live-demo/stop")


def test_second_start_rejected_while_session_active(monkeypatch):
    _arm(monkeypatch)
    with mock.patch("threading.Thread"):
        first = client.post("/api/cloud/live-demo/start", json={"scenario": "healthy_shadow_run"})
        assert first.status_code == 202
        second = client.post(
            "/api/cloud/live-demo/start", json={"scenario": "validation_rejection"}
        )
    assert second.status_code == 409
    assert second.json()["detail"]["category"] == "LIVE_DEMO_ALREADY_ACTIVE"

    client.post("/api/cloud/live-demo/stop")


def test_stop_rejected_when_no_active_session(monkeypatch):
    _arm(monkeypatch)
    response = client.post("/api/cloud/live-demo/stop")
    assert response.status_code == 409
    assert response.json()["detail"]["category"] == "LIVE_DEMO_NOT_STARTED"


def test_stop_endpoint_accepts_no_body_and_no_job_id(monkeypatch):
    """POST /stop must not accept any parameters at all -- an arbitrary
    job id in a request body must simply be ignored/rejected, never used."""
    _arm(monkeypatch)
    with mock.patch("threading.Thread"):
        client.post("/api/cloud/live-demo/start", json={"scenario": "healthy_shadow_run"})

    # Even if a client tries to sneak a job_id into the body, the stop
    # endpoint takes no request body at all -- FastAPI ignores it since
    # no body parameter is declared on the route. (threading.Thread was
    # mocked above, so no job_id was ever assigned to the session; stop
    # therefore closes it out locally and immediately, which is correct.)
    response = client.post("/api/cloud/live-demo/stop", json={"job_id": "attacker-supplied"})
    assert response.status_code == 200
    assert response.json()["lifecycle_state"] in ("STOPPING_RUNNER", "RUNNER_STOPPED")


def test_timeline_and_metrics_endpoints_require_active_session(monkeypatch):
    _arm(monkeypatch)
    assert client.get("/api/cloud/live-demo/timeline").status_code == 409
    assert client.get("/api/cloud/live-demo/metrics").status_code == 409
    assert client.get("/api/cloud/live-demo/runner").status_code == 409


def test_no_live_demo_endpoint_permits_unexpected_mutation_methods():
    allowed_by_path = {
        "/api/cloud/live-demo/status": {"GET"},
        "/api/cloud/live-demo/start": {"POST"},
        "/api/cloud/live-demo/stop": {"POST"},
        "/api/cloud/live-demo/timeline": {"GET"},
        "/api/cloud/live-demo/metrics": {"GET"},
        "/api/cloud/live-demo/runner": {"GET"},
    }
    seen = set()
    for route in app.routes:
        path = getattr(route, "path", "")
        if path in allowed_by_path:
            methods = route.methods - {"HEAD", "OPTIONS"}
            assert methods == allowed_by_path[path], f"{path} allows {methods}"
            seen.add(path)
    assert seen == set(allowed_by_path)
