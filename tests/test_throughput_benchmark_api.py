"""API-level tests for /api/cloud/throughput-benchmark/*.

All cloud services are mocked; no real Dataflow/Pub/Sub/BigQuery call
happens in this test suite. Mirrors tests/test_live_demo_api.py.
"""
from __future__ import annotations

from unittest import mock

import pytest
from fastapi.testclient import TestClient

from app.main import app
from app.throughput_benchmark_models import ThroughputBenchmarkState
from app.throughput_benchmark_registry import ThroughputBenchmarkSession
from shared.safety import assert_safe

client = TestClient(app)


@pytest.fixture(autouse=True)
def _isolated_throughput_benchmark_registries(tmp_path, monkeypatch):
    """These registries compute their file path at module-import time, so
    the generic conftest RUNTIME_DIR patch (applied per-test, after import)
    never reaches them -- isolate explicitly here instead."""
    import app.throughput_benchmark_job_registry as job_registry
    import app.throughput_benchmark_registry as session_registry
    import app.throughput_benchmark_sweep_registry as sweep_registry
    import app.throughput_benchmark_sweep_service as sweep_service
    import app.throughput_benchmark_timing_registry as timing_registry

    monkeypatch.setattr(
        job_registry, "REGISTRY_PATH", tmp_path / "throughput_benchmark_job_registry.json"
    )
    monkeypatch.setattr(
        session_registry, "SESSION_PATH", tmp_path / "throughput_benchmark_session.json"
    )
    monkeypatch.setattr(
        sweep_registry, "SESSION_PATH", tmp_path / "throughput_benchmark_sweep_session.json"
    )
    monkeypatch.setattr(
        timing_registry, "TIMING_PATH", tmp_path / "throughput_benchmark_timing.json"
    )
    sweep_service._stop_event.clear()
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
        "PUBSUB_BENCHMARK_TOPIC": "sandbox-throughput-benchmark-events",
        "PUBSUB_BENCHMARK_SUBSCRIPTION": "sandbox-throughput-benchmark-events-sub",
        "BQ_THROUGHPUT_BENCHMARK_TABLE": "demo_throughput_benchmark_results",
    }.items():
        monkeypatch.setenv(name, value)


def _arm(monkeypatch):
    _set_full_cloud_env(monkeypatch)
    monkeypatch.setenv("ENABLE_THROUGHPUT_BENCHMARK_UI", "true")
    monkeypatch.setenv("THROUGHPUT_BENCHMARK_CONFIRMATION", "I_CONFIRM_SYNTHETIC_SANDBOX_ONLY")


def test_status_reports_disarmed_by_default():
    response = client.get("/api/cloud/throughput-benchmark/status")
    assert response.status_code == 200
    body = response.json()
    assert_safe(body)
    assert body["armed"] is False
    assert body["lifecycle_state"] == "DISARMED"
    assert body["active"] is False
    assert body["auto_stop"] is False
    assert body["runner_reached_running"] is False


def test_start_defaults_to_auto_stop_false(monkeypatch):
    _arm(monkeypatch)
    with mock.patch("threading.Thread"):
        response = client.post(
            "/api/cloud/throughput-benchmark/start", json={"size_tier": "10KB"}
        )
    assert response.status_code == 202
    assert response.json()["auto_stop"] is False

    client.post("/api/cloud/throughput-benchmark/stop")


def test_start_accepts_auto_stop_true(monkeypatch):
    _arm(monkeypatch)
    with mock.patch("threading.Thread"):
        response = client.post(
            "/api/cloud/throughput-benchmark/start",
            json={"size_tier": "10KB", "auto_stop": True},
        )
    assert response.status_code == 202
    assert response.json()["auto_stop"] is True

    client.post("/api/cloud/throughput-benchmark/stop")


def test_status_requires_both_exact_arming_settings(monkeypatch):
    _set_full_cloud_env(monkeypatch)
    monkeypatch.setenv("ENABLE_THROUGHPUT_BENCHMARK_UI", "true")
    response = client.get("/api/cloud/throughput-benchmark/status")
    assert response.json()["armed"] is False

    monkeypatch.setenv("THROUGHPUT_BENCHMARK_CONFIRMATION", "wrong-string")
    response = client.get("/api/cloud/throughput-benchmark/status")
    assert response.json()["armed"] is False


def test_status_armed_when_fully_configured(monkeypatch):
    _arm(monkeypatch)
    response = client.get("/api/cloud/throughput-benchmark/status")
    body = response.json()
    assert body["armed"] is True
    assert body["lifecycle_state"] == "ARMED"


def test_start_rejected_when_disarmed(monkeypatch):
    _set_full_cloud_env(monkeypatch)  # cloud gates open, but benchmark arming vars unset
    response = client.post("/api/cloud/throughput-benchmark/start", json={"size_tier": "10KB"})
    assert response.status_code == 409
    assert response.json()["detail"]["category"] == "THROUGHPUT_BENCHMARK_NOT_ARMED"


def test_start_rejects_unknown_size_tier(monkeypatch):
    _arm(monkeypatch)
    response = client.post("/api/cloud/throughput-benchmark/start", json={"size_tier": "1GB"})
    assert response.status_code == 422
    assert response.json()["detail"]["category"] == "INVALID_SIZE_TIER"


def test_start_rejects_extra_browser_fields(monkeypatch):
    """The browser may submit only `size_tier` -- nothing else, ever."""
    _arm(monkeypatch)
    response = client.post(
        "/api/cloud/throughput-benchmark/start",
        json={
            "size_tier": "10KB",
            "project": "some-other-project",
            "region": "us-east1",
            "job_id": "attacker-chosen-job-id",
            "topic": "arbitrary-topic",
            "table": "arbitrary-table",
            "service_account": "attacker@example.com",
            "message_count": 999999,
            "sql": "DROP TABLE demo_throughput_benchmark_results",
            "command": "rm -rf /",
        },
    )
    assert response.status_code == 422  # pydantic extra="forbid" rejects the body outright


def test_start_submits_and_reports_submitting_state(monkeypatch):
    _arm(monkeypatch)
    with mock.patch("threading.Thread"):
        response = client.post(
            "/api/cloud/throughput-benchmark/start", json={"size_tier": "10KB"}
        )
    assert response.status_code == 202
    body = response.json()
    assert_safe(body)
    assert body["lifecycle_state"] == "SUBMITTING_DATAFLOW_JOB"
    assert body["size_tier"] == "10KB"

    client.post("/api/cloud/throughput-benchmark/stop")


def test_second_start_rejected_while_session_active(monkeypatch):
    _arm(monkeypatch)
    with mock.patch("threading.Thread"):
        first = client.post("/api/cloud/throughput-benchmark/start", json={"size_tier": "10KB"})
        assert first.status_code == 202
        second = client.post(
            "/api/cloud/throughput-benchmark/start", json={"size_tier": "100KB"}
        )
    assert second.status_code == 409
    assert second.json()["detail"]["category"] == "THROUGHPUT_BENCHMARK_ALREADY_ACTIVE"

    client.post("/api/cloud/throughput-benchmark/stop")


def test_stop_rejected_when_no_active_session(monkeypatch):
    _arm(monkeypatch)
    response = client.post("/api/cloud/throughput-benchmark/stop")
    assert response.status_code == 409
    assert response.json()["detail"]["category"] == "THROUGHPUT_BENCHMARK_NOT_STARTED"


def test_stop_endpoint_accepts_no_body_and_no_job_id(monkeypatch):
    """POST /stop must not accept any parameters at all -- an arbitrary
    job id in a request body must simply be ignored/rejected, never used."""
    _arm(monkeypatch)
    with mock.patch("threading.Thread"):
        client.post("/api/cloud/throughput-benchmark/start", json={"size_tier": "10KB"})

    response = client.post(
        "/api/cloud/throughput-benchmark/stop", json={"job_id": "attacker-supplied"}
    )
    assert response.status_code == 200
    assert response.json()["lifecycle_state"] in ("STOPPING_RUNNER", "RUNNER_STOPPED")


def test_runner_endpoint_requires_active_session(monkeypatch):
    _arm(monkeypatch)
    assert client.get("/api/cloud/throughput-benchmark/runner").status_code == 409


def test_runner_endpoint_reports_real_stage_progress_and_bigquery_requery(monkeypatch):
    """The step-flow UI's live data comes from this endpoint -- confirm
    stage_counters and a live BigQuery row count both reach the response."""
    _arm(monkeypatch)
    from app.cloud_job_registry import JobRegistryEntry
    from app.throughput_benchmark_job_registry import append_job_registry_entry
    from app.throughput_benchmark_registry import try_start_session

    try_start_session(
        ThroughputBenchmarkSession(
            run_id="run-throughput-benchmark-10kb-runnertest",
            size_tier="10KB",
            state=ThroughputBenchmarkState.WAITING_FOR_CLOUD_EVIDENCE,
            started_at="2026-01-01T00:00:00+00:00",
            watchdog_deadline="2026-01-01T00:10:00+00:00",
            job_id="job-runner-test",
            published_message_count=5,
        )
    )
    append_job_registry_entry(
        JobRegistryEntry(
            job_id="job-runner-test",
            job_name="sandbox-throughput-benchmark-10kb-x",
            region="northamerica-northeast2",
            submitted_at="2026-01-01T00:00:00+00:00",
            job_state_at_submission="SUBMITTED",
            runner="DataflowRunner",
            mode="throughput_benchmark",
            linked_run_ids=["run-throughput-benchmark-10kb-runnertest"],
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
        "app.throughput_benchmark_evidence_service.get_job_metrics_snapshot",
        return_value={
            "vcpu_count": 2.0,
            "memory_gb": 7.5,
            "total_vcpu_seconds": 10.0,
            "total_memory_mb_seconds": 10.0,
            "messages_valid": 3,
            "messages_invalid": 0,
            "messages_encrypted": 2,
        },
    ), mock.patch(
        "app.throughput_benchmark_evidence_service.count_benchmark_rows", return_value=2
    ):
        response = client.get("/api/cloud/throughput-benchmark/runner")

    assert response.status_code == 200
    body = response.json()
    assert_safe(body)
    assert body["stage_counters"] == {"messages_valid": 3, "messages_invalid": 0, "messages_encrypted": 2}
    assert body["rows_confirmed_in_bigquery"] == 2
    assert body["expected_row_count"] == 5

    client.post("/api/cloud/throughput-benchmark/stop")


def test_results_endpoint_returns_empty_list_when_unconfigured():
    response = client.get("/api/cloud/throughput-benchmark/results")
    assert response.status_code == 200
    body = response.json()
    assert_safe(body)
    assert body["data_points"] == []
    assert "estimate" in body["disclaimer"].lower()


def test_results_endpoint_returns_empty_list_when_armed_but_no_runs_yet(monkeypatch):
    _arm(monkeypatch)
    response = client.get("/api/cloud/throughput-benchmark/results")
    assert response.status_code == 200
    assert response.json()["data_points"] == []


def test_no_throughput_benchmark_endpoint_permits_unexpected_mutation_methods():
    allowed_by_path = {
        "/api/cloud/throughput-benchmark/status": {"GET"},
        "/api/cloud/throughput-benchmark/start": {"POST"},
        "/api/cloud/throughput-benchmark/stop": {"POST"},
        "/api/cloud/throughput-benchmark/runner": {"GET"},
        "/api/cloud/throughput-benchmark/results": {"GET"},
        "/api/cloud/throughput-benchmark/sweep/status": {"GET"},
        "/api/cloud/throughput-benchmark/sweep/start": {"POST"},
        "/api/cloud/throughput-benchmark/sweep/stop": {"POST"},
    }
    seen = set()
    for route in app.routes:
        path = getattr(route, "path", "")
        if path in allowed_by_path:
            methods = route.methods - {"HEAD", "OPTIONS"}
            assert methods == allowed_by_path[path], f"{path} allows {methods}"
            seen.add(path)
    assert seen == set(allowed_by_path)


def test_no_new_route_collides_with_existing_paths():
    # A (path, method) pair should never be registered twice -- a route
    # accidentally redefined would silently shadow the earlier one. Some
    # paths (e.g. /api/runs) legitimately have more than one HTTP method,
    # so the path alone is not a unique key.
    seen: set[tuple[str, str]] = set()
    for route in app.routes:
        path = getattr(route, "path", None)
        methods = getattr(route, "methods", None)
        if path is None or methods is None:
            continue
        for method in methods:
            key = (path, method)
            assert key not in seen, f"duplicate route registered: {key}"
            seen.add(key)


# --- Sweep endpoints ----------------------------------------------------


def test_sweep_status_reports_idle_by_default():
    response = client.get("/api/cloud/throughput-benchmark/sweep/status")
    assert response.status_code == 200
    body = response.json()
    assert_safe(body)
    assert body["state"] == "IDLE"
    assert body["active"] is False
    assert body["size_tiers"] == ["1KB", "10KB", "20KB", "50KB", "100KB", "1MB", "2MB", "5MB"]


def test_sweep_start_rejected_when_disarmed(monkeypatch):
    _set_full_cloud_env(monkeypatch)
    response = client.post("/api/cloud/throughput-benchmark/sweep/start")
    assert response.status_code == 409
    assert response.json()["detail"]["category"] == "SWEEP_NOT_ARMED"


def test_sweep_start_submits_and_reports_running_state(monkeypatch):
    _arm(monkeypatch)
    with mock.patch("threading.Thread"):
        response = client.post("/api/cloud/throughput-benchmark/sweep/start")
    assert response.status_code == 202
    body = response.json()
    assert_safe(body)
    assert body["state"] == "RUNNING"
    assert body["size_tiers"][0] == "1KB"

    client.post("/api/cloud/throughput-benchmark/sweep/stop")


def test_sweep_start_rejected_when_plain_benchmark_active(monkeypatch):
    _arm(monkeypatch)
    with mock.patch("threading.Thread"):
        first = client.post(
            "/api/cloud/throughput-benchmark/start", json={"size_tier": "10KB"}
        )
        assert first.status_code == 202
        second = client.post("/api/cloud/throughput-benchmark/sweep/start")
    assert second.status_code == 409
    assert second.json()["detail"]["category"] == "BENCHMARK_ALREADY_ACTIVE"

    client.post("/api/cloud/throughput-benchmark/stop")


def test_sweep_stop_rejected_when_no_sweep_active(monkeypatch):
    _arm(monkeypatch)
    response = client.post("/api/cloud/throughput-benchmark/sweep/stop")
    assert response.status_code == 409
    assert response.json()["detail"]["category"] == "SWEEP_NOT_STARTED"


def test_sweep_stop_accepts_no_body(monkeypatch):
    _arm(monkeypatch)
    with mock.patch("threading.Thread"):
        client.post("/api/cloud/throughput-benchmark/sweep/start")

    response = client.post("/api/cloud/throughput-benchmark/sweep/stop")
    assert response.status_code == 200
    assert response.json()["state"] == "STOPPED"
