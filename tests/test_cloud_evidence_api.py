"""API-level tests for the /api/cloud/evidence/* endpoints.

All cloud services are mocked; no real BigQuery or Dataflow call happens
in this test suite.
"""
from __future__ import annotations

from unittest import mock

from fastapi.testclient import TestClient

from app.cloud_evidence_models import CloudRunSummary
from app.cloud_job_registry import JobRegistryEntry
from app.main import app
from shared.safety import assert_safe

client = TestClient(app)


def test_evidence_status_reports_not_configured_by_default():
    response = client.get("/api/cloud/evidence/status")
    assert response.status_code == 200
    body = response.json()
    assert_safe(body)
    assert body["dashboard_mode"] == "CLOUD_NOT_CONFIGURED"
    assert body["job_linkage_status"] == "UNLINKED"


def test_evidence_runs_rejects_when_not_configured():
    response = client.get("/api/cloud/evidence/runs")
    assert response.status_code == 409
    assert response.json()["detail"]["category"] == "CLOUD_EVIDENCE_NOT_CONFIGURED"


def test_evidence_run_detail_rejects_unknown_run_id_when_configured(monkeypatch):
    monkeypatch.setenv("GCP_PROJECT_ID", "sandbox-project")
    monkeypatch.setenv("GCP_REGION", "us-central1")
    monkeypatch.setenv("GCS_BUCKET", "sandbox-bucket")
    monkeypatch.setenv("PUBSUB_INPUT_SUBSCRIPTION", "sandbox-synthetic-events-sub")
    monkeypatch.setenv("PUBSUB_TELEMETRY_TOPIC", "sandbox-pipeline-telemetry")
    monkeypatch.setenv("PUBSUB_TELEMETRY_SUBSCRIPTION", "sandbox-dashboard-telemetry-sub")
    monkeypatch.setenv("BQ_DATASET", "beam_sandbox_demo")
    monkeypatch.setenv("BQ_METRICS_TABLE", "demo_metrics")
    monkeypatch.setenv("BQ_RUN_EVENTS_TABLE", "demo_run_events")

    with mock.patch("app.dataflow_evidence_service.list_known_runs", return_value=[]):
        response = client.get("/api/cloud/evidence/runs/does-not-exist")
    assert response.status_code == 404


def test_evidence_run_detail_returns_known_run(monkeypatch):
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
    }.items():
        monkeypatch.setenv(name, value)

    known_run = CloudRunSummary(
        run_id="run-1",
        scenario="healthy_shadow_run",
        synthetic_shop_id=90001,
        metric_date="2026-07-01",
        reconciliation_status="FULL_MATCH",
        processed_at="2026-07-01T00:00:00+00:00",
    )
    with mock.patch("app.dataflow_evidence_service.list_known_runs", return_value=[known_run]):
        response = client.get("/api/cloud/evidence/runs/run-1")
    assert response.status_code == 200
    assert response.json()["run_id"] == "run-1"


def test_evidence_pii_hash_demo_not_configured_by_default(monkeypatch):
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
    }.items():
        monkeypatch.setenv(name, value)
    # BQ_PII_HASH_TABLE deliberately left unset.

    known_run = CloudRunSummary(
        run_id="run-1",
        scenario="healthy_shadow_run",
        synthetic_shop_id=90001,
        metric_date="2026-07-01",
        reconciliation_status="FULL_MATCH",
        processed_at="2026-07-01T00:00:00+00:00",
    )
    with mock.patch("app.dataflow_evidence_service.list_known_runs", return_value=[known_run]):
        response = client.get("/api/cloud/evidence/runs/run-1/pii-hash-demo")
    assert response.status_code == 409
    assert response.json()["detail"]["category"] == "PII_HASH_EVIDENCE_NOT_CONFIGURED"


def test_evidence_pii_hash_demo_returns_rows_when_configured(monkeypatch):
    from app.cloud_evidence_models import CloudPiiHashRow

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
        "BQ_PII_HASH_TABLE": "demo_pii_hash_events",
    }.items():
        monkeypatch.setenv(name, value)

    known_run = CloudRunSummary(
        run_id="run-1",
        scenario="healthy_shadow_run",
        synthetic_shop_id=90001,
        metric_date="2026-07-01",
        reconciliation_status="FULL_MATCH",
        processed_at="2026-07-01T00:00:00+00:00",
    )
    pii_row = CloudPiiHashRow(
        run_id="run-1",
        scenario="healthy_shadow_run",
        synthetic_shop_id=90001,
        metric_date="2026-07-01",
        sequence=1,
        pii_kind="phone_number",
        hash_algorithm="sha256",
        hash_value="abc123",
        hashed_at="2026-07-01T00:00:00+00:00",
    )
    with mock.patch(
        "app.dataflow_evidence_service.list_known_runs", return_value=[known_run]
    ), mock.patch(
        "app.dataflow_evidence_service._fetch_run_pii_hash_rows", return_value=[pii_row]
    ):
        response = client.get("/api/cloud/evidence/runs/run-1/pii-hash-demo")
    assert response.status_code == 200
    body = response.json()
    assert len(body) == 1
    assert body[0]["hash_value"] == "abc123"
    assert "source_value" not in body[0]
    assert_safe(body)


def test_job_summary_rejects_id_not_in_registry(monkeypatch):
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
    }.items():
        monkeypatch.setenv(name, value)

    with mock.patch("app.main.get_approved_job", return_value=None):
        response = client.get("/api/cloud/evidence/jobs/some-random-job-id/summary")
    assert response.status_code == 404


def test_job_summary_only_uses_registry_job_never_browser_value(monkeypatch):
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
    }.items():
        monkeypatch.setenv(name, value)

    registered_entry = JobRegistryEntry(
        job_id="the-real-registered-job-id",
        job_name="beam-sandbox-demo-1",
        region="us-central1",
        submitted_at="2026-01-01T00:00:00+00:00",
        job_state_at_submission="SUBMITTED",
        runner="DataflowRunner",
        mode="cloud",
    )
    # Browser supplies a DIFFERENT id than what's registered -- must be rejected.
    with mock.patch("app.main.get_approved_job", return_value=registered_entry):
        response = client.get(
            "/api/cloud/evidence/jobs/an-id-the-browser-made-up/summary"
        )
    assert response.status_code == 404


def test_no_evidence_endpoint_permits_mutation_methods():
    """/api/cloud/evidence/* must expose GET only -- no POST/PUT/PATCH/DELETE."""
    evidence_paths = {
        route.path
        for route in app.routes
        if getattr(route, "path", "").startswith("/api/cloud/evidence")
    }
    assert evidence_paths, "expected evidence routes to be registered"
    for route in app.routes:
        if getattr(route, "path", "").startswith("/api/cloud/evidence"):
            methods = route.methods - {"HEAD", "OPTIONS"}
            assert methods == {"GET"}, f"{route.path} allows non-GET methods: {methods}"


def test_browser_javascript_never_references_cloud_apis_directly():
    from pathlib import Path

    js_path = Path(__file__).resolve().parent.parent / "app" / "static" / "app.js"
    text = js_path.read_text(encoding="utf-8")
    for forbidden in ("googleapis.com", "bigquery.googleapis", "dataflow.googleapis", "pubsub.googleapis"):
        assert forbidden not in text
