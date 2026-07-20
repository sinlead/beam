"""Unit tests for app/dataflow_evidence_service.py.

All BigQuery and Dataflow API calls are mocked here -- no real network
call or credential is ever used in this test suite.
"""
from __future__ import annotations

from unittest import mock

import pytest

from app.cloud_job_registry import JobRegistryEntry
from app.dataflow_evidence_service import (
    BigQueryEvidenceUnavailable,
    PiiHashEvidenceNotConfigured,
    UnknownRunId,
    get_dataflow_job_metrics,
    get_dataflow_job_summary,
    get_run_metrics,
    get_run_pii_hash_evidence,
    get_run_timeline,
    is_job_running,
    list_known_runs,
)
from app.settings import Settings
from shared.safety import SafetyViolation, assert_safe


def _settings(**overrides) -> Settings:
    base = dict(
        gcp_project_id="sandbox-project",
        gcp_region="us-central1",
        gcs_bucket="sandbox-bucket",
        pubsub_input_subscription="sandbox-synthetic-events-sub",
        pubsub_telemetry_topic="sandbox-pipeline-telemetry",
        pubsub_telemetry_subscription="sandbox-dashboard-telemetry-sub",
        bq_dataset="beam_sandbox_demo",
        bq_metrics_table="demo_metrics",
        bq_run_events_table="demo_run_events",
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


class FakeRow:
    def __init__(self, data: dict):
        self._data = data

    def items(self):
        return self._data.items()


class FakeQueryJob:
    def __init__(self, rows):
        self._rows = rows

    def result(self):
        return self._rows


class FakeBigQueryClient:
    def __init__(self, rows):
        self._rows = rows
        self.last_query = None
        self.last_job_config = None

    def query(self, query, job_config=None):
        self.last_query = query
        self.last_job_config = job_config
        return FakeQueryJob(self._rows)


_METRIC_ROW = {
    "run_id": "run-healthy_shadow_run-cloud-abc123",
    "scenario": "healthy_shadow_run",
    "synthetic_shop_id": 90001,
    "metric_date": None,
    "window_start": None,
    "window_end": None,
    "sessions_count": 2400,
    "conversion_rate": 0.0179166667,
    "order_count": 43,
    "average_order_value": None,
    "revenue": None,
    "registered_members": 6,
    "invalid_record_count": 0,
    "reconciliation_status": "FULL_MATCH",
    "processed_at": None,
}


def test_list_known_runs_queries_only_configured_table():
    settings = _settings()
    fake_client = FakeBigQueryClient(
        [
            FakeRow(
                {
                    "run_id": "run-1",
                    "scenario": "healthy_shadow_run",
                    "synthetic_shop_id": 90001,
                    "metric_date": "2026-07-01",
                    "reconciliation_status": "FULL_MATCH",
                    "processed_at": "2026-07-01T00:00:00+00:00",
                }
            )
        ]
    )
    with mock.patch(
        "app.dataflow_evidence_service._bigquery_client", return_value=fake_client
    ):
        runs = list_known_runs(settings)

    assert len(runs) == 1
    assert runs[0].run_id == "run-1"
    assert "sandbox-project.beam_sandbox_demo.demo_metrics" in fake_client.last_query
    assert "LIMIT" in fake_client.last_query
    # No arbitrary table can ever be targeted -- it's always derived from settings.
    assert "demo_run_events" not in fake_client.last_query


def test_get_run_metrics_uses_parameterized_query():
    settings = _settings()
    fake_client = FakeBigQueryClient([FakeRow(dict(_METRIC_ROW, metric_date="2026-07-01",
                                                    window_start="2026-07-01T00:00:00+00:00",
                                                    window_end="2026-07-02T00:00:00+00:00",
                                                    average_order_value="280.50",
                                                    revenue="12061.50",
                                                    processed_at="2026-07-01T01:00:00+00:00"))])

    with mock.patch(
        "app.dataflow_evidence_service.list_known_runs",
        return_value=[mock.Mock(run_id="run-healthy_shadow_run-cloud-abc123")],
    ), mock.patch(
        "app.dataflow_evidence_service._bigquery_client", return_value=fake_client
    ):
        rows = get_run_metrics("run-healthy_shadow_run-cloud-abc123", settings)

    assert len(rows) == 1
    assert rows[0].sessions_count == 2400
    assert "WHERE run_id = @run_id" in fake_client.last_query
    params = fake_client.last_job_config.query_parameters
    assert len(params) == 1
    assert params[0].name == "run_id"
    assert params[0].value == "run-healthy_shadow_run-cloud-abc123"


def test_get_run_metrics_rejects_unknown_run_id():
    settings = _settings()
    with mock.patch("app.dataflow_evidence_service.list_known_runs", return_value=[]):
        with pytest.raises(UnknownRunId):
            get_run_metrics("does-not-exist", settings)


def test_get_run_timeline_orders_by_sequence_in_sql():
    settings = _settings()
    fake_client = FakeBigQueryClient(
        [
            FakeRow(
                {
                    "run_id": "run-1",
                    "scenario": "healthy_shadow_run",
                    "synthetic_shop_id": 90001,
                    "metric_date": "2026-07-01",
                    "stage": "SOURCE_READ",
                    "event_type": None,
                    "count_delta": 51,
                    "status": "PASS",
                    "reason_code": None,
                    "event_time": "2026-07-01T00:00:00+00:00",
                    "sequence": 1,
                }
            )
        ]
    )
    with mock.patch(
        "app.dataflow_evidence_service.list_known_runs",
        return_value=[mock.Mock(run_id="run-1")],
    ), mock.patch(
        "app.dataflow_evidence_service._bigquery_client", return_value=fake_client
    ):
        events = get_run_timeline("run-1", settings)

    assert len(events) == 1
    assert "ORDER BY sequence" in fake_client.last_query
    assert "LIMIT" in fake_client.last_query


def test_get_run_timeline_rejects_unknown_run_id():
    settings = _settings()
    with mock.patch("app.dataflow_evidence_service.list_known_runs", return_value=[]):
        with pytest.raises(UnknownRunId):
            get_run_timeline("does-not-exist", settings)


def test_bigquery_failures_are_wrapped_safely():
    settings = _settings()
    with mock.patch(
        "app.dataflow_evidence_service._bigquery_client", side_effect=RuntimeError("boom, credentials=xyz")
    ):
        with pytest.raises(BigQueryEvidenceUnavailable):
            list_known_runs(settings)


def test_get_run_pii_hash_evidence_rejects_unknown_run_id():
    settings = _settings()
    with mock.patch("app.dataflow_evidence_service.list_known_runs", return_value=[]):
        with pytest.raises(UnknownRunId):
            get_run_pii_hash_evidence("does-not-exist", settings)


def test_get_run_pii_hash_evidence_not_configured_by_default():
    """BQ_PII_HASH_TABLE is opt-in: unset by default, so this evidence is
    reported as not-configured rather than attempting a BigQuery call."""
    settings = _settings()  # bq_pii_hash_table defaults to None
    with mock.patch(
        "app.dataflow_evidence_service.list_known_runs",
        return_value=[mock.Mock(run_id="run-1")],
    ):
        with pytest.raises(PiiHashEvidenceNotConfigured):
            get_run_pii_hash_evidence("run-1", settings)


def test_get_run_pii_hash_evidence_queries_configured_table():
    settings = _settings(bq_pii_hash_table="demo_pii_hash_events")
    fake_client = FakeBigQueryClient(
        [
            FakeRow(
                {
                    "run_id": "run-1",
                    "scenario": "healthy_shadow_run",
                    "synthetic_shop_id": 90001,
                    "metric_date": "2026-07-01",
                    "sequence": 1,
                    "pii_kind": "phone_number",
                    "hash_algorithm": "sha256",
                    "hash_value": "abc123",
                    "hashed_at": "2026-07-01T00:00:00+00:00",
                }
            )
        ]
    )
    with mock.patch(
        "app.dataflow_evidence_service.list_known_runs",
        return_value=[mock.Mock(run_id="run-1")],
    ), mock.patch(
        "app.dataflow_evidence_service._bigquery_client", return_value=fake_client
    ):
        rows = get_run_pii_hash_evidence("run-1", settings)

    assert len(rows) == 1
    assert rows[0].hash_value == "abc123"
    assert "sandbox-project.beam_sandbox_demo.demo_pii_hash_events" in fake_client.last_query
    assert "ORDER BY sequence" in fake_client.last_query


def test_row_with_forbidden_key_is_rejected():
    from app.dataflow_evidence_service import _row_to_safe_dict

    with pytest.raises(SafetyViolation):
        _row_to_safe_dict(FakeRow({"run_id": "run-1", "customer_email": "x@example.com"}))


# --- Dataflow API sanitization ----------------------------------------------


class FakeResponse:
    def __init__(self, payload):
        self._payload = payload

    def raise_for_status(self):
        return None

    def json(self):
        return self._payload


class FakeSession:
    def __init__(self, payload):
        self._payload = payload
        self.requested_urls = []

    def get(self, url, timeout=None):
        self.requested_urls.append(url)
        return FakeResponse(self._payload)


def _registry_entry(**overrides) -> JobRegistryEntry:
    base = dict(
        job_id="2026-07-06_13_56_11-8950189217311428012",
        job_name="beam-sandbox-demo-1783371361",
        region="northamerica-northeast2",
        submitted_at="2026-07-06T20:56:12+00:00",
        job_state_at_submission="SUBMITTED",
        runner="DataflowRunner",
        mode="cloud",
        linked_run_ids=[],
    )
    base.update(overrides)
    return JobRegistryEntry(**base)


def test_job_summary_sanitizes_raw_response_to_allowed_fields_only():
    settings = _settings()
    raw = {
        "name": "beam-sandbox-demo-1783371361",
        "currentState": "JOB_STATE_CANCELLED",
        "type": "JOB_TYPE_STREAMING",
        "createTime": "2026-07-06T20:56:12Z",
        "currentStateTime": "2026-07-06T21:20:00Z",
        "requestedState": "JOB_STATE_CANCELLED",
        # Fields that must NEVER reach the dashboard:
        "serviceAccountEmail": "sneaky@example.iam.gserviceaccount.com",
        "environment": {"userAgent": {"internal-secret-token": "abc123"}},
    }
    entry = _registry_entry()
    with mock.patch(
        "app.dataflow_evidence_service._authorized_session", return_value=FakeSession(raw)
    ):
        summary = get_dataflow_job_summary(entry, settings)

    dumped = summary.model_dump()
    assert_safe(dumped)
    assert "serviceAccountEmail" not in dumped.values()
    assert dumped["runner_state"] == "CANCELLED"
    assert dumped["job_type"] == "STREAMING"
    assert "console.cloud.google.com" in dumped["console_url"]


def test_job_summary_never_uses_browser_supplied_id_for_the_outbound_call():
    """The endpoint layer only ever passes the backend's own registry entry;
    this test locks in that the outbound URL is built from entry.job_id."""
    settings = _settings()
    entry = _registry_entry(job_id="the-real-approved-job-id")
    session = FakeSession({"currentState": "JOB_STATE_RUNNING", "name": "n", "type": "t"})
    with mock.patch("app.dataflow_evidence_service._authorized_session", return_value=session):
        get_dataflow_job_summary(entry, settings)
    assert any("the-real-approved-job-id" in url for url in session.requested_urls)


def test_is_job_running_true_only_for_running_state():
    settings = _settings()
    entry = _registry_entry()
    session = FakeSession({"currentState": "JOB_STATE_RUNNING", "name": "n", "type": "t"})
    with mock.patch("app.dataflow_evidence_service._authorized_session", return_value=session):
        assert is_job_running(entry, settings) is True

    session_cancelled = FakeSession({"currentState": "JOB_STATE_CANCELLED", "name": "n", "type": "t"})
    with mock.patch(
        "app.dataflow_evidence_service._authorized_session", return_value=session_cancelled
    ):
        assert is_job_running(entry, settings) is False


def test_dataflow_metrics_namespace_allowlisting():
    settings = _settings()
    entry = _registry_entry()
    raw_metrics = {
        "metrics": [
            # A real, matching user counter -- should be surfaced.
            {
                "name": {
                    "name": "orders_dbt_compatible",
                    "origin": "user",
                    "context": {"namespace": "sandbox_beam_demo"},
                },
                "scalar": 10,
            },
            # Right name, wrong origin -- must NOT be surfaced as ours.
            {
                "name": {"name": "orders_excluded", "origin": "dataflow/v1b3", "context": {}},
                "scalar": 999,
            },
            # A system metric outside our allowlist entirely -- ignored.
            {
                "name": {"name": "TotalVcpuTime", "origin": "dataflow/v1b3", "context": {}},
                "scalar": 1500,
            },
        ]
    }
    with mock.patch(
        "app.dataflow_evidence_service._authorized_session",
        return_value=FakeSession(raw_metrics),
    ):
        result = get_dataflow_job_metrics(entry, settings)

    by_name = {c.name: c for c in result.counters}
    assert by_name["orders_dbt_compatible"].status == "ACTUAL_DATAFLOW_METRIC"
    assert by_name["orders_dbt_compatible"].value == 10
    # Wrong-origin same-name metric must not leak through as ours.
    assert by_name["orders_excluded"].status == "NOT_AVAILABLE_FROM_DATAFLOW"
    assert by_name["orders_excluded"].value is None
    # Every other expected counter not present in the response is also unavailable.
    assert by_name["session_events_valid"].status == "NOT_AVAILABLE_FROM_DATAFLOW"
    # No metric outside the approved namespace list ever appears.
    assert "TotalVcpuTime" not in by_name


def test_runner_state_and_business_outcome_are_independent():
    """A CANCELLED runner must never be conflated with a FULL_MATCH business outcome."""
    settings = _settings()
    entry = _registry_entry()
    session = FakeSession(
        {"currentState": "JOB_STATE_CANCELLED", "name": "n", "type": "JOB_TYPE_STREAMING"}
    )
    with mock.patch("app.dataflow_evidence_service._authorized_session", return_value=session):
        summary = get_dataflow_job_summary(entry, settings)

    fake_client = FakeBigQueryClient(
        [
            FakeRow(
                dict(
                    _METRIC_ROW,
                    metric_date="2026-07-01",
                    window_start="2026-07-01T00:00:00+00:00",
                    window_end="2026-07-02T00:00:00+00:00",
                    average_order_value="280.50",
                    revenue="12061.50",
                    processed_at="2026-07-01T01:00:00+00:00",
                )
            )
        ]
    )
    with mock.patch(
        "app.dataflow_evidence_service.list_known_runs",
        return_value=[mock.Mock(run_id=_METRIC_ROW["run_id"])],
    ), mock.patch("app.dataflow_evidence_service._bigquery_client", return_value=fake_client):
        rows = get_run_metrics(_METRIC_ROW["run_id"], settings)

    assert summary.runner_state == "CANCELLED"
    assert rows[0].reconciliation_status == "FULL_MATCH"
    assert summary.runner_state != rows[0].reconciliation_status
