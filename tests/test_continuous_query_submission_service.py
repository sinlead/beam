"""Tests that the real BigQuery REST calls built for the Continuous Query
demo actually contain the fields the feature depends on -- added after
real, hands-on debugging (an "Invalid timestamp bounds" failure, a
"Cannot use max slots" reservation-creation failure) during development of
this feature. These tests intercept the authorized HTTP session directly
so a similarly-missing/misconfigured field fails loudly here instead of
only surfacing against real BigQuery billing.
"""
from __future__ import annotations

from unittest import mock

import pytest

from app import continuous_query_submission_service as service
from app.settings import Settings


def _settings(**overrides) -> Settings:
    base = dict(
        gcp_project_id="sandbox-project",
        gcp_region="northamerica-northeast2",
        gcs_bucket="sandbox-bucket",
        pubsub_input_subscription=None,
        pubsub_telemetry_topic=None,
        pubsub_telemetry_subscription=None,
        bq_dataset="beam_sandbox_demo",
        bq_metrics_table="demo_metrics",
        bq_run_events_table="demo_run_events",
        dataflow_worker_service_account=None,
        enable_cloud_mode=True,
        execute_cloud_pipeline=True,
        confirm_synthetic_sandbox_only="I_CONFIRM_SYNTHETIC_SANDBOX_ONLY",
        enable_live_dataflow_demo_ui=False,
        live_demo_confirmation=None,
        live_demo_max_runtime_minutes=15,
        bq_continuous_query_raw_table="demo_continuous_query_raw",
        bq_continuous_query_results_table="demo_continuous_query_results",
        continuous_query_reservation_id="sandbox-continuous-query-reservation",
        enable_continuous_query_ui=True,
        continuous_query_confirmation="I_CONFIRM_SYNTHETIC_SANDBOX_ONLY",
        continuous_query_max_runtime_minutes=5,
    )
    base.update(overrides)
    return Settings(**base)


def test_build_sql_uses_appends_with_safety_margin_not_bare_current_timestamp():
    """A bare CURRENT_TIMESTAMP() as the APPENDS() start bound races the
    job's actual start time and fails with "Invalid timestamp bounds"
    (confirmed against a real submission) -- the margin must be present."""
    sql = service._build_sql(
        project="sandbox-project",
        dataset="beam_sandbox_demo",
        raw_table="demo_continuous_query_raw",
        results_table="demo_continuous_query_results",
    )
    assert "APPENDS(TABLE `sandbox-project.beam_sandbox_demo.demo_continuous_query_raw`" in sql
    assert "TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 2 MINUTE)" in sql
    assert "INSERT INTO `sandbox-project.beam_sandbox_demo.demo_continuous_query_results`" in sql
    assert "SHA256(source_value)" in sql
    # source_value is used only as SHA256()'s argument -- the INSERT's own
    # column list (what actually lands in the results table) must never
    # include it as a standalone output column.
    insert_column_list = sql.split("(", 1)[1].split(")", 1)[0]
    assert "source_value" not in insert_column_list
    # message_index must be carried through so the evidence reader can
    # join each raw row to its own hash on (run_id, message_index) instead
    # of cross-joining every row sharing one run_id.
    assert "message_index" in insert_column_list
    assert "message_count" in insert_column_list


def test_submit_continuous_query_sets_continuous_true_in_job_config():
    """Missing `continuous: true` in the job configuration is exactly the
    kind of silent-wrong-default bug that slipped through in the Go
    language-benchmark submission (missing --runner=dataflow) -- assert
    the real request body explicitly."""
    mock_session = mock.Mock()
    mock_response = mock.Mock()
    mock_response.raise_for_status = mock.Mock()
    mock_session.post = mock.Mock(return_value=mock_response)

    with mock.patch.object(service, "get_authorized_session", return_value=mock_session):
        result = service.submit_continuous_query(settings=_settings())

    assert "job_id" in result
    _, kwargs = mock_session.post.call_args
    body = kwargs["json"]
    assert body["configuration"]["query"]["continuous"] is True
    assert body["configuration"]["query"]["useLegacySql"] is False
    assert body["jobReference"]["projectId"] == "sandbox-project"
    assert body["jobReference"]["location"] == "northamerica-northeast2"


def test_get_continuous_query_job_state_reads_total_slot_ms():
    mock_session = mock.Mock()
    mock_response = mock.Mock()
    mock_response.raise_for_status = mock.Mock()
    mock_response.json = mock.Mock(
        return_value={"status": {"state": "RUNNING"}, "statistics": {"totalSlotMs": "42"}}
    )
    mock_session.get = mock.Mock(return_value=mock_response)

    with mock.patch.object(service, "get_authorized_session", return_value=mock_session):
        state_info = service.get_continuous_query_job_state("job-1", _settings())

    assert state_info == {"state": "RUNNING", "error_message": None, "total_slot_ms": 42}


def test_get_continuous_query_job_state_returns_none_on_unreachable_job():
    mock_session = mock.Mock()
    mock_session.get = mock.Mock(side_effect=Exception("network error"))

    with mock.patch.object(service, "get_authorized_session", return_value=mock_session):
        assert service.get_continuous_query_job_state("job-1", _settings()) is None


def test_cancel_continuous_query_posts_to_cancel_endpoint():
    mock_session = mock.Mock()
    mock_response = mock.Mock()
    mock_response.raise_for_status = mock.Mock()
    mock_session.post = mock.Mock(return_value=mock_response)

    with mock.patch.object(service, "get_authorized_session", return_value=mock_session):
        service.cancel_continuous_query("job-1", _settings())

    args, kwargs = mock_session.post.call_args
    assert args[0].endswith("/jobs/job-1/cancel")
    assert kwargs["params"]["location"] == "northamerica-northeast2"


def test_cancel_continuous_query_raises_on_auth_failure():
    from app.google_auth_client import CloudAccessError

    with mock.patch.object(service, "get_authorized_session", side_effect=CloudAccessError("no ADC")):
        with pytest.raises(service.ContinuousQuerySubmissionUnavailable):
            service.cancel_continuous_query("job-1", _settings())
