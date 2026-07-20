"""Tests for app/live_demo_service.py orchestration.

All cloud-facing calls (Dataflow submission, Dataflow status, Pub/Sub
publish, BigQuery reads) are mocked. ``_run_workflow`` is called directly
(not via a spawned thread) so state transitions are deterministic and
fast to assert on.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from unittest import mock

import pytest

from demo.app import live_demo_service
from demo.app.cloud_evidence_models import CloudMetricRow, CloudTelemetryEvent, DataflowJobSummary
from demo.app.live_demo_models import LiveDemoState
from demo.app.live_demo_registry import LiveDemoSession
from demo.app.settings import Settings
from demo.shared.scenario_models import ScenarioName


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
        dataflow_worker_service_account="beam-sandbox-dataflow-worker@sandbox-project.iam.gserviceaccount.com",
        enable_cloud_mode=True,
        execute_cloud_pipeline=True,
        confirm_synthetic_sandbox_only="I_CONFIRM_SYNTHETIC_SANDBOX_ONLY",
        enable_live_dataflow_demo_ui=True,
        live_demo_confirmation="I_CONFIRM_SYNTHETIC_SANDBOX_ONLY",
        live_demo_max_runtime_minutes=15,
    )
    base.update(overrides)
    return Settings(**base)


@pytest.fixture(autouse=True)
def _isolated_registries(tmp_path, monkeypatch):
    import demo.app.cloud_job_registry as job_registry
    import demo.app.live_demo_registry as session_registry

    monkeypatch.setattr(job_registry, "REGISTRY_PATH", tmp_path / "cloud_job_registry.json")
    monkeypatch.setattr(session_registry, "SESSION_PATH", tmp_path / "live_demo_session.json")
    yield


def _job_summary(state: str) -> DataflowJobSummary:
    return DataflowJobSummary(
        job_name="sandbox-live-healthy-shadow-run-20260101t000000z-abc123",
        job_id_short="2026-01-01_1…",
        region="us-central1",
        job_type="STREAMING",
        runner_state=state,
        create_time="2026-01-01T00:00:00Z",
        current_state_time="2026-01-01T00:01:00Z",
        requested_state=None,
        console_url="https://console.cloud.google.com/dataflow/jobs/us-central1/job-1?project=sandbox-project",
    )


# --- start_live_demo gating --------------------------------------------------


def test_start_rejected_when_not_armed():
    settings = _settings(enable_live_dataflow_demo_ui=False)
    with pytest.raises(live_demo_service.LiveDemoNotArmed):
        live_demo_service.start_live_demo(ScenarioName.HEALTHY_SHADOW_RUN, settings)


def test_start_rejected_when_session_already_active():
    settings = _settings()
    from demo.app.live_demo_registry import try_start_session

    try_start_session(
        LiveDemoSession(
            run_id="run-x",
            scenario="healthy_shadow_run",
            state=LiveDemoState.WAITING_FOR_RUNNER,
            started_at=datetime.now(timezone.utc).isoformat(),
            watchdog_deadline=(datetime.now(timezone.utc) + timedelta(minutes=15)).isoformat(),
        )
    )
    with mock.patch("threading.Thread"):
        with pytest.raises(live_demo_service.LiveDemoAlreadyActive):
            live_demo_service.start_live_demo(ScenarioName.HEALTHY_SHADOW_RUN, settings)


def test_start_rejected_when_known_job_still_running():
    settings = _settings()
    from demo.app.cloud_job_registry import JobRegistryEntry, append_job_registry_entry

    append_job_registry_entry(
        JobRegistryEntry(
            job_id="job-still-running",
            job_name="sandbox-live-x",
            region="us-central1",
            submitted_at=datetime.now(timezone.utc).isoformat(),
            job_state_at_submission="SUBMITTED",
            runner="DataflowRunner",
            mode="cloud",
        )
    )
    with mock.patch("demo.app.dataflow_evidence_service.is_job_running", return_value=True):
        with pytest.raises(live_demo_service.DataflowJobAlreadyRunning):
            live_demo_service.start_live_demo(ScenarioName.HEALTHY_SHADOW_RUN, settings)


def test_start_is_idempotent_against_rapid_double_click():
    settings = _settings()
    with mock.patch("threading.Thread"):
        first = live_demo_service.start_live_demo(ScenarioName.HEALTHY_SHADOW_RUN, settings)
        assert first.lifecycle_state == LiveDemoState.SUBMITTING_DATAFLOW_JOB
        with pytest.raises(live_demo_service.LiveDemoAlreadyActive):
            live_demo_service.start_live_demo(ScenarioName.VALIDATION_REJECTION, settings)


# --- _run_workflow: the real state machine -----------------------------------


def test_run_workflow_full_success_path():
    settings = _settings()
    run_id = "run-healthy_shadow_run-live-testtest01"

    with mock.patch(
        "demo.app.dataflow_submission_service.submit_live_demo_job",
        return_value={"job_id": "job-1", "job_name": "sandbox-live-healthy-shadow-run-x"},
    ), mock.patch(
        "demo.app.dataflow_evidence_service.get_dataflow_job_summary",
        return_value=_job_summary("RUNNING"),
    ), mock.patch(
        "demo.app.cloud_publish_service.publish_scenario_events", return_value=51
    ) as publish_mock, mock.patch(
        "demo.app.dataflow_evidence_service._fetch_run_timeline_rows",
        return_value=[
            CloudTelemetryEvent(
                run_id=run_id,
                scenario="healthy_shadow_run",
                stage="SOURCE_READ",
                event_type=None,
                count_delta=51,
                status="PASS",
                reason_code=None,
                event_time="2026-01-01T00:00:00+00:00",
                sequence=1,
            )
        ],
    ), mock.patch(
        "demo.app.dataflow_evidence_service._fetch_run_metrics_rows",
        return_value=[
            CloudMetricRow(
                run_id=run_id,
                scenario="healthy_shadow_run",
                synthetic_shop_id=90001,
                metric_date="2026-07-01",
                window_start="2026-07-01T00:00:00+00:00",
                window_end="2026-07-02T00:00:00+00:00",
                sessions_count=2400,
                conversion_rate="0.0179166667",
                order_count=43,
                average_order_value="280.50",
                revenue="12061.50",
                registered_members=6,
                invalid_record_count=0,
                reconciliation_status="FULL_MATCH",
                processed_at="2026-01-01T00:05:00+00:00",
            )
        ],
    ):
        from demo.app.live_demo_registry import try_start_session

        try_start_session(
            LiveDemoSession(
                run_id=run_id,
                scenario="healthy_shadow_run",
                state=LiveDemoState.SUBMITTING_DATAFLOW_JOB,
                started_at=datetime.now(timezone.utc).isoformat(),
                watchdog_deadline=(datetime.now(timezone.utc) + timedelta(minutes=15)).isoformat(),
            )
        )
        live_demo_service._get_stop_event(run_id).clear()
        live_demo_service._run_workflow(run_id, ScenarioName.HEALTHY_SHADOW_RUN, settings)

        publish_mock.assert_called_once()

    from demo.app.live_demo_registry import get_session

    final = get_session()
    assert final.state == LiveDemoState.BUSINESS_OUTCOME_AVAILABLE
    assert final.published_event_count == 51
    assert final.business_outcome == "FULL_MATCH"
    assert final.job_id == "job-1"


def test_run_workflow_never_publishes_when_runner_never_reaches_running():
    settings = _settings()
    run_id = "run-healthy_shadow_run-live-neverruns01"

    with mock.patch(
        "demo.app.dataflow_submission_service.submit_live_demo_job",
        return_value={"job_id": "job-2", "job_name": "sandbox-live-x"},
    ), mock.patch(
        "demo.app.dataflow_evidence_service.get_dataflow_job_summary",
        return_value=_job_summary("CANCELLED"),
    ), mock.patch(
        "demo.app.cloud_publish_service.publish_scenario_events"
    ) as publish_mock:
        from demo.app.live_demo_registry import try_start_session

        try_start_session(
            LiveDemoSession(
                run_id=run_id,
                scenario="healthy_shadow_run",
                state=LiveDemoState.SUBMITTING_DATAFLOW_JOB,
                started_at=datetime.now(timezone.utc).isoformat(),
                watchdog_deadline=(datetime.now(timezone.utc) + timedelta(minutes=15)).isoformat(),
            )
        )
        live_demo_service._get_stop_event(run_id).clear()
        live_demo_service._run_workflow(run_id, ScenarioName.HEALTHY_SHADOW_RUN, settings)

        publish_mock.assert_not_called()

    from demo.app.live_demo_registry import get_session

    assert get_session().state == LiveDemoState.FAILED_SAFE


def test_run_workflow_never_publishes_when_submission_fails():
    settings = _settings()
    run_id = "run-healthy_shadow_run-live-submitfail01"

    with mock.patch(
        "demo.app.dataflow_submission_service.submit_live_demo_job",
        side_effect=live_demo_service.dataflow_submission_service.CloudSubmissionUnavailable("closed"),
    ), mock.patch("demo.app.cloud_publish_service.publish_scenario_events") as publish_mock:
        from demo.app.live_demo_registry import try_start_session

        try_start_session(
            LiveDemoSession(
                run_id=run_id,
                scenario="healthy_shadow_run",
                state=LiveDemoState.SUBMITTING_DATAFLOW_JOB,
                started_at=datetime.now(timezone.utc).isoformat(),
                watchdog_deadline=(datetime.now(timezone.utc) + timedelta(minutes=15)).isoformat(),
            )
        )
        live_demo_service._get_stop_event(run_id).clear()
        live_demo_service._run_workflow(run_id, ScenarioName.HEALTHY_SHADOW_RUN, settings)

        publish_mock.assert_not_called()

    from demo.app.live_demo_registry import get_session

    assert get_session().state == LiveDemoState.FAILED_SAFE


def test_publish_happens_strictly_after_runner_confirmed_running():
    """Locks in call ordering: submission -> runner check -> publish."""
    settings = _settings()
    run_id = "run-healthy_shadow_run-live-order01"
    call_order = []

    def _fake_submit(**kwargs):
        call_order.append("submit")
        return {"job_id": "job-3", "job_name": "sandbox-live-x"}

    def _fake_summary(entry, settings):
        call_order.append("check_running")
        return _job_summary("RUNNING")

    def _fake_publish(scenario, run_id_arg, settings):
        call_order.append("publish")
        return 10

    with mock.patch(
        "demo.app.dataflow_submission_service.submit_live_demo_job", side_effect=_fake_submit
    ), mock.patch(
        "demo.app.dataflow_evidence_service.get_dataflow_job_summary", side_effect=_fake_summary
    ), mock.patch(
        "demo.app.cloud_publish_service.publish_scenario_events", side_effect=_fake_publish
    ), mock.patch(
        "demo.app.dataflow_evidence_service._fetch_run_timeline_rows", return_value=[]
    ), mock.patch(
        "demo.app.dataflow_evidence_service._fetch_run_metrics_rows", return_value=[]
    ):
        from demo.app.live_demo_registry import try_start_session

        try_start_session(
            LiveDemoSession(
                run_id=run_id,
                scenario="healthy_shadow_run",
                state=LiveDemoState.SUBMITTING_DATAFLOW_JOB,
                started_at=datetime.now(timezone.utc).isoformat(),
                watchdog_deadline=(datetime.now(timezone.utc) + timedelta(seconds=2)).isoformat(),
            )
        )
        live_demo_service._get_stop_event(run_id).clear()
        # Use a very short evidence timeout so the test doesn't hang waiting
        # for evidence that will never arrive (mocked to return empty).
        with mock.patch.object(live_demo_service, "_EVIDENCE_WAIT_TIMEOUT_SECONDS", 0):
            live_demo_service._run_workflow(run_id, ScenarioName.HEALTHY_SHADOW_RUN, settings)

    assert call_order == ["submit", "check_running", "publish"]


# --- stop_live_demo -----------------------------------------------------


def test_stop_rejected_when_no_session():
    settings = _settings()
    with pytest.raises(live_demo_service.LiveDemoNotStarted):
        live_demo_service.stop_live_demo(settings)


def test_stop_targets_only_the_active_registry_job():
    settings = _settings()
    from demo.app.live_demo_registry import try_start_session

    try_start_session(
        LiveDemoSession(
            run_id="run-x",
            scenario="healthy_shadow_run",
            state=LiveDemoState.RUNNER_RUNNING,
            started_at=datetime.now(timezone.utc).isoformat(),
            watchdog_deadline=(datetime.now(timezone.utc) + timedelta(minutes=15)).isoformat(),
            job_id="the-only-active-job",
        )
    )

    with mock.patch(
        "demo.app.dataflow_stop_service.request_job_cancellation", return_value="CANCELLING"
    ) as cancel_mock, mock.patch(
        "demo.app.dataflow_evidence_service.get_dataflow_job_summary",
        return_value=_job_summary("CANCELLED"),
    ):
        status = live_demo_service.stop_live_demo(settings)
        assert status.lifecycle_state == LiveDemoState.STOPPING_RUNNER

        # Give the spawned stop-completion thread a moment to finish.
        import time

        for _ in range(50):
            from demo.app.live_demo_registry import get_session

            if get_session().state == LiveDemoState.RUNNER_STOPPED:
                break
            time.sleep(0.05)

    cancel_mock.assert_called_once()
    _, kwargs = cancel_mock.call_args
    assert kwargs["job_id"] == "the-only-active-job"


def test_stop_function_signature_accepts_no_job_id_argument():
    """stop_live_demo takes only settings -- there is no parameter through
    which a caller (or a browser-facing endpoint) could supply a job id."""
    import inspect

    params = list(inspect.signature(live_demo_service.stop_live_demo).parameters)
    assert params == ["settings"]


# --- watchdog -------------------------------------------------------------


def test_watchdog_expiry_triggers_stop_targeting_active_job():
    settings = _settings()
    from demo.app.live_demo_registry import try_start_session

    try_start_session(
        LiveDemoSession(
            run_id="run-x",
            scenario="healthy_shadow_run",
            state=LiveDemoState.BUSINESS_OUTCOME_AVAILABLE,
            started_at=(datetime.now(timezone.utc) - timedelta(minutes=20)).isoformat(),
            watchdog_deadline=(datetime.now(timezone.utc) - timedelta(minutes=5)).isoformat(),
            job_id="watchdog-target-job",
        )
    )

    with mock.patch(
        "demo.app.dataflow_stop_service.request_job_cancellation", return_value="CANCELLING"
    ) as cancel_mock, mock.patch(
        "demo.app.dataflow_evidence_service.get_dataflow_job_summary",
        return_value=_job_summary("CANCELLED"),
    ):
        status = live_demo_service.get_status(settings)
        assert status.lifecycle_state == LiveDemoState.STOPPING_RUNNER

        import time

        for _ in range(50):
            from demo.app.live_demo_registry import get_session

            if get_session().state == LiveDemoState.RUNNER_STOPPED:
                break
            time.sleep(0.05)

    cancel_mock.assert_called_once()
    _, kwargs = cancel_mock.call_args
    assert kwargs["job_id"] == "watchdog-target-job"
