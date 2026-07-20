"""Tests for app/throughput_benchmark_service.py orchestration.

All cloud-facing calls (Dataflow submission, Dataflow status, Pub/Sub
publish, BigQuery reads) are mocked. ``_run_workflow`` is called directly
(not via a spawned thread) so state transitions are deterministic and
fast to assert on. Mirrors tests/test_live_demo_service.py.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from unittest import mock

import pytest

from app import throughput_benchmark_service as service
from app.cloud_evidence_models import DataflowJobSummary
from app.throughput_benchmark_models import ThroughputBenchmarkState
from app.throughput_benchmark_registry import ThroughputBenchmarkSession
from app.settings import Settings


def _settings(**overrides) -> Settings:
    base = dict(
        gcp_project_id="sandbox-project",
        gcp_region="northamerica-northeast2",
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
        enable_live_dataflow_demo_ui=False,
        live_demo_confirmation=None,
        live_demo_max_runtime_minutes=15,
        pubsub_benchmark_topic="sandbox-throughput-benchmark-events",
        pubsub_benchmark_subscription="sandbox-throughput-benchmark-events-sub",
        bq_throughput_benchmark_table="demo_throughput_benchmark_results",
        enable_throughput_benchmark_ui=True,
        throughput_benchmark_confirmation="I_CONFIRM_SYNTHETIC_SANDBOX_ONLY",
        throughput_benchmark_max_runtime_minutes=10,
        throughput_benchmark_message_count=5,
    )
    base.update(overrides)
    return Settings(**base)


@pytest.fixture(autouse=True)
def _isolated_registries(tmp_path, monkeypatch):
    import app.throughput_benchmark_job_registry as job_registry
    import app.throughput_benchmark_registry as session_registry
    import app.throughput_benchmark_timing_registry as timing_registry

    monkeypatch.setattr(job_registry, "REGISTRY_PATH", tmp_path / "throughput_benchmark_job_registry.json")
    monkeypatch.setattr(session_registry, "SESSION_PATH", tmp_path / "throughput_benchmark_session.json")
    monkeypatch.setattr(timing_registry, "TIMING_PATH", tmp_path / "throughput_benchmark_timing.json")
    yield


def _job_summary(state: str) -> DataflowJobSummary:
    return DataflowJobSummary(
        job_name="sandbox-throughput-benchmark-10kb-20260101t000000z-abc123",
        job_id_short="2026-01-01_1…",
        region="northamerica-northeast2",
        job_type="STREAMING",
        runner_state=state,
        create_time="2026-01-01T00:00:00Z",
        current_state_time="2026-01-01T00:01:00Z",
        requested_state=None,
        console_url="https://console.cloud.google.com/dataflow/jobs/northamerica-northeast2/job-1?project=sandbox-project",
    )


# --- start_throughput_benchmark gating --------------------------------------


def test_start_rejected_for_unknown_size_tier():
    settings = _settings()
    with pytest.raises(service.InvalidSizeTier):
        service.start_throughput_benchmark("1GB", settings)


def test_start_rejected_when_not_armed():
    settings = _settings(enable_throughput_benchmark_ui=False)
    with pytest.raises(service.ThroughputBenchmarkNotArmed):
        service.start_throughput_benchmark("10KB", settings)


def test_start_rejected_when_session_already_active():
    settings = _settings()
    from app.throughput_benchmark_registry import try_start_session

    try_start_session(
        ThroughputBenchmarkSession(
            run_id="run-x",
            size_tier="10KB",
            state=ThroughputBenchmarkState.WAITING_FOR_RUNNER,
            started_at=datetime.now(timezone.utc).isoformat(),
            watchdog_deadline=(datetime.now(timezone.utc) + timedelta(minutes=10)).isoformat(),
        )
    )
    with mock.patch("threading.Thread"):
        with pytest.raises(service.ThroughputBenchmarkAlreadyActive):
            service.start_throughput_benchmark("10KB", settings)


def test_start_rejected_when_known_job_still_running():
    settings = _settings()
    from app.cloud_job_registry import JobRegistryEntry
    from app.throughput_benchmark_job_registry import append_job_registry_entry

    append_job_registry_entry(
        JobRegistryEntry(
            job_id="job-still-running",
            job_name="sandbox-throughput-benchmark-10kb-x",
            region="northamerica-northeast2",
            submitted_at=datetime.now(timezone.utc).isoformat(),
            job_state_at_submission="SUBMITTED",
            runner="DataflowRunner",
            mode="throughput_benchmark",
        )
    )
    with mock.patch("app.dataflow_evidence_service.is_job_running", return_value=True):
        with pytest.raises(service.DataflowJobAlreadyRunning):
            service.start_throughput_benchmark("10KB", settings)


def test_start_is_idempotent_against_rapid_double_click():
    settings = _settings()
    with mock.patch("threading.Thread"):
        first = service.start_throughput_benchmark("10KB", settings)
        assert first.lifecycle_state == ThroughputBenchmarkState.SUBMITTING_DATAFLOW_JOB
        with pytest.raises(service.ThroughputBenchmarkAlreadyActive):
            service.start_throughput_benchmark("100KB", settings)


# --- _run_workflow: the real state machine -----------------------------------


def test_run_workflow_full_success_path():
    settings = _settings()
    run_id = "run-throughput-benchmark-10kb-testtest01"

    with mock.patch(
        "app.throughput_benchmark_submission_service.submit_throughput_benchmark_job",
        return_value={"job_id": "job-1", "job_name": "sandbox-throughput-benchmark-10kb-x"},
    ), mock.patch(
        "app.dataflow_evidence_service.get_dataflow_job_summary",
        return_value=_job_summary("RUNNING"),
    ), mock.patch(
        "app.throughput_benchmark_publish_service.publish_benchmark_messages", return_value=5
    ) as publish_mock, mock.patch(
        "app.throughput_benchmark_evidence_service.count_benchmark_rows", return_value=5
    ):
        from app.throughput_benchmark_registry import try_start_session

        try_start_session(
            ThroughputBenchmarkSession(
                run_id=run_id,
                size_tier="10KB",
                state=ThroughputBenchmarkState.SUBMITTING_DATAFLOW_JOB,
                started_at=datetime.now(timezone.utc).isoformat(),
                watchdog_deadline=(datetime.now(timezone.utc) + timedelta(minutes=10)).isoformat(),
            )
        )
        service._get_stop_event(run_id).clear()
        service._run_workflow(run_id, "10KB", settings)

        publish_mock.assert_called_once()

    from app.throughput_benchmark_registry import get_session

    final = get_session()
    assert final.state == ThroughputBenchmarkState.RESULT_AVAILABLE
    assert final.published_message_count == 5

    from app.throughput_benchmark_timing_registry import get_timing_for_run

    timing = get_timing_for_run(run_id)
    assert timing is not None
    assert timing.size_tier == "10KB"
    assert timing.elapsed_ms >= 0
    assert final.job_id == "job-1"


def test_run_workflow_auto_stop_requests_cancellation_once_result_available():
    """'Run Full Benchmark': once every row is confirmed, the workflow
    itself must request cancellation -- no manual Stop click needed."""
    settings = _settings()
    run_id = "run-throughput-benchmark-10kb-autostop01"

    # First call is _wait_for_running's check (must see RUNNING); every
    # call after the cancellation request is _finish_stopping's polling
    # for a terminal state (must see CANCELLED), matching how a real job
    # transitions after Stop is requested.
    call_count = {"n": 0}

    def _fake_summary(entry, settings):
        call_count["n"] += 1
        return _job_summary("RUNNING") if call_count["n"] == 1 else _job_summary("CANCELLED")

    with mock.patch(
        "app.throughput_benchmark_submission_service.submit_throughput_benchmark_job",
        return_value={"job_id": "job-auto-1", "job_name": "sandbox-throughput-benchmark-10kb-x"},
    ), mock.patch(
        "app.dataflow_evidence_service.get_dataflow_job_summary", side_effect=_fake_summary
    ), mock.patch(
        "app.throughput_benchmark_publish_service.publish_benchmark_messages", return_value=5
    ), mock.patch(
        "app.throughput_benchmark_evidence_service.count_benchmark_rows", return_value=5
    ), mock.patch(
        "app.dataflow_stop_service.request_job_cancellation", return_value="CANCELLING"
    ) as cancel_mock:
        from app.throughput_benchmark_registry import try_start_session

        try_start_session(
            ThroughputBenchmarkSession(
                run_id=run_id,
                size_tier="10KB",
                state=ThroughputBenchmarkState.SUBMITTING_DATAFLOW_JOB,
                started_at=datetime.now(timezone.utc).isoformat(),
                watchdog_deadline=(datetime.now(timezone.utc) + timedelta(minutes=10)).isoformat(),
                auto_stop=True,
            )
        )
        service._get_stop_event(run_id).clear()
        service._run_workflow(run_id, "10KB", settings, auto_stop=True)

        # Give the spawned stop-completion thread a moment to finish.
        import time

        from app.throughput_benchmark_registry import get_session

        for _ in range(50):
            if get_session().state == ThroughputBenchmarkState.RUNNER_STOPPED:
                break
            time.sleep(0.05)

    cancel_mock.assert_called_once()
    _, kwargs = cancel_mock.call_args
    assert kwargs["job_id"] == "job-auto-1"

    final = get_session()
    assert final.state == ThroughputBenchmarkState.RUNNER_STOPPED
    assert final.error_message == "Auto-stopped: benchmark data fully confirmed in BigQuery."


def test_run_workflow_without_auto_stop_leaves_job_running():
    """Default (manual) mode must NOT request cancellation on its own."""
    settings = _settings()
    run_id = "run-throughput-benchmark-10kb-noautostop01"

    with mock.patch(
        "app.throughput_benchmark_submission_service.submit_throughput_benchmark_job",
        return_value={"job_id": "job-manual-1", "job_name": "sandbox-throughput-benchmark-10kb-x"},
    ), mock.patch(
        "app.dataflow_evidence_service.get_dataflow_job_summary",
        return_value=_job_summary("RUNNING"),
    ), mock.patch(
        "app.throughput_benchmark_publish_service.publish_benchmark_messages", return_value=5
    ), mock.patch(
        "app.throughput_benchmark_evidence_service.count_benchmark_rows", return_value=5
    ), mock.patch(
        "app.dataflow_stop_service.request_job_cancellation", return_value="CANCELLING"
    ) as cancel_mock:
        from app.throughput_benchmark_registry import try_start_session

        try_start_session(
            ThroughputBenchmarkSession(
                run_id=run_id,
                size_tier="10KB",
                state=ThroughputBenchmarkState.SUBMITTING_DATAFLOW_JOB,
                started_at=datetime.now(timezone.utc).isoformat(),
                watchdog_deadline=(datetime.now(timezone.utc) + timedelta(minutes=10)).isoformat(),
                auto_stop=False,
            )
        )
        service._get_stop_event(run_id).clear()
        service._run_workflow(run_id, "10KB", settings, auto_stop=False)

    cancel_mock.assert_not_called()

    from app.throughput_benchmark_registry import get_session

    assert get_session().state == ThroughputBenchmarkState.RESULT_AVAILABLE


def test_run_workflow_never_publishes_when_runner_never_reaches_running():
    settings = _settings()
    run_id = "run-throughput-benchmark-10kb-neverruns01"

    with mock.patch(
        "app.throughput_benchmark_submission_service.submit_throughput_benchmark_job",
        return_value={"job_id": "job-2", "job_name": "sandbox-throughput-benchmark-10kb-x"},
    ), mock.patch(
        "app.dataflow_evidence_service.get_dataflow_job_summary",
        return_value=_job_summary("CANCELLED"),
    ), mock.patch(
        "app.throughput_benchmark_publish_service.publish_benchmark_messages"
    ) as publish_mock:
        from app.throughput_benchmark_registry import try_start_session

        try_start_session(
            ThroughputBenchmarkSession(
                run_id=run_id,
                size_tier="10KB",
                state=ThroughputBenchmarkState.SUBMITTING_DATAFLOW_JOB,
                started_at=datetime.now(timezone.utc).isoformat(),
                watchdog_deadline=(datetime.now(timezone.utc) + timedelta(minutes=10)).isoformat(),
            )
        )
        service._get_stop_event(run_id).clear()
        service._run_workflow(run_id, "10KB", settings)

        publish_mock.assert_not_called()

    from app.throughput_benchmark_registry import get_session

    assert get_session().state == ThroughputBenchmarkState.FAILED_SAFE


def test_run_workflow_never_publishes_when_submission_fails():
    settings = _settings()
    run_id = "run-throughput-benchmark-10kb-submitfail01"

    with mock.patch(
        "app.throughput_benchmark_submission_service.submit_throughput_benchmark_job",
        side_effect=service.throughput_benchmark_submission_service.ThroughputBenchmarkSubmissionUnavailable(
            "closed"
        ),
    ), mock.patch(
        "app.throughput_benchmark_publish_service.publish_benchmark_messages"
    ) as publish_mock:
        from app.throughput_benchmark_registry import try_start_session

        try_start_session(
            ThroughputBenchmarkSession(
                run_id=run_id,
                size_tier="10KB",
                state=ThroughputBenchmarkState.SUBMITTING_DATAFLOW_JOB,
                started_at=datetime.now(timezone.utc).isoformat(),
                watchdog_deadline=(datetime.now(timezone.utc) + timedelta(minutes=10)).isoformat(),
            )
        )
        service._get_stop_event(run_id).clear()
        service._run_workflow(run_id, "10KB", settings)

        publish_mock.assert_not_called()

    from app.throughput_benchmark_registry import get_session

    assert get_session().state == ThroughputBenchmarkState.FAILED_SAFE


def test_publish_happens_strictly_after_runner_confirmed_running():
    """Locks in call ordering: submission -> runner check -> publish."""
    settings = _settings()
    run_id = "run-throughput-benchmark-10kb-order01"
    call_order = []

    def _fake_submit(**kwargs):
        call_order.append("submit")
        return {"job_id": "job-3", "job_name": "sandbox-throughput-benchmark-10kb-x"}

    def _fake_summary(entry, settings):
        call_order.append("check_running")
        return _job_summary("RUNNING")

    def _fake_publish(run_id_arg, size_tier_arg, settings):
        call_order.append("publish")
        return 5

    with mock.patch(
        "app.throughput_benchmark_submission_service.submit_throughput_benchmark_job",
        side_effect=_fake_submit,
    ), mock.patch(
        "app.dataflow_evidence_service.get_dataflow_job_summary", side_effect=_fake_summary
    ), mock.patch(
        "app.throughput_benchmark_publish_service.publish_benchmark_messages",
        side_effect=_fake_publish,
    ), mock.patch(
        "app.throughput_benchmark_evidence_service.count_benchmark_rows", return_value=0
    ):
        from app.throughput_benchmark_registry import try_start_session

        try_start_session(
            ThroughputBenchmarkSession(
                run_id=run_id,
                size_tier="10KB",
                state=ThroughputBenchmarkState.SUBMITTING_DATAFLOW_JOB,
                started_at=datetime.now(timezone.utc).isoformat(),
                watchdog_deadline=(datetime.now(timezone.utc) + timedelta(seconds=2)).isoformat(),
            )
        )
        service._get_stop_event(run_id).clear()
        with mock.patch.object(service, "_EVIDENCE_WAIT_TIMEOUT_SECONDS", 0):
            service._run_workflow(run_id, "10KB", settings)

    assert call_order == ["submit", "check_running", "publish"]


# --- stop_throughput_benchmark -----------------------------------------------


def test_stop_rejected_when_no_session():
    settings = _settings()
    with pytest.raises(service.ThroughputBenchmarkNotStarted):
        service.stop_throughput_benchmark(settings)


def test_stop_targets_only_the_active_registry_job():
    settings = _settings()
    from app.throughput_benchmark_registry import try_start_session

    try_start_session(
        ThroughputBenchmarkSession(
            run_id="run-x",
            size_tier="10KB",
            state=ThroughputBenchmarkState.RUNNER_RUNNING,
            started_at=datetime.now(timezone.utc).isoformat(),
            watchdog_deadline=(datetime.now(timezone.utc) + timedelta(minutes=10)).isoformat(),
            job_id="the-only-active-job",
        )
    )

    with mock.patch(
        "app.dataflow_stop_service.request_job_cancellation", return_value="CANCELLING"
    ) as cancel_mock, mock.patch(
        "app.dataflow_evidence_service.get_dataflow_job_summary",
        return_value=_job_summary("CANCELLED"),
    ):
        status = service.stop_throughput_benchmark(settings)
        assert status.lifecycle_state == ThroughputBenchmarkState.STOPPING_RUNNER

        import time

        for _ in range(50):
            from app.throughput_benchmark_registry import get_session

            if get_session().state == ThroughputBenchmarkState.RUNNER_STOPPED:
                break
            time.sleep(0.05)

    cancel_mock.assert_called_once()
    _, kwargs = cancel_mock.call_args
    assert kwargs["job_id"] == "the-only-active-job"


def test_stop_function_signature_accepts_no_job_id_argument():
    import inspect

    params = list(inspect.signature(service.stop_throughput_benchmark).parameters)
    assert params == ["settings"]


# --- watchdog -------------------------------------------------------------


def test_watchdog_expiry_triggers_stop_targeting_active_job():
    settings = _settings()
    from app.throughput_benchmark_registry import try_start_session

    try_start_session(
        ThroughputBenchmarkSession(
            run_id="run-x",
            size_tier="10KB",
            state=ThroughputBenchmarkState.RESULT_AVAILABLE,
            started_at=(datetime.now(timezone.utc) - timedelta(minutes=15)).isoformat(),
            watchdog_deadline=(datetime.now(timezone.utc) - timedelta(minutes=5)).isoformat(),
            job_id="watchdog-target-job",
        )
    )

    with mock.patch(
        "app.dataflow_stop_service.request_job_cancellation", return_value="CANCELLING"
    ) as cancel_mock, mock.patch(
        "app.dataflow_evidence_service.get_dataflow_job_summary",
        return_value=_job_summary("CANCELLED"),
    ):
        status = service.get_status(settings)
        assert status.lifecycle_state == ThroughputBenchmarkState.STOPPING_RUNNER

        import time

        for _ in range(50):
            from app.throughput_benchmark_registry import get_session

            if get_session().state == ThroughputBenchmarkState.RUNNER_STOPPED:
                break
            time.sleep(0.05)

    cancel_mock.assert_called_once()
    _, kwargs = cancel_mock.call_args
    assert kwargs["job_id"] == "watchdog-target-job"
