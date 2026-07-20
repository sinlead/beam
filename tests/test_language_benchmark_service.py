"""Tests for app/language_benchmark_service.py orchestration.

All cloud-facing calls (Dataflow submission, Dataflow status, Pub/Sub
publish, BigQuery reads) are mocked. ``_run_workflow`` is called directly
(not via a spawned thread) so state transitions are deterministic and fast
to assert on. Mirrors tests/test_throughput_benchmark_service.py.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from unittest import mock

import pytest

from app import language_benchmark_service as service
from app.cloud_evidence_models import DataflowJobSummary
from app.language_benchmark_models import Language, LanguageBenchmarkState
from app.language_benchmark_registry import LanguageBenchmarkSession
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
        dataflow_worker_service_account="beam-sandbox-dataflow-worker@sandbox-project.iam.gserviceaccount.com",
        enable_cloud_mode=True,
        execute_cloud_pipeline=True,
        confirm_synthetic_sandbox_only="I_CONFIRM_SYNTHETIC_SANDBOX_ONLY",
        enable_live_dataflow_demo_ui=False,
        live_demo_confirmation=None,
        live_demo_max_runtime_minutes=15,
        pubsub_language_benchmark_topic="sandbox-language-benchmark-events",
        pubsub_language_benchmark_subscription="sandbox-language-benchmark-events-sub",
        bq_language_benchmark_table="demo_language_benchmark_results",
        enable_language_benchmark_ui=True,
        language_benchmark_confirmation="I_CONFIRM_SYNTHETIC_SANDBOX_ONLY",
        language_benchmark_max_runtime_minutes=10,
        language_benchmark_size_tier="10KB",
        language_benchmark_message_count=5,
    )
    base.update(overrides)
    return Settings(**base)


@pytest.fixture(autouse=True)
def _isolated_registries(tmp_path, monkeypatch):
    import app.language_benchmark_job_registry as job_registry
    import app.language_benchmark_registry as session_registry
    import app.language_benchmark_timing_registry as timing_registry

    monkeypatch.setattr(job_registry, "REGISTRY_PATH", tmp_path / "language_benchmark_job_registry.json")
    monkeypatch.setattr(session_registry, "SESSION_PATH", tmp_path / "language_benchmark_session.json")
    monkeypatch.setattr(timing_registry, "TIMING_PATH", tmp_path / "language_benchmark_timing.json")
    yield


def _job_summary(state: str) -> DataflowJobSummary:
    return DataflowJobSummary(
        job_name="sandbox-language-benchmark-python-20260101t000000z-abc123",
        job_id_short="2026-01-01_1…",
        region="northamerica-northeast2",
        job_type="STREAMING",
        runner_state=state,
        create_time="2026-01-01T00:00:00Z",
        current_state_time="2026-01-01T00:01:00Z",
        requested_state=None,
        console_url="https://console.cloud.google.com/dataflow/jobs/northamerica-northeast2/job-1?project=sandbox-project",
    )


# --- start_language_benchmark gating -----------------------------------------


def test_start_rejected_when_not_armed():
    settings = _settings(enable_language_benchmark_ui=False)
    with pytest.raises(service.LanguageBenchmarkNotArmed):
        service.start_language_benchmark(Language.PYTHON, settings)


def test_start_rejected_when_session_already_active_regardless_of_language():
    settings = _settings()
    from app.language_benchmark_registry import try_start_session

    try_start_session(
        LanguageBenchmarkSession(
            run_id="run-x",
            language=Language.PYTHON,
            state=LanguageBenchmarkState.WAITING_FOR_RUNNER,
            started_at=datetime.now(timezone.utc).isoformat(),
            watchdog_deadline=(datetime.now(timezone.utc) + timedelta(minutes=10)).isoformat(),
        )
    )
    with mock.patch("threading.Thread"):
        with pytest.raises(service.LanguageBenchmarkAlreadyActive):
            service.start_language_benchmark(Language.JAVA, settings)


def test_start_rejected_when_known_job_for_that_language_still_running():
    settings = _settings()
    from app.cloud_job_registry import JobRegistryEntry
    from app.language_benchmark_job_registry import append_job_registry_entry

    append_job_registry_entry(
        JobRegistryEntry(
            job_id="job-still-running",
            job_name="sandbox-language-benchmark-python-x",
            region="northamerica-northeast2",
            submitted_at=datetime.now(timezone.utc).isoformat(),
            job_state_at_submission="SUBMITTED",
            runner="DataflowRunner",
            mode="language_benchmark_python",
        )
    )
    with mock.patch("app.dataflow_evidence_service.is_job_running", return_value=True):
        with pytest.raises(service.DataflowJobAlreadyRunning):
            service.start_language_benchmark(Language.PYTHON, settings)


def test_start_is_idempotent_against_rapid_double_click():
    settings = _settings()
    with mock.patch("threading.Thread"):
        first = service.start_language_benchmark(Language.PYTHON, settings)
        assert first.lifecycle_state == LanguageBenchmarkState.SUBMITTING_DATAFLOW_JOB
        with pytest.raises(service.LanguageBenchmarkAlreadyActive):
            service.start_language_benchmark(Language.GO, settings)


# --- _run_workflow: the real state machine -----------------------------------


def test_run_workflow_full_success_path_auto_stops():
    """Every language button here auto-stops once its result is confirmed
    -- unlike the throughput benchmark, there is no separate manual-only
    mode."""
    settings = _settings()
    run_id = "run-language-benchmark-python-testtest01"

    call_count = {"n": 0}

    def _fake_summary(entry, settings):
        call_count["n"] += 1
        return _job_summary("RUNNING") if call_count["n"] == 1 else _job_summary("CANCELLED")

    with mock.patch(
        "app.language_benchmark_submission_service.submit_language_benchmark_job",
        return_value={"job_id": "job-1", "job_name": "sandbox-language-benchmark-python-x"},
    ), mock.patch(
        "app.dataflow_evidence_service.get_dataflow_job_summary", side_effect=_fake_summary
    ), mock.patch(
        "app.language_benchmark_publish_service.publish_language_benchmark_messages", return_value=5
    ) as publish_mock, mock.patch(
        "app.language_benchmark_evidence_service.count_benchmark_rows", return_value=5
    ), mock.patch(
        "app.dataflow_stop_service.request_job_cancellation", return_value="CANCELLING"
    ) as cancel_mock:
        from app.language_benchmark_registry import try_start_session

        try_start_session(
            LanguageBenchmarkSession(
                run_id=run_id,
                language=Language.PYTHON,
                state=LanguageBenchmarkState.SUBMITTING_DATAFLOW_JOB,
                started_at=datetime.now(timezone.utc).isoformat(),
                watchdog_deadline=(datetime.now(timezone.utc) + timedelta(minutes=10)).isoformat(),
            )
        )
        service._get_stop_event(run_id).clear()
        service._run_workflow(run_id, Language.PYTHON, settings)

        publish_mock.assert_called_once()

        import time

        from app.language_benchmark_registry import get_session

        for _ in range(50):
            if get_session().state == LanguageBenchmarkState.RUNNER_STOPPED:
                break
            time.sleep(0.05)

    cancel_mock.assert_called_once()
    _, kwargs = cancel_mock.call_args
    assert kwargs["job_id"] == "job-1"

    final = get_session()
    assert final.state == LanguageBenchmarkState.RUNNER_STOPPED
    assert final.published_message_count == 5

    from app.language_benchmark_timing_registry import get_timing_for_run

    timing = get_timing_for_run(run_id)
    assert timing is not None
    assert timing.language == "PYTHON"
    assert timing.elapsed_ms >= 0


def test_run_workflow_never_publishes_when_runner_never_reaches_running():
    settings = _settings()
    run_id = "run-language-benchmark-python-neverruns01"

    with mock.patch(
        "app.language_benchmark_submission_service.submit_language_benchmark_job",
        return_value={"job_id": "job-2", "job_name": "sandbox-language-benchmark-python-x"},
    ), mock.patch(
        "app.dataflow_evidence_service.get_dataflow_job_summary",
        return_value=_job_summary("CANCELLED"),
    ), mock.patch(
        "app.language_benchmark_publish_service.publish_language_benchmark_messages"
    ) as publish_mock:
        from app.language_benchmark_registry import try_start_session

        try_start_session(
            LanguageBenchmarkSession(
                run_id=run_id,
                language=Language.PYTHON,
                state=LanguageBenchmarkState.SUBMITTING_DATAFLOW_JOB,
                started_at=datetime.now(timezone.utc).isoformat(),
                watchdog_deadline=(datetime.now(timezone.utc) + timedelta(minutes=10)).isoformat(),
            )
        )
        service._get_stop_event(run_id).clear()
        service._run_workflow(run_id, Language.PYTHON, settings)

        publish_mock.assert_not_called()

    from app.language_benchmark_registry import get_session

    assert get_session().state == LanguageBenchmarkState.FAILED_SAFE


def test_run_workflow_never_publishes_when_submission_fails():
    settings = _settings()
    run_id = "run-language-benchmark-java-submitfail01"

    with mock.patch(
        "app.language_benchmark_submission_service.submit_language_benchmark_job",
        side_effect=service.language_benchmark_submission_service.LanguageBenchmarkSubmissionUnavailable(
            "closed"
        ),
    ), mock.patch(
        "app.language_benchmark_publish_service.publish_language_benchmark_messages"
    ) as publish_mock:
        from app.language_benchmark_registry import try_start_session

        try_start_session(
            LanguageBenchmarkSession(
                run_id=run_id,
                language=Language.JAVA,
                state=LanguageBenchmarkState.SUBMITTING_DATAFLOW_JOB,
                started_at=datetime.now(timezone.utc).isoformat(),
                watchdog_deadline=(datetime.now(timezone.utc) + timedelta(minutes=10)).isoformat(),
            )
        )
        service._get_stop_event(run_id).clear()
        service._run_workflow(run_id, Language.JAVA, settings)

        publish_mock.assert_not_called()

    from app.language_benchmark_registry import get_session

    assert get_session().state == LanguageBenchmarkState.FAILED_SAFE


def test_publish_happens_strictly_after_runner_confirmed_running():
    settings = _settings()
    run_id = "run-language-benchmark-go-order01"
    call_order = []

    def _fake_submit(**kwargs):
        call_order.append("submit")
        return {"job_id": "job-3", "job_name": "sandbox-language-benchmark-go-x"}

    def _fake_summary(entry, settings):
        call_order.append("check_running")
        return _job_summary("RUNNING")

    def _fake_publish(run_id_arg, settings):
        call_order.append("publish")
        return 5

    with mock.patch(
        "app.language_benchmark_submission_service.submit_language_benchmark_job",
        side_effect=_fake_submit,
    ), mock.patch(
        "app.dataflow_evidence_service.get_dataflow_job_summary", side_effect=_fake_summary
    ), mock.patch(
        "app.language_benchmark_publish_service.publish_language_benchmark_messages",
        side_effect=_fake_publish,
    ), mock.patch(
        "app.language_benchmark_evidence_service.count_benchmark_rows", return_value=0
    ):
        from app.language_benchmark_registry import try_start_session

        try_start_session(
            LanguageBenchmarkSession(
                run_id=run_id,
                language=Language.GO,
                state=LanguageBenchmarkState.SUBMITTING_DATAFLOW_JOB,
                started_at=datetime.now(timezone.utc).isoformat(),
                watchdog_deadline=(datetime.now(timezone.utc) + timedelta(seconds=2)).isoformat(),
            )
        )
        service._get_stop_event(run_id).clear()
        with mock.patch.object(service, "_EVIDENCE_WAIT_TIMEOUT_SECONDS", 0):
            service._run_workflow(run_id, Language.GO, settings)

    assert call_order == ["submit", "check_running", "publish"]


# --- stop_language_benchmark --------------------------------------------------


def test_stop_rejected_when_no_session():
    settings = _settings()
    with pytest.raises(service.LanguageBenchmarkNotStarted):
        service.stop_language_benchmark(settings)


def test_stop_targets_only_the_active_registry_job():
    settings = _settings()
    from app.language_benchmark_registry import try_start_session

    try_start_session(
        LanguageBenchmarkSession(
            run_id="run-x",
            language=Language.JAVA,
            state=LanguageBenchmarkState.RUNNER_RUNNING,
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
        status = service.stop_language_benchmark(settings)
        assert status.lifecycle_state == LanguageBenchmarkState.STOPPING_RUNNER

        import time

        for _ in range(50):
            from app.language_benchmark_registry import get_session

            if get_session().state == LanguageBenchmarkState.RUNNER_STOPPED:
                break
            time.sleep(0.05)

    cancel_mock.assert_called_once()
    _, kwargs = cancel_mock.call_args
    assert kwargs["job_id"] == "the-only-active-job"


# --- watchdog -------------------------------------------------------------


def test_watchdog_expiry_triggers_stop_targeting_active_job():
    settings = _settings()
    from app.language_benchmark_registry import try_start_session

    try_start_session(
        LanguageBenchmarkSession(
            run_id="run-x",
            language=Language.GO,
            state=LanguageBenchmarkState.RESULT_AVAILABLE,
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
        assert status.lifecycle_state == LanguageBenchmarkState.STOPPING_RUNNER

        import time

        for _ in range(50):
            from app.language_benchmark_registry import get_session

            if get_session().state == LanguageBenchmarkState.RUNNER_STOPPED:
                break
            time.sleep(0.05)

    cancel_mock.assert_called_once()
    _, kwargs = cancel_mock.call_args
    assert kwargs["job_id"] == "watchdog-target-job"
