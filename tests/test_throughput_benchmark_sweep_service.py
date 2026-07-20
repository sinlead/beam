"""Tests for app/throughput_benchmark_sweep_service.py.

All cloud-facing calls are mocked -- no real Dataflow/Pub/Sub/BigQuery
call happens in this test suite. _run_sweep is called directly (not via a
spawned thread) so the sequence is deterministic and fast to assert on.
"""
from __future__ import annotations

from unittest import mock

import pytest

from app import throughput_benchmark_sweep_service as sweep_service
from app.settings import Settings
from app.throughput_benchmark_models import ThroughputBenchmarkStatus, ThroughputBenchmarkSweepState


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
    import app.throughput_benchmark_sweep_registry as sweep_registry
    import app.throughput_benchmark_timing_registry as timing_registry

    monkeypatch.setattr(job_registry, "REGISTRY_PATH", tmp_path / "throughput_benchmark_job_registry.json")
    monkeypatch.setattr(session_registry, "SESSION_PATH", tmp_path / "throughput_benchmark_session.json")
    monkeypatch.setattr(sweep_registry, "SESSION_PATH", tmp_path / "throughput_benchmark_sweep_session.json")
    monkeypatch.setattr(timing_registry, "TIMING_PATH", tmp_path / "throughput_benchmark_timing.json")
    sweep_service._stop_event.clear()
    yield


def test_sweep_size_tiers_exact_ordered_sequence():
    assert sweep_service.SWEEP_SIZE_TIERS == (
        "1KB",
        "10KB",
        "20KB",
        "50KB",
        "100KB",
        "1MB",
        "2MB",
        "5MB",
    )


def test_start_sweep_rejected_when_not_armed():
    settings = _settings(enable_throughput_benchmark_ui=False)
    with pytest.raises(sweep_service.ThroughputBenchmarkSweepNotArmed):
        sweep_service.start_sweep(settings)


def test_start_sweep_rejected_when_sweep_already_active():
    settings = _settings()
    from app.throughput_benchmark_sweep_registry import ThroughputBenchmarkSweepSession, try_start_session

    try_start_session(
        ThroughputBenchmarkSweepSession(
            sweep_id="sweep-x",
            size_tiers=list(sweep_service.SWEEP_SIZE_TIERS),
            state=ThroughputBenchmarkSweepState.RUNNING,
            started_at="2026-01-01T00:00:00+00:00",
        )
    )
    with mock.patch("threading.Thread"):
        with pytest.raises(sweep_service.ThroughputBenchmarkSweepAlreadyActive):
            sweep_service.start_sweep(settings)


def test_start_sweep_rejected_when_plain_benchmark_already_active():
    settings = _settings()
    from app.throughput_benchmark_registry import ThroughputBenchmarkSession, try_start_session
    from app.throughput_benchmark_models import ThroughputBenchmarkState

    try_start_session(
        ThroughputBenchmarkSession(
            run_id="run-x",
            size_tier="10KB",
            state=ThroughputBenchmarkState.WAITING_FOR_RUNNER,
            started_at="2026-01-01T00:00:00+00:00",
            watchdog_deadline="2026-01-01T00:10:00+00:00",
        )
    )
    with mock.patch("threading.Thread"):
        with pytest.raises(sweep_service.ThroughputBenchmarkBenchmarkAlreadyActive):
            sweep_service.start_sweep(settings)


def test_start_sweep_is_idempotent_against_rapid_double_click():
    settings = _settings()
    with mock.patch("threading.Thread"):
        first = sweep_service.start_sweep(settings)
        assert first.state == ThroughputBenchmarkSweepState.RUNNING
        with pytest.raises(sweep_service.ThroughputBenchmarkSweepAlreadyActive):
            sweep_service.start_sweep(settings)


def test_run_sweep_runs_every_size_in_order_and_completes():
    settings = _settings()
    started_sizes = []

    def _fake_start(size_tier, settings_arg, *, auto_stop):
        started_sizes.append(size_tier)
        assert auto_stop is True
        return ThroughputBenchmarkStatus(
            armed=True,
            lifecycle_state="SUBMITTING_DATAFLOW_JOB",
            active=True,
            run_id=f"run-{size_tier}",
            size_tier=size_tier,
            auto_stop=True,
            job_id_short=None,
            runner_state=None,
            runner_reached_running=False,
            published_message_count=None,
            started_at="2026-01-01T00:00:00+00:00",
            watchdog_deadline="2026-01-01T00:10:00+00:00",
            remaining_seconds=600,
            last_confirmed_evidence_at=None,
            message="",
        )

    # Each leg reports inactive immediately, so _wait_for_leg_completion
    # returns True right away without a real polling delay.
    inactive_status = ThroughputBenchmarkStatus(
        armed=True,
        lifecycle_state="RUNNER_STOPPED",
        active=False,
        run_id="run-x",
        size_tier="1KB",
        auto_stop=True,
        job_id_short=None,
        runner_state="CANCELLED",
        runner_reached_running=True,
        published_message_count=5,
        started_at="2026-01-01T00:00:00+00:00",
        watchdog_deadline="2026-01-01T00:10:00+00:00",
        remaining_seconds=0,
        last_confirmed_evidence_at="2026-01-01T00:01:00+00:00",
        message="",
    )

    from app.throughput_benchmark_sweep_registry import ThroughputBenchmarkSweepSession, try_start_session

    try_start_session(
        ThroughputBenchmarkSweepSession(
            sweep_id="sweep-test",
            size_tiers=list(sweep_service.SWEEP_SIZE_TIERS),
            state=ThroughputBenchmarkSweepState.RUNNING,
            started_at="2026-01-01T00:00:00+00:00",
        )
    )

    with mock.patch.object(
        sweep_service.benchmark_service, "start_throughput_benchmark", side_effect=_fake_start
    ), mock.patch.object(
        sweep_service.benchmark_service, "get_status", return_value=inactive_status
    ):
        sweep_service._run_sweep(settings)

    assert started_sizes == list(sweep_service.SWEEP_SIZE_TIERS)

    from app.throughput_benchmark_sweep_registry import get_session

    final = get_session()
    assert final.state == ThroughputBenchmarkSweepState.COMPLETED
    assert final.completed_size_tiers == list(sweep_service.SWEEP_SIZE_TIERS)
    assert final.current_index is None


def test_run_sweep_stops_early_when_stop_requested_mid_sweep():
    settings = _settings()
    started_sizes = []

    def _fake_start(size_tier, settings_arg, *, auto_stop):
        started_sizes.append(size_tier)
        if size_tier == "20KB":
            sweep_service._stop_event.set()
        return mock.Mock()

    inactive_status = mock.Mock(active=False)

    from app.throughput_benchmark_sweep_registry import ThroughputBenchmarkSweepSession, try_start_session

    try_start_session(
        ThroughputBenchmarkSweepSession(
            sweep_id="sweep-test",
            size_tiers=list(sweep_service.SWEEP_SIZE_TIERS),
            state=ThroughputBenchmarkSweepState.RUNNING,
            started_at="2026-01-01T00:00:00+00:00",
        )
    )

    with mock.patch.object(
        sweep_service.benchmark_service, "start_throughput_benchmark", side_effect=_fake_start
    ), mock.patch.object(
        sweep_service.benchmark_service, "get_status", return_value=inactive_status
    ):
        sweep_service._run_sweep(settings)

    # "1KB" completes, then "10KB" starts and completes, then "20KB"
    # starts and sets the stop flag -- the loop must not proceed to "50KB".
    assert started_sizes == ["1KB", "10KB", "20KB"]

    from app.throughput_benchmark_sweep_registry import get_session

    assert get_session().state == ThroughputBenchmarkSweepState.STOPPED


def test_run_sweep_marks_failed_when_a_leg_cannot_be_submitted():
    settings = _settings()

    from app.throughput_benchmark_sweep_registry import ThroughputBenchmarkSweepSession, try_start_session

    try_start_session(
        ThroughputBenchmarkSweepSession(
            sweep_id="sweep-test",
            size_tiers=list(sweep_service.SWEEP_SIZE_TIERS),
            state=ThroughputBenchmarkSweepState.RUNNING,
            started_at="2026-01-01T00:00:00+00:00",
        )
    )

    with mock.patch.object(
        sweep_service.benchmark_service,
        "start_throughput_benchmark",
        side_effect=sweep_service.benchmark_service.ThroughputBenchmarkAlreadyActive(),
    ):
        sweep_service._run_sweep(settings)

    from app.throughput_benchmark_sweep_registry import get_session

    assert get_session().state == ThroughputBenchmarkSweepState.FAILED


def test_stop_sweep_rejected_when_no_sweep_active():
    settings = _settings()
    with pytest.raises(sweep_service.ThroughputBenchmarkSweepNotStarted):
        sweep_service.stop_sweep(settings)


def test_stop_sweep_also_cancels_the_currently_running_leg():
    settings = _settings()
    from app.throughput_benchmark_sweep_registry import ThroughputBenchmarkSweepSession, try_start_session

    try_start_session(
        ThroughputBenchmarkSweepSession(
            sweep_id="sweep-test",
            size_tiers=list(sweep_service.SWEEP_SIZE_TIERS),
            state=ThroughputBenchmarkSweepState.RUNNING,
            started_at="2026-01-01T00:00:00+00:00",
            current_index=2,
        )
    )

    with mock.patch.object(
        sweep_service.benchmark_service, "stop_throughput_benchmark"
    ) as stop_mock:
        status = sweep_service.stop_sweep(settings)

    stop_mock.assert_called_once()
    assert status.state == ThroughputBenchmarkSweepState.STOPPED


def test_get_sweep_status_reports_idle_when_no_sweep_ever_run():
    settings = _settings()
    status = sweep_service.get_sweep_status(settings)
    assert status.state == ThroughputBenchmarkSweepState.IDLE
    assert status.active is False
    assert status.size_tiers == list(sweep_service.SWEEP_SIZE_TIERS)
