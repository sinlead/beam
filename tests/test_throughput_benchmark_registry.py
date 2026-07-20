import pytest

from app.throughput_benchmark_models import ThroughputBenchmarkState
from app.throughput_benchmark_registry import (
    ThroughputBenchmarkSession,
    get_session,
    is_active,
    try_start_session,
    update_session,
)


def _session(**overrides) -> ThroughputBenchmarkSession:
    base = dict(
        run_id="run-throughput-benchmark-10kb-abc123",
        size_tier="10KB",
        state=ThroughputBenchmarkState.SUBMITTING_DATAFLOW_JOB,
        started_at="2026-01-01T00:00:00+00:00",
        watchdog_deadline="2026-01-01T00:10:00+00:00",
    )
    base.update(overrides)
    return ThroughputBenchmarkSession(**base)


@pytest.fixture(autouse=True)
def _isolated_session_path(tmp_path, monkeypatch):
    import app.throughput_benchmark_registry as registry

    monkeypatch.setattr(registry, "SESSION_PATH", tmp_path / "throughput_benchmark_session.json")
    yield


def test_get_session_returns_none_when_missing():
    assert get_session() is None


def test_try_start_session_succeeds_when_none_active():
    assert try_start_session(_session()) is True
    session = get_session()
    assert session.run_id == "run-throughput-benchmark-10kb-abc123"
    assert session.size_tier == "10KB"
    assert is_active(session) is True


def test_try_start_session_fails_when_already_active():
    assert try_start_session(_session(run_id="run-a")) is True
    assert try_start_session(_session(run_id="run-b")) is False
    # The first session must remain untouched.
    assert get_session().run_id == "run-a"


def test_try_start_session_succeeds_after_terminal_state():
    try_start_session(_session(run_id="run-a", state=ThroughputBenchmarkState.RUNNER_STOPPED))
    assert is_active(get_session()) is False
    assert try_start_session(_session(run_id="run-b")) is True
    assert get_session().run_id == "run-b"


def test_result_available_state_counts_as_active():
    # The underlying streaming job is still billing even after its result
    # rows have all arrived -- a second start must still be refused.
    try_start_session(_session(run_id="run-a", state=ThroughputBenchmarkState.RESULT_AVAILABLE))
    assert is_active(get_session()) is True
    assert try_start_session(_session(run_id="run-b")) is False


def test_update_session_merges_fields():
    try_start_session(_session())
    updated = update_session(job_id="job-123", runner_state="RUNNING")
    assert updated.job_id == "job-123"
    assert updated.runner_state == "RUNNING"
    assert get_session().job_id == "job-123"


def test_update_session_returns_none_without_active_session():
    assert update_session(job_id="job-123") is None


def test_session_rejects_forbidden_extra_fields():
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        ThroughputBenchmarkSession(
            run_id="run-a",
            size_tier="10KB",
            state=ThroughputBenchmarkState.SUBMITTING_DATAFLOW_JOB,
            started_at="2026-01-01T00:00:00+00:00",
            watchdog_deadline="2026-01-01T00:10:00+00:00",
            service_account="forbidden@example.iam.gserviceaccount.com",
        )
