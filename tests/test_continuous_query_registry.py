import pytest

from app.continuous_query_models import ContinuousQueryState
from app.continuous_query_registry import (
    ContinuousQuerySession,
    get_session,
    is_active,
    try_start_session,
    update_session,
)


def _session(**overrides) -> ContinuousQuerySession:
    base = dict(
        run_id="run-cq-abc123",
        state=ContinuousQueryState.STARTING_QUERY,
        started_at="2026-01-01T00:00:00+00:00",
        watchdog_deadline="2026-01-01T00:05:00+00:00",
    )
    base.update(overrides)
    return ContinuousQuerySession(**base)


@pytest.fixture(autouse=True)
def _isolated_session_path(tmp_path, monkeypatch):
    import app.continuous_query_registry as registry

    monkeypatch.setattr(registry, "SESSION_PATH", tmp_path / "continuous_query_session.json")
    yield


def test_get_session_returns_none_when_missing():
    assert get_session() is None


def test_try_start_session_succeeds_when_none_active():
    assert try_start_session(_session()) is True
    session = get_session()
    assert session.run_id == "run-cq-abc123"
    assert is_active(session) is True


def test_try_start_session_fails_when_already_active():
    assert try_start_session(_session(run_id="run-a")) is True
    assert try_start_session(_session(run_id="run-b")) is False
    assert get_session().run_id == "run-a"


def test_try_start_session_succeeds_after_terminal_state():
    try_start_session(_session(run_id="run-a", state=ContinuousQueryState.QUERY_STOPPED))
    assert is_active(get_session()) is False
    assert try_start_session(_session(run_id="run-b")) is True
    assert get_session().run_id == "run-b"


def test_result_available_state_counts_as_active():
    try_start_session(_session(run_id="run-a", state=ContinuousQueryState.RESULT_AVAILABLE))
    assert is_active(get_session()) is True


def test_update_session_merges_fields():
    try_start_session(_session())
    updated = update_session(job_id="job-123", job_state="RUNNING")
    assert updated.job_id == "job-123"
    assert updated.job_state == "RUNNING"
    assert get_session().job_id == "job-123"


def test_update_session_returns_none_without_active_session():
    assert update_session(job_id="job-123") is None


def test_session_rejects_forbidden_extra_fields():
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        ContinuousQuerySession(
            run_id="run-a",
            state=ContinuousQueryState.STARTING_QUERY,
            started_at="2026-01-01T00:00:00+00:00",
            watchdog_deadline="2026-01-01T00:05:00+00:00",
            raw_source_value="forbidden",
        )
