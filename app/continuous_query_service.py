"""Orchestration for the Continuous Query demo control plane.

Structural mirror of app/language_benchmark_service.py: the only module
that sequences submit -> wait for the job to be active -> write the real
raw row -> wait for the real hashed row -> auto-stop. Every step only
advances after a backend-confirmed fact against real BigQuery -- nothing
here uses a timer to fake progress.

Unlike every other control plane in this sandbox, a "failed" job here
still means real, billable resource use may be in flight until confirmed
cancelled -- continuous query jobs do not stop on their own (they run for
up to 2 days for a user-run job). The watchdog here is therefore treated
as load-bearing, not just a backstop.
"""
from __future__ import annotations

import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Optional

from app import continuous_query_submission_service as submission_service
from app import continuous_query_registry as registry
from app.continuous_query_models import ContinuousQueryState, ContinuousQueryStatus
from app.continuous_query_registry import ContinuousQuerySession
from app.settings import Settings

_JOB_ACTIVE_POLL_INTERVAL_SECONDS = 3
_JOB_ACTIVE_WAIT_TIMEOUT_SECONDS = 2 * 60
_EVIDENCE_POLL_INTERVAL_SECONDS = 3
_EVIDENCE_WAIT_TIMEOUT_SECONDS = 2 * 60
_STOP_POLL_INTERVAL_SECONDS = 3
_STOP_WAIT_TIMEOUT_SECONDS = 2 * 60

_TERMINAL_JOB_STATES = frozenset({"DONE"})

_stop_events: dict[str, threading.Event] = {}
_stop_events_lock = threading.Lock()


class ContinuousQueryNotArmed(RuntimeError):
    """Raised when a continuous-query action is attempted while disarmed."""


class ContinuousQueryAlreadyActive(RuntimeError):
    """Raised when a continuous-query session is already occupying the active slot."""


class ContinuousQueryNotStarted(RuntimeError):
    """Raised when stop is requested but no active continuous-query session exists."""


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _get_stop_event(run_id: str) -> threading.Event:
    with _stop_events_lock:
        return _stop_events.setdefault(run_id, threading.Event())


def _readiness_message(armed: bool) -> str:
    if armed:
        return "Armed. Click Run Continuous Query Demo."
    return (
        "Disarmed. Set ENABLE_CONTINUOUS_QUERY_UI=true and "
        "CONTINUOUS_QUERY_CONFIRMATION locally (see .env.example) to arm."
    )


_STATE_MESSAGES: dict[ContinuousQueryState, str] = {
    ContinuousQueryState.STARTING_QUERY: "Submitting the real BigQuery Continuous Query job...",
    ContinuousQueryState.WAITING_FOR_QUERY_ACTIVE: "Waiting for the continuous query to reach RUNNING...",
    ContinuousQueryState.WRITING_RAW_ROW: "Writing the real mock raw row to BigQuery...",
    ContinuousQueryState.WAITING_FOR_HASHED_ROW: (
        "Raw row landed. Waiting for the continuous query to hash it..."
    ),
    ContinuousQueryState.RESULT_AVAILABLE: "Hashed row confirmed in BigQuery. Result available below.",
    ContinuousQueryState.STOPPING_QUERY: "Requesting cancellation and waiting for a terminal state...",
    ContinuousQueryState.QUERY_STOPPED: "Query stopped. Evidence already written to BigQuery is preserved.",
    ContinuousQueryState.FAILED_SAFE: (
        "The demo could not continue safely. No cloud resource was left inconsistent."
    ),
}


def _job_id_short(job_id: Optional[str]) -> Optional[str]:
    if not job_id:
        return None
    return job_id if len(job_id) <= 24 else f"{job_id[:24]}…"


def _status_from_session(
    session: Optional[ContinuousQuerySession], settings: Settings
) -> ContinuousQueryStatus:
    armed = settings.continuous_query_armed
    if session is None:
        state = ContinuousQueryState.ARMED if armed else ContinuousQueryState.DISARMED
        return ContinuousQueryStatus(
            armed=armed,
            lifecycle_state=state,
            active=False,
            run_id=None,
            job_id_short=None,
            job_state=None,
            started_at=None,
            watchdog_deadline=None,
            remaining_seconds=None,
            last_confirmed_evidence_at=None,
            message=_readiness_message(armed),
        )

    remaining_seconds = None
    try:
        deadline = datetime.fromisoformat(session.watchdog_deadline)
        remaining_seconds = max(0, int((deadline - _now()).total_seconds()))
    except (ValueError, TypeError):
        pass

    return ContinuousQueryStatus(
        armed=armed,
        lifecycle_state=session.state,
        active=registry.is_active(session),
        run_id=session.run_id,
        job_id_short=_job_id_short(session.job_id),
        job_state=session.job_state,
        started_at=session.started_at,
        watchdog_deadline=session.watchdog_deadline,
        remaining_seconds=remaining_seconds,
        last_confirmed_evidence_at=session.last_confirmed_evidence_at,
        message=session.error_message or _STATE_MESSAGES.get(session.state, ""),
    )


def _watchdog_expired(session: ContinuousQuerySession) -> bool:
    try:
        deadline = datetime.fromisoformat(session.watchdog_deadline)
    except (ValueError, TypeError):
        return False
    return _now() >= deadline


def get_status(settings: Settings) -> ContinuousQueryStatus:
    """Single source of truth for the continuous-query control panel.

    Also enforces the runtime watchdog -- load-bearing here, not just a
    backstop, since a continuous query job never stops on its own.
    """
    session = registry.get_session()
    if session is not None and registry.is_active(session) and _watchdog_expired(session):
        _begin_stop(
            session,
            reason="Auto-stopped: CONTINUOUS_QUERY_MAX_RUNTIME_MINUTES exceeded.",
            settings=settings,
        )
        session = registry.get_session()
    return _status_from_session(session, settings)


# --- Start ----------------------------------------------------------------


def start_continuous_query_demo(settings: Settings) -> ContinuousQueryStatus:
    if not settings.continuous_query_armed:
        raise ContinuousQueryNotArmed()

    existing = registry.get_session()
    if registry.is_active(existing):
        raise ContinuousQueryAlreadyActive()

    run_id = f"run-cq-{uuid.uuid4().hex[:12]}"
    started_at = _now()
    deadline = started_at + timedelta(minutes=settings.continuous_query_max_runtime_minutes)
    session = ContinuousQuerySession(
        run_id=run_id,
        state=ContinuousQueryState.STARTING_QUERY,
        started_at=started_at.isoformat(),
        watchdog_deadline=deadline.isoformat(),
    )
    if not registry.try_start_session(session):
        raise ContinuousQueryAlreadyActive()

    _get_stop_event(run_id).clear()
    thread = threading.Thread(target=_run_workflow, args=(run_id, settings), daemon=True)
    thread.start()

    return _status_from_session(session, settings)


def _run_workflow(run_id: str, settings: Settings) -> None:
    stop_event = _get_stop_event(run_id)

    try:
        submission = submission_service.submit_continuous_query(settings=settings)
    except submission_service.ContinuousQuerySubmissionUnavailable:
        registry.update_session(
            state=ContinuousQueryState.FAILED_SAFE,
            error_message="Continuous query submission failed.",
        )
        return

    job_id = submission["job_id"]
    registry.update_session(job_id=job_id, state=ContinuousQueryState.WAITING_FOR_QUERY_ACTIVE)

    if stop_event.is_set():
        _begin_stop(registry.get_session(), reason=None, settings=settings)
        return

    if not _wait_for_job_active(job_id, settings, stop_event):
        return

    if stop_event.is_set():
        _begin_stop(registry.get_session(), reason=None, settings=settings)
        return

    registry.update_session(state=ContinuousQueryState.WRITING_RAW_ROW)
    try:
        from app.continuous_query_write_service import write_raw_rows

        written_rows = write_raw_rows(run_id, settings)
    except Exception:  # noqa: BLE001 - never leak library internals
        registry.update_session(
            state=ContinuousQueryState.FAILED_SAFE,
            error_message="Writing the real raw rows failed.",
        )
        _begin_stop(registry.get_session(), reason=None, settings=settings)
        return

    registry.update_session(state=ContinuousQueryState.WAITING_FOR_HASHED_ROW)

    _wait_for_hashed_row(run_id, len(written_rows), settings, stop_event)


def _wait_for_job_active(job_id: str, settings: Settings, stop_event: threading.Event) -> bool:
    deadline = _now() + timedelta(seconds=_JOB_ACTIVE_WAIT_TIMEOUT_SECONDS)
    while _now() < deadline:
        if stop_event.is_set():
            return False
        state_info = submission_service.get_continuous_query_job_state(job_id, settings)
        if state_info is not None:
            registry.update_session(job_state=state_info["state"])
            if state_info["state"] == "RUNNING":
                return True
            if state_info["state"] == "DONE" and state_info.get("error_message"):
                registry.update_session(
                    state=ContinuousQueryState.FAILED_SAFE,
                    error_message="The continuous query failed before becoming active.",
                )
                return False
        stop_event.wait(_JOB_ACTIVE_POLL_INTERVAL_SECONDS)

    registry.update_session(
        state=ContinuousQueryState.FAILED_SAFE,
        error_message="Timed out waiting for the continuous query to become active.",
    )
    return False


def _record_timing(session: ContinuousQuerySession, completed_at: datetime) -> None:
    from app.continuous_query_timing_registry import ContinuousQueryTimingEntry, append_timing_entry

    try:
        started_at = datetime.fromisoformat(session.started_at)
    except (ValueError, TypeError):
        return
    elapsed_ms = max(0, int((completed_at - started_at).total_seconds() * 1000))
    append_timing_entry(
        ContinuousQueryTimingEntry(
            run_id=session.run_id,
            started_at=session.started_at,
            completed_at=completed_at.isoformat(),
            elapsed_ms=elapsed_ms,
        )
    )


def _wait_for_hashed_row(
    run_id: str, expected_row_count: int, settings: Settings, stop_event: threading.Event
) -> None:
    from app.continuous_query_evidence_service import count_hashed_rows

    deadline = _now() + timedelta(seconds=_EVIDENCE_WAIT_TIMEOUT_SECONDS)
    while _now() < deadline:
        if stop_event.is_set():
            return
        try:
            row_count = count_hashed_rows(run_id, settings)
        except Exception:  # noqa: BLE001
            row_count = 0
        if row_count >= expected_row_count and expected_row_count > 0:
            completed_at = _now()
            session = registry.update_session(
                state=ContinuousQueryState.RESULT_AVAILABLE,
                last_confirmed_evidence_at=completed_at.isoformat(),
            )
            if session is not None:
                _record_timing(session, completed_at)
                _begin_stop(
                    session,
                    reason="Auto-stopped: hashed row confirmed in BigQuery.",
                    settings=settings,
                )
            return
        stop_event.wait(_EVIDENCE_POLL_INTERVAL_SECONDS)
    # Timed out without the hashed row -- leave whatever evidence state was
    # reached; the watchdog in get_status will still force a stop.


# --- Stop -------------------------------------------------------------------


def stop_continuous_query_demo(settings: Settings) -> ContinuousQueryStatus:
    session = registry.get_session()
    if session is None or not registry.is_active(session):
        raise ContinuousQueryNotStarted()
    _begin_stop(session, reason=None, settings=settings)
    return _status_from_session(registry.get_session(), settings)


def _begin_stop(
    session: Optional[ContinuousQuerySession], *, reason: Optional[str], settings: Settings
) -> None:
    if session is None:
        return
    _get_stop_event(session.run_id).set()
    registry.update_session(state=ContinuousQueryState.STOPPING_QUERY, error_message=reason)

    if session.job_id is None:
        registry.update_session(state=ContinuousQueryState.QUERY_STOPPED)
        return

    thread = threading.Thread(target=_finish_stopping, args=(session.job_id, settings), daemon=True)
    thread.start()


def _finish_stopping(job_id: str, settings: Settings) -> None:
    try:
        submission_service.cancel_continuous_query(job_id, settings)
    except submission_service.ContinuousQuerySubmissionUnavailable:
        registry.update_session(
            state=ContinuousQueryState.QUERY_STOPPED,
            error_message="Cancellation request could not be confirmed.",
        )
        return

    deadline = _now() + timedelta(seconds=_STOP_WAIT_TIMEOUT_SECONDS)
    while _now() < deadline:
        state_info = submission_service.get_continuous_query_job_state(job_id, settings)
        if state_info is not None:
            registry.update_session(job_state=state_info["state"])
            if state_info["state"] in _TERMINAL_JOB_STATES:
                break
        time.sleep(_STOP_POLL_INTERVAL_SECONDS)

    registry.update_session(state=ContinuousQueryState.QUERY_STOPPED)
