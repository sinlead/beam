"""Orchestration for the Language Benchmark control plane.

Structural mirror of app/throughput_benchmark_service.py: the only module
that sequences submit -> wait for RUNNING -> publish -> wait for BigQuery
evidence -> auto-stop, for one language-benchmark run. Every step only
advances after a backend-confirmed fact; nothing here uses a timer to fake
progress. Uses its own session registry, job registry, submission service,
and publish service -- entirely separate from the throughput-benchmark and
live-demo control planes, so none of the three can ever conflate each
other's state.

Unlike the throughput-benchmark tab (which offers a manual "Start" and a
separate "Run Full Benchmark (Auto-Stop)"), each of the three language
buttons here always auto-stops once its result is confirmed -- this keeps
the real, billable cost of clicking through all three languages bounded by
default, while a manual Stop button remains available to cancel early.
"""
from __future__ import annotations

import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Optional

from app import dataflow_stop_service, language_benchmark_submission_service
from app import language_benchmark_job_registry as job_registry
from app import language_benchmark_registry as registry
from app.cloud_job_registry import JobRegistryEntry
from app.language_benchmark_models import Language, LanguageBenchmarkState, LanguageBenchmarkStatus
from app.language_benchmark_registry import LanguageBenchmarkSession
from app.settings import Settings

_RUNNER_POLL_INTERVAL_SECONDS = 10
_RUNNER_WAIT_TIMEOUT_SECONDS = 20 * 60  # worker cold start can genuinely take minutes
_EVIDENCE_POLL_INTERVAL_SECONDS = 5
_EVIDENCE_WAIT_TIMEOUT_SECONDS = 5 * 60
_STOP_POLL_INTERVAL_SECONDS = 5
_STOP_WAIT_TIMEOUT_SECONDS = 3 * 60

_TERMINAL_RUNNER_STATES = frozenset({"CANCELLED", "DRAINED", "FAILED", "STOPPED", "UPDATED"})

_stop_events: dict[str, threading.Event] = {}
_stop_events_lock = threading.Lock()


def _job_registry_mode(language: Language) -> str:
    return f"language_benchmark_{language.value.lower()}"


class LanguageBenchmarkNotArmed(RuntimeError):
    """Raised when a language-benchmark action is attempted while disarmed."""


class LanguageBenchmarkAlreadyActive(RuntimeError):
    """Raised when a language-benchmark session is already occupying the active slot."""


class DataflowJobAlreadyRunning(RuntimeError):
    """Raised when a previously submitted benchmark job for this language is still running."""


class LanguageBenchmarkNotStarted(RuntimeError):
    """Raised when stop is requested but no active language-benchmark session exists."""


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _get_stop_event(run_id: str) -> threading.Event:
    with _stop_events_lock:
        return _stop_events.setdefault(run_id, threading.Event())


# --- Status -------------------------------------------------------------


def _readiness_message(armed: bool) -> str:
    if armed:
        return "Armed. Choose a language button to run its benchmark."
    return (
        "Disarmed. Set ENABLE_LANGUAGE_BENCHMARK_UI=true and "
        "LANGUAGE_BENCHMARK_CONFIRMATION locally (see .env.example) to arm."
    )


_STATE_MESSAGES: dict[LanguageBenchmarkState, str] = {
    LanguageBenchmarkState.SUBMITTING_DATAFLOW_JOB: "Submitting the real Dataflow streaming job...",
    LanguageBenchmarkState.WAITING_FOR_RUNNER: (
        "Dataflow worker provisioning can take several minutes. "
        "No benchmark message is published until the runner confirms RUNNING."
    ),
    LanguageBenchmarkState.RUNNER_RUNNING: "Runner confirmed RUNNING.",
    LanguageBenchmarkState.PUBLISHING_BENCHMARK_MESSAGES: (
        "Publishing synthetic filler-byte benchmark messages..."
    ),
    LanguageBenchmarkState.WAITING_FOR_CLOUD_EVIDENCE: (
        "Waiting for actual BigQuery evidence to arrive..."
    ),
    LanguageBenchmarkState.RESULT_AVAILABLE: (
        "All benchmark rows confirmed in BigQuery. Result available below."
    ),
    LanguageBenchmarkState.STOPPING_RUNNER: "Requesting cancellation and waiting for a terminal state...",
    LanguageBenchmarkState.RUNNER_STOPPED: "Runner stopped. Evidence already written to BigQuery is preserved.",
    LanguageBenchmarkState.FAILED_SAFE: (
        "The benchmark run could not continue safely. No cloud resource was left inconsistent."
    ),
}


def _job_id_short(job_id: Optional[str]) -> Optional[str]:
    if not job_id:
        return None
    return job_id if len(job_id) <= 12 else f"{job_id[:12]}…"


def _status_from_session(
    session: Optional[LanguageBenchmarkSession], settings: Settings
) -> LanguageBenchmarkStatus:
    armed = settings.language_benchmark_armed
    if session is None:
        state = LanguageBenchmarkState.ARMED if armed else LanguageBenchmarkState.DISARMED
        return LanguageBenchmarkStatus(
            armed=armed,
            lifecycle_state=state,
            active=False,
            run_id=None,
            language=None,
            job_id_short=None,
            runner_state=None,
            runner_reached_running=False,
            published_message_count=None,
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

    return LanguageBenchmarkStatus(
        armed=armed,
        lifecycle_state=session.state,
        active=registry.is_active(session),
        run_id=session.run_id,
        language=session.language,
        job_id_short=_job_id_short(session.job_id),
        runner_state=session.runner_state,
        runner_reached_running=session.runner_reached_running,
        published_message_count=session.published_message_count,
        started_at=session.started_at,
        watchdog_deadline=session.watchdog_deadline,
        remaining_seconds=remaining_seconds,
        last_confirmed_evidence_at=session.last_confirmed_evidence_at,
        message=session.error_message or _STATE_MESSAGES.get(session.state, ""),
    )


def _watchdog_expired(session: LanguageBenchmarkSession) -> bool:
    try:
        deadline = datetime.fromisoformat(session.watchdog_deadline)
    except (ValueError, TypeError):
        return False
    return _now() >= deadline


def get_status(settings: Settings) -> LanguageBenchmarkStatus:
    """Single source of truth for the language-benchmark control panel.

    Also enforces the runtime watchdog: if the current session is still
    active and its deadline has passed, this triggers the same stop path
    a user clicking "Stop" would, before returning status.
    """
    session = registry.get_session()
    if session is not None and registry.is_active(session) and _watchdog_expired(session):
        _begin_stop(
            session,
            reason="Auto-stopped: LANGUAGE_BENCHMARK_MAX_RUNTIME_MINUTES exceeded.",
            settings=settings,
        )
        session = registry.get_session()
    return _status_from_session(session, settings)


# --- Start ----------------------------------------------------------------


def start_language_benchmark(language: Language, settings: Settings) -> LanguageBenchmarkStatus:
    if not settings.language_benchmark_armed:
        raise LanguageBenchmarkNotArmed()

    existing = registry.get_session()
    if registry.is_active(existing):
        raise LanguageBenchmarkAlreadyActive()

    latest_job = job_registry.get_latest_benchmark_job(_job_registry_mode(language))
    if latest_job is not None:
        from app.dataflow_evidence_service import is_job_running

        if is_job_running(latest_job, settings):
            raise DataflowJobAlreadyRunning()

    run_id = f"run-language-benchmark-{language.value.lower()}-{uuid.uuid4().hex[:12]}"
    started_at = _now()
    deadline = started_at + timedelta(minutes=settings.language_benchmark_max_runtime_minutes)
    session = LanguageBenchmarkSession(
        run_id=run_id,
        language=language,
        state=LanguageBenchmarkState.SUBMITTING_DATAFLOW_JOB,
        started_at=started_at.isoformat(),
        watchdog_deadline=deadline.isoformat(),
    )
    if not registry.try_start_session(session):
        raise LanguageBenchmarkAlreadyActive()

    _get_stop_event(run_id).clear()
    thread = threading.Thread(target=_run_workflow, args=(run_id, language, settings), daemon=True)
    thread.start()

    return _status_from_session(session, settings)


def _run_workflow(run_id: str, language: Language, settings: Settings) -> None:
    stop_event = _get_stop_event(run_id)

    try:
        submission = language_benchmark_submission_service.submit_language_benchmark_job(
            language=language, settings=settings
        )
    except language_benchmark_submission_service.LanguageBenchmarkSubmissionUnavailable:
        registry.update_session(
            state=LanguageBenchmarkState.FAILED_SAFE,
            error_message="Dataflow submission failed.",
        )
        return

    job_id = submission["job_id"]
    job_name = submission["job_name"]

    job_registry.append_job_registry_entry(
        JobRegistryEntry(
            job_id=job_id,
            job_name=job_name,
            region=settings.gcp_region,
            submitted_at=_now().isoformat(),
            job_state_at_submission="SUBMITTED",
            runner="DataflowRunner",
            mode=_job_registry_mode(language),
            linked_run_ids=[run_id],
        )
    )
    registry.update_session(
        job_id=job_id, job_name=job_name, state=LanguageBenchmarkState.WAITING_FOR_RUNNER
    )

    if stop_event.is_set():
        return

    if not _wait_for_running(settings, stop_event, language):
        return

    registry.update_session(
        state=LanguageBenchmarkState.RUNNER_RUNNING,
        runner_state="RUNNING",
        runner_reached_running=True,
    )

    if stop_event.is_set():
        return

    registry.update_session(state=LanguageBenchmarkState.PUBLISHING_BENCHMARK_MESSAGES)
    try:
        from app.language_benchmark_publish_service import publish_language_benchmark_messages

        published_count = publish_language_benchmark_messages(run_id, settings)
    except Exception:  # noqa: BLE001 - never leak library internals
        registry.update_session(
            state=LanguageBenchmarkState.FAILED_SAFE,
            error_message="Publishing benchmark messages failed.",
        )
        return

    registry.update_session(
        published_message_count=published_count,
        state=LanguageBenchmarkState.WAITING_FOR_CLOUD_EVIDENCE,
    )

    _wait_for_evidence(run_id, published_count, settings, stop_event)


def _wait_for_running(settings: Settings, stop_event: threading.Event, language: Language) -> bool:
    from app.dataflow_evidence_service import get_dataflow_job_summary

    entry = job_registry.get_latest_benchmark_job(_job_registry_mode(language))
    deadline = _now() + timedelta(seconds=_RUNNER_WAIT_TIMEOUT_SECONDS)
    while _now() < deadline:
        if stop_event.is_set():
            return False
        try:
            summary = get_dataflow_job_summary(entry, settings) if entry else None
        except Exception:  # noqa: BLE001
            summary = None
        if summary is not None:
            registry.update_session(runner_state=summary.runner_state)
            if summary.runner_state == "RUNNING":
                return True
            if summary.runner_state in _TERMINAL_RUNNER_STATES:
                registry.update_session(
                    state=LanguageBenchmarkState.FAILED_SAFE,
                    error_message="Runner reached a terminal state before RUNNING.",
                )
                return False
        stop_event.wait(_RUNNER_POLL_INTERVAL_SECONDS)

    registry.update_session(
        state=LanguageBenchmarkState.FAILED_SAFE,
        error_message="Timed out waiting for the runner to reach RUNNING.",
    )
    return False


def _record_timing(session: LanguageBenchmarkSession, completed_at: datetime) -> None:
    from app.language_benchmark_timing_registry import (
        LanguageBenchmarkTimingEntry,
        append_timing_entry,
    )

    try:
        started_at = datetime.fromisoformat(session.started_at)
    except (ValueError, TypeError):
        return
    elapsed_ms = max(0, int((completed_at - started_at).total_seconds() * 1000))
    append_timing_entry(
        LanguageBenchmarkTimingEntry(
            run_id=session.run_id,
            language=session.language.value,
            started_at=session.started_at,
            completed_at=completed_at.isoformat(),
            elapsed_ms=elapsed_ms,
        )
    )


def _wait_for_evidence(
    run_id: str,
    expected_row_count: int,
    settings: Settings,
    stop_event: threading.Event,
) -> None:
    from app.language_benchmark_evidence_service import count_benchmark_rows

    deadline = _now() + timedelta(seconds=_EVIDENCE_WAIT_TIMEOUT_SECONDS)
    while _now() < deadline:
        if stop_event.is_set():
            return
        try:
            row_count = count_benchmark_rows(run_id, settings)
        except Exception:  # noqa: BLE001
            row_count = 0
        if row_count >= expected_row_count and expected_row_count > 0:
            completed_at = _now()
            session = registry.update_session(
                state=LanguageBenchmarkState.RESULT_AVAILABLE,
                last_confirmed_evidence_at=completed_at.isoformat(),
            )
            if session is not None:
                _record_timing(session, completed_at)
                # Every button here auto-stops once its result is confirmed
                # -- see module docstring for why (bounded cost by default).
                _begin_stop(
                    session,
                    reason="Auto-stopped: benchmark data fully confirmed in BigQuery.",
                    settings=settings,
                )
            return
        stop_event.wait(_EVIDENCE_POLL_INTERVAL_SECONDS)
    # Timed out without every row -- leave whatever evidence state was
    # reached. Not a hard failure: BigQuery streaming evidence may simply
    # be delayed.


# --- Stop -------------------------------------------------------------------


def stop_language_benchmark(settings: Settings) -> LanguageBenchmarkStatus:
    session = registry.get_session()
    if session is None or not registry.is_active(session):
        raise LanguageBenchmarkNotStarted()
    _begin_stop(session, reason=None, settings=settings)
    return _status_from_session(registry.get_session(), settings)


def _begin_stop(
    session: LanguageBenchmarkSession, *, reason: Optional[str], settings: Settings
) -> None:
    _get_stop_event(session.run_id).set()
    registry.update_session(state=LanguageBenchmarkState.STOPPING_RUNNER, error_message=reason)

    if session.job_id is None:
        registry.update_session(state=LanguageBenchmarkState.RUNNER_STOPPED)
        return

    thread = threading.Thread(target=_finish_stopping, args=(session.job_id, settings), daemon=True)
    thread.start()


def _finish_stopping(job_id: str, settings: Settings) -> None:
    from app.dataflow_evidence_service import get_dataflow_job_summary

    try:
        dataflow_stop_service.request_job_cancellation(
            job_id=job_id, region=settings.gcp_region, settings=settings
        )
    except dataflow_stop_service.DataflowStopUnavailable:
        registry.update_session(
            state=LanguageBenchmarkState.RUNNER_STOPPED,
            error_message="Cancellation request could not be confirmed.",
        )
        return

    session = registry.get_session()
    mode = _job_registry_mode(session.language) if session else None
    entry = job_registry.get_latest_benchmark_job(mode) if mode else None
    deadline = _now() + timedelta(seconds=_STOP_WAIT_TIMEOUT_SECONDS)
    while _now() < deadline:
        try:
            summary = get_dataflow_job_summary(entry, settings) if entry else None
        except Exception:  # noqa: BLE001
            summary = None
        if summary is not None:
            registry.update_session(runner_state=summary.runner_state)
            if summary.runner_state in _TERMINAL_RUNNER_STATES:
                break
        time.sleep(_STOP_POLL_INTERVAL_SECONDS)

    registry.update_session(state=LanguageBenchmarkState.RUNNER_STOPPED)
