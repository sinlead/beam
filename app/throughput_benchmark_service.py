"""Orchestration for the Throughput Benchmark control plane.

Structural mirror of app/live_demo_service.py: the only module that
sequences submit -> wait for RUNNING -> publish -> wait for BigQuery
evidence -> (eventually) stop, for one throughput-benchmark run. Every
step only advances after a backend-confirmed fact; nothing here uses a
timer to fake progress. Timers are used only to pace polling. Uses its
own session registry, job registry, submission service, and publish
service -- entirely separate from the live demo's, so the two control
planes can never conflate each other's state.
"""
from __future__ import annotations

import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Optional

from app import dataflow_stop_service, throughput_benchmark_submission_service
from app import throughput_benchmark_job_registry as job_registry
from app import throughput_benchmark_registry as registry
from app.cloud_job_registry import JobRegistryEntry
from app.settings import Settings
from app.throughput_benchmark_models import ThroughputBenchmarkState, ThroughputBenchmarkStatus
from app.throughput_benchmark_registry import ThroughputBenchmarkSession
from pipeline.throughput_benchmark import SIZE_TIERS

_RUNNER_POLL_INTERVAL_SECONDS = 10
_RUNNER_WAIT_TIMEOUT_SECONDS = 20 * 60  # worker cold start can genuinely take minutes
_EVIDENCE_POLL_INTERVAL_SECONDS = 5
_EVIDENCE_WAIT_TIMEOUT_SECONDS = 5 * 60
_STOP_POLL_INTERVAL_SECONDS = 5
_STOP_WAIT_TIMEOUT_SECONDS = 3 * 60

_TERMINAL_RUNNER_STATES = frozenset({"CANCELLED", "DRAINED", "FAILED", "STOPPED", "UPDATED"})

_stop_events: dict[str, threading.Event] = {}
_stop_events_lock = threading.Lock()


class ThroughputBenchmarkNotArmed(RuntimeError):
    """Raised when a benchmark action is attempted while disarmed."""


class ThroughputBenchmarkAlreadyActive(RuntimeError):
    """Raised when a benchmark session is already occupying the active slot."""


class DataflowJobAlreadyRunning(RuntimeError):
    """Raised when a previously submitted benchmark job is still running."""


class ThroughputBenchmarkNotStarted(RuntimeError):
    """Raised when stop is requested but no active benchmark session exists."""


class InvalidSizeTier(ValueError):
    """Raised when an unrecognized size_tier is requested."""


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _get_stop_event(run_id: str) -> threading.Event:
    with _stop_events_lock:
        return _stop_events.setdefault(run_id, threading.Event())


# --- Status -------------------------------------------------------------


def _readiness_message(armed: bool) -> str:
    if armed:
        return "Armed. Choose a payload size and click Start Throughput Benchmark."
    return (
        "Disarmed. Set ENABLE_THROUGHPUT_BENCHMARK_UI=true and "
        "THROUGHPUT_BENCHMARK_CONFIRMATION locally (see .env.example) to arm."
    )


_STATE_MESSAGES: dict[ThroughputBenchmarkState, str] = {
    ThroughputBenchmarkState.SUBMITTING_DATAFLOW_JOB: "Submitting the real Dataflow streaming job...",
    ThroughputBenchmarkState.WAITING_FOR_RUNNER: (
        "Dataflow worker provisioning can take several minutes. "
        "No benchmark message is published until the runner confirms RUNNING."
    ),
    ThroughputBenchmarkState.RUNNER_RUNNING: "Runner confirmed RUNNING.",
    ThroughputBenchmarkState.PUBLISHING_BENCHMARK_MESSAGES: (
        "Publishing synthetic filler-byte benchmark messages..."
    ),
    ThroughputBenchmarkState.WAITING_FOR_CLOUD_EVIDENCE: (
        "Waiting for actual BigQuery evidence to arrive..."
    ),
    ThroughputBenchmarkState.RESULT_AVAILABLE: (
        "All benchmark rows confirmed in BigQuery. Result available below."
    ),
    ThroughputBenchmarkState.STOPPING_RUNNER: "Requesting cancellation and waiting for a terminal state...",
    ThroughputBenchmarkState.RUNNER_STOPPED: "Runner stopped. Evidence already written to BigQuery is preserved.",
    ThroughputBenchmarkState.FAILED_SAFE: (
        "The benchmark run could not continue safely. No cloud resource was left inconsistent."
    ),
}


def _job_id_short(job_id: Optional[str]) -> Optional[str]:
    if not job_id:
        return None
    return job_id if len(job_id) <= 12 else f"{job_id[:12]}…"


def _status_from_session(
    session: Optional[ThroughputBenchmarkSession], settings: Settings
) -> ThroughputBenchmarkStatus:
    armed = settings.throughput_benchmark_armed
    if session is None:
        state = ThroughputBenchmarkState.ARMED if armed else ThroughputBenchmarkState.DISARMED
        return ThroughputBenchmarkStatus(
            armed=armed,
            lifecycle_state=state,
            active=False,
            run_id=None,
            size_tier=None,
            auto_stop=False,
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

    return ThroughputBenchmarkStatus(
        armed=armed,
        lifecycle_state=session.state,
        active=registry.is_active(session),
        run_id=session.run_id,
        size_tier=session.size_tier,
        auto_stop=session.auto_stop,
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


def _watchdog_expired(session: ThroughputBenchmarkSession) -> bool:
    try:
        deadline = datetime.fromisoformat(session.watchdog_deadline)
    except (ValueError, TypeError):
        return False
    return _now() >= deadline


def get_status(settings: Settings) -> ThroughputBenchmarkStatus:
    """Single source of truth for the benchmark control panel.

    Also enforces the runtime watchdog: if the current session is still
    active and its deadline has passed, this triggers the same stop path
    a user clicking "Stop Throughput Benchmark" would, before returning
    status.
    """
    session = registry.get_session()
    if session is not None and registry.is_active(session) and _watchdog_expired(session):
        _begin_stop(
            session,
            reason="Auto-stopped: THROUGHPUT_BENCHMARK_MAX_RUNTIME_MINUTES exceeded.",
            settings=settings,
        )
        session = registry.get_session()
    return _status_from_session(session, settings)


# --- Start ----------------------------------------------------------------


def start_throughput_benchmark(
    size_tier: str, settings: Settings, *, auto_stop: bool = False
) -> ThroughputBenchmarkStatus:
    if size_tier not in SIZE_TIERS:
        raise InvalidSizeTier(size_tier)
    if not settings.throughput_benchmark_armed:
        raise ThroughputBenchmarkNotArmed()

    existing = registry.get_session()
    if registry.is_active(existing):
        raise ThroughputBenchmarkAlreadyActive()

    latest_job = job_registry.get_latest_benchmark_job()
    if latest_job is not None:
        from app.dataflow_evidence_service import is_job_running

        if is_job_running(latest_job, settings):
            raise DataflowJobAlreadyRunning()

    run_id = f"run-throughput-benchmark-{size_tier.lower()}-{uuid.uuid4().hex[:12]}"
    started_at = _now()
    deadline = started_at + timedelta(minutes=settings.throughput_benchmark_max_runtime_minutes)
    session = ThroughputBenchmarkSession(
        run_id=run_id,
        size_tier=size_tier,
        state=ThroughputBenchmarkState.SUBMITTING_DATAFLOW_JOB,
        started_at=started_at.isoformat(),
        watchdog_deadline=deadline.isoformat(),
        auto_stop=auto_stop,
    )
    if not registry.try_start_session(session):
        raise ThroughputBenchmarkAlreadyActive()

    _get_stop_event(run_id).clear()
    thread = threading.Thread(
        target=_run_workflow, args=(run_id, size_tier, settings, auto_stop), daemon=True
    )
    thread.start()

    return _status_from_session(session, settings)


def _run_workflow(run_id: str, size_tier: str, settings: Settings, auto_stop: bool = False) -> None:
    stop_event = _get_stop_event(run_id)

    try:
        submission = throughput_benchmark_submission_service.submit_throughput_benchmark_job(
            size_tier=size_tier, settings=settings
        )
    except throughput_benchmark_submission_service.ThroughputBenchmarkSubmissionUnavailable:
        registry.update_session(
            state=ThroughputBenchmarkState.FAILED_SAFE,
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
            mode="throughput_benchmark",
            linked_run_ids=[run_id],
        )
    )
    registry.update_session(
        job_id=job_id, job_name=job_name, state=ThroughputBenchmarkState.WAITING_FOR_RUNNER
    )

    if stop_event.is_set():
        return

    if not _wait_for_running(settings, stop_event):
        return

    registry.update_session(
        state=ThroughputBenchmarkState.RUNNER_RUNNING,
        runner_state="RUNNING",
        runner_reached_running=True,
    )

    if stop_event.is_set():
        return

    registry.update_session(state=ThroughputBenchmarkState.PUBLISHING_BENCHMARK_MESSAGES)
    try:
        from app.throughput_benchmark_publish_service import publish_benchmark_messages

        published_count = publish_benchmark_messages(run_id, size_tier, settings)
    except Exception:  # noqa: BLE001 - never leak library internals
        registry.update_session(
            state=ThroughputBenchmarkState.FAILED_SAFE,
            error_message="Publishing benchmark messages failed.",
        )
        return

    registry.update_session(
        published_message_count=published_count,
        state=ThroughputBenchmarkState.WAITING_FOR_CLOUD_EVIDENCE,
    )

    _wait_for_evidence(run_id, published_count, settings, stop_event, auto_stop)


def _wait_for_running(settings: Settings, stop_event: threading.Event) -> bool:
    from app.dataflow_evidence_service import get_dataflow_job_summary

    entry = job_registry.get_latest_benchmark_job()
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
                    state=ThroughputBenchmarkState.FAILED_SAFE,
                    error_message="Runner reached a terminal state before RUNNING.",
                )
                return False
        stop_event.wait(_RUNNER_POLL_INTERVAL_SECONDS)

    registry.update_session(
        state=ThroughputBenchmarkState.FAILED_SAFE,
        error_message="Timed out waiting for the runner to reach RUNNING.",
    )
    return False


def _record_timing(session: ThroughputBenchmarkSession, completed_at: datetime) -> None:
    from app.throughput_benchmark_timing_registry import (
        ThroughputBenchmarkTimingEntry,
        append_timing_entry,
    )

    try:
        started_at = datetime.fromisoformat(session.started_at)
    except (ValueError, TypeError):
        return
    elapsed_ms = max(0, int((completed_at - started_at).total_seconds() * 1000))
    append_timing_entry(
        ThroughputBenchmarkTimingEntry(
            run_id=session.run_id,
            size_tier=session.size_tier,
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
    auto_stop: bool = False,
) -> None:
    from app.throughput_benchmark_evidence_service import count_benchmark_rows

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
                state=ThroughputBenchmarkState.RESULT_AVAILABLE,
                last_confirmed_evidence_at=completed_at.isoformat(),
            )
            # Real, durable record of "time from Start click to BigQuery
            # confirming every row" -- the moment this fires is also the
            # first moment the runner state moves to STOPPING for an
            # auto-stop run (see the auto_stop branch immediately below).
            if session is not None:
                _record_timing(session, completed_at)
            # "Run Full Benchmark": every published message's row is
            # confirmed in BigQuery -- immediately request cancellation
            # rather than waiting for a manual Stop click or the watchdog.
            if auto_stop and session is not None:
                _begin_stop(
                    session,
                    reason="Auto-stopped: benchmark data fully confirmed in BigQuery.",
                    settings=settings,
                )
            return
        stop_event.wait(_EVIDENCE_POLL_INTERVAL_SECONDS)
    # Timed out without every row -- leave whatever evidence state was
    # reached. Not a hard failure: BigQuery streaming evidence may simply
    # be delayed (see docs/throughput_benchmark_runbook.md).


# --- Stop -------------------------------------------------------------------


def stop_throughput_benchmark(settings: Settings) -> ThroughputBenchmarkStatus:
    session = registry.get_session()
    if session is None or not registry.is_active(session):
        raise ThroughputBenchmarkNotStarted()
    _begin_stop(session, reason=None, settings=settings)
    return _status_from_session(registry.get_session(), settings)


def _begin_stop(
    session: ThroughputBenchmarkSession, *, reason: Optional[str], settings: Settings
) -> None:
    _get_stop_event(session.run_id).set()
    registry.update_session(state=ThroughputBenchmarkState.STOPPING_RUNNER, error_message=reason)

    if session.job_id is None:
        # Nothing was ever actually submitted to the cloud for this
        # session -- safe to close it out locally with no cancellation.
        registry.update_session(state=ThroughputBenchmarkState.RUNNER_STOPPED)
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
            state=ThroughputBenchmarkState.RUNNER_STOPPED,
            error_message="Cancellation request could not be confirmed.",
        )
        return

    entry = job_registry.get_latest_benchmark_job()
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

    registry.update_session(state=ThroughputBenchmarkState.RUNNER_STOPPED)
