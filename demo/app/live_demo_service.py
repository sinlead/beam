"""Orchestration for the Live Dataflow Demo control plane.

This is the only module that sequences: submit -> wait for RUNNING ->
publish -> wait for BigQuery evidence -> (eventually) stop. Every step
only advances after a backend-confirmed fact; nothing here uses a timer
to fake progress. Timers are used only to pace polling.
"""
from __future__ import annotations

import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Optional

from demo.app import cloud_job_registry, dataflow_stop_service, dataflow_submission_service
from demo.app import live_demo_registry as registry
from demo.app.cloud_job_registry import JobRegistryEntry
from demo.app.live_demo_models import LiveDemoState, LiveDemoStatus
from demo.app.live_demo_registry import LiveDemoSession
from demo.app.settings import Settings
from demo.shared.scenario_models import ScenarioName

_RUNNER_POLL_INTERVAL_SECONDS = 10
_RUNNER_WAIT_TIMEOUT_SECONDS = 20 * 60  # worker cold start can genuinely take minutes
_EVIDENCE_POLL_INTERVAL_SECONDS = 5
_EVIDENCE_WAIT_TIMEOUT_SECONDS = 5 * 60
_STOP_POLL_INTERVAL_SECONDS = 5
_STOP_WAIT_TIMEOUT_SECONDS = 3 * 60

_TERMINAL_RUNNER_STATES = frozenset({"CANCELLED", "DRAINED", "FAILED", "STOPPED", "UPDATED"})

_stop_events: dict[str, threading.Event] = {}
_stop_events_lock = threading.Lock()


class LiveDemoNotArmed(RuntimeError):
    """Raised when a live-demo action is attempted while disarmed."""


class LiveDemoAlreadyActive(RuntimeError):
    """Raised when a live-demo session is already occupying the active slot."""


class DataflowJobAlreadyRunning(RuntimeError):
    """Raised when a previously submitted job from this app is still running."""


class LiveDemoNotStarted(RuntimeError):
    """Raised when stop is requested but no active session exists."""


def _now() -> datetime:
    """Returns the current UTC time."""
    return datetime.now(timezone.utc)


def _get_stop_event(run_id: str) -> threading.Event:
    """Returns (creating if needed) the stop signal for a run's background workflow thread."""
    with _stop_events_lock:
        return _stop_events.setdefault(run_id, threading.Event())


# --- Status -------------------------------------------------------------


def _readiness_message(armed: bool) -> str:
    """Human-readable message for the disarmed/armed idle status."""
    if armed:
        return "Armed. Choose a scenario and click Start Live Dataflow Demo."
    return (
        "Disarmed. Set ENABLE_LIVE_DATAFLOW_DEMO_UI=true and "
        "LIVE_DEMO_CONFIRMATION locally (see .env.example) to arm."
    )


_STATE_MESSAGES: dict[LiveDemoState, str] = {
    LiveDemoState.SUBMITTING_DATAFLOW_JOB: "Submitting the real Dataflow streaming job...",
    LiveDemoState.WAITING_FOR_RUNNER: (
        "Dataflow worker provisioning can take several minutes. "
        "No synthetic event is published until the runner confirms RUNNING."
    ),
    LiveDemoState.RUNNER_RUNNING: "Runner confirmed RUNNING.",
    LiveDemoState.PUBLISHING_SYNTHETIC_EVENTS: "Publishing deterministic synthetic events...",
    LiveDemoState.WAITING_FOR_CLOUD_EVIDENCE: "Waiting for actual BigQuery evidence to arrive...",
    LiveDemoState.LIVE_EVIDENCE_RECEIVED: "Real telemetry evidence received.",
    LiveDemoState.BUSINESS_OUTCOME_AVAILABLE: "Real business outcome available.",
    LiveDemoState.STOPPING_RUNNER: "Requesting cancellation and waiting for a terminal state...",
    LiveDemoState.RUNNER_STOPPED: "Runner stopped. Evidence already written to BigQuery is preserved.",
    LiveDemoState.FAILED_SAFE: (
        "The live demo could not continue safely. No cloud resource was left inconsistent."
    ),
}


def _job_id_short(job_id: Optional[str]) -> Optional[str]:
    """Truncates a job id for display, or returns None if there is none."""
    if not job_id:
        return None
    return job_id if len(job_id) <= 12 else f"{job_id[:12]}…"


def _status_from_session(session: Optional[LiveDemoSession], settings: Settings) -> LiveDemoStatus:
    """Builds the sanitized dashboard status from the current session (or lack thereof)."""
    armed = settings.live_demo_armed
    if session is None:
        state = LiveDemoState.ARMED if armed else LiveDemoState.DISARMED
        return LiveDemoStatus(
            armed=armed,
            lifecycle_state=state,
            active=False,
            run_id=None,
            scenario=None,
            job_id_short=None,
            runner_state=None,
            published_event_count=None,
            business_outcome=None,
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

    return LiveDemoStatus(
        armed=armed,
        lifecycle_state=session.state,
        active=registry.is_active(session),
        run_id=session.run_id,
        scenario=session.scenario,
        job_id_short=_job_id_short(session.job_id),
        runner_state=session.runner_state,
        published_event_count=session.published_event_count,
        business_outcome=session.business_outcome,
        started_at=session.started_at,
        watchdog_deadline=session.watchdog_deadline,
        remaining_seconds=remaining_seconds,
        last_confirmed_evidence_at=session.last_confirmed_evidence_at,
        message=session.error_message or _STATE_MESSAGES.get(session.state, ""),
    )


def _watchdog_expired(session: LiveDemoSession) -> bool:
    """True if the session's max-runtime watchdog deadline has passed."""
    try:
        deadline = datetime.fromisoformat(session.watchdog_deadline)
    except (ValueError, TypeError):
        return False
    return _now() >= deadline


def get_status(settings: Settings) -> LiveDemoStatus:
    """Single source of truth for the live-demo banner.

    Also enforces the runtime watchdog: if the current session is still
    active and its deadline has passed, this triggers the same stop path
    a user clicking "Stop Live Demo" would, before returning status.
    """
    session = registry.get_session()
    if session is not None and registry.is_active(session) and _watchdog_expired(session):
        _begin_stop(session, reason=f"Auto-stopped: LIVE_DEMO_MAX_RUNTIME_MINUTES exceeded.", settings=settings)
        session = registry.get_session()
    return _status_from_session(session, settings)


# --- Start ----------------------------------------------------------------


def start_live_demo(scenario: ScenarioName, settings: Settings) -> LiveDemoStatus:
    """Claims the single active-session slot and starts the workflow in a background thread."""
    if not settings.live_demo_armed:
        raise LiveDemoNotArmed()

    existing = registry.get_session()
    if registry.is_active(existing):
        raise LiveDemoAlreadyActive()

    approved_job = cloud_job_registry.get_approved_job()
    if approved_job is not None:
        from demo.app.dataflow_evidence_service import is_job_running

        if is_job_running(approved_job, settings):
            raise DataflowJobAlreadyRunning()

    run_id = f"run-{scenario.value}-live-{_short_run_suffix()}"
    started_at = _now()
    deadline = started_at + timedelta(minutes=settings.live_demo_max_runtime_minutes)
    session = LiveDemoSession(
        run_id=run_id,
        scenario=scenario.value,
        state=LiveDemoState.SUBMITTING_DATAFLOW_JOB,
        started_at=started_at.isoformat(),
        watchdog_deadline=deadline.isoformat(),
    )
    # Atomic race-guard against two requests both submitting a real job.
    if not registry.try_start_session(session):
        raise LiveDemoAlreadyActive()

    _get_stop_event(run_id).clear()
    thread = threading.Thread(target=_run_workflow, args=(run_id, scenario, settings), daemon=True)
    thread.start()

    return _status_from_session(session, settings)


def _short_run_suffix() -> str:
    """Generates a short random suffix for a live-demo run_id."""
    import uuid

    return uuid.uuid4().hex[:12]


def _run_workflow(run_id: str, scenario: ScenarioName, settings: Settings) -> None:
    """Runs submit -> wait-for-running -> publish -> wait-for-evidence on a background thread, checking ``stop_event`` between steps."""
    stop_event = _get_stop_event(run_id)

    try:
        submission = dataflow_submission_service.submit_live_demo_job(scenario=scenario, settings=settings)
    except dataflow_submission_service.CloudSubmissionUnavailable:
        registry.update_session(
            state=LiveDemoState.FAILED_SAFE, error_message="Dataflow submission failed."
        )
        return

    job_id = submission["job_id"]
    job_name = submission["job_name"]

    cloud_job_registry.append_job_registry_entry(
        JobRegistryEntry(
            job_id=job_id,
            job_name=job_name,
            region=settings.gcp_region,
            submitted_at=_now().isoformat(),
            job_state_at_submission="SUBMITTED",
            runner="DataflowRunner",
            mode="cloud",
            linked_run_ids=[run_id],
        )
    )
    registry.update_session(job_id=job_id, job_name=job_name, state=LiveDemoState.WAITING_FOR_RUNNER)

    if stop_event.is_set():
        return

    if not _wait_for_running(settings, stop_event):
        return

    registry.update_session(state=LiveDemoState.RUNNER_RUNNING, runner_state="RUNNING")

    if stop_event.is_set():
        return

    registry.update_session(state=LiveDemoState.PUBLISHING_SYNTHETIC_EVENTS)
    try:
        from demo.app.cloud_publish_service import publish_scenario_events

        published_count = publish_scenario_events(scenario, run_id, settings)
    except Exception:  # noqa: BLE001 - never leak library internals
        registry.update_session(
            state=LiveDemoState.FAILED_SAFE, error_message="Publishing synthetic events failed."
        )
        return

    registry.update_session(
        published_event_count=published_count, state=LiveDemoState.WAITING_FOR_CLOUD_EVIDENCE
    )

    _wait_for_evidence(run_id, settings, stop_event)


def _wait_for_running(settings: Settings, stop_event: threading.Event) -> bool:
    """Polls the real Dataflow job until RUNNING, a terminal state, timeout, or stop."""
    from demo.app.dataflow_evidence_service import get_dataflow_job_summary

    entry = cloud_job_registry.get_approved_job()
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
                    state=LiveDemoState.FAILED_SAFE,
                    error_message="Runner reached a terminal state before RUNNING.",
                )
                return False
        stop_event.wait(_RUNNER_POLL_INTERVAL_SECONDS)

    registry.update_session(
        state=LiveDemoState.FAILED_SAFE,
        error_message="Timed out waiting for the runner to reach RUNNING.",
    )
    return False


def _wait_for_evidence(run_id: str, settings: Settings, stop_event: threading.Event) -> None:
    """Polls real BigQuery evidence until telemetry, then metrics, arrive (or timeout/stop)."""
    from demo.app.dataflow_evidence_service import _fetch_run_metrics_rows, _fetch_run_timeline_rows

    deadline = _now() + timedelta(seconds=_EVIDENCE_WAIT_TIMEOUT_SECONDS)
    live_evidence_marked = False
    while _now() < deadline:
        if stop_event.is_set():
            return
        try:
            timeline_rows = _fetch_run_timeline_rows(run_id, settings)
        except Exception:  # noqa: BLE001
            timeline_rows = []
        if timeline_rows and not live_evidence_marked:
            registry.update_session(
                state=LiveDemoState.LIVE_EVIDENCE_RECEIVED,
                last_confirmed_evidence_at=_now().isoformat(),
            )
            live_evidence_marked = True

        try:
            metric_rows = _fetch_run_metrics_rows(run_id, settings)
        except Exception:  # noqa: BLE001
            metric_rows = []
        if metric_rows:
            registry.update_session(
                state=LiveDemoState.BUSINESS_OUTCOME_AVAILABLE,
                business_outcome=metric_rows[0].reconciliation_status,
                last_confirmed_evidence_at=_now().isoformat(),
            )
            return
        stop_event.wait(_EVIDENCE_POLL_INTERVAL_SECONDS)
    # Timed out without a metrics row -- leave whatever evidence state was
    # reached. Not a hard failure: BigQuery evidence may simply be delayed.


# --- Stop -------------------------------------------------------------------


def stop_live_demo(settings: Settings) -> LiveDemoStatus:
    """Requests cancellation of the active session's job, or raises if none is active."""
    session = registry.get_session()
    if session is None or not registry.is_active(session):
        raise LiveDemoNotStarted()
    _begin_stop(session, reason=None, settings=settings)
    return _status_from_session(registry.get_session(), settings)


def _begin_stop(session: LiveDemoSession, *, reason: Optional[str], settings: Settings) -> None:
    """Signals the workflow thread to stop and starts cancellation in the background."""
    _get_stop_event(session.run_id).set()
    registry.update_session(state=LiveDemoState.STOPPING_RUNNER, error_message=reason)

    if session.job_id is None:
        # Nothing was ever actually submitted to the cloud for this
        # session -- safe to close it out locally with no cancellation.
        registry.update_session(state=LiveDemoState.RUNNER_STOPPED)
        return

    thread = threading.Thread(
        target=_finish_stopping, args=(session.job_id, settings), daemon=True
    )
    thread.start()


def _finish_stopping(job_id: str, settings: Settings) -> None:
    """Requests real job cancellation and polls until a terminal runner state or timeout."""
    from demo.app.dataflow_evidence_service import get_dataflow_job_summary

    try:
        dataflow_stop_service.request_job_cancellation(
            job_id=job_id, region=settings.gcp_region, settings=settings
        )
    except dataflow_stop_service.DataflowStopUnavailable:
        registry.update_session(
            state=LiveDemoState.RUNNER_STOPPED,
            error_message="Cancellation request could not be confirmed.",
        )
        return

    entry = cloud_job_registry.get_approved_job()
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

    registry.update_session(state=LiveDemoState.RUNNER_STOPPED)
