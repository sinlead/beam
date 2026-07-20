"""Orchestration for the "Run Full Sweep" one-click flow.

Runs every size tier in ``SWEEP_SIZE_TIERS`` sequentially -- one real
Dataflow job at a time, waiting for each to fully complete (auto-stopped)
before starting the next -- since only one throughput-benchmark session
may be active at a time (see app.throughput_benchmark_registry's
single-active-session lock). This module never submits a job itself; it
only calls app.throughput_benchmark_service.start_throughput_benchmark
once per size, in order, and polls that same module's get_status, so the
existing single-run watchdog, evidence-wait, and auto-stop logic all
apply unchanged to every leg -- nothing about a "real Dataflow job" is
reimplemented here.
"""
from __future__ import annotations

import threading
import uuid
from datetime import datetime, timezone
from typing import Optional

from app import throughput_benchmark_service as benchmark_service
from app import throughput_benchmark_sweep_registry as sweep_registry
from app.settings import Settings
from app.throughput_benchmark_models import ThroughputBenchmarkSweepState, ThroughputBenchmarkSweepStatus
from app.throughput_benchmark_sweep_registry import ThroughputBenchmarkSweepSession
from pipeline.throughput_benchmark import SIZE_TIERS

#: The exact, ordered size sequence for "Run Full Sweep" -- smallest to
#: largest, matching the payload sizes requested for this feature. A
#: subset of pipeline.throughput_benchmark.SIZE_TIERS (deliberately
#: excludes "10MB", which stays available in the manual dropdown only).
SWEEP_SIZE_TIERS: tuple[str, ...] = ("1KB", "10KB", "20KB", "50KB", "100KB", "1MB", "2MB", "5MB")

assert all(size in SIZE_TIERS for size in SWEEP_SIZE_TIERS)

_LEG_POLL_INTERVAL_SECONDS = 5

_stop_event = threading.Event()


class ThroughputBenchmarkSweepNotArmed(RuntimeError):
    """Raised when a sweep is started while the benchmark control plane is disarmed."""


class ThroughputBenchmarkSweepAlreadyActive(RuntimeError):
    """Raised when a sweep is already occupying the active slot."""


class ThroughputBenchmarkBenchmarkAlreadyActive(RuntimeError):
    """Raised when a plain (non-sweep) benchmark run is already active."""


class ThroughputBenchmarkSweepNotStarted(RuntimeError):
    """Raised when stop is requested but no active sweep exists."""


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _current_size_tier(session: ThroughputBenchmarkSweepSession) -> Optional[str]:
    if session.current_index is None or not (0 <= session.current_index < len(session.size_tiers)):
        return None
    return session.size_tiers[session.current_index]


_STATE_MESSAGES = {
    ThroughputBenchmarkSweepState.COMPLETED: "Sweep complete -- see the results table below.",
    ThroughputBenchmarkSweepState.STOPPED: "Sweep stopped.",
    ThroughputBenchmarkSweepState.FAILED: "Sweep failed.",
}


def _status_from_sweep_session(
    session: Optional[ThroughputBenchmarkSweepSession],
) -> ThroughputBenchmarkSweepStatus:
    if session is None:
        return ThroughputBenchmarkSweepStatus(
            state=ThroughputBenchmarkSweepState.IDLE,
            active=False,
            size_tiers=list(SWEEP_SIZE_TIERS),
            current_index=None,
            current_size_tier=None,
            completed_size_tiers=[],
            started_at=None,
            message="No sweep has been run yet. Click Run Full Sweep to start.",
        )

    current_size_tier = _current_size_tier(session)
    if session.state == ThroughputBenchmarkSweepState.RUNNING:
        message = (
            f"Running {current_size_tier} "
            f"({len(session.completed_size_tiers) + 1} of {len(session.size_tiers)})..."
        )
    else:
        message = session.error_message or _STATE_MESSAGES.get(session.state, "")

    return ThroughputBenchmarkSweepStatus(
        state=session.state,
        active=sweep_registry.is_active(session),
        size_tiers=session.size_tiers,
        current_index=session.current_index,
        current_size_tier=current_size_tier,
        completed_size_tiers=session.completed_size_tiers,
        started_at=session.started_at,
        message=message,
    )


def get_sweep_status(settings: Settings) -> ThroughputBenchmarkSweepStatus:
    return _status_from_sweep_session(sweep_registry.get_session())


def start_sweep(settings: Settings) -> ThroughputBenchmarkSweepStatus:
    if not settings.throughput_benchmark_armed:
        raise ThroughputBenchmarkSweepNotArmed()

    existing_sweep = sweep_registry.get_session()
    if sweep_registry.is_active(existing_sweep):
        raise ThroughputBenchmarkSweepAlreadyActive()

    from app import throughput_benchmark_registry as benchmark_registry

    if benchmark_registry.is_active(benchmark_registry.get_session()):
        raise ThroughputBenchmarkBenchmarkAlreadyActive()

    session = ThroughputBenchmarkSweepSession(
        sweep_id=f"sweep-{uuid.uuid4().hex[:12]}",
        size_tiers=list(SWEEP_SIZE_TIERS),
        state=ThroughputBenchmarkSweepState.RUNNING,
        started_at=_now().isoformat(),
    )
    if not sweep_registry.try_start_session(session):
        raise ThroughputBenchmarkSweepAlreadyActive()

    _stop_event.clear()
    thread = threading.Thread(target=_run_sweep, args=(settings,), daemon=True)
    thread.start()

    return _status_from_sweep_session(session)


def _run_sweep(settings: Settings) -> None:
    for index, size_tier in enumerate(SWEEP_SIZE_TIERS):
        if _stop_event.is_set():
            sweep_registry.update_session(state=ThroughputBenchmarkSweepState.STOPPED)
            return

        sweep_registry.update_session(current_index=index)

        try:
            benchmark_service.start_throughput_benchmark(size_tier, settings, auto_stop=True)
        except Exception:  # noqa: BLE001 - never let a background sweep leg crash silently
            sweep_registry.update_session(
                state=ThroughputBenchmarkSweepState.FAILED,
                error_message=f"Could not start the {size_tier} leg of the sweep.",
            )
            return

        if not _wait_for_leg_completion(settings):
            sweep_registry.update_session(state=ThroughputBenchmarkSweepState.STOPPED)
            return

        current = sweep_registry.get_session()
        if current is None:
            return
        sweep_registry.update_session(completed_size_tiers=list(current.completed_size_tiers) + [size_tier])

    sweep_registry.update_session(state=ThroughputBenchmarkSweepState.COMPLETED, current_index=None)


def _wait_for_leg_completion(settings: Settings) -> bool:
    """Polls the regular single-run benchmark status until this leg is no
    longer active. Reuses app.throughput_benchmark_service.get_status
    unchanged, so that function's own per-run watchdog (auto-stop after
    THROUGHPUT_BENCHMARK_MAX_RUNTIME_MINUTES) applies to every leg with no
    extra code here. Returns False if the sweep was told to stop first.
    """
    while True:
        if _stop_event.is_set():
            return False
        status = benchmark_service.get_status(settings)
        if not status.active:
            return True
        _stop_event.wait(_LEG_POLL_INTERVAL_SECONDS)


def stop_sweep(settings: Settings) -> ThroughputBenchmarkSweepStatus:
    session = sweep_registry.get_session()
    if session is None or not sweep_registry.is_active(session):
        raise ThroughputBenchmarkSweepNotStarted()

    _stop_event.set()
    # Also cancel whichever leg is currently running -- stopping the
    # sweep must never leave a real job running unattended.
    try:
        benchmark_service.stop_throughput_benchmark(settings)
    except benchmark_service.ThroughputBenchmarkNotStarted:
        pass

    updated = sweep_registry.update_session(state=ThroughputBenchmarkSweepState.STOPPED)
    return _status_from_sweep_session(updated)
