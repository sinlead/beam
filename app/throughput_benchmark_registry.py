"""Single-active-session store for the Throughput Benchmark control plane.

Structural mirror of app/live_demo_registry.py, deliberately kept as its
own file with its own session-store path (``runtime/throughput_benchmark_
session.json``) rather than sharing live_demo_registry's file: a benchmark
run and a live-demo run must never be able to conflate each other's state,
even though only one of the two control planes is ever meant to be run at
a time in practice.

Exactly one benchmark session may be active at a time. This module is the
one place that enforces that, atomically, so two rapid clicks (or two
browser tabs) can never both submit a Dataflow job.
"""
from __future__ import annotations

import json
import threading
from pathlib import Path
from typing import Optional

from pydantic import BaseModel

from app.settings import RUNTIME_DIR
from app.throughput_benchmark_models import ACTIVE_STATES, ThroughputBenchmarkState
from shared.safety import assert_safe

SESSION_PATH = RUNTIME_DIR / "throughput_benchmark_session.json"

_lock = threading.Lock()


class ThroughputBenchmarkSession(BaseModel):
    run_id: str
    size_tier: str
    state: ThroughputBenchmarkState
    started_at: str
    watchdog_deadline: str
    # True for a "Run Full Benchmark" one-click session: the backend
    # auto-stops as soon as every row is confirmed in BigQuery, instead of
    # waiting for a manual Stop click or the watchdog timeout.
    auto_stop: bool = False
    # Set once, permanently, the first (and only) time the runner is
    # confirmed RUNNING. Needed because runner_state itself gets
    # overwritten with a later terminal state (e.g. CANCELLED) once the
    # job stops -- without this, the step-flow UI could not honestly tell
    # "stopped after reaching RUNNING" apart from "stopped before ever
    # reaching RUNNING" once a session is inactive.
    runner_reached_running: bool = False
    job_id: Optional[str] = None
    job_name: Optional[str] = None
    runner_state: Optional[str] = None
    published_message_count: Optional[int] = None
    last_confirmed_evidence_at: Optional[str] = None
    # Generic, safe, human-readable reason only -- never a raw exception,
    # stack trace, or cloud error object.
    error_message: Optional[str] = None

    model_config = {"extra": "forbid"}


def _read_raw() -> Optional[dict]:
    if not SESSION_PATH.is_file():
        return None
    try:
        return json.loads(SESSION_PATH.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError):
        return None


def get_session() -> Optional[ThroughputBenchmarkSession]:
    raw = _read_raw()
    if raw is None:
        return None
    try:
        return ThroughputBenchmarkSession(**raw)
    except Exception:  # noqa: BLE001 - a corrupt record must not crash the dashboard
        return None


def _write(session: ThroughputBenchmarkSession) -> None:
    record = session.model_dump(mode="json")
    assert_safe(record)
    SESSION_PATH.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = SESSION_PATH.with_suffix(".json.tmp")
    tmp_path.write_text(json.dumps(record, indent=2, sort_keys=True), encoding="utf-8")
    tmp_path.replace(SESSION_PATH)


def save_session(session: ThroughputBenchmarkSession) -> None:
    with _lock:
        _write(session)


def clear_session() -> None:
    with _lock:
        if SESSION_PATH.is_file():
            SESSION_PATH.unlink()


def is_active(session: Optional[ThroughputBenchmarkSession]) -> bool:
    return session is not None and session.state in ACTIVE_STATES


def try_start_session(session: ThroughputBenchmarkSession) -> bool:
    """Atomically claims the single active-session slot.

    Returns False (without writing anything) if a session is already
    active -- this is what makes repeated/racing "start" clicks safe.
    """
    with _lock:
        if is_active(get_session()):
            return False
        _write(session)
        return True


def update_session(**fields) -> Optional[ThroughputBenchmarkSession]:
    """Merges ``fields`` into the current session, if one exists."""
    with _lock:
        current = get_session()
        if current is None:
            return None
        updated = current.model_copy(update=fields)
        _write(updated)
        return updated
