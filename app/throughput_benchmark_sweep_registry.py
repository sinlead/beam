"""Single-active-sweep session store for the "Run Full Sweep" one-click flow.

Structural mirror of app/throughput_benchmark_registry.py (the single
per-run session store), but for the sweep as a whole -- entirely separate
file/state, so a sweep and a plain single-size run can never conflate
each other, and so at most one sweep is ever running at a time.
"""
from __future__ import annotations

import json
import threading
from pathlib import Path
from typing import Optional

from pydantic import BaseModel

from app.settings import RUNTIME_DIR
from app.throughput_benchmark_models import ThroughputBenchmarkSweepState
from shared.safety import assert_safe

SESSION_PATH = RUNTIME_DIR / "throughput_benchmark_sweep_session.json"

_lock = threading.Lock()

#: Only RUNNING means "occupying the single active sweep slot" -- COMPLETED/
#: STOPPED/FAILED are terminal and a new sweep may be started from them.
ACTIVE_STATES = frozenset({ThroughputBenchmarkSweepState.RUNNING})


class ThroughputBenchmarkSweepSession(BaseModel):
    sweep_id: str
    size_tiers: list[str]
    state: ThroughputBenchmarkSweepState
    started_at: str
    current_index: Optional[int] = None
    completed_size_tiers: list[str] = []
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


def get_session() -> Optional[ThroughputBenchmarkSweepSession]:
    raw = _read_raw()
    if raw is None:
        return None
    try:
        return ThroughputBenchmarkSweepSession(**raw)
    except Exception:  # noqa: BLE001 - a corrupt record must not crash the dashboard
        return None


def _write(session: ThroughputBenchmarkSweepSession) -> None:
    record = session.model_dump(mode="json")
    assert_safe(record)
    SESSION_PATH.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = SESSION_PATH.with_suffix(".json.tmp")
    tmp_path.write_text(json.dumps(record, indent=2, sort_keys=True), encoding="utf-8")
    tmp_path.replace(SESSION_PATH)


def save_session(session: ThroughputBenchmarkSweepSession) -> None:
    with _lock:
        _write(session)


def is_active(session: Optional[ThroughputBenchmarkSweepSession]) -> bool:
    return session is not None and session.state in ACTIVE_STATES


def try_start_session(session: ThroughputBenchmarkSweepSession) -> bool:
    """Atomically claims the single active-sweep slot.

    Returns False (without writing anything) if a sweep is already
    active -- this is what makes repeated/racing "start sweep" clicks safe.
    """
    with _lock:
        if is_active(get_session()):
            return False
        _write(session)
        return True


def update_session(**fields) -> Optional[ThroughputBenchmarkSweepSession]:
    """Merges ``fields`` into the current sweep session, if one exists."""
    with _lock:
        current = get_session()
        if current is None:
            return None
        updated = current.model_copy(update=fields)
        _write(updated)
        return updated
