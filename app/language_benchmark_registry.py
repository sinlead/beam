"""Single-active-session store for the Language Benchmark control plane.

Structural mirror of app/throughput_benchmark_registry.py, with its own
session-store path (``runtime/language_benchmark_session.json``) so a
language-benchmark run can never be conflated with a throughput-benchmark or
live-demo run. Exactly one language-benchmark session may be active at a
time, regardless of which of the three language buttons started it -- this
is what makes "sequential only" (never two language jobs running at once)
an enforced invariant rather than just a UI convention.
"""
from __future__ import annotations

import json
import threading
from pathlib import Path
from typing import Optional

from pydantic import BaseModel

from app.language_benchmark_models import ACTIVE_STATES, Language, LanguageBenchmarkState
from app.settings import RUNTIME_DIR
from shared.safety import assert_safe

SESSION_PATH = RUNTIME_DIR / "language_benchmark_session.json"

_lock = threading.Lock()


class LanguageBenchmarkSession(BaseModel):
    run_id: str
    language: Language
    state: LanguageBenchmarkState
    started_at: str
    watchdog_deadline: str
    runner_reached_running: bool = False
    job_id: Optional[str] = None
    job_name: Optional[str] = None
    runner_state: Optional[str] = None
    published_message_count: Optional[int] = None
    last_confirmed_evidence_at: Optional[str] = None
    error_message: Optional[str] = None

    model_config = {"extra": "forbid"}


def _read_raw() -> Optional[dict]:
    if not SESSION_PATH.is_file():
        return None
    try:
        return json.loads(SESSION_PATH.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError):
        return None


def get_session() -> Optional[LanguageBenchmarkSession]:
    raw = _read_raw()
    if raw is None:
        return None
    try:
        return LanguageBenchmarkSession(**raw)
    except Exception:  # noqa: BLE001 - a corrupt record must not crash the dashboard
        return None


def _write(session: LanguageBenchmarkSession) -> None:
    record = session.model_dump(mode="json")
    assert_safe(record)
    SESSION_PATH.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = SESSION_PATH.with_suffix(".json.tmp")
    tmp_path.write_text(json.dumps(record, indent=2, sort_keys=True), encoding="utf-8")
    tmp_path.replace(SESSION_PATH)


def save_session(session: LanguageBenchmarkSession) -> None:
    with _lock:
        _write(session)


def clear_session() -> None:
    with _lock:
        if SESSION_PATH.is_file():
            SESSION_PATH.unlink()


def is_active(session: Optional[LanguageBenchmarkSession]) -> bool:
    return session is not None and session.state in ACTIVE_STATES


def try_start_session(session: LanguageBenchmarkSession) -> bool:
    """Atomically claims the single active-session slot.

    Returns False (without writing anything) if a session is already
    active, for any language -- this is what makes repeated/racing "start"
    clicks (even across different language buttons) safe.
    """
    with _lock:
        if is_active(get_session()):
            return False
        _write(session)
        return True


def update_session(**fields) -> Optional[LanguageBenchmarkSession]:
    """Merges ``fields`` into the current session, if one exists."""
    with _lock:
        current = get_session()
        if current is None:
            return None
        updated = current.model_copy(update=fields)
        _write(updated)
        return updated
