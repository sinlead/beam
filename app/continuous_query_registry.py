"""Single-active-session store for the Continuous Query demo control plane.

Structural mirror of app/language_benchmark_registry.py, with its own
session-store path (``runtime/continuous_query_session.json``) so this
demo can never be conflated with any other control plane's state.
"""
from __future__ import annotations

import json
import threading
from pathlib import Path
from typing import Optional

from pydantic import BaseModel

from app.continuous_query_models import ACTIVE_STATES, ContinuousQueryState
from app.settings import RUNTIME_DIR
from shared.safety import assert_safe

SESSION_PATH = RUNTIME_DIR / "continuous_query_session.json"

_lock = threading.Lock()


class ContinuousQuerySession(BaseModel):
    run_id: str
    state: ContinuousQueryState
    started_at: str
    watchdog_deadline: str
    job_id: Optional[str] = None
    job_state: Optional[str] = None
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


def get_session() -> Optional[ContinuousQuerySession]:
    raw = _read_raw()
    if raw is None:
        return None
    try:
        return ContinuousQuerySession(**raw)
    except Exception:  # noqa: BLE001 - a corrupt record must not crash the dashboard
        return None


def _write(session: ContinuousQuerySession) -> None:
    record = session.model_dump(mode="json")
    assert_safe(record)
    SESSION_PATH.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = SESSION_PATH.with_suffix(".json.tmp")
    tmp_path.write_text(json.dumps(record, indent=2, sort_keys=True), encoding="utf-8")
    tmp_path.replace(SESSION_PATH)


def save_session(session: ContinuousQuerySession) -> None:
    with _lock:
        _write(session)


def clear_session() -> None:
    with _lock:
        if SESSION_PATH.is_file():
            SESSION_PATH.unlink()


def is_active(session: Optional[ContinuousQuerySession]) -> bool:
    return session is not None and session.state in ACTIVE_STATES


def try_start_session(session: ContinuousQuerySession) -> bool:
    with _lock:
        if is_active(get_session()):
            return False
        _write(session)
        return True


def update_session(**fields) -> Optional[ContinuousQuerySession]:
    with _lock:
        current = get_session()
        if current is None:
            return None
        updated = current.model_copy(update=fields)
        _write(updated)
        return updated
