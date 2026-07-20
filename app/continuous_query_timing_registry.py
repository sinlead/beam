"""Durable, per-run timing record for the Continuous Query demo tab.

Structural mirror of app/language_benchmark_timing_registry.py. Records
exactly one real, backend-measured interval per completed run: from the
moment Start was pressed to the first moment BigQuery confirmed the hashed
row had landed.
"""
from __future__ import annotations

import json
from typing import Optional

from pydantic import BaseModel

from app.settings import RUNTIME_DIR
from shared.safety import assert_safe

TIMING_PATH = RUNTIME_DIR / "continuous_query_timing.json"


class ContinuousQueryTimingEntry(BaseModel):
    run_id: str
    started_at: str
    completed_at: str
    elapsed_ms: int

    model_config = {"extra": "forbid"}


def read_timing_entries() -> list[ContinuousQueryTimingEntry]:
    if not TIMING_PATH.is_file():
        return []
    try:
        raw = json.loads(TIMING_PATH.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError):
        return []
    if not isinstance(raw, list):
        return []
    entries = []
    for item in raw:
        try:
            entries.append(ContinuousQueryTimingEntry(**item))
        except Exception:  # noqa: BLE001 - a corrupt entry must not crash the dashboard
            continue
    return entries


def get_timing_for_run(run_id: str) -> Optional[ContinuousQueryTimingEntry]:
    for entry in reversed(read_timing_entries()):
        if entry.run_id == run_id:
            return entry
    return None


def append_timing_entry(entry: ContinuousQueryTimingEntry) -> None:
    record = entry.model_dump()
    assert_safe(record)
    entries = [e.model_dump() for e in read_timing_entries()]
    entries.append(record)
    TIMING_PATH.parent.mkdir(parents=True, exist_ok=True)
    TIMING_PATH.write_text(json.dumps(entries, indent=2, sort_keys=True), encoding="utf-8")
