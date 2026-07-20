"""Durable, per-run timing record for the Language Benchmark tab.

Structural mirror of app/throughput_benchmark_timing_registry.py, keyed by
``language`` instead of ``size_tier``. Records exactly one real,
backend-measured interval per completed run: from the moment a language
button was pressed to the first moment BigQuery confirmed every published
row had landed for that run.
"""
from __future__ import annotations

import json
from typing import Optional

from pydantic import BaseModel

from app.settings import RUNTIME_DIR
from shared.safety import assert_safe

TIMING_PATH = RUNTIME_DIR / "language_benchmark_timing.json"


class LanguageBenchmarkTimingEntry(BaseModel):
    run_id: str
    language: str
    started_at: str
    completed_at: str
    elapsed_ms: int

    model_config = {"extra": "forbid"}


def read_timing_entries() -> list[LanguageBenchmarkTimingEntry]:
    """Reads all timing entries. Returns an empty list if none exist."""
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
            entries.append(LanguageBenchmarkTimingEntry(**item))
        except Exception:  # noqa: BLE001 - a corrupt entry must not crash the dashboard
            continue
    return entries


def get_timing_for_run(run_id: str) -> Optional[LanguageBenchmarkTimingEntry]:
    """Returns the timing entry for one run_id, or None if not recorded."""
    for entry in reversed(read_timing_entries()):
        if entry.run_id == run_id:
            return entry
    return None


def append_timing_entry(entry: LanguageBenchmarkTimingEntry) -> None:
    """Appends one entry, creating the file if needed.

    Only ever called once per run, at the exact moment
    app.language_benchmark_service._wait_for_evidence confirms every row
    has landed in BigQuery.
    """
    record = entry.model_dump()
    assert_safe(record)
    entries = [e.model_dump() for e in read_timing_entries()]
    entries.append(record)
    TIMING_PATH.parent.mkdir(parents=True, exist_ok=True)
    TIMING_PATH.write_text(json.dumps(entries, indent=2, sort_keys=True), encoding="utf-8")
