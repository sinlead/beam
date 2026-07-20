"""Durable, local, sanitized record linking real Dataflow jobs to language
benchmark runs.

Reuses ``app.cloud_job_registry.JobRegistryEntry`` (the model, not the
file) but persists to its OWN file, ``runtime/language_benchmark_job_
registry.json`` -- entirely separate from the throughput-benchmark and
live-demo registries. ``JobRegistryEntry.mode`` distinguishes which
language's job an entry is (e.g. ``"language_benchmark_python"``,
``"language_benchmark_java"``, ``"language_benchmark_go"``); no new entry
shape is needed since the model already carries an arbitrary ``mode``
string.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Optional

from app.cloud_job_registry import JobRegistryEntry
from app.settings import RUNTIME_DIR
from shared.safety import assert_safe

REGISTRY_PATH = RUNTIME_DIR / "language_benchmark_job_registry.json"


def read_job_registry() -> list[JobRegistryEntry]:
    """Reads all registry entries. Returns an empty list if none exist."""
    if not REGISTRY_PATH.is_file():
        return []
    try:
        raw = json.loads(REGISTRY_PATH.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError):
        return []
    if not isinstance(raw, list):
        return []
    entries = []
    for item in raw:
        try:
            entries.append(JobRegistryEntry(**item))
        except Exception:  # noqa: BLE001 - a corrupt entry must not crash the dashboard
            continue
    return entries


def get_latest_benchmark_job(mode: Optional[str] = None) -> Optional[JobRegistryEntry]:
    """Returns the most recently registered job, optionally filtered to one
    language's ``mode`` string (e.g. "language_benchmark_java"). "Most
    recent" always means the last entry *we ourselves wrote* after a real
    submission -- never the most recent job reported by the Dataflow API.
    """
    entries = read_job_registry()
    if mode is not None:
        entries = [entry for entry in entries if entry.mode == mode]
    return entries[-1] if entries else None


def get_all_benchmark_jobs() -> list[JobRegistryEntry]:
    """Returns every language-benchmark job entry ever registered, oldest first.

    Needed because the results tab shows one accumulated data point per
    language, drawn from potentially several distinct real jobs.
    """
    return read_job_registry()


def append_job_registry_entry(entry: JobRegistryEntry) -> None:
    """Appends one entry to the registry, creating the file if needed.

    Only ever called right after a real, already-authorized submission
    performed by app.language_benchmark_service.
    """
    record = entry.model_dump()
    assert_safe(record)
    entries = [e.model_dump() for e in read_job_registry()]
    entries.append(record)
    REGISTRY_PATH.parent.mkdir(parents=True, exist_ok=True)
    REGISTRY_PATH.write_text(json.dumps(entries, indent=2, sort_keys=True), encoding="utf-8")
