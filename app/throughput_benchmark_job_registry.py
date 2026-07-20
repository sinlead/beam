"""Durable, local, sanitized record linking real Dataflow jobs to throughput
benchmark runs.

Reuses ``app.cloud_job_registry.JobRegistryEntry`` (the model, not the
file) but persists to its OWN file, ``runtime/throughput_benchmark_job_
registry.json`` -- entirely separate from ``runtime/cloud_job_registry.
json`` (the live demo's registry). This is deliberate: a benchmark job
must never be conflated with a live-demo job, and vice versa, even though
both registries share the same entry shape.

Unlike ``app.cloud_job_registry`` (which only ever needs "the last job we
wrote"), the throughput benchmark results view needs every job across all
four size tiers, so this module also exposes ``get_all_benchmark_jobs``.
The dashboard must never guess a job-to-run linkage by timestamp proximity
or by picking "the latest job" from the Dataflow API -- it may only trust
an entry written here, immediately after a real submission this
application performed itself.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Optional

from app.cloud_job_registry import JobRegistryEntry
from app.settings import RUNTIME_DIR
from shared.safety import assert_safe

REGISTRY_PATH = RUNTIME_DIR / "throughput_benchmark_job_registry.json"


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


def get_latest_benchmark_job() -> Optional[JobRegistryEntry]:
    """Returns the most recently registered benchmark job, or None.

    "Most recent" here means the last entry *we ourselves wrote* after a
    real submission -- never the most recent job reported by the Dataflow
    API itself.
    """
    entries = read_job_registry()
    return entries[-1] if entries else None


def get_all_benchmark_jobs() -> list[JobRegistryEntry]:
    """Returns every benchmark job entry ever registered, oldest first.

    Needed (unlike the live demo's single-job registry) because the
    results tab shows one accumulated data point per size tier, drawn
    from potentially several distinct real jobs across the four tiers.
    """
    return read_job_registry()


def append_job_registry_entry(entry: JobRegistryEntry) -> None:
    """Appends one entry to the registry, creating the file if needed.

    Only ever called right after a real, already-authorized submission
    performed by app.throughput_benchmark_service.
    """
    record = entry.model_dump()
    assert_safe(record)
    entries = [e.model_dump() for e in read_job_registry()]
    entries.append(record)
    REGISTRY_PATH.parent.mkdir(parents=True, exist_ok=True)
    REGISTRY_PATH.write_text(json.dumps(entries, indent=2, sort_keys=True), encoding="utf-8")
