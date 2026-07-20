"""Durable, local, sanitized record linking a real Dataflow job to this sandbox.

This is the ONLY sanctioned way the dashboard is allowed to know which
Dataflow job ID belongs to this project. The dashboard must never guess a
job-to-run linkage by timestamp proximity or by picking "the latest job"
from the Dataflow API -- it may only trust an entry written here, by
``scripts/submit_dataflow.py``, immediately after a real submission it
performed itself.

The registry file lives at ``runtime/cloud_job_registry.json`` -- local,
gitignored, never committed. It may only ever contain the sanitized
fields below: no credentials, tokens, raw pipeline options, Pub/Sub
message contents, service-account keys, or arbitrary environment values.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Optional

from pydantic import BaseModel

from demo.app.settings import RUNTIME_DIR
from demo.shared.safety import assert_safe

REGISTRY_PATH = RUNTIME_DIR / "cloud_job_registry.json"


class JobRegistryEntry(BaseModel):
    """One sanitized, append-only record linking a real Dataflow job to this sandbox."""

    job_id: str
    job_name: str
    region: str
    submitted_at: str
    job_state_at_submission: str
    runner: str
    mode: str
    # Not part of the minimal required schema, but necessary: without an
    # explicit run_id linkage, the dashboard would have to guess which
    # BigQuery rows belong to this job -- exactly the kind of inference
    # this registry exists to avoid. Still just a synthetic sandbox id,
    # nothing sensitive.
    linked_run_ids: list[str] = []

    model_config = {"extra": "forbid"}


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


def get_approved_job() -> Optional[JobRegistryEntry]:
    """Returns the most recently registered job, or None if unlinked.

    "Most recent" here means the last entry *we ourselves wrote* after a
    real submission -- never the most recent job reported by the Dataflow
    API itself.
    """
    entries = read_job_registry()
    return entries[-1] if entries else None


def append_job_registry_entry(entry: JobRegistryEntry) -> None:
    """Appends one entry to the registry, creating the file if needed.

    Only ever called by scripts/submit_dataflow.py right after a real,
    already-authorized submission it performed itself.
    """
    record = entry.model_dump()
    assert_safe(record)
    entries = [e.model_dump() for e in read_job_registry()]
    entries.append(record)
    REGISTRY_PATH.parent.mkdir(parents=True, exist_ok=True)
    REGISTRY_PATH.write_text(json.dumps(entries, indent=2, sort_keys=True), encoding="utf-8")
