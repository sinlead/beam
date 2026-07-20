import json

import pytest
from pydantic import ValidationError

from demo.app.cloud_job_registry import (
    JobRegistryEntry,
    append_job_registry_entry,
    get_approved_job,
    read_job_registry,
)


def _entry(**overrides):
    base = dict(
        job_id="2026-01-01_00_00_00-1234567890",
        job_name="beam-sandbox-demo-1",
        region="us-central1",
        submitted_at="2026-01-01T00:00:00+00:00",
        job_state_at_submission="SUBMITTED",
        runner="DataflowRunner",
        mode="cloud",
        linked_run_ids=[],
    )
    base.update(overrides)
    return JobRegistryEntry(**base)


def test_read_job_registry_returns_empty_list_when_missing(tmp_path, monkeypatch):
    import demo.app.cloud_job_registry as registry

    monkeypatch.setattr(registry, "REGISTRY_PATH", tmp_path / "cloud_job_registry.json")
    assert read_job_registry() == []
    assert get_approved_job() is None


def test_append_and_read_roundtrip(tmp_path, monkeypatch):
    import demo.app.cloud_job_registry as registry

    monkeypatch.setattr(registry, "REGISTRY_PATH", tmp_path / "cloud_job_registry.json")
    append_job_registry_entry(_entry(job_id="job-1"))
    append_job_registry_entry(_entry(job_id="job-2"))

    entries = read_job_registry()
    assert [e.job_id for e in entries] == ["job-1", "job-2"]
    assert get_approved_job().job_id == "job-2"  # most recent entry we wrote


def test_registry_rejects_forbidden_extra_fields():
    with pytest.raises(ValidationError):
        JobRegistryEntry(
            job_id="job-1",
            job_name="name",
            region="us-central1",
            submitted_at="2026-01-01T00:00:00+00:00",
            job_state_at_submission="SUBMITTED",
            runner="DataflowRunner",
            mode="cloud",
            service_account="forbidden@example.iam.gserviceaccount.com",
        )


def test_corrupt_registry_file_is_treated_as_empty(tmp_path, monkeypatch):
    import demo.app.cloud_job_registry as registry

    path = tmp_path / "cloud_job_registry.json"
    path.write_text("not valid json", encoding="utf-8")
    monkeypatch.setattr(registry, "REGISTRY_PATH", path)
    assert read_job_registry() == []


def test_registry_file_contains_only_sanitized_fields(tmp_path, monkeypatch):
    import demo.app.cloud_job_registry as registry

    path = tmp_path / "cloud_job_registry.json"
    monkeypatch.setattr(registry, "REGISTRY_PATH", path)
    append_job_registry_entry(_entry())

    raw = json.loads(path.read_text(encoding="utf-8"))
    allowed_keys = {
        "job_id",
        "job_name",
        "region",
        "submitted_at",
        "job_state_at_submission",
        "runner",
        "mode",
        "linked_run_ids",
    }
    assert set(raw[0].keys()) <= allowed_keys
