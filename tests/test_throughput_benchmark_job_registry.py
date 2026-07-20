import pytest
from pydantic import ValidationError

from app.cloud_job_registry import JobRegistryEntry
from app.throughput_benchmark_job_registry import (
    append_job_registry_entry,
    get_all_benchmark_jobs,
    get_latest_benchmark_job,
    read_job_registry,
)


def _entry(**overrides):
    base = dict(
        job_id="2026-01-01_00_00_00-1234567890",
        job_name="sandbox-throughput-benchmark-10kb-1",
        region="northamerica-northeast2",
        submitted_at="2026-01-01T00:00:00+00:00",
        job_state_at_submission="SUBMITTED",
        runner="DataflowRunner",
        mode="throughput_benchmark",
        linked_run_ids=[],
    )
    base.update(overrides)
    return JobRegistryEntry(**base)


@pytest.fixture(autouse=True)
def _isolated_registry_path(tmp_path, monkeypatch):
    import app.throughput_benchmark_job_registry as registry

    monkeypatch.setattr(registry, "REGISTRY_PATH", tmp_path / "throughput_benchmark_job_registry.json")
    yield


def test_read_job_registry_returns_empty_list_when_missing():
    assert read_job_registry() == []
    assert get_latest_benchmark_job() is None
    assert get_all_benchmark_jobs() == []


def test_append_and_read_roundtrip():
    append_job_registry_entry(_entry(job_id="job-10kb"))
    append_job_registry_entry(_entry(job_id="job-100kb"))

    entries = read_job_registry()
    assert [e.job_id for e in entries] == ["job-10kb", "job-100kb"]
    assert get_latest_benchmark_job().job_id == "job-100kb"
    assert [e.job_id for e in get_all_benchmark_jobs()] == ["job-10kb", "job-100kb"]


def test_benchmark_registry_is_isolated_from_live_demo_registry(tmp_path, monkeypatch):
    import app.cloud_job_registry as live_demo_job_registry

    monkeypatch.setattr(
        live_demo_job_registry, "REGISTRY_PATH", tmp_path / "cloud_job_registry.json"
    )
    live_demo_job_registry.append_job_registry_entry(
        JobRegistryEntry(
            job_id="live-demo-job",
            job_name="sandbox-live-x",
            region="northamerica-northeast2",
            submitted_at="2026-01-01T00:00:00+00:00",
            job_state_at_submission="SUBMITTED",
            runner="DataflowRunner",
            mode="cloud",
        )
    )
    append_job_registry_entry(_entry(job_id="benchmark-job"))

    assert live_demo_job_registry.get_approved_job().job_id == "live-demo-job"
    assert get_latest_benchmark_job().job_id == "benchmark-job"


def test_registry_rejects_forbidden_extra_fields():
    with pytest.raises(ValidationError):
        JobRegistryEntry(
            job_id="job-1",
            job_name="name",
            region="northamerica-northeast2",
            submitted_at="2026-01-01T00:00:00+00:00",
            job_state_at_submission="SUBMITTED",
            runner="DataflowRunner",
            mode="throughput_benchmark",
            service_account="forbidden@example.iam.gserviceaccount.com",
        )


def test_corrupt_registry_file_is_treated_as_empty(tmp_path, monkeypatch):
    import app.throughput_benchmark_job_registry as registry

    path = tmp_path / "throughput_benchmark_job_registry.json"
    path.write_text("not valid json", encoding="utf-8")
    monkeypatch.setattr(registry, "REGISTRY_PATH", path)
    assert read_job_registry() == []
