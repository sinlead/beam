import pytest
from pydantic import ValidationError

from app.throughput_benchmark_timing_registry import (
    ThroughputBenchmarkTimingEntry,
    append_timing_entry,
    get_timing_for_run,
    read_timing_entries,
)


def _entry(**overrides) -> ThroughputBenchmarkTimingEntry:
    base = dict(
        run_id="run-throughput-benchmark-10kb-abc",
        size_tier="10KB",
        started_at="2026-01-01T00:00:00+00:00",
        completed_at="2026-01-01T00:00:05+00:00",
        elapsed_ms=5000,
    )
    base.update(overrides)
    return ThroughputBenchmarkTimingEntry(**base)


@pytest.fixture(autouse=True)
def _isolated_timing_path(tmp_path, monkeypatch):
    import app.throughput_benchmark_timing_registry as timing_registry

    monkeypatch.setattr(timing_registry, "TIMING_PATH", tmp_path / "throughput_benchmark_timing.json")
    yield


def test_read_timing_entries_returns_empty_list_when_missing():
    assert read_timing_entries() == []
    assert get_timing_for_run("run-x") is None


def test_append_and_lookup_roundtrip():
    append_timing_entry(_entry(run_id="run-10kb", elapsed_ms=1234))
    append_timing_entry(_entry(run_id="run-100kb", size_tier="100KB", elapsed_ms=5678))

    entries = read_timing_entries()
    assert [e.run_id for e in entries] == ["run-10kb", "run-100kb"]

    found = get_timing_for_run("run-100kb")
    assert found.elapsed_ms == 5678
    assert found.size_tier == "100KB"

    assert get_timing_for_run("run-unknown") is None


def test_lookup_returns_most_recent_entry_for_a_reused_run_id():
    # Not expected in practice (run_ids are unique per run), but the
    # lookup should still prefer the most recently written entry.
    append_timing_entry(_entry(run_id="run-x", elapsed_ms=1000))
    append_timing_entry(_entry(run_id="run-x", elapsed_ms=2000))
    assert get_timing_for_run("run-x").elapsed_ms == 2000


def test_entry_rejects_forbidden_extra_fields():
    with pytest.raises(ValidationError):
        ThroughputBenchmarkTimingEntry(
            run_id="run-x",
            size_tier="10KB",
            started_at="2026-01-01T00:00:00+00:00",
            completed_at="2026-01-01T00:00:05+00:00",
            elapsed_ms=5000,
            service_account="forbidden@example.iam.gserviceaccount.com",
        )


def test_corrupt_timing_file_is_treated_as_empty(tmp_path, monkeypatch):
    import app.throughput_benchmark_timing_registry as timing_registry

    path = tmp_path / "throughput_benchmark_timing.json"
    path.write_text("not valid json", encoding="utf-8")
    monkeypatch.setattr(timing_registry, "TIMING_PATH", path)
    assert read_timing_entries() == []
