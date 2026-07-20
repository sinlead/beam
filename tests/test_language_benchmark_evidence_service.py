"""Tests for app/language_benchmark_evidence_service.py.

BigQuery and the Dataflow REST API are always mocked -- no real cloud call
happens in this test suite. Mirrors tests/test_throughput_benchmark_evidence_service.py.
"""
from __future__ import annotations

from unittest import mock

import pytest

from app import language_benchmark_evidence_service as evidence_service
from app.cloud_evidence_models import DataflowJobSummary
from app.cloud_job_registry import JobRegistryEntry
from app.language_benchmark_models import LanguageBenchmarkRow
from app.settings import Settings


def _settings(**overrides) -> Settings:
    base = dict(
        gcp_project_id="sandbox-project",
        gcp_region="northamerica-northeast2",
        gcs_bucket="sandbox-bucket",
        pubsub_input_subscription=None,
        pubsub_telemetry_topic=None,
        pubsub_telemetry_subscription=None,
        bq_dataset="beam_sandbox_demo",
        bq_metrics_table="demo_metrics",
        bq_run_events_table="demo_run_events",
        dataflow_worker_service_account="beam-sandbox-dataflow-worker@sandbox-project.iam.gserviceaccount.com",
        enable_cloud_mode=True,
        execute_cloud_pipeline=True,
        confirm_synthetic_sandbox_only="I_CONFIRM_SYNTHETIC_SANDBOX_ONLY",
        enable_live_dataflow_demo_ui=False,
        live_demo_confirmation=None,
        live_demo_max_runtime_minutes=15,
        pubsub_language_benchmark_topic="sandbox-language-benchmark-events",
        pubsub_language_benchmark_subscription="sandbox-language-benchmark-events-sub",
        bq_language_benchmark_table="demo_language_benchmark_results",
        enable_language_benchmark_ui=True,
        language_benchmark_confirmation="I_CONFIRM_SYNTHETIC_SANDBOX_ONLY",
        language_benchmark_max_runtime_minutes=10,
        language_benchmark_size_tier="10KB",
        language_benchmark_message_count=5,
    )
    base.update(overrides)
    return Settings(**base)


def _entry(**overrides) -> JobRegistryEntry:
    base = dict(
        job_id="job-python-1",
        job_name="sandbox-language-benchmark-python-x",
        region="northamerica-northeast2",
        submitted_at="2026-01-01T00:00:00+00:00",
        job_state_at_submission="SUBMITTED",
        runner="DataflowRunner",
        mode="language_benchmark_python",
        linked_run_ids=["run-language-benchmark-python-abc"],
    )
    base.update(overrides)
    return JobRegistryEntry(**base)


def _row(**overrides) -> LanguageBenchmarkRow:
    base = dict(
        run_id="run-language-benchmark-python-abc",
        language="PYTHON",
        size_tier="10KB",
        message_size_bytes=10_240,
        message_index=1,
        message_count=5,
        hash_algorithm="sha256",
        hash_value="a" * 64,
        window_start="2026-01-01T00:00:00+00:00",
        window_end="2026-01-01T00:00:01+00:00",
        end_to_end_latency_ms=1000,
        worker_count=1,
        estimated_cost_usd=None,
        run_date="2026-01-01",
        processed_at="2026-01-01T00:00:01+00:00",
    )
    base.update(overrides)
    return LanguageBenchmarkRow(**base)


def _job_summary(**overrides) -> DataflowJobSummary:
    base = dict(
        job_name="sandbox-language-benchmark-python-x",
        job_id_short="job-python-1",
        region="northamerica-northeast2",
        job_type="STREAMING",
        runner_state="CANCELLED",
        create_time="2026-01-01T00:00:00Z",
        current_state_time="2026-01-01T00:06:00Z",
        requested_state=None,
        console_url="https://console.cloud.google.com/dataflow/jobs/northamerica-northeast2/job-python-1?project=sandbox-project",
    )
    base.update(overrides)
    return DataflowJobSummary(**base)


# --- compute_data_point aggregation math -------------------------------------


def test_compute_data_point_averages_latency_and_computes_throughput():
    rows = [
        _row(message_index=1, window_start="2026-01-01T00:00:00+00:00", window_end="2026-01-01T00:00:01+00:00", end_to_end_latency_ms=1000),
        _row(message_index=2, window_start="2026-01-01T00:00:00+00:00", window_end="2026-01-01T00:00:02+00:00", end_to_end_latency_ms=2000),
    ]
    entry = _entry()

    with mock.patch(
        "app.dataflow_evidence_service.get_dataflow_job_summary", return_value=_job_summary()
    ), mock.patch.object(evidence_service, "get_job_metrics_snapshot", return_value=None):
        point = evidence_service.compute_data_point(
            entry, "run-language-benchmark-python-abc", "PYTHON", rows, _settings()
        )

    assert point.message_count == 2
    assert point.avg_end_to_end_latency_ms == 1500.0
    assert point.throughput_messages_per_second == pytest.approx(1.0)
    assert point.throughput_bytes_per_second == pytest.approx(10_240.0)
    assert point.worker_count == 1
    assert point.runner_state == "CANCELLED"
    assert point.language == "PYTHON"
    assert point.vcpu_count is None
    assert point.memory_gb is None
    assert point.estimated_cost_usd is None


def test_compute_data_point_uses_real_observed_vcpu_and_memory():
    rows = [_row(message_index=1)]
    entry = _entry()
    snapshot = {
        "vcpu_count": 2.0,
        "memory_gb": 7.5,
        "total_vcpu_seconds": 462.0,
        "total_memory_mb_seconds": 1777137.0,
    }

    with mock.patch(
        "app.dataflow_evidence_service.get_dataflow_job_summary", return_value=_job_summary()
    ), mock.patch.object(evidence_service, "get_job_metrics_snapshot", return_value=snapshot):
        point = evidence_service.compute_data_point(
            entry, "run-language-benchmark-python-abc", "PYTHON", rows, _settings()
        )

    assert point.vcpu_count == 2
    assert point.memory_gb == pytest.approx(7.5)
    assert point.machine_type == "n1-standard-2"


def test_compute_data_point_handles_empty_rows_without_crashing():
    from app.dataflow_evidence_service import DataflowMetadataUnavailable

    entry = _entry()
    with mock.patch(
        "app.dataflow_evidence_service.get_dataflow_job_summary",
        side_effect=DataflowMetadataUnavailable("unreachable"),
    ), mock.patch.object(evidence_service, "get_job_metrics_snapshot", return_value=None):
        point = evidence_service.compute_data_point(entry, "run-x", "GO", [], _settings())
    assert point.message_count == 0
    assert point.avg_end_to_end_latency_ms == 0.0
    assert point.throughput_messages_per_second is None
    assert point.throughput_bytes_per_second is None


# --- list_language_benchmark_data_points: unconfigured / empty / multi-language ---


def test_list_language_benchmark_data_points_returns_empty_list_when_not_configured():
    settings = _settings(bq_language_benchmark_table=None)
    assert evidence_service.list_language_benchmark_data_points(settings) == []


def test_list_language_benchmark_data_points_returns_empty_list_when_no_jobs_registered(
    tmp_path, monkeypatch
):
    import app.language_benchmark_job_registry as job_registry

    monkeypatch.setattr(job_registry, "REGISTRY_PATH", tmp_path / "language_benchmark_job_registry.json")
    assert evidence_service.list_language_benchmark_data_points(_settings()) == []


def test_list_language_benchmark_data_points_keeps_one_per_language_in_fixed_order(
    tmp_path, monkeypatch
):
    import app.language_benchmark_job_registry as job_registry

    monkeypatch.setattr(job_registry, "REGISTRY_PATH", tmp_path / "language_benchmark_job_registry.json")

    job_registry.append_job_registry_entry(
        _entry(job_id="job-go", mode="language_benchmark_go", linked_run_ids=["run-go"])
    )
    job_registry.append_job_registry_entry(
        _entry(job_id="job-python", mode="language_benchmark_python", linked_run_ids=["run-python"])
    )
    job_registry.append_job_registry_entry(
        _entry(job_id="job-java", mode="language_benchmark_java", linked_run_ids=["run-java"])
    )

    rows_by_run = {
        "run-go": [_row(run_id="run-go", language="GO", message_index=1)],
        "run-python": [_row(run_id="run-python", language="PYTHON", message_index=1)],
        "run-java": [_row(run_id="run-java", language="JAVA", message_index=1)],
    }

    def _fake_get_rows(run_id, settings):
        return rows_by_run.get(run_id, [])

    with mock.patch.object(
        evidence_service, "get_benchmark_run_rows", side_effect=_fake_get_rows
    ), mock.patch(
        "app.dataflow_evidence_service.get_dataflow_job_summary", return_value=_job_summary()
    ), mock.patch.object(evidence_service, "get_job_metrics_snapshot", return_value=None):
        data_points = evidence_service.list_language_benchmark_data_points(_settings())

    # Always displayed PYTHON, JAVA, GO order regardless of registration order.
    assert [point.language for point in data_points] == ["PYTHON", "JAVA", "GO"]


def test_list_language_benchmark_data_points_keeps_only_most_recent_run_per_language(
    tmp_path, monkeypatch
):
    import app.language_benchmark_job_registry as job_registry

    monkeypatch.setattr(job_registry, "REGISTRY_PATH", tmp_path / "language_benchmark_job_registry.json")

    job_registry.append_job_registry_entry(
        _entry(job_id="job-python-old", linked_run_ids=["run-python-old"])
    )
    job_registry.append_job_registry_entry(
        _entry(job_id="job-python-new", linked_run_ids=["run-python-new"])
    )

    rows_by_run = {
        "run-python-old": [_row(run_id="run-python-old", message_index=1)],
        "run-python-new": [_row(run_id="run-python-new", message_index=1)],
    }

    def _fake_get_rows(run_id, settings):
        return rows_by_run.get(run_id, [])

    with mock.patch.object(
        evidence_service, "get_benchmark_run_rows", side_effect=_fake_get_rows
    ), mock.patch(
        "app.dataflow_evidence_service.get_dataflow_job_summary", return_value=_job_summary()
    ), mock.patch.object(evidence_service, "get_job_metrics_snapshot", return_value=None):
        data_points = evidence_service.list_language_benchmark_data_points(_settings())

    assert len(data_points) == 1
    assert data_points[0].run_id == "run-python-new"
