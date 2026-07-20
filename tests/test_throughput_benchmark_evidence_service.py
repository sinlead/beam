"""Tests for app/throughput_benchmark_evidence_service.py.

BigQuery and the Dataflow REST API are always mocked -- no real cloud
call happens in this test suite. Resource-usage figures (vCPU/memory/cost)
and per-stage progress counters are both read from the SAME real job
metrics response (see get_job_metrics_snapshot's docstring for why
environment.workerPools[].machineType -- an earlier approach -- doesn't
exist for this pipeline's jobs; confirmed against a real running job).
"""
from __future__ import annotations

from unittest import mock

import pytest

from app import throughput_benchmark_evidence_service as evidence_service
from app.cloud_evidence_models import DataflowJobSummary
from app.cloud_job_registry import JobRegistryEntry
from app.settings import Settings
from app.throughput_benchmark_models import ThroughputBenchmarkRow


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
        pubsub_benchmark_topic="sandbox-throughput-benchmark-events",
        pubsub_benchmark_subscription="sandbox-throughput-benchmark-events-sub",
        bq_throughput_benchmark_table="demo_throughput_benchmark_results",
        enable_throughput_benchmark_ui=True,
        throughput_benchmark_confirmation="I_CONFIRM_SYNTHETIC_SANDBOX_ONLY",
        throughput_benchmark_max_runtime_minutes=10,
        throughput_benchmark_message_count=5,
    )
    base.update(overrides)
    return Settings(**base)


def _entry(**overrides) -> JobRegistryEntry:
    base = dict(
        job_id="job-10kb-1",
        job_name="sandbox-throughput-benchmark-10kb-x",
        region="northamerica-northeast2",
        submitted_at="2026-01-01T00:00:00+00:00",
        job_state_at_submission="SUBMITTED",
        runner="DataflowRunner",
        mode="throughput_benchmark",
        linked_run_ids=["run-throughput-benchmark-10kb-abc"],
    )
    base.update(overrides)
    return JobRegistryEntry(**base)


def _row(**overrides) -> ThroughputBenchmarkRow:
    base = dict(
        run_id="run-throughput-benchmark-10kb-abc",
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
    return ThroughputBenchmarkRow(**base)


def _job_summary(**overrides) -> DataflowJobSummary:
    base = dict(
        job_name="sandbox-throughput-benchmark-10kb-x",
        job_id_short="job-10kb-1",
        region="northamerica-northeast2",
        job_type="STREAMING",
        runner_state="CANCELLED",
        create_time="2026-01-01T00:00:00Z",
        current_state_time="2026-01-01T00:06:00Z",
        requested_state=None,
        console_url="https://console.cloud.google.com/dataflow/jobs/northamerica-northeast2/job-10kb-1?project=sandbox-project",
    )
    base.update(overrides)
    return DataflowJobSummary(**base)


def _system_metric(name: str, value, *, tentative: bool = False) -> dict:
    context = {"tentative": "true"} if tentative else {}
    return {"name": {"origin": "dataflow/v1b3", "name": name, "context": context}, "scalar": value}


def _user_counter(name: str, value) -> dict:
    return {
        "name": {"origin": "user", "name": name, "context": {"namespace": "sandbox_beam_demo"}},
        "scalar": value,
    }


def _metrics_response(**overrides) -> dict:
    """Shape mirrors a real /jobs/{id}/metrics response -- confirmed
    against a real Runner v2 / Streaming Engine job, which reports
    CurrentVcpuCount/CurrentMemoryUsage/TotalVcpuTime/TotalMemoryUsage
    under the dataflow/v1b3 origin (each usually twice: tentative +
    finalized), plus this pipeline's own named-stage counters under the
    "user" origin."""
    defaults = dict(
        current_vcpu=2,
        current_memory_mb=7680,
        total_vcpu_seconds=462,
        total_memory_mb_seconds=1777137,
        messages_valid=None,
        messages_invalid=None,
        messages_encrypted=None,
    )
    defaults.update(overrides)
    metrics = []
    if defaults["current_vcpu"] is not None:
        metrics += [
            _system_metric("CurrentVcpuCount", defaults["current_vcpu"], tentative=True),
            _system_metric("CurrentVcpuCount", defaults["current_vcpu"]),
        ]
    if defaults["current_memory_mb"] is not None:
        metrics += [
            _system_metric("CurrentMemoryUsage", defaults["current_memory_mb"], tentative=True),
            _system_metric("CurrentMemoryUsage", defaults["current_memory_mb"]),
        ]
    if defaults["total_vcpu_seconds"] is not None:
        metrics += [
            _system_metric("TotalVcpuTime", defaults["total_vcpu_seconds"], tentative=True),
            _system_metric("TotalVcpuTime", defaults["total_vcpu_seconds"]),
        ]
    if defaults["total_memory_mb_seconds"] is not None:
        metrics += [
            _system_metric("TotalMemoryUsage", defaults["total_memory_mb_seconds"], tentative=True),
            _system_metric("TotalMemoryUsage", defaults["total_memory_mb_seconds"]),
        ]
    if defaults["messages_valid"] is not None:
        metrics.append(_user_counter("throughput_benchmark_messages_valid", defaults["messages_valid"]))
    if defaults["messages_invalid"] is not None:
        metrics.append(_user_counter("throughput_benchmark_messages_invalid", defaults["messages_invalid"]))
    if defaults["messages_encrypted"] is not None:
        metrics.append(
            _user_counter("throughput_benchmark_messages_encrypted", defaults["messages_encrypted"])
        )
    return {"metrics": metrics}


def _mock_session(json_body: dict):
    response = mock.Mock()
    response.raise_for_status = mock.Mock()
    response.json = mock.Mock(return_value=json_body)
    session = mock.Mock()
    session.get = mock.Mock(return_value=response)
    return session


# --- get_job_metrics_snapshot: reads real system + user metrics ------------


def test_get_job_metrics_snapshot_reads_dataflow_v1b3_system_metrics():
    entry = _entry()
    session = _mock_session(_metrics_response())
    with mock.patch("app.dataflow_evidence_service._authorized_session", return_value=session):
        snapshot = evidence_service.get_job_metrics_snapshot(entry, _settings())

    assert snapshot["vcpu_count"] == 2.0
    assert snapshot["memory_gb"] == pytest.approx(7.5)
    assert snapshot["total_vcpu_seconds"] == 462.0
    assert snapshot["total_memory_mb_seconds"] == 1777137.0
    assert snapshot["messages_valid"] is None
    assert snapshot["messages_encrypted"] is None


def test_get_job_metrics_snapshot_reads_real_stage_counters():
    entry = _entry()
    session = _mock_session(
        _metrics_response(messages_valid=3, messages_invalid=0, messages_encrypted=2)
    )
    with mock.patch("app.dataflow_evidence_service._authorized_session", return_value=session):
        snapshot = evidence_service.get_job_metrics_snapshot(entry, _settings())

    assert snapshot["messages_valid"] == 3
    assert snapshot["messages_invalid"] == 0
    assert snapshot["messages_encrypted"] == 2


def test_get_job_metrics_snapshot_returns_none_when_response_empty():
    entry = _entry()
    session = _mock_session({"metrics": []})
    with mock.patch("app.dataflow_evidence_service._authorized_session", return_value=session):
        snapshot = evidence_service.get_job_metrics_snapshot(entry, _settings())
    # An unreachable/empty-but-reachable job still returns a dict (the
    # HTTP call itself succeeded) with every field None -- only a failed
    # HTTP call or auth failure returns None outright. See next test.
    assert snapshot == {
        "vcpu_count": None,
        "memory_gb": None,
        "total_vcpu_seconds": None,
        "total_memory_mb_seconds": None,
        "messages_valid": None,
        "messages_invalid": None,
        "messages_encrypted": None,
    }


def test_get_job_metrics_snapshot_returns_none_on_unreachable_job():
    entry = _entry()
    session = mock.Mock()
    session.get = mock.Mock(side_effect=Exception("network error"))
    with mock.patch("app.dataflow_evidence_service._authorized_session", return_value=session):
        assert evidence_service.get_job_metrics_snapshot(entry, _settings()) is None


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
            entry, "run-throughput-benchmark-10kb-abc", "10KB", rows, _settings()
        )

    assert point.message_count == 2
    assert point.avg_end_to_end_latency_ms == 1500.0
    # window spans 2 seconds (min window_start to max window_end)
    assert point.throughput_messages_per_second == pytest.approx(1.0)
    assert point.throughput_bytes_per_second == pytest.approx(10_240.0)
    assert point.worker_count == 1
    assert point.runner_state == "CANCELLED"
    assert point.console_url == _job_summary().console_url
    # No real resource usage available -> vcpu/memory/cost must be None, never guessed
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
        "messages_valid": None,
        "messages_invalid": None,
        "messages_encrypted": None,
    }

    with mock.patch(
        "app.dataflow_evidence_service.get_dataflow_job_summary", return_value=_job_summary()
    ), mock.patch.object(evidence_service, "get_job_metrics_snapshot", return_value=snapshot):
        point = evidence_service.compute_data_point(
            entry, "run-throughput-benchmark-10kb-abc", "10KB", rows, _settings()
        )

    assert point.vcpu_count == 2
    assert point.memory_gb == pytest.approx(7.5)
    # 2 vCPU / 7.5 GB exactly matches the known spec table entry for
    # n1-standard-2 -- a label only, never asserted as configured.
    assert point.machine_type == "n1-standard-2"


def test_compute_data_point_machine_type_label_is_none_when_usage_matches_nothing():
    rows = [_row(message_index=1)]
    entry = _entry()
    snapshot = {
        "vcpu_count": 3.0,
        "memory_gb": 5.5,
        "total_vcpu_seconds": 10.0,
        "total_memory_mb_seconds": 10.0,
        "messages_valid": None,
        "messages_invalid": None,
        "messages_encrypted": None,
    }

    with mock.patch(
        "app.dataflow_evidence_service.get_dataflow_job_summary", return_value=_job_summary()
    ), mock.patch.object(evidence_service, "get_job_metrics_snapshot", return_value=snapshot):
        point = evidence_service.compute_data_point(
            entry, "run-throughput-benchmark-10kb-abc", "10KB", rows, _settings()
        )

    assert point.vcpu_count == 3
    assert point.machine_type is None


def test_compute_data_point_handles_empty_rows_without_crashing():
    from app.dataflow_evidence_service import DataflowMetadataUnavailable

    entry = _entry()
    with mock.patch(
        "app.dataflow_evidence_service.get_dataflow_job_summary",
        side_effect=DataflowMetadataUnavailable("unreachable"),
    ), mock.patch.object(evidence_service, "get_job_metrics_snapshot", return_value=None):
        point = evidence_service.compute_data_point(entry, "run-x", "10KB", [], _settings())
    assert point.message_count == 0
    assert point.avg_end_to_end_latency_ms == 0.0
    assert point.throughput_messages_per_second is None
    assert point.throughput_bytes_per_second is None


# --- estimate_job_cost_usd: never fabricate a number -------------------------


def test_estimate_job_cost_usd_is_none_when_snapshot_unavailable():
    entry = _entry()
    with mock.patch.object(evidence_service, "get_job_metrics_snapshot", return_value=None):
        assert evidence_service.estimate_job_cost_usd(entry, _settings()) is None


def test_estimate_job_cost_usd_is_none_when_rate_constants_unset():
    entry = _entry()
    snapshot = {
        "vcpu_count": 1.0,
        "memory_gb": 3.75,
        "total_vcpu_seconds": 360.0,
        "total_memory_mb_seconds": 1_350_000.0,
        "messages_valid": None,
        "messages_invalid": None,
        "messages_encrypted": None,
    }
    with mock.patch.object(evidence_service, "get_job_metrics_snapshot", return_value=snapshot):
        import app.throughput_benchmark_pricing as pricing

        assert pricing.DATAFLOW_WORKER_VCPU_HOUR_USD is None
        assert pricing.DATAFLOW_WORKER_MEMORY_GB_HOUR_USD is None
        assert evidence_service.estimate_job_cost_usd(entry, _settings()) is None


def test_estimate_job_cost_usd_computes_real_number_when_rates_configured():
    entry = _entry()
    # 1 vCPU-hour worth (3600 vcpu-seconds) and 1 GB-hour worth
    # (1024 MB * 3600 seconds) of usage, for round numbers.
    snapshot = {
        "vcpu_count": 1.0,
        "memory_gb": 1.0,
        "total_vcpu_seconds": 3600.0,
        "total_memory_mb_seconds": 1024.0 * 3600.0,
        "messages_valid": None,
        "messages_invalid": None,
        "messages_encrypted": None,
    }
    with mock.patch.object(
        evidence_service, "get_job_metrics_snapshot", return_value=snapshot
    ), mock.patch("app.throughput_benchmark_pricing.DATAFLOW_WORKER_VCPU_HOUR_USD", 0.05), mock.patch(
        "app.throughput_benchmark_pricing.DATAFLOW_WORKER_MEMORY_GB_HOUR_USD", 0.01
    ):
        cost = evidence_service.estimate_job_cost_usd(entry, _settings())

    # 1 vcpu-hour * $0.05 + 1 GB-hour * $0.01 = $0.06
    assert cost == pytest.approx(0.06, rel=1e-6)


# --- list_benchmark_data_points: unconfigured / empty states ----------------


def test_list_benchmark_data_points_returns_empty_list_when_not_configured():
    settings = _settings(bq_throughput_benchmark_table=None)
    assert evidence_service.list_benchmark_data_points(settings) == []


def test_list_benchmark_data_points_returns_empty_list_when_no_jobs_registered(tmp_path, monkeypatch):
    import app.throughput_benchmark_job_registry as job_registry

    monkeypatch.setattr(job_registry, "REGISTRY_PATH", tmp_path / "throughput_benchmark_job_registry.json")
    assert evidence_service.list_benchmark_data_points(_settings()) == []


def test_list_benchmark_data_points_keeps_only_most_recent_run_per_tier(tmp_path, monkeypatch):
    import app.throughput_benchmark_job_registry as job_registry

    monkeypatch.setattr(job_registry, "REGISTRY_PATH", tmp_path / "throughput_benchmark_job_registry.json")

    job_registry.append_job_registry_entry(
        _entry(job_id="job-10kb-old", linked_run_ids=["run-10kb-old"])
    )
    job_registry.append_job_registry_entry(
        _entry(job_id="job-10kb-new", linked_run_ids=["run-10kb-new"])
    )

    rows_by_run = {
        "run-10kb-old": [_row(run_id="run-10kb-old", message_index=1)],
        "run-10kb-new": [_row(run_id="run-10kb-new", message_index=1)],
    }

    def _fake_get_rows(run_id, settings):
        return rows_by_run.get(run_id, [])

    with mock.patch.object(
        evidence_service, "get_benchmark_run_rows", side_effect=_fake_get_rows
    ), mock.patch(
        "app.dataflow_evidence_service.get_dataflow_job_summary", return_value=_job_summary()
    ), mock.patch.object(evidence_service, "get_job_metrics_snapshot", return_value=None):
        data_points = evidence_service.list_benchmark_data_points(_settings())

    assert len(data_points) == 1
    assert data_points[0].run_id == "run-10kb-new"
