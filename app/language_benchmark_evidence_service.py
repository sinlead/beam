"""Read-only evidence backend for the Language Benchmark dashboard tab.

Mirrors app/throughput_benchmark_evidence_service.py's read-only contract
exactly, but scoped to the dedicated ``demo_language_benchmark_results``
table and the dedicated language-benchmark job registry -- it never
touches ``demo_metrics``/``demo_run_events``/``demo_throughput_benchmark_
results`` or their job registries.

Everything here is READ-ONLY, same guarantees as the throughput-benchmark
evidence service: parameterized BigQuery SELECT only, GET-only Dataflow
API reads against a job id that must already be present in
``app.language_benchmark_job_registry``.
"""
from __future__ import annotations

import statistics
from datetime import datetime, timezone
from typing import Any, Optional

from app.cloud_job_registry import JobRegistryEntry
from app.language_benchmark_models import Language, LanguageBenchmarkDataPoint, LanguageBenchmarkRow
from app.settings import Settings
from app.throughput_benchmark_pricing import MACHINE_TYPE_SPECS, estimate_cost_from_resource_seconds_usd
from shared.safety import assert_safe

_ROWS_LIMIT = 1000

#: Preferred display order for the results table.
_LANGUAGE_ORDER = (Language.PYTHON, Language.JAVA, Language.GO)

_SYSTEM_METRIC_ORIGIN = "dataflow/v1b3"

DISCLAIMER = (
    "Est. Cost (USD) is a computed estimate: Dataflow's own reported billable "
    "vCPU-seconds/memory MB-seconds for the job x published GCP Dataflow "
    "pricing rates -- not Dataflow's actual billing (no such API exists). "
    "Always verify real spend in the GCP Billing console. All three languages "
    "run the exact same fixed-size, fixed-count synthetic workload (same Beam "
    "release, 2.74.0) so elapsed time / resource usage are directly comparable. "
    "Re-running a language replaces its displayed data point with the most "
    "recent run."
)


class LanguageBenchmarkEvidenceUnavailable(RuntimeError):
    """Raised when a BigQuery evidence query cannot be completed safely."""


def _bigquery_client(settings: Settings):
    """Deferred import so tests never need real BigQuery credentials."""
    from google.cloud import bigquery

    return bigquery.Client(project=settings.gcp_project_id)


def _results_table(settings: Settings) -> str:
    return f"{settings.gcp_project_id}.{settings.bq_dataset}.{settings.bq_language_benchmark_table}"


def _iso(value: Any) -> Any:
    return value.isoformat() if hasattr(value, "isoformat") else value


def _row_to_benchmark_row(row: Any) -> LanguageBenchmarkRow:
    mapping = dict(row.items())
    estimated_cost_usd = mapping.get("estimated_cost_usd")
    safe = {
        "run_id": mapping["run_id"],
        "language": mapping["language"],
        "size_tier": mapping["size_tier"],
        "message_size_bytes": int(mapping["message_size_bytes"]),
        "message_index": int(mapping["message_index"]),
        "message_count": int(mapping["message_count"]),
        "hash_algorithm": mapping["hash_algorithm"],
        "hash_value": mapping["hash_value"],
        "window_start": _iso(mapping["window_start"]),
        "window_end": _iso(mapping["window_end"]),
        "end_to_end_latency_ms": int(mapping["end_to_end_latency_ms"]),
        "worker_count": int(mapping["worker_count"]),
        "estimated_cost_usd": float(estimated_cost_usd) if estimated_cost_usd is not None else None,
        "run_date": _iso(mapping["run_date"]),
        "processed_at": _iso(mapping["processed_at"]),
    }
    assert_safe(safe)
    return LanguageBenchmarkRow(**safe)


def count_benchmark_rows(run_id: str, settings: Settings) -> int:
    """Parameterized, bounded row count -- safe to call with any run_id
    this backend itself generated."""
    from google.cloud import bigquery

    query = f"""
        SELECT COUNT(*) AS row_count
        FROM `{_results_table(settings)}`
        WHERE run_id = @run_id
    """
    job_config = bigquery.QueryJobConfig(
        query_parameters=[bigquery.ScalarQueryParameter("run_id", "STRING", run_id)]
    )
    try:
        client = _bigquery_client(settings)
        rows = list(client.query(query, job_config=job_config).result())
    except Exception as exc:  # noqa: BLE001
        raise LanguageBenchmarkEvidenceUnavailable(
            "Could not read demo_language_benchmark_results evidence."
        ) from exc
    return int(rows[0]["row_count"]) if rows else 0


def get_benchmark_run_rows(run_id: str, settings: Settings) -> list[LanguageBenchmarkRow]:
    """Parameterized, bounded query for one run's rows, in message order.

    No allowlist gate: safe to call with any run_id this backend itself
    generated, same rationale as
    app.throughput_benchmark_evidence_service.get_benchmark_run_rows.
    """
    from google.cloud import bigquery

    query = f"""
        SELECT run_id, language, size_tier, message_size_bytes, message_index, message_count,
               hash_algorithm, hash_value, window_start, window_end,
               end_to_end_latency_ms, worker_count, estimated_cost_usd, run_date, processed_at
        FROM `{_results_table(settings)}`
        WHERE run_id = @run_id
        ORDER BY message_index
        LIMIT {_ROWS_LIMIT}
    """
    job_config = bigquery.QueryJobConfig(
        query_parameters=[bigquery.ScalarQueryParameter("run_id", "STRING", run_id)]
    )
    try:
        client = _bigquery_client(settings)
        rows = [_row_to_benchmark_row(row) for row in client.query(query, job_config=job_config).result()]
    except Exception as exc:  # noqa: BLE001
        raise LanguageBenchmarkEvidenceUnavailable(
            "Could not read demo_language_benchmark_results evidence."
        ) from exc
    return rows


def _job_id_short(job_id: Optional[str]) -> Optional[str]:
    if not job_id:
        return None
    return job_id if len(job_id) <= 12 else f"{job_id[:12]}…"


def _extract_system_metric(metrics_json: dict[str, Any], name: str) -> Optional[float]:
    """Reads one Dataflow-reported (not user-defined) service metric by
    name. Prefers the finalized reading over a tentative one when both are
    present -- see app.throughput_benchmark_evidence_service's twin for the
    full rationale."""
    best: Optional[float] = None
    best_is_final = False
    for metric in metrics_json.get("metrics", []):
        metric_name = metric.get("name", {})
        if metric_name.get("origin") != _SYSTEM_METRIC_ORIGIN:
            continue
        if metric_name.get("name") != name:
            continue
        scalar = metric.get("scalar")
        if scalar is None:
            continue
        is_tentative = metric_name.get("context", {}).get("tentative") == "true"
        if best is None or (best_is_final is False and not is_tentative):
            best = float(scalar)
            best_is_final = not is_tentative
    return best


def get_job_metrics_snapshot(
    entry: JobRegistryEntry, settings: Settings
) -> Optional[dict[str, Optional[float]]]:
    """One real, backend-confirmed read of a job's live resource-usage
    metrics -- reused verbatim in shape from
    app.throughput_benchmark_evidence_service.get_job_metrics_snapshot,
    since resource usage comes from Dataflow's own system metrics
    (``dataflow/v1b3`` origin), which are identical regardless of which
    Beam SDK/language wrote the job.

    Stage-progress counters are NOT read here: the three languages' pipelines
    report their custom counters under each SDK's own namespace/registration
    mechanics, which is not guaranteed to line up identically across Python/
    Java/Go the way the shared Python throughput-benchmark pipeline does --
    rather than risk showing a silently-wrong per-stage count for one
    language, this tab only ever shows the two facts that ARE guaranteed
    consistent across all three: real Dataflow resource usage, and real
    BigQuery row confirmation.
    """
    from app.dataflow_evidence_service import ReadOnlyCloudAccessError, _authorized_session, _job_url

    try:
        session = _authorized_session()
    except ReadOnlyCloudAccessError:
        return None
    url = _job_url(settings.gcp_project_id, entry.region, entry.job_id, metrics=True)
    try:
        response = session.get(url, timeout=15)
        response.raise_for_status()
        raw = response.json()
    except Exception:  # noqa: BLE001
        return None

    current_memory_mb = _extract_system_metric(raw, "CurrentMemoryUsage")

    return {
        "vcpu_count": _extract_system_metric(raw, "CurrentVcpuCount"),
        "memory_gb": round(current_memory_mb / 1024.0, 3) if current_memory_mb is not None else None,
        "total_vcpu_seconds": _extract_system_metric(raw, "TotalVcpuTime"),
        "total_memory_mb_seconds": _extract_system_metric(raw, "TotalMemoryUsage"),
    }


def _infer_machine_type_label(vcpu_count: Optional[float], memory_gb: Optional[float]) -> Optional[str]:
    if vcpu_count is None or memory_gb is None:
        return None
    for name, (spec_vcpu, spec_memory_gb) in MACHINE_TYPE_SPECS.items():
        if spec_vcpu == int(vcpu_count) and abs(spec_memory_gb - memory_gb) < 0.05:
            return name
    return None


def compute_data_point(
    entry: JobRegistryEntry,
    run_id: str,
    language: str,
    rows: list[LanguageBenchmarkRow],
    settings: Settings,
) -> LanguageBenchmarkDataPoint:
    """Pure aggregation of one run's rows into a presentation-ready point,
    plus a best-effort (never fabricated) real Dataflow read for runner
    state / resource usage / cost."""
    message_count = len(rows)
    avg_latency_ms = statistics.fmean(row.end_to_end_latency_ms for row in rows) if rows else 0.0

    window_starts = [datetime.fromisoformat(row.window_start) for row in rows]
    window_ends = [datetime.fromisoformat(row.window_end) for row in rows]
    duration_seconds = (max(window_ends) - min(window_starts)).total_seconds() if rows else 0.0

    throughput_messages_per_second: Optional[float] = None
    throughput_bytes_per_second: Optional[float] = None
    if duration_seconds > 0:
        throughput_messages_per_second = message_count / duration_seconds
        total_bytes = sum(row.message_size_bytes for row in rows)
        throughput_bytes_per_second = total_bytes / duration_seconds

    worker_count = rows[0].worker_count if rows else 1
    processed_at = max((row.processed_at for row in rows), default=datetime.now(timezone.utc).isoformat())

    from app.language_benchmark_timing_registry import get_timing_for_run

    timing = get_timing_for_run(run_id)
    elapsed_to_result_ms = timing.elapsed_ms if timing is not None else None

    from app.dataflow_evidence_service import (
        DataflowMetadataUnavailable,
        ReadOnlyCloudAccessError,
        get_dataflow_job_summary,
    )

    runner_state: Optional[str] = None
    console_url: Optional[str] = None
    try:
        summary = get_dataflow_job_summary(entry, settings)
        runner_state = summary.runner_state
        console_url = summary.console_url
    except (DataflowMetadataUnavailable, ReadOnlyCloudAccessError):
        pass

    try:
        usage = get_job_metrics_snapshot(entry, settings)
    except Exception:  # noqa: BLE001 - never let a read-only inspection crash the results view
        usage = None

    vcpu_count = int(usage["vcpu_count"]) if usage and usage["vcpu_count"] is not None else None
    memory_gb = usage["memory_gb"] if usage else None
    machine_type = _infer_machine_type_label(vcpu_count, memory_gb)
    estimated_cost_usd = None
    if usage and usage["total_vcpu_seconds"] is not None and usage["total_memory_mb_seconds"] is not None:
        estimated_cost_usd = estimate_cost_from_resource_seconds_usd(
            usage["total_vcpu_seconds"], usage["total_memory_mb_seconds"]
        )

    return LanguageBenchmarkDataPoint(
        run_id=run_id,
        language=language,
        message_count=message_count,
        avg_end_to_end_latency_ms=avg_latency_ms,
        throughput_messages_per_second=throughput_messages_per_second,
        throughput_bytes_per_second=throughput_bytes_per_second,
        elapsed_to_result_ms=elapsed_to_result_ms,
        worker_count=worker_count,
        vcpu_count=vcpu_count,
        memory_gb=memory_gb,
        machine_type=machine_type,
        estimated_cost_usd=estimated_cost_usd,
        job_id_short=_job_id_short(entry.job_id),
        console_url=console_url,
        runner_state=runner_state,
        processed_at=processed_at,
    )


def list_language_benchmark_data_points(settings: Settings) -> list[LanguageBenchmarkDataPoint]:
    """The results tab's single source of truth: one data point per
    language, drawn from that language's most recently registered real job.

    Returns an empty list (never an error) if the benchmark table isn't
    configured yet, or if no run has produced any BigQuery evidence yet.
    """
    from app.language_benchmark_job_registry import get_all_benchmark_jobs

    if not settings.language_benchmark_configuration_complete:
        return []

    latest_by_language: dict[str, tuple[JobRegistryEntry, str, list[LanguageBenchmarkRow]]] = {}
    for entry in get_all_benchmark_jobs():
        if not entry.linked_run_ids:
            continue
        run_id = entry.linked_run_ids[0]
        try:
            rows = get_benchmark_run_rows(run_id, settings)
        except LanguageBenchmarkEvidenceUnavailable:
            continue
        if not rows:
            continue
        # Iteration is oldest-first (registry append order), so the last
        # write for a given language naturally overwrites any earlier one.
        latest_by_language[rows[0].language] = (entry, run_id, rows)

    data_points = []
    for language in _LANGUAGE_ORDER:
        if language.value not in latest_by_language:
            continue
        entry, run_id, rows = latest_by_language[language.value]
        data_points.append(compute_data_point(entry, run_id, language.value, rows, settings))
    return data_points
