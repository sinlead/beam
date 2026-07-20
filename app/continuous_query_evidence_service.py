"""Read-only evidence backend for the Continuous Query demo dashboard tab.

Everything here is READ-ONLY: parameterized BigQuery SELECT only, plus a
GET-only read of the one continuous query job this session itself
submitted (tracked via the session registry, never inferred).

Also assembles the side-by-side comparison against the existing Language
Benchmark tab's real Python data point (app.language_benchmark_evidence_service)
-- read-only reuse of already-collected evidence, never a re-run.
"""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Optional

from app.continuous_query_models import (
    ContinuousQueryDataPoint,
    ContinuousQueryResultRow,
    LanguageComparisonPoint,
)
from app.settings import Settings
from shared.safety import assert_safe

DISCLAIMER = (
    "This demo deliberately shows the opposite safety pattern from the rest of this "
    "sandbox: the raw mock value lands in real BigQuery storage BEFORE it is hashed, "
    "because a BigQuery Continuous Query reads FROM an existing table (via APPENDS()) "
    "rather than intercepting data before it is stored. Contrast this with the PII "
    "encryption-in-flight demo, where the raw value is hashed in worker memory and "
    "never reaches any sink. Elapsed time (wall-clock) is directly comparable to the "
    "Language Benchmark tab's numbers; BigQuery slot-milliseconds and Dataflow vCPU/"
    "memory are different execution engines' native resource units and are shown "
    "side by side, never converted into each other."
)


class ContinuousQueryEvidenceUnavailable(RuntimeError):
    """Raised when a BigQuery evidence query cannot be completed safely."""


def _bigquery_client(settings: Settings):
    from google.cloud import bigquery

    return bigquery.Client(project=settings.gcp_project_id)


def _iso(value: Any) -> Any:
    return value.isoformat() if hasattr(value, "isoformat") else value


def count_hashed_rows(run_id: str, settings: Settings) -> int:
    from google.cloud import bigquery

    table = f"{settings.gcp_project_id}.{settings.bq_dataset}.{settings.bq_continuous_query_results_table}"
    query = f"SELECT COUNT(*) AS row_count FROM `{table}` WHERE run_id = @run_id"
    job_config = bigquery.QueryJobConfig(
        query_parameters=[bigquery.ScalarQueryParameter("run_id", "STRING", run_id)]
    )
    try:
        client = _bigquery_client(settings)
        rows = list(client.query(query, job_config=job_config).result())
    except Exception as exc:  # noqa: BLE001
        raise ContinuousQueryEvidenceUnavailable(
            "Could not read demo_continuous_query_results evidence."
        ) from exc
    return int(rows[0]["row_count"]) if rows else 0


def get_run_rows(run_id: str, settings: Settings) -> list[ContinuousQueryResultRow]:
    """Real, parameterized LEFT JOIN of each raw landing row and its
    hashed result (if the hash has landed yet), for one run_id -- up to
    ``settings.continuous_query_message_count`` rows. Joins on
    (run_id, message_index), NOT run_id alone: this run's batch writes
    several rows sharing one run_id, so joining on run_id alone would
    cross-join every raw row against every hash row for that run
    (e.g. 20 x 20 = 400 rows) instead of pairing each message with its own
    hash. No allowlist gate: safe to call with any run_id this backend
    itself generated."""
    from google.cloud import bigquery

    raw_table = f"{settings.gcp_project_id}.{settings.bq_dataset}.{settings.bq_continuous_query_raw_table}"
    results_table = (
        f"{settings.gcp_project_id}.{settings.bq_dataset}.{settings.bq_continuous_query_results_table}"
    )
    query = f"""
        SELECT r.run_id AS run_id, r.pii_kind AS pii_kind, r.source_value AS source_value,
               r.message_index AS message_index, r.message_count AS message_count,
               r.landed_at AS landed_at, h.hash_algorithm AS hash_algorithm,
               h.hash_value AS hash_value, h.encrypted_at AS encrypted_at
        FROM `{raw_table}` r
        LEFT JOIN `{results_table}` h
          ON r.run_id = h.run_id AND r.message_index = h.message_index
        WHERE r.run_id = @run_id
        ORDER BY r.message_index
    """
    job_config = bigquery.QueryJobConfig(
        query_parameters=[bigquery.ScalarQueryParameter("run_id", "STRING", run_id)]
    )
    try:
        client = _bigquery_client(settings)
        raw_rows = list(client.query(query, job_config=job_config).result())
    except Exception as exc:  # noqa: BLE001
        raise ContinuousQueryEvidenceUnavailable(
            "Could not read continuous query demo evidence."
        ) from exc

    rows: list[ContinuousQueryResultRow] = []
    for row in raw_rows:
        mapping = dict(row.items())
        safe = {
            "run_id": mapping["run_id"],
            "pii_kind": mapping["pii_kind"],
            "source_value": mapping.get("source_value"),
            "message_index": mapping.get("message_index"),
            "message_count": mapping.get("message_count"),
            "landed_at": _iso(mapping.get("landed_at")),
            "hash_algorithm": mapping.get("hash_algorithm"),
            "hash_value": mapping.get("hash_value"),
            "encrypted_at": _iso(mapping.get("encrypted_at")),
        }
        assert_safe(safe)
        rows.append(ContinuousQueryResultRow(**safe))
    return rows


def compute_data_point(
    run_id: str, job_id: Optional[str], settings: Settings
) -> ContinuousQueryDataPoint:
    """Pure aggregation of one run's real, backend-confirmed timing plus
    the real job's own reported slot-milliseconds and state."""
    from app.continuous_query_timing_registry import get_timing_for_run

    timing = get_timing_for_run(run_id)
    elapsed_to_result_ms = timing.elapsed_ms if timing is not None else None

    job_state = None
    total_slot_ms = None
    if job_id is not None:
        from app.continuous_query_submission_service import get_continuous_query_job_state

        state_info = get_continuous_query_job_state(job_id, settings)
        if state_info is not None:
            job_state = state_info.get("state")
            total_slot_ms = state_info.get("total_slot_ms")

    console_url = (
        f"https://console.cloud.google.com/bigquery?project={settings.gcp_project_id}"
        f"&j=bq:{settings.gcp_region}:{job_id}&page=queryresults"
        if job_id
        else None
    )

    return ContinuousQueryDataPoint(
        run_id=run_id,
        message_count=settings.continuous_query_message_count,
        elapsed_to_result_ms=elapsed_to_result_ms,
        total_slot_ms=total_slot_ms,
        job_state=job_state,
        console_url=console_url,
        processed_at=datetime.now(timezone.utc).isoformat(),
    )


def get_language_comparison(settings: Settings) -> list[LanguageComparisonPoint]:
    """Read-only reuse of the existing Language Benchmark tab's real data
    points -- never recomputed, never re-run from here."""
    from app.language_benchmark_evidence_service import list_language_benchmark_data_points

    try:
        points = list_language_benchmark_data_points(settings)
    except Exception:  # noqa: BLE001 - comparison panel must never crash the demo
        return []

    return [
        LanguageComparisonPoint(
            language=point.language,
            message_count=point.message_count,
            elapsed_to_result_ms=point.elapsed_to_result_ms,
            vcpu_count=point.vcpu_count,
            memory_gb=point.memory_gb,
        )
        for point in points
    ]
