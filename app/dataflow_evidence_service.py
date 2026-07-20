"""Read-only evidence backend for the Real Dataflow Evidence dashboard tab.

This module is the ONLY place in the sandbox allowed to run BigQuery
queries against ``demo_metrics`` / ``demo_run_events`` or call the
read-only Dataflow job/metrics API for the Real Dataflow Evidence tab.
The browser never talks to either service directly -- only to the
FastAPI endpoints in ``app/main.py`` that call these functions.

Everything here is READ-ONLY:

- BigQuery: parameterized SELECT only, against the two configured
  sandbox tables only, with bounded row limits.
- Dataflow: GET requests only, against a job id that must already be
  present in ``app.cloud_job_registry`` (never inferred from browser
  input, never "the latest job").

Nothing in this module submits, cancels, drains, updates, or stops a
Dataflow job; publishes, pulls, acks, seeks, or deletes a Pub/Sub
message; or writes/deletes/truncates BigQuery or Cloud Storage data.
"""
from __future__ import annotations

import datetime as dt
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Optional

from app.cloud_evidence_models import (
    NOT_AVAILABLE_FROM_DATAFLOW,
    CloudEvidenceStatus,
    CloudMetricRow,
    CloudPiiHashRow,
    CloudRunSummary,
    CloudTelemetryEvent,
    DashboardMode,
    DataflowCounterValue,
    DataflowJobSummary,
    DataflowMetricsResponse,
    JobLinkageStatus,
)
from app.cloud_job_registry import JobRegistryEntry, get_approved_job
from app.settings import Settings
from pipeline.event_schema import METRICS_NAMESPACE
from shared.safety import assert_safe

#: The complete, approved allowlist of custom Beam counters this dashboard
#: may ever display. Nothing outside this list is ever surfaced, and any
#: name in this list not found in a real API response is reported as
#: NOT_AVAILABLE_FROM_DATAFLOW rather than guessed.
EXPECTED_METRIC_NAMES = (
    "source_session_events_read",
    "source_order_events_read",
    "source_customer_events_read",
    "session_events_valid",
    "session_events_invalid",
    "order_events_valid",
    "order_events_invalid",
    "customer_events_valid",
    "customer_events_invalid",
    "orders_dbt_compatible",
    "orders_excluded",
    "duplicate_session_days",
    "daily_metric_rows_emitted",
    "telemetry_events_emitted",
)

_RUN_LIST_LIMIT = 50
_METRICS_ROW_LIMIT = 10
_TIMELINE_ROW_LIMIT = 500


class BigQueryEvidenceUnavailable(RuntimeError):
    """Raised when a BigQuery evidence query cannot be completed safely."""


class DataflowMetadataUnavailable(RuntimeError):
    """Raised when read-only Dataflow job metadata/metrics cannot be fetched."""


class ReadOnlyCloudAccessError(RuntimeError):
    """Raised when ADC/credential setup itself fails for a read-only call."""


class UnknownRunId(RuntimeError):
    """Raised when a requested run_id is not present in the backend's own list."""


class PiiHashEvidenceNotConfigured(RuntimeError):
    """Raised when BQ_PII_HASH_TABLE is not set -- this evidence is opt-in."""


@dataclass(frozen=True)
class BigQueryConfig:
    project: str
    metrics_table: str
    run_events_table: str


def _bigquery_config(settings: Settings) -> BigQueryConfig:
    return BigQueryConfig(
        project=settings.gcp_project_id,
        metrics_table=(
            f"{settings.gcp_project_id}.{settings.bq_dataset}.{settings.bq_metrics_table}"
        ),
        run_events_table=(
            f"{settings.gcp_project_id}.{settings.bq_dataset}.{settings.bq_run_events_table}"
        ),
    )


def _bigquery_client(settings: Settings):
    """Deferred import so tests never need real BigQuery credentials."""
    from google.cloud import bigquery

    return bigquery.Client(project=settings.gcp_project_id)


def _row_to_safe_dict(row: Any) -> dict[str, Any]:
    """Converts a BigQuery Row to a JSON-safe, safety-checked dict."""
    safe: dict[str, Any] = {}
    for key, value in dict(row.items()).items():
        if isinstance(value, Decimal):
            safe[key] = format(value, "f")
        elif isinstance(value, float):
            # BigQuery FLOAT64 columns (e.g. conversion_rate) come back as
            # native Python floats; local mode serializes the same
            # conceptual field as a fixed-precision Decimal string, so
            # normalize here too for a consistent API contract.
            safe[key] = format(Decimal(str(value)).quantize(Decimal("0.0000000001")), "f")
        elif isinstance(value, (dt.datetime, dt.date)):
            safe[key] = value.isoformat()
        else:
            safe[key] = value
    assert_safe(safe)
    return safe


def list_known_runs(settings: Settings) -> list[CloudRunSummary]:
    """Lists the backend's own known-run allowlist, most recent first.

    This IS the allowlist: any run_id not present here is unknown to the
    dashboard and every other evidence endpoint rejects it.
    """
    config = _bigquery_config(settings)
    query = f"""
        SELECT run_id, scenario, synthetic_shop_id, metric_date,
               reconciliation_status, processed_at
        FROM `{config.metrics_table}`
        ORDER BY processed_at DESC
        LIMIT {_RUN_LIST_LIMIT}
    """
    try:
        client = _bigquery_client(settings)
        rows = [_row_to_safe_dict(row) for row in client.query(query).result()]
    except Exception as exc:  # noqa: BLE001 - never leak library internals to the API layer
        raise BigQueryEvidenceUnavailable("Could not list known runs from BigQuery.") from exc

    return [CloudRunSummary(**row) for row in rows]


def _known_run_ids(settings: Settings) -> set[str]:
    return {summary.run_id for summary in list_known_runs(settings)}


def get_run_metrics(run_id: str, settings: Settings) -> list[CloudMetricRow]:
    """Returns the sanitized demo_metrics row(s) for one allowlisted run_id.

    "Allowlisted" here means present in the backend's own known-run list
    (i.e. a browser-facing lookup). Trusted backend-internal callers that
    generated ``run_id`` themselves (the live-demo workflow) should use
    ``_fetch_run_metrics_rows`` directly instead -- see that function's
    docstring for why the allowlist gate does not apply there.
    """
    if run_id not in _known_run_ids(settings):
        raise UnknownRunId(run_id)
    return _fetch_run_metrics_rows(run_id, settings)


def _fetch_run_metrics_rows(run_id: str, settings: Settings) -> list[CloudMetricRow]:
    """Parameterized, bounded demo_metrics query -- no allowlist gate.

    Safe to call with any run_id the backend itself generated (e.g. a
    fresh live-demo run_id that has no demo_metrics row yet, and so would
    never appear in ``list_known_runs``/``_known_run_ids``). Never call
    this with a browser-supplied run_id directly -- use ``get_run_metrics``
    for that.
    """
    from google.cloud import bigquery

    config = _bigquery_config(settings)
    query = f"""
        SELECT run_id, scenario, synthetic_shop_id, metric_date, window_start, window_end,
               sessions_count, conversion_rate, order_count, average_order_value, revenue,
               registered_members, invalid_record_count, reconciliation_status, processed_at
        FROM `{config.metrics_table}`
        WHERE run_id = @run_id
        LIMIT {_METRICS_ROW_LIMIT}
    """
    job_config = bigquery.QueryJobConfig(
        query_parameters=[bigquery.ScalarQueryParameter("run_id", "STRING", run_id)]
    )
    try:
        client = _bigquery_client(settings)
        rows = [_row_to_safe_dict(row) for row in client.query(query, job_config=job_config).result()]
    except Exception as exc:  # noqa: BLE001
        raise BigQueryEvidenceUnavailable("Could not read demo_metrics evidence.") from exc

    return [CloudMetricRow(**row) for row in rows]


def get_run_timeline(run_id: str, settings: Settings) -> list[CloudTelemetryEvent]:
    """Returns the sanitized demo_run_events rows for one allowlisted run_id, in order.

    See ``get_run_metrics`` docstring for the allowlist-gate rationale.
    """
    if run_id not in _known_run_ids(settings):
        raise UnknownRunId(run_id)
    return _fetch_run_timeline_rows(run_id, settings)


def _fetch_run_timeline_rows(run_id: str, settings: Settings) -> list[CloudTelemetryEvent]:
    """Parameterized, bounded demo_run_events query -- no allowlist gate.

    See ``_fetch_run_metrics_rows`` docstring for when this is safe to
    call directly (trusted, backend-generated run_id only).
    """
    from google.cloud import bigquery

    config = _bigquery_config(settings)
    query = f"""
        SELECT run_id, scenario, synthetic_shop_id, metric_date, stage, event_type,
               count_delta, status, reason_code, event_time, sequence
        FROM `{config.run_events_table}`
        WHERE run_id = @run_id
        ORDER BY sequence
        LIMIT {_TIMELINE_ROW_LIMIT}
    """
    job_config = bigquery.QueryJobConfig(
        query_parameters=[bigquery.ScalarQueryParameter("run_id", "STRING", run_id)]
    )
    try:
        client = _bigquery_client(settings)
        rows = [_row_to_safe_dict(row) for row in client.query(query, job_config=job_config).result()]
    except Exception as exc:  # noqa: BLE001
        raise BigQueryEvidenceUnavailable("Could not read demo_run_events evidence.") from exc

    return [
        CloudTelemetryEvent(
            run_id=row["run_id"],
            scenario=row["scenario"],
            stage=row["stage"],
            event_type=row.get("event_type"),
            count_delta=row["count_delta"],
            status=row["status"],
            reason_code=row.get("reason_code"),
            event_time=row["event_time"],
            sequence=row["sequence"],
        )
        for row in rows
    ]


def get_run_pii_hash_evidence(run_id: str, settings: Settings) -> list[CloudPiiHashRow]:
    """Returns the sanitized demo_pii_hash_events rows for one allowlisted run_id.

    See ``get_run_metrics`` docstring for the allowlist-gate rationale.
    Raises ``PiiHashEvidenceNotConfigured`` if ``BQ_PII_HASH_TABLE`` is not
    set -- this evidence table is optional/opt-in (see
    ``infra/bigquery_schema.sql``), unlike demo_metrics/demo_run_events.
    """
    if run_id not in _known_run_ids(settings):
        raise UnknownRunId(run_id)
    return _fetch_run_pii_hash_rows(run_id, settings)


def _fetch_run_pii_hash_rows(run_id: str, settings: Settings) -> list[CloudPiiHashRow]:
    """Parameterized, bounded demo_pii_hash_events query -- no allowlist gate.

    See ``_fetch_run_metrics_rows`` docstring for when this is safe to call
    directly (trusted, backend-generated run_id only, e.g. the live demo).
    """
    if not settings.bq_pii_hash_table:
        raise PiiHashEvidenceNotConfigured()

    from google.cloud import bigquery

    table = f"{settings.gcp_project_id}.{settings.bq_dataset}.{settings.bq_pii_hash_table}"
    query = f"""
        SELECT run_id, scenario, synthetic_shop_id, metric_date, sequence,
               pii_kind, hash_algorithm, hash_value, hashed_at
        FROM `{table}`
        WHERE run_id = @run_id
        ORDER BY sequence
        LIMIT {_TIMELINE_ROW_LIMIT}
    """
    job_config = bigquery.QueryJobConfig(
        query_parameters=[bigquery.ScalarQueryParameter("run_id", "STRING", run_id)]
    )
    try:
        client = _bigquery_client(settings)
        rows = [_row_to_safe_dict(row) for row in client.query(query, job_config=job_config).result()]
    except Exception as exc:  # noqa: BLE001
        raise BigQueryEvidenceUnavailable("Could not read demo_pii_hash_events evidence.") from exc

    return [CloudPiiHashRow(**row) for row in rows]


# --- Read-only Dataflow API -------------------------------------------------


def _authorized_session():
    """Thin wrapper around the shared ADC session helper (kept so existing
    call sites/tests can patch ``app.dataflow_evidence_service._authorized_session``
    without needing to know about the shared module)."""
    from app.google_auth_client import CloudAccessError, get_authorized_session

    try:
        return get_authorized_session()
    except CloudAccessError as exc:
        raise ReadOnlyCloudAccessError(str(exc)) from exc


def _job_url(project: str, region: str, job_id: str, *, metrics: bool = False) -> str:
    base = f"https://dataflow.googleapis.com/v1b3/projects/{project}/locations/{region}/jobs/{job_id}"
    return f"{base}/metrics" if metrics else base


def _console_url(project: str, region: str, job_id: str) -> str:
    return f"https://console.cloud.google.com/dataflow/jobs/{region}/{job_id}?project={project}"


def get_dataflow_job_summary(entry: JobRegistryEntry, settings: Settings) -> DataflowJobSummary:
    """Fetches read-only job metadata for the one backend-approved job.

    ``entry`` must come from ``app.cloud_job_registry`` -- never from a
    browser-supplied job id.
    """
    session = _authorized_session()
    url = _job_url(settings.gcp_project_id, entry.region, entry.job_id)
    try:
        response = session.get(url, timeout=15)
        response.raise_for_status()
        raw = response.json()
    except Exception as exc:  # noqa: BLE001
        raise DataflowMetadataUnavailable("Could not fetch Dataflow job metadata.") from exc

    runner_state = str(raw.get("currentState", "")).replace("JOB_STATE_", "") or "UNKNOWN"
    job_id = entry.job_id
    short_id = job_id if len(job_id) <= 12 else f"{job_id[:12]}…"

    summary = {
        "job_name": raw.get("name", entry.job_name),
        "job_id_short": short_id,
        "region": entry.region,
        "job_type": str(raw.get("type", "")).replace("JOB_TYPE_", "") or "UNKNOWN",
        "runner_state": runner_state,
        "create_time": raw.get("createTime"),
        "current_state_time": raw.get("currentStateTime"),
        "requested_state": raw.get("requestedState"),
        "console_url": _console_url(settings.gcp_project_id, entry.region, job_id),
    }
    assert_safe(summary)
    return DataflowJobSummary(**summary)


def is_job_running(entry: JobRegistryEntry, settings: Settings) -> bool:
    """True only if the backend can confirm the linked job's state is RUNNING."""
    try:
        summary = get_dataflow_job_summary(entry, settings)
    except DataflowMetadataUnavailable:
        return False
    return summary.runner_state == "RUNNING"


def _extract_user_counter(metrics_json: dict[str, Any], name: str) -> Optional[int]:
    for metric in metrics_json.get("metrics", []):
        metric_name = metric.get("name", {})
        if metric_name.get("origin") != "user":
            continue
        if metric_name.get("name") != name:
            continue
        context = metric_name.get("context", {})
        namespace = context.get("namespace") or context.get("original_name", "")
        if METRICS_NAMESPACE in str(namespace) or not namespace:
            scalar = metric.get("scalar")
            if scalar is not None:
                return int(scalar)
    return None


def get_dataflow_job_metrics(entry: JobRegistryEntry, settings: Settings) -> DataflowMetricsResponse:
    """Fetches read-only custom Beam counters for the one approved job.

    Any expected counter not present in the real response is reported as
    NOT_AVAILABLE_FROM_DATAFLOW -- never fabricated.
    """
    session = _authorized_session()
    url = _job_url(settings.gcp_project_id, entry.region, entry.job_id, metrics=True)
    try:
        response = session.get(url, timeout=15)
        response.raise_for_status()
        raw = response.json()
    except Exception as exc:  # noqa: BLE001
        raise DataflowMetadataUnavailable("Could not fetch Dataflow job metrics.") from exc

    counters = []
    for name in EXPECTED_METRIC_NAMES:
        value = _extract_user_counter(raw, name)
        counters.append(
            DataflowCounterValue(
                name=name,
                value=value,
                status="ACTUAL_DATAFLOW_METRIC" if value is not None else NOT_AVAILABLE_FROM_DATAFLOW,
            )
        )
    return DataflowMetricsResponse(namespace=METRICS_NAMESPACE, counters=counters)


# --- Combined dashboard status -----------------------------------------------


def compute_status(settings: Settings) -> CloudEvidenceStatus:
    """Computes the single source of truth for the evidence banner.

    Precedence, matching the dashboard's state machine:
      1. CLOUD_NOT_CONFIGURED  -- required env vars incomplete.
      2. DATAFLOW_JOB_UNLINKED -- no entry in our own job registry.
      3. LIVE_MONITORING       -- linked job's real state is RUNNING.
      4. HISTORICAL_EVIDENCE   -- linked job exists but is in a terminal state.

    BigQuery evidence (known runs) is independent of job linkage and is
    always counted/shown when available, regardless of which mode wins.
    """
    now = dt.datetime.now(dt.timezone.utc).isoformat()
    disclaimer = (
        "This dashboard displays only synthetic, aggregate-safe pipeline "
        "evidence. No Cyberbiz, customer, merchant, order, or production "
        "data is connected."
    )

    try:
        known_run_count = len(list_known_runs(settings))
    except BigQueryEvidenceUnavailable:
        known_run_count = 0

    if not settings.cloud_configuration_complete:
        return CloudEvidenceStatus(
            dashboard_mode=DashboardMode.CLOUD_NOT_CONFIGURED,
            data_source="None -- cloud configuration is incomplete.",
            environment="Synthetic sandbox only",
            job_linkage_status=JobLinkageStatus.UNLINKED,
            linked_job_id=None,
            linked_job_id_short=None,
            known_run_count=known_run_count,
            last_backend_refresh=now,
            disclaimer=disclaimer,
        )

    approved_job = get_approved_job()
    if approved_job is None:
        return CloudEvidenceStatus(
            dashboard_mode=DashboardMode.DATAFLOW_JOB_UNLINKED,
            data_source="BigQuery sanitized run events (no linked Dataflow job)",
            environment="Synthetic sandbox only",
            job_linkage_status=JobLinkageStatus.UNLINKED,
            linked_job_id=None,
            linked_job_id_short=None,
            known_run_count=known_run_count,
            last_backend_refresh=now,
            disclaimer=disclaimer,
        )

    job_id = approved_job.job_id
    short_id = job_id if len(job_id) <= 12 else f"{job_id[:12]}…"
    running = is_job_running(approved_job, settings)
    mode = DashboardMode.LIVE_MONITORING if running else DashboardMode.HISTORICAL_EVIDENCE

    return CloudEvidenceStatus(
        dashboard_mode=mode,
        data_source="BigQuery sanitized run events + Dataflow job metadata",
        environment="Synthetic sandbox only",
        job_linkage_status=JobLinkageStatus.LINKED,
        linked_job_id=job_id,
        linked_job_id_short=short_id,
        known_run_count=known_run_count,
        last_backend_refresh=now,
        disclaimer=disclaimer,
    )
