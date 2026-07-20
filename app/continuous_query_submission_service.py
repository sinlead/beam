"""Backend service wrapping the real, gated BigQuery Continuous Query
submission capability.

Uses the BigQuery REST API directly through an ADC-authenticated HTTP
session (same ``app.google_auth_client`` helper
``app.dataflow_stop_service``/``app.dataflow_evidence_service`` already
use) rather than the ``google-cloud-bigquery`` client library's typed
``QueryJobConfig``, since continuous queries are new enough that the
installed client library version may not yet expose a typed
``continuous`` field -- the REST API itself supports it today (verified
against a real submission during development of this feature).

Only ever called from ``app.continuous_query_service``, and only after
``shared.safety.assert_cloud_gates_open`` has already passed.
"""
from __future__ import annotations

import secrets
import time
from typing import Optional

from app.google_auth_client import CloudAccessError, get_authorized_session
from app.settings import Settings

_JOBS_URL = "https://bigquery.googleapis.com/bigquery/v2/projects/{project}/jobs"
_JOB_URL = "https://bigquery.googleapis.com/bigquery/v2/projects/{project}/jobs/{job_id}"
_CANCEL_URL = _JOB_URL + "/cancel"

#: Real, validated safety margin for APPENDS()'s start_timestamp: passing
#: CURRENT_TIMESTAMP() with no margin races the job's actual start time and
#: fails with "Invalid timestamp bounds" (confirmed against a real
#: submission) -- 2 minutes of headroom comfortably avoids that race for
#: this feature's near-instant job startup.
_APPENDS_START_MARGIN_MINUTES = 2


class ContinuousQuerySubmissionUnavailable(RuntimeError):
    """Raised when a continuous query cannot be submitted, polled, or
    cancelled safely."""


def build_continuous_query_job_id() -> str:
    timestamp = time.strftime("%Y%m%dt%H%M%Sz", time.gmtime())
    suffix = secrets.token_hex(4)
    return f"sandbox-continuous-query-{timestamp}-{suffix}"


def _build_sql(*, project: str, dataset: str, raw_table: str, results_table: str) -> str:
    return (
        f"INSERT INTO `{project}.{dataset}.{results_table}` "
        "(run_id, pii_kind, hash_algorithm, hash_value, message_index, message_count, encrypted_at) "
        "SELECT run_id, pii_kind, 'sha256', TO_HEX(SHA256(source_value)), "
        "message_index, message_count, CURRENT_TIMESTAMP() "
        f"FROM APPENDS(TABLE `{project}.{dataset}.{raw_table}`, "
        f"TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL {_APPENDS_START_MARGIN_MINUTES} MINUTE))"
    )


def submit_continuous_query(*, settings: Settings) -> dict[str, str]:
    """Submits exactly one real BigQuery Continuous Query job. Returns
    ``{"job_id": ..., "sql": ...}``. Requires the project to already have a
    real CONTINUOUS reservation assignment (provisioned manually -- see
    docs/continuous_query_demo_runbook.md -- never created by this code).
    """
    project = settings.gcp_project_id
    dataset = settings.bq_dataset
    raw_table = settings.bq_continuous_query_raw_table
    results_table = settings.bq_continuous_query_results_table
    job_id = build_continuous_query_job_id()
    sql = _build_sql(project=project, dataset=dataset, raw_table=raw_table, results_table=results_table)

    body = {
        "jobReference": {"projectId": project, "jobId": job_id, "location": settings.gcp_region},
        "configuration": {
            "query": {
                "query": sql,
                "useLegacySql": False,
                "continuous": True,
            }
        },
    }

    try:
        session = get_authorized_session()
    except CloudAccessError as exc:
        raise ContinuousQuerySubmissionUnavailable("Could not authenticate for cloud access.") from exc

    try:
        response = session.post(_JOBS_URL.format(project=project), json=body, timeout=30)
        response.raise_for_status()
    except Exception as exc:  # noqa: BLE001 - never leak library internals to the API layer
        raise ContinuousQuerySubmissionUnavailable("Could not submit the continuous query job.") from exc

    return {"job_id": job_id, "sql": sql}


def get_continuous_query_job_state(job_id: str, settings: Settings) -> Optional[dict]:
    """Read-only GET of the real job's current state. Returns a dict with
    ``state`` (PENDING/RUNNING/DONE), ``error_message`` (None unless
    failed), and ``total_slot_ms`` (None until reported) -- or None if the
    job can't be reached at all."""
    try:
        session = get_authorized_session()
    except CloudAccessError:
        return None
    url = _JOB_URL.format(project=settings.gcp_project_id, job_id=job_id)
    try:
        response = session.get(url, params={"location": settings.gcp_region}, timeout=15)
        response.raise_for_status()
        raw = response.json()
    except Exception:  # noqa: BLE001
        return None

    status = raw.get("status", {})
    statistics = raw.get("statistics", {})
    error_result = status.get("errorResult")
    total_slot_ms = statistics.get("totalSlotMs")
    return {
        "state": status.get("state"),
        "error_message": error_result.get("message") if error_result else None,
        "total_slot_ms": int(total_slot_ms) if total_slot_ms is not None else None,
    }


def cancel_continuous_query(job_id: str, settings: Settings) -> None:
    """Requests cancellation of exactly one job id. Cancellation is
    asynchronous -- callers must poll get_continuous_query_job_state for a
    terminal state afterward, same convention as
    app.dataflow_stop_service.request_job_cancellation."""
    try:
        session = get_authorized_session()
    except CloudAccessError as exc:
        raise ContinuousQuerySubmissionUnavailable("Could not authenticate for cloud access.") from exc
    url = _CANCEL_URL.format(project=settings.gcp_project_id, job_id=job_id)
    try:
        response = session.post(url, params={"location": settings.gcp_region}, timeout=15)
        response.raise_for_status()
    except Exception as exc:  # noqa: BLE001
        raise ContinuousQuerySubmissionUnavailable(
            "Could not request continuous query cancellation."
        ) from exc
