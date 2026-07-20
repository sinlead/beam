"""Typed, safety-checked models for the Real Dataflow Evidence surface.

Every model here represents evidence read from BigQuery and/or the
read-only Dataflow API -- never a browser-timer simulation, never a
fabricated value. Fields that cannot be safely observed are represented
by explicit sentinel values (see ``UNAVAILABLE_*`` constants), never by
silently substituting zero or a guessed number.
"""
from __future__ import annotations

from enum import Enum
from typing import Optional

from pydantic import BaseModel


class DashboardMode(str, Enum):
    HISTORICAL_EVIDENCE = "HISTORICAL_EVIDENCE"
    LIVE_MONITORING = "LIVE_MONITORING"
    CLOUD_NOT_CONFIGURED = "CLOUD_NOT_CONFIGURED"
    DATAFLOW_JOB_UNLINKED = "DATAFLOW_JOB_UNLINKED"


class JobLinkageStatus(str, Enum):
    LINKED = "LINKED"
    UNLINKED = "UNLINKED"


class ErrorCategory(str, Enum):
    CLOUD_EVIDENCE_NOT_CONFIGURED = "CLOUD_EVIDENCE_NOT_CONFIGURED"
    DATAFLOW_JOB_UNLINKED = "DATAFLOW_JOB_UNLINKED"
    DATAFLOW_METRICS_UNAVAILABLE = "DATAFLOW_METRICS_UNAVAILABLE"
    BIGQUERY_EVIDENCE_UNAVAILABLE = "BIGQUERY_EVIDENCE_UNAVAILABLE"
    NO_RUNS_FOUND = "NO_RUNS_FOUND"
    READ_ONLY_CLOUD_ACCESS_DENIED = "READ_ONLY_CLOUD_ACCESS_DENIED"
    UNKNOWN_RUN_ID = "UNKNOWN_RUN_ID"
    PII_HASH_EVIDENCE_NOT_CONFIGURED = "PII_HASH_EVIDENCE_NOT_CONFIGURED"


#: Sentinel used whenever a Dataflow custom counter was not returned by
#: the API -- never replaced by 0 or any guessed value.
NOT_AVAILABLE_FROM_DATAFLOW = "NOT_AVAILABLE_FROM_DATAFLOW"


class CloudEvidenceStatus(BaseModel):
    dashboard_mode: DashboardMode
    data_source: str
    environment: str
    job_linkage_status: JobLinkageStatus
    # Full id: not secret, needed so the browser can address the
    # /jobs/{approved_job_id}/... endpoints. The backend always validates
    # it by exact equality against its own registry before ever using it
    # in an outbound Dataflow API call -- it is never trusted as-is.
    linked_job_id: Optional[str]
    linked_job_id_short: Optional[str]
    known_run_count: int
    last_backend_refresh: str
    disclaimer: str


class CloudRunSummary(BaseModel):
    run_id: str
    scenario: str
    synthetic_shop_id: int
    metric_date: str
    reconciliation_status: str
    processed_at: str


class CloudMetricRow(BaseModel):
    run_id: str
    scenario: str
    synthetic_shop_id: int
    metric_date: str
    window_start: str
    window_end: str
    sessions_count: int
    conversion_rate: str
    order_count: int
    average_order_value: str
    revenue: str
    registered_members: int
    invalid_record_count: int
    reconciliation_status: str
    processed_at: str


class CloudTelemetryEvent(BaseModel):
    run_id: str
    scenario: str
    stage: str
    event_type: Optional[str]
    count_delta: int
    status: str
    reason_code: Optional[str]
    event_time: str
    sequence: int


class CloudExplanationEntry(BaseModel):
    elapsed_seconds: float
    stage: str
    headline: str
    what_happened: str
    why_it_matters: str
    concept: str
    status: str


class CloudTimelineResponse(BaseModel):
    events: list[CloudTelemetryEvent]
    explanation: list[CloudExplanationEntry]


class DataflowJobSummary(BaseModel):
    job_name: str
    job_id_short: str
    region: str
    job_type: str
    runner_state: str
    create_time: Optional[str]
    current_state_time: Optional[str]
    requested_state: Optional[str]
    console_url: str


class DataflowCounterValue(BaseModel):
    name: str
    value: Optional[int]
    status: str  # "ACTUAL_DATAFLOW_METRIC" | NOT_AVAILABLE_FROM_DATAFLOW


class DataflowMetricsResponse(BaseModel):
    namespace: str
    counters: list[DataflowCounterValue]


class CloudEvidenceError(BaseModel):
    category: ErrorCategory
    message: str


class CloudPiiHashRow(BaseModel):
    """One real, BigQuery-confirmed row from the PII encryption-in-flight
    demo's optional cloud table. Hash only -- see pipeline.pii_hash_demo."""

    run_id: str
    scenario: str
    synthetic_shop_id: int
    metric_date: str
    sequence: int
    pii_kind: str
    hash_algorithm: str
    hash_value: str
    hashed_at: str
