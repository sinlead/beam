"""Typed models for the Language Benchmark control plane.

Structural mirror of app/throughput_benchmark_models.py, parameterized by
``language`` instead of ``size_tier``: exactly one language-benchmark
session may be active at a time (across all three languages -- this is a
deliberate "sequential only" design, not a per-language slot), so only one
real, billable Dataflow job is ever running for this feature at once.
"""
from __future__ import annotations

from enum import Enum
from typing import Optional

from pydantic import BaseModel

from app.cloud_evidence_models import DataflowJobSummary, DataflowMetricsResponse


class Language(str, Enum):
    PYTHON = "PYTHON"
    JAVA = "JAVA"
    GO = "GO"


class LanguageBenchmarkState(str, Enum):
    DISARMED = "DISARMED"
    ARMED = "ARMED"
    SUBMITTING_DATAFLOW_JOB = "SUBMITTING_DATAFLOW_JOB"
    WAITING_FOR_RUNNER = "WAITING_FOR_RUNNER"
    RUNNER_RUNNING = "RUNNER_RUNNING"
    PUBLISHING_BENCHMARK_MESSAGES = "PUBLISHING_BENCHMARK_MESSAGES"
    WAITING_FOR_CLOUD_EVIDENCE = "WAITING_FOR_CLOUD_EVIDENCE"
    RESULT_AVAILABLE = "RESULT_AVAILABLE"
    STOPPING_RUNNER = "STOPPING_RUNNER"
    RUNNER_STOPPED = "RUNNER_STOPPED"
    FAILED_SAFE = "FAILED_SAFE"


#: States that mean "a language-benchmark session is currently occupying the
#: single active slot" -- used to refuse a second concurrent start,
#: regardless of which language button was clicked.
ACTIVE_STATES = frozenset(
    {
        LanguageBenchmarkState.SUBMITTING_DATAFLOW_JOB,
        LanguageBenchmarkState.WAITING_FOR_RUNNER,
        LanguageBenchmarkState.RUNNER_RUNNING,
        LanguageBenchmarkState.PUBLISHING_BENCHMARK_MESSAGES,
        LanguageBenchmarkState.WAITING_FOR_CLOUD_EVIDENCE,
        LanguageBenchmarkState.RESULT_AVAILABLE,
        LanguageBenchmarkState.STOPPING_RUNNER,
    }
)

TERMINAL_STATES = frozenset(
    {LanguageBenchmarkState.RUNNER_STOPPED, LanguageBenchmarkState.FAILED_SAFE}
)


class LanguageBenchmarkErrorCategory(str, Enum):
    LANGUAGE_BENCHMARK_NOT_ARMED = "LANGUAGE_BENCHMARK_NOT_ARMED"
    LANGUAGE_BENCHMARK_ALREADY_ACTIVE = "LANGUAGE_BENCHMARK_ALREADY_ACTIVE"
    DATAFLOW_JOB_ALREADY_RUNNING = "DATAFLOW_JOB_ALREADY_RUNNING"
    LANGUAGE_BENCHMARK_NOT_STARTED = "LANGUAGE_BENCHMARK_NOT_STARTED"
    INVALID_LANGUAGE = "INVALID_LANGUAGE"
    CLOUD_SUBMISSION_UNAVAILABLE = "CLOUD_SUBMISSION_UNAVAILABLE"
    CLOUD_EVIDENCE_UNAVAILABLE = "CLOUD_EVIDENCE_UNAVAILABLE"


class StartLanguageBenchmarkRequest(BaseModel):
    """The ONLY field a browser may ever submit to start a language-benchmark run."""

    language: Language

    model_config = {"extra": "forbid"}


class LanguageBenchmarkStatus(BaseModel):
    armed: bool
    lifecycle_state: LanguageBenchmarkState
    active: bool
    run_id: Optional[str]
    language: Optional[Language]
    job_id_short: Optional[str]
    runner_state: Optional[str]
    runner_reached_running: bool
    published_message_count: Optional[int]
    started_at: Optional[str]
    watchdog_deadline: Optional[str]
    remaining_seconds: Optional[int]
    last_confirmed_evidence_at: Optional[str]
    message: str


class LanguageBenchmarkErrorResponse(BaseModel):
    category: LanguageBenchmarkErrorCategory
    message: str


class LanguageBenchmarkStageCounters(BaseModel):
    """Real, live Beam counters straight off the running job -- how many
    messages the Validate/Encrypt stage has each processed so far. None per
    field until that counter has been reported at least once."""

    messages_valid: Optional[int] = None
    messages_invalid: Optional[int] = None
    messages_encrypted: Optional[int] = None


class LanguageBenchmarkRunnerResponse(BaseModel):
    summary: Optional[DataflowJobSummary] = None
    metrics: Optional[DataflowMetricsResponse] = None
    stage_counters: Optional[LanguageBenchmarkStageCounters] = None
    rows_confirmed_in_bigquery: Optional[int] = None
    expected_row_count: Optional[int] = None


class LanguageBenchmarkRow(BaseModel):
    """One real, BigQuery-confirmed row -- one per benchmark message."""

    run_id: str
    language: str
    size_tier: str
    message_size_bytes: int
    message_index: int
    message_count: int
    hash_algorithm: str
    hash_value: str
    window_start: str
    window_end: str
    end_to_end_latency_ms: int
    worker_count: int
    estimated_cost_usd: Optional[float]
    run_date: str
    processed_at: str


class LanguageBenchmarkDataPoint(BaseModel):
    """One aggregated, presentation-ready data point for a single
    language's most recent run -- computed at read time from real BigQuery
    rows plus a real read-only Dataflow API call."""

    run_id: str
    language: str
    message_count: int
    avg_end_to_end_latency_ms: float
    throughput_messages_per_second: Optional[float]
    throughput_bytes_per_second: Optional[float]
    elapsed_to_result_ms: Optional[int]
    worker_count: int
    vcpu_count: Optional[int]
    memory_gb: Optional[float]
    machine_type: Optional[str]
    estimated_cost_usd: Optional[float]
    job_id_short: Optional[str]
    console_url: Optional[str]
    runner_state: Optional[str]
    processed_at: str


class LanguageBenchmarkResultsResponse(BaseModel):
    data_points: list[LanguageBenchmarkDataPoint]
    disclaimer: str
