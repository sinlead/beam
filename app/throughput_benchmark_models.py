"""Typed models for the Throughput Benchmark control plane.

Structural mirror of app/live_demo_models.py, kept as a fully separate,
parallel set of types (not shared/subclassed) so a future change to the
live-demo lifecycle can never accidentally reshape this one, and vice
versa. Every value here must be traceable to a backend-confirmed fact (a
real Dataflow API response, a real BigQuery row, or the backend's own
local registry) -- never a browser timer, never a guess.
"""
from __future__ import annotations

from enum import Enum
from typing import Optional

from pydantic import BaseModel

from app.cloud_evidence_models import DataflowJobSummary, DataflowMetricsResponse


class ThroughputBenchmarkState(str, Enum):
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


#: States that mean "a benchmark session is currently occupying the single
#: active slot" -- used to refuse a second concurrent start. RESULT_AVAILABLE
#: is included: the underlying streaming job is still running (and still
#: billing) even after its result rows have all arrived, until the user (or
#: the watchdog) stops it.
ACTIVE_STATES = frozenset(
    {
        ThroughputBenchmarkState.SUBMITTING_DATAFLOW_JOB,
        ThroughputBenchmarkState.WAITING_FOR_RUNNER,
        ThroughputBenchmarkState.RUNNER_RUNNING,
        ThroughputBenchmarkState.PUBLISHING_BENCHMARK_MESSAGES,
        ThroughputBenchmarkState.WAITING_FOR_CLOUD_EVIDENCE,
        ThroughputBenchmarkState.RESULT_AVAILABLE,
        ThroughputBenchmarkState.STOPPING_RUNNER,
    }
)

#: Terminal states -- a new benchmark run may be started once the session
#: reaches one of these.
TERMINAL_STATES = frozenset(
    {ThroughputBenchmarkState.RUNNER_STOPPED, ThroughputBenchmarkState.FAILED_SAFE}
)


class ThroughputBenchmarkErrorCategory(str, Enum):
    THROUGHPUT_BENCHMARK_NOT_ARMED = "THROUGHPUT_BENCHMARK_NOT_ARMED"
    THROUGHPUT_BENCHMARK_ALREADY_ACTIVE = "THROUGHPUT_BENCHMARK_ALREADY_ACTIVE"
    DATAFLOW_JOB_ALREADY_RUNNING = "DATAFLOW_JOB_ALREADY_RUNNING"
    THROUGHPUT_BENCHMARK_NOT_STARTED = "THROUGHPUT_BENCHMARK_NOT_STARTED"
    INVALID_SIZE_TIER = "INVALID_SIZE_TIER"
    CLOUD_SUBMISSION_UNAVAILABLE = "CLOUD_SUBMISSION_UNAVAILABLE"
    CLOUD_EVIDENCE_UNAVAILABLE = "CLOUD_EVIDENCE_UNAVAILABLE"


class StartThroughputBenchmarkRequest(BaseModel):
    """The ONLY fields a browser may ever submit to start a benchmark run.

    ``auto_stop``: when true, the backend automatically requests
    cancellation the moment every published message's row is confirmed in
    BigQuery, instead of waiting for a manual Stop click or the watchdog
    timeout -- the "Run Full Benchmark" one-click flow.
    """

    size_tier: str
    auto_stop: bool = False

    model_config = {"extra": "forbid"}


class ThroughputBenchmarkStatus(BaseModel):
    armed: bool
    lifecycle_state: ThroughputBenchmarkState
    active: bool
    run_id: Optional[str]
    size_tier: Optional[str]
    auto_stop: bool
    job_id_short: Optional[str]
    runner_state: Optional[str]
    # Set once, permanently, the first time the runner is confirmed
    # RUNNING -- stays true even after runner_state later moves to a
    # terminal value (e.g. CANCELLED), so the step-flow UI can honestly
    # show "reached RUNNING" vs. "never reached RUNNING before stopping".
    runner_reached_running: bool
    published_message_count: Optional[int]
    started_at: Optional[str]
    watchdog_deadline: Optional[str]
    remaining_seconds: Optional[int]
    last_confirmed_evidence_at: Optional[str]
    message: str


class ThroughputBenchmarkErrorResponse(BaseModel):
    category: ThroughputBenchmarkErrorCategory
    message: str


class ThroughputBenchmarkStageCounters(BaseModel):
    """Real, live Beam counters straight off the running job -- how many
    messages ``ValidateBenchmarkPayload``/``EncryptBenchmarkPayload`` have
    each processed so far. The backing signal for the dashboard's
    step-by-step data-flow display. None per field until that counter has
    been reported at least once -- never a fabricated zero."""

    messages_valid: Optional[int] = None
    messages_invalid: Optional[int] = None
    messages_encrypted: Optional[int] = None


class ThroughputBenchmarkRunnerResponse(BaseModel):
    summary: Optional[DataflowJobSummary] = None
    metrics: Optional[DataflowMetricsResponse] = None
    stage_counters: Optional[ThroughputBenchmarkStageCounters] = None
    # A live, real re-query of demo_throughput_benchmark_results for this
    # session's run_id -- the actual "verify it landed in BigQuery" step,
    # re-run on every poll while the session is active.
    rows_confirmed_in_bigquery: Optional[int] = None
    expected_row_count: Optional[int] = None


class ThroughputBenchmarkRow(BaseModel):
    """One real, BigQuery-confirmed row -- one per benchmark message."""

    run_id: str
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


class ThroughputBenchmarkDataPoint(BaseModel):
    """One aggregated, presentation-ready data point for a single size
    tier's most recent run -- computed at read time from real BigQuery
    rows plus a real read-only Dataflow API call. Fields that cannot be
    safely observed (e.g. an unmapped machine type, or unset pricing rate
    constants) are ``None``, never a fabricated number."""

    run_id: str
    size_tier: str
    message_count: int
    avg_end_to_end_latency_ms: float
    throughput_messages_per_second: Optional[float]
    throughput_bytes_per_second: Optional[float]
    # Wall-clock milliseconds from the moment Start was pressed to the
    # first moment BigQuery confirmed every row had landed (for an
    # auto-stop run, this is also the first moment the runner state moves
    # to STOPPING). None if this run predates the timing feature.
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


class ThroughputBenchmarkResultsResponse(BaseModel):
    data_points: list[ThroughputBenchmarkDataPoint]
    disclaimer: str


# --- Sweep: run every size tier sequentially, one button ---------------------


class ThroughputBenchmarkSweepState(str, Enum):
    IDLE = "IDLE"
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    STOPPED = "STOPPED"
    FAILED = "FAILED"


class ThroughputBenchmarkSweepErrorCategory(str, Enum):
    SWEEP_NOT_ARMED = "SWEEP_NOT_ARMED"
    SWEEP_ALREADY_ACTIVE = "SWEEP_ALREADY_ACTIVE"
    BENCHMARK_ALREADY_ACTIVE = "BENCHMARK_ALREADY_ACTIVE"
    SWEEP_NOT_STARTED = "SWEEP_NOT_STARTED"


class ThroughputBenchmarkSweepStatus(BaseModel):
    state: ThroughputBenchmarkSweepState
    active: bool
    size_tiers: list[str]
    current_index: Optional[int]
    current_size_tier: Optional[str]
    completed_size_tiers: list[str]
    started_at: Optional[str]
    message: str


class ThroughputBenchmarkSweepErrorResponse(BaseModel):
    category: ThroughputBenchmarkSweepErrorCategory
    message: str
