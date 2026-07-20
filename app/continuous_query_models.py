"""Typed models for the Continuous Query demo control plane.

Structural mirror of app/language_benchmark_models.py, but this feature is
deliberately the OPPOSITE safety pattern from every other cloud feature in
this sandbox: a real mock value is written to a real BigQuery table BEFORE
being hashed, to demonstrate why a BigQuery Continuous Query cannot
encrypt-in-flight the way the Beam/Dataflow pipelines elsewhere in this app
do (see pipeline/pii_hash_demo.py for the pattern this contrasts with).
"""
from __future__ import annotations

from enum import Enum
from typing import Optional

from pydantic import BaseModel


class ContinuousQueryState(str, Enum):
    DISARMED = "DISARMED"
    ARMED = "ARMED"
    STARTING_QUERY = "STARTING_QUERY"
    WAITING_FOR_QUERY_ACTIVE = "WAITING_FOR_QUERY_ACTIVE"
    WRITING_RAW_ROW = "WRITING_RAW_ROW"
    WAITING_FOR_HASHED_ROW = "WAITING_FOR_HASHED_ROW"
    RESULT_AVAILABLE = "RESULT_AVAILABLE"
    STOPPING_QUERY = "STOPPING_QUERY"
    QUERY_STOPPED = "QUERY_STOPPED"
    FAILED_SAFE = "FAILED_SAFE"


#: States that mean "a continuous-query demo session is currently occupying
#: the single active slot" -- used to refuse a second concurrent start.
ACTIVE_STATES = frozenset(
    {
        ContinuousQueryState.STARTING_QUERY,
        ContinuousQueryState.WAITING_FOR_QUERY_ACTIVE,
        ContinuousQueryState.WRITING_RAW_ROW,
        ContinuousQueryState.WAITING_FOR_HASHED_ROW,
        ContinuousQueryState.RESULT_AVAILABLE,
        ContinuousQueryState.STOPPING_QUERY,
    }
)

TERMINAL_STATES = frozenset(
    {ContinuousQueryState.QUERY_STOPPED, ContinuousQueryState.FAILED_SAFE}
)


class ContinuousQueryErrorCategory(str, Enum):
    CONTINUOUS_QUERY_NOT_ARMED = "CONTINUOUS_QUERY_NOT_ARMED"
    CONTINUOUS_QUERY_ALREADY_ACTIVE = "CONTINUOUS_QUERY_ALREADY_ACTIVE"
    CONTINUOUS_QUERY_NOT_STARTED = "CONTINUOUS_QUERY_NOT_STARTED"
    CLOUD_SUBMISSION_UNAVAILABLE = "CLOUD_SUBMISSION_UNAVAILABLE"
    CLOUD_EVIDENCE_UNAVAILABLE = "CLOUD_EVIDENCE_UNAVAILABLE"


class ContinuousQueryStatus(BaseModel):
    armed: bool
    lifecycle_state: ContinuousQueryState
    active: bool
    run_id: Optional[str]
    job_id_short: Optional[str]
    job_state: Optional[str]
    started_at: Optional[str]
    watchdog_deadline: Optional[str]
    remaining_seconds: Optional[int]
    last_confirmed_evidence_at: Optional[str]
    message: str


class ContinuousQueryErrorResponse(BaseModel):
    category: ContinuousQueryErrorCategory
    message: str


class ContinuousQueryResultRow(BaseModel):
    """One real, BigQuery-confirmed pair -- the raw mock value as it landed
    (deliberately shown, not hidden -- that landing is the whole point of
    this demo) and the hash the continuous query computed from it, once
    both are available."""

    run_id: str
    pii_kind: str
    source_value: Optional[str] = None
    message_index: Optional[int] = None
    message_count: Optional[int] = None
    landed_at: Optional[str] = None
    hash_algorithm: Optional[str] = None
    hash_value: Optional[str] = None
    encrypted_at: Optional[str] = None


class ContinuousQueryDataPoint(BaseModel):
    """This run's real, measured data point -- elapsed time (directly
    comparable to the Beam/Dataflow legs' wall-clock numbers) plus
    BigQuery's own native resource unit (slot-milliseconds), which is NOT
    directly convertible to Dataflow's vCPU/memory figures -- shown
    side by side, never falsely equated."""

    run_id: str
    message_count: int
    elapsed_to_result_ms: Optional[int]
    total_slot_ms: Optional[int]
    job_state: Optional[str]
    console_url: Optional[str]
    processed_at: str


class LanguageComparisonPoint(BaseModel):
    """A read-only reuse of one existing Language Benchmark data point
    (see app.language_benchmark_evidence_service), shown here purely for
    side-by-side comparison -- never recomputed or re-run by this module."""

    language: str
    message_count: int
    elapsed_to_result_ms: Optional[int]
    vcpu_count: Optional[int]
    memory_gb: Optional[float]


class ContinuousQueryResultsResponse(BaseModel):
    rows: list[ContinuousQueryResultRow]
    data_point: Optional[ContinuousQueryDataPoint]
    language_comparison: list[LanguageComparisonPoint]
    disclaimer: str
