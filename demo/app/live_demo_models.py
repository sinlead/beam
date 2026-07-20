"""Typed models for the Live Dataflow Demo control plane.

Every value here must be traceable to a backend-confirmed fact (a real
Dataflow API response, a real BigQuery row, or the backend's own local
registry) -- never a browser timer, never a guess.
"""
from __future__ import annotations

from enum import Enum
from typing import Optional

from pydantic import BaseModel

from demo.app.cloud_evidence_models import DataflowJobSummary, DataflowMetricsResponse


class LiveDemoState(str, Enum):
    """The 12-state lifecycle of one live Dataflow demo session."""

    DISARMED = "DISARMED"
    ARMED = "ARMED"
    SUBMITTING_DATAFLOW_JOB = "SUBMITTING_DATAFLOW_JOB"
    WAITING_FOR_RUNNER = "WAITING_FOR_RUNNER"
    RUNNER_RUNNING = "RUNNER_RUNNING"
    PUBLISHING_SYNTHETIC_EVENTS = "PUBLISHING_SYNTHETIC_EVENTS"
    WAITING_FOR_CLOUD_EVIDENCE = "WAITING_FOR_CLOUD_EVIDENCE"
    LIVE_EVIDENCE_RECEIVED = "LIVE_EVIDENCE_RECEIVED"
    BUSINESS_OUTCOME_AVAILABLE = "BUSINESS_OUTCOME_AVAILABLE"
    STOPPING_RUNNER = "STOPPING_RUNNER"
    RUNNER_STOPPED = "RUNNER_STOPPED"
    FAILED_SAFE = "FAILED_SAFE"


#: States that mean "a live-demo session is currently occupying the single
#: active slot" -- used to refuse a second concurrent start.
ACTIVE_STATES = frozenset(
    {
        LiveDemoState.SUBMITTING_DATAFLOW_JOB,
        LiveDemoState.WAITING_FOR_RUNNER,
        LiveDemoState.RUNNER_RUNNING,
        LiveDemoState.PUBLISHING_SYNTHETIC_EVENTS,
        LiveDemoState.WAITING_FOR_CLOUD_EVIDENCE,
        LiveDemoState.LIVE_EVIDENCE_RECEIVED,
        LiveDemoState.BUSINESS_OUTCOME_AVAILABLE,
        LiveDemoState.STOPPING_RUNNER,
    }
)

#: Terminal states -- a new demo may be started once the session reaches one of these.
TERMINAL_STATES = frozenset({LiveDemoState.RUNNER_STOPPED, LiveDemoState.FAILED_SAFE})


class LiveDemoErrorCategory(str, Enum):
    """Reason category for a LiveDemoErrorResponse."""

    LIVE_DEMO_NOT_ARMED = "LIVE_DEMO_NOT_ARMED"
    LIVE_DEMO_ALREADY_ACTIVE = "LIVE_DEMO_ALREADY_ACTIVE"
    DATAFLOW_JOB_ALREADY_RUNNING = "DATAFLOW_JOB_ALREADY_RUNNING"
    LIVE_DEMO_NOT_STARTED = "LIVE_DEMO_NOT_STARTED"
    INVALID_SCENARIO = "INVALID_SCENARIO"
    CLOUD_SUBMISSION_UNAVAILABLE = "CLOUD_SUBMISSION_UNAVAILABLE"
    CLOUD_EVIDENCE_UNAVAILABLE = "CLOUD_EVIDENCE_UNAVAILABLE"


class StartLiveDemoRequest(BaseModel):
    """The ONLY field a browser may ever submit to start a live demo.

    ``scenario`` is deliberately typed as a plain string (not
    ``ScenarioName``) so the endpoint can validate it manually and return
    the project's own ``INVALID_SCENARIO`` error category on a bad value,
    instead of FastAPI's generic enum-validation error shape.
    """

    scenario: str

    model_config = {"extra": "forbid"}


class LiveDemoStatus(BaseModel):
    """Current sanitized status of the live-demo control plane."""

    armed: bool
    lifecycle_state: LiveDemoState
    active: bool
    run_id: Optional[str]
    scenario: Optional[str]
    job_id_short: Optional[str]
    runner_state: Optional[str]
    published_event_count: Optional[int]
    business_outcome: Optional[str]
    started_at: Optional[str]
    watchdog_deadline: Optional[str]
    remaining_seconds: Optional[int]
    last_confirmed_evidence_at: Optional[str]
    message: str


class LiveDemoErrorResponse(BaseModel):
    """Sanitized error payload returned by a live-demo control endpoint."""

    category: LiveDemoErrorCategory
    message: str


class LiveDemoRunnerResponse(BaseModel):
    """Real Dataflow job summary and metrics for the active live-demo session, if any."""

    summary: Optional[DataflowJobSummary] = None
    metrics: Optional[DataflowMetricsResponse] = None
