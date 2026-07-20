"""FastAPI dashboard + scenario publisher backend.

Serves a small, dependency-free static dashboard (vanilla HTML/CSS/JS,
no CDN, no external fonts/images) and a handful of sanitized JSON
endpoints. The browser never talks to Pub/Sub, BigQuery, or Dataflow
directly -- only to this backend.
"""
from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from demo.app import dataflow_evidence_service as evidence_service
from demo.app import live_demo_registry, live_demo_service
from demo.app import local_run_store, scenario_service
from demo.app.api_models import (
    CloudModeStatus,
    ExplanationEntry,
    MetricRow,
    RunCreateRequest,
    RunSummary,
    ScenarioDescriptor,
    TelemetryEvent,
)
from demo.app.cloud_evidence_models import (
    CloudEvidenceStatus,
    CloudExplanationEntry,
    CloudMetricRow,
    CloudRunSummary,
    CloudTimelineResponse,
    DataflowJobSummary,
    DataflowMetricsResponse,
    ErrorCategory,
)
from demo.app.cloud_job_registry import get_approved_job
from demo.app.explanation_service import build_explanation_rail
from demo.app.live_demo_models import (
    LiveDemoErrorCategory,
    LiveDemoRunnerResponse,
    LiveDemoStatus,
    StartLiveDemoRequest,
)
from demo.app.settings import get_settings
from demo.shared.scenario_models import RunMode, ScenarioName
from demo.shared.safety import assert_safe

_ERROR_CATEGORY_STATUS: dict[ErrorCategory, int] = {
    ErrorCategory.CLOUD_EVIDENCE_NOT_CONFIGURED: 409,
    ErrorCategory.DATAFLOW_JOB_UNLINKED: 404,
    ErrorCategory.DATAFLOW_METRICS_UNAVAILABLE: 503,
    ErrorCategory.BIGQUERY_EVIDENCE_UNAVAILABLE: 503,
    ErrorCategory.NO_RUNS_FOUND: 404,
    ErrorCategory.READ_ONLY_CLOUD_ACCESS_DENIED: 503,
}

_LIVE_DEMO_ERROR_STATUS: dict[LiveDemoErrorCategory, int] = {
    LiveDemoErrorCategory.LIVE_DEMO_NOT_ARMED: 409,
    LiveDemoErrorCategory.LIVE_DEMO_ALREADY_ACTIVE: 409,
    LiveDemoErrorCategory.DATAFLOW_JOB_ALREADY_RUNNING: 409,
    LiveDemoErrorCategory.LIVE_DEMO_NOT_STARTED: 409,
    LiveDemoErrorCategory.INVALID_SCENARIO: 422,
    LiveDemoErrorCategory.CLOUD_SUBMISSION_UNAVAILABLE: 503,
    LiveDemoErrorCategory.CLOUD_EVIDENCE_UNAVAILABLE: 503,
}


def _safe_error(category: ErrorCategory, message: str) -> HTTPException:
    """Builds a safe, categorized error response -- never a raw exception/stack trace."""
    return HTTPException(
        status_code=_ERROR_CATEGORY_STATUS[category],
        detail={"category": category.value, "message": message},
    )


def _live_demo_error(category: LiveDemoErrorCategory, message: str) -> HTTPException:
    """Builds a safe, categorized live-demo error response."""
    return HTTPException(
        status_code=_LIVE_DEMO_ERROR_STATUS[category],
        detail={"category": category.value, "message": message},
    )


STATIC_DIR = Path(__file__).resolve().parent / "static"

app = FastAPI(
    title="Beam / Dataflow Sandbox Dashboard",
    description=(
        "Synthetic-only demo dashboard. Not connected to Cyberbiz, its "
        "repository, its BigQuery project, its users, its data, or its "
        "credentials."
    ),
)


class TelemetryResponse(BaseModel):
    """Combined local telemetry events and explanation rail for one run."""

    events: list[TelemetryEvent]
    explanation: list[ExplanationEntry]


@app.get("/health")
def health() -> dict[str, str]:
    """Liveness check."""
    return {"status": "ok"}


@app.get("/api/scenarios", response_model=list[ScenarioDescriptor])
def get_scenarios() -> list[ScenarioDescriptor]:
    """Lists the four fixed sandbox scenarios."""
    return scenario_service.list_scenarios()


@app.post("/api/runs", response_model=RunSummary, status_code=201)
def create_run(request: RunCreateRequest) -> RunSummary:
    """Starts a new run (local DirectRunner today; cloud path gated and unreachable)."""
    if request.mode == RunMode.LOCAL:
        return local_run_store.create_local_run(request.scenario)

    settings = get_settings()
    if not settings.cloud_mode_available:
        raise HTTPException(
            status_code=409,
            detail=(
                "Cloud mode is not available. Cloud configuration is incomplete "
                "and/or the three cloud confirmation gates are not all set. No "
                "Pub/Sub, BigQuery, or Dataflow resource has been contacted."
            ),
        )

    # Unreachable in this initial task: cloud config/gates are never set.
    # Kept as a real, gated code path for a later authorized deployment.
    from demo.app.cloud_publish_service import publish_scenario_events
    import uuid

    run_id = f"run-{request.scenario.value}-{uuid.uuid4().hex[:12]}"
    publish_scenario_events(request.scenario, run_id, settings)
    return RunSummary(
        run_id=run_id,
        scenario=request.scenario,
        mode=RunMode.CLOUD,
        runner="DataflowRunner",
        synthetic_shop_id=0,
        metric_date="",
        started_at=datetime.now(timezone.utc).isoformat(),
        completed_at=None,
        status="WAITING_FOR_PIPELINE",
        metric_row_count=0,
        invalid_record_count=0,
    )


@app.get("/api/runs", response_model=list[RunSummary])
def list_runs() -> list[RunSummary]:
    """Lists all local runs, most recently started first."""
    return local_run_store.list_local_runs()


@app.get("/api/runs/{run_id}", response_model=RunSummary)
def get_run(run_id: str) -> RunSummary:
    """Returns one local run's summary, or 404 if unknown."""
    run = local_run_store.get_local_run(run_id)
    if run is None:
        raise HTTPException(status_code=404, detail="Unknown run_id.")
    return run


@app.get("/api/runs/{run_id}/telemetry", response_model=TelemetryResponse)
def get_run_telemetry(run_id: str) -> TelemetryResponse:
    """Returns a local run's sanitized telemetry events plus explanation rail."""
    events = local_run_store.get_local_telemetry(run_id)
    if events is None:
        raise HTTPException(status_code=404, detail="Unknown run_id.")
    for event in events:
        assert_safe(event)
    explanation = build_explanation_rail(events)
    return TelemetryResponse(events=events, explanation=explanation)


@app.get("/api/runs/{run_id}/metrics", response_model=list[MetricRow])
def get_run_metrics(run_id: str) -> list[MetricRow]:
    """Returns a local run's sanitized metric rows, or 404 if unknown."""
    metrics = local_run_store.get_local_metrics(run_id)
    if metrics is None:
        raise HTTPException(status_code=404, detail="Unknown run_id.")
    for row in metrics:
        assert_safe(row)
    return metrics


@app.get("/api/cloud-status", response_model=CloudModeStatus)
def get_cloud_status() -> CloudModeStatus:
    """Reports whether cloud mode is fully configured and gated open."""
    settings = get_settings()
    if settings.cloud_mode_available:
        return CloudModeStatus(configured=True, message="Cloud mode is configured.")
    return CloudModeStatus(
        configured=False,
        message="Cloud mode is not configured. No Dataflow job has been submitted "
        "from this application.",
    )


@app.get("/api/cloud/evidence/status", response_model=CloudEvidenceStatus)
def get_cloud_evidence_status() -> CloudEvidenceStatus:
    """The single source of truth for the Real Dataflow Evidence banner."""
    return evidence_service.compute_status(get_settings())


@app.get("/api/cloud/evidence/runs", response_model=list[CloudRunSummary])
def list_cloud_evidence_runs() -> list[CloudRunSummary]:
    """Lists the backend's own known-run allowlist from real BigQuery evidence."""
    settings = get_settings()
    if not settings.cloud_configuration_complete:
        raise _safe_error(
            ErrorCategory.CLOUD_EVIDENCE_NOT_CONFIGURED, "Cloud evidence is not configured."
        )
    try:
        return evidence_service.list_known_runs(settings)
    except evidence_service.BigQueryEvidenceUnavailable:
        raise _safe_error(
            ErrorCategory.BIGQUERY_EVIDENCE_UNAVAILABLE,
            "BigQuery evidence is temporarily unavailable.",
        )


@app.get("/api/cloud/evidence/runs/{run_id}", response_model=CloudRunSummary)
def get_cloud_evidence_run(run_id: str) -> CloudRunSummary:
    """Returns one allowlisted run's summary from real BigQuery evidence."""
    settings = get_settings()
    if not settings.cloud_configuration_complete:
        raise _safe_error(
            ErrorCategory.CLOUD_EVIDENCE_NOT_CONFIGURED, "Cloud evidence is not configured."
        )
    try:
        runs = evidence_service.list_known_runs(settings)
    except evidence_service.BigQueryEvidenceUnavailable:
        raise _safe_error(
            ErrorCategory.BIGQUERY_EVIDENCE_UNAVAILABLE,
            "BigQuery evidence is temporarily unavailable.",
        )
    for run in runs:
        if run.run_id == run_id:
            return run
    raise HTTPException(status_code=404, detail="Unknown run_id.")


@app.get("/api/cloud/evidence/runs/{run_id}/timeline", response_model=CloudTimelineResponse)
def get_cloud_evidence_timeline(run_id: str) -> CloudTimelineResponse:
    """Returns a run's real telemetry timeline plus explanation rail from BigQuery evidence."""
    settings = get_settings()
    if not settings.cloud_configuration_complete:
        raise _safe_error(
            ErrorCategory.CLOUD_EVIDENCE_NOT_CONFIGURED, "Cloud evidence is not configured."
        )
    try:
        events = evidence_service.get_run_timeline(run_id, settings)
    except evidence_service.UnknownRunId:
        raise HTTPException(status_code=404, detail="Unknown run_id.")
    except evidence_service.BigQueryEvidenceUnavailable:
        raise _safe_error(
            ErrorCategory.BIGQUERY_EVIDENCE_UNAVAILABLE,
            "BigQuery evidence is temporarily unavailable.",
        )
    event_dicts = [event.model_dump() for event in events]
    explanation = build_explanation_rail(event_dicts)
    return CloudTimelineResponse(
        events=events,
        explanation=[CloudExplanationEntry(**entry.model_dump()) for entry in explanation],
    )


@app.get("/api/cloud/evidence/runs/{run_id}/metrics", response_model=list[CloudMetricRow])
def get_cloud_evidence_metrics(run_id: str) -> list[CloudMetricRow]:
    """Returns a run's real aggregate metric rows from BigQuery evidence."""
    settings = get_settings()
    if not settings.cloud_configuration_complete:
        raise _safe_error(
            ErrorCategory.CLOUD_EVIDENCE_NOT_CONFIGURED, "Cloud evidence is not configured."
        )
    try:
        return evidence_service.get_run_metrics(run_id, settings)
    except evidence_service.UnknownRunId:
        raise HTTPException(status_code=404, detail="Unknown run_id.")
    except evidence_service.BigQueryEvidenceUnavailable:
        raise _safe_error(
            ErrorCategory.BIGQUERY_EVIDENCE_UNAVAILABLE,
            "BigQuery evidence is temporarily unavailable.",
        )


@app.get("/api/cloud/evidence/jobs/{approved_job_id}/summary", response_model=DataflowJobSummary)
def get_cloud_evidence_job_summary(approved_job_id: str) -> DataflowJobSummary:
    """Returns real Dataflow job metadata for the one backend-approved job."""
    settings = get_settings()
    if not settings.cloud_configuration_complete:
        raise _safe_error(
            ErrorCategory.CLOUD_EVIDENCE_NOT_CONFIGURED, "Cloud evidence is not configured."
        )
    entry = get_approved_job()
    # The path parameter is only ever used for an equality check against the
    # backend's own registry entry -- the actual Dataflow API call below
    # always uses the backend-stored entry, never the raw browser input.
    if entry is None or entry.job_id != approved_job_id:
        raise HTTPException(status_code=404, detail="Unknown or unlinked job id.")
    try:
        return evidence_service.get_dataflow_job_summary(entry, settings)
    except evidence_service.ReadOnlyCloudAccessError:
        raise _safe_error(
            ErrorCategory.READ_ONLY_CLOUD_ACCESS_DENIED,
            "Could not authenticate for read-only cloud access.",
        )
    except evidence_service.DataflowMetadataUnavailable:
        raise _safe_error(
            ErrorCategory.DATAFLOW_METRICS_UNAVAILABLE,
            "Dataflow job metadata is temporarily unavailable.",
        )


@app.get("/api/cloud/evidence/jobs/{approved_job_id}/metrics", response_model=DataflowMetricsResponse)
def get_cloud_evidence_job_metrics(approved_job_id: str) -> DataflowMetricsResponse:
    """Returns real Dataflow custom counters for the one backend-approved job."""
    settings = get_settings()
    if not settings.cloud_configuration_complete:
        raise _safe_error(
            ErrorCategory.CLOUD_EVIDENCE_NOT_CONFIGURED, "Cloud evidence is not configured."
        )
    entry = get_approved_job()
    if entry is None or entry.job_id != approved_job_id:
        raise HTTPException(status_code=404, detail="Unknown or unlinked job id.")
    try:
        return evidence_service.get_dataflow_job_metrics(entry, settings)
    except evidence_service.ReadOnlyCloudAccessError:
        raise _safe_error(
            ErrorCategory.READ_ONLY_CLOUD_ACCESS_DENIED,
            "Could not authenticate for read-only cloud access.",
        )
    except evidence_service.DataflowMetadataUnavailable:
        raise _safe_error(
            ErrorCategory.DATAFLOW_METRICS_UNAVAILABLE,
            "Dataflow job metrics are temporarily unavailable.",
        )


# --- Live Dataflow Demo control plane ---------------------------------------
#
# The browser may submit only a scenario name. Every other cloud action
# (submit, wait-for-RUNNING, publish, stop) happens only in this backend,
# driven entirely by app/live_demo_service.py.


@app.get("/api/cloud/live-demo/status", response_model=LiveDemoStatus)
def get_live_demo_status() -> LiveDemoStatus:
    """Returns the current live-demo control-plane status (also enforces the watchdog)."""
    return live_demo_service.get_status(get_settings())


@app.post("/api/cloud/live-demo/start", response_model=LiveDemoStatus, status_code=202)
def start_live_demo(request: StartLiveDemoRequest) -> LiveDemoStatus:
    """Starts a live Dataflow demo for one scenario, if armed and no session is active."""
    try:
        scenario = ScenarioName(request.scenario)
    except ValueError:
        raise _live_demo_error(
            LiveDemoErrorCategory.INVALID_SCENARIO,
            "Unknown scenario. Must be one of the four predefined sandbox scenarios.",
        )

    settings = get_settings()
    try:
        return live_demo_service.start_live_demo(scenario, settings)
    except live_demo_service.LiveDemoNotArmed:
        raise _live_demo_error(
            LiveDemoErrorCategory.LIVE_DEMO_NOT_ARMED,
            "The live-demo control plane is not armed.",
        )
    except live_demo_service.LiveDemoAlreadyActive:
        raise _live_demo_error(
            LiveDemoErrorCategory.LIVE_DEMO_ALREADY_ACTIVE,
            "A live-demo session is already active.",
        )
    except live_demo_service.DataflowJobAlreadyRunning:
        raise _live_demo_error(
            LiveDemoErrorCategory.DATAFLOW_JOB_ALREADY_RUNNING,
            "A previously submitted Dataflow job from this application is still running.",
        )


@app.post("/api/cloud/live-demo/stop", response_model=LiveDemoStatus)
def stop_live_demo() -> LiveDemoStatus:
    """Requests cancellation of the active live-demo session's job."""
    settings = get_settings()
    try:
        return live_demo_service.stop_live_demo(settings)
    except live_demo_service.LiveDemoNotStarted:
        raise _live_demo_error(
            LiveDemoErrorCategory.LIVE_DEMO_NOT_STARTED,
            "No active live-demo session to stop.",
        )


@app.get("/api/cloud/live-demo/timeline", response_model=CloudTimelineResponse)
def get_live_demo_timeline() -> CloudTimelineResponse:
    """Returns the active live-demo session's real telemetry timeline plus explanation rail."""
    session = live_demo_registry.get_session()
    if session is None:
        raise _live_demo_error(
            LiveDemoErrorCategory.LIVE_DEMO_NOT_STARTED, "No active live-demo session."
        )
    settings = get_settings()
    try:
        events = evidence_service._fetch_run_timeline_rows(session.run_id, settings)
    except evidence_service.BigQueryEvidenceUnavailable:
        raise _live_demo_error(
            LiveDemoErrorCategory.CLOUD_EVIDENCE_UNAVAILABLE,
            "BigQuery evidence is temporarily unavailable.",
        )
    event_dicts = [event.model_dump() for event in events]
    explanation = build_explanation_rail(event_dicts)
    return CloudTimelineResponse(
        events=events,
        explanation=[CloudExplanationEntry(**entry.model_dump()) for entry in explanation],
    )


@app.get("/api/cloud/live-demo/metrics", response_model=list[CloudMetricRow])
def get_live_demo_metrics() -> list[CloudMetricRow]:
    """Returns the active live-demo session's real aggregate metric rows."""
    session = live_demo_registry.get_session()
    if session is None:
        raise _live_demo_error(
            LiveDemoErrorCategory.LIVE_DEMO_NOT_STARTED, "No active live-demo session."
        )
    settings = get_settings()
    try:
        return evidence_service._fetch_run_metrics_rows(session.run_id, settings)
    except evidence_service.BigQueryEvidenceUnavailable:
        raise _live_demo_error(
            LiveDemoErrorCategory.CLOUD_EVIDENCE_UNAVAILABLE,
            "BigQuery evidence is temporarily unavailable.",
        )


@app.get("/api/cloud/live-demo/runner", response_model=LiveDemoRunnerResponse)
def get_live_demo_runner() -> LiveDemoRunnerResponse:
    """Returns the active live-demo session's real Dataflow job summary and metrics."""
    session = live_demo_registry.get_session()
    if session is None or session.job_id is None:
        raise _live_demo_error(
            LiveDemoErrorCategory.LIVE_DEMO_NOT_STARTED, "No active live-demo job to inspect."
        )
    settings = get_settings()
    entry = get_approved_job()
    if entry is None or entry.job_id != session.job_id:
        raise _live_demo_error(
            LiveDemoErrorCategory.CLOUD_EVIDENCE_UNAVAILABLE,
            "Job metadata is not available for this session.",
        )

    summary = None
    try:
        summary = evidence_service.get_dataflow_job_summary(entry, settings)
    except (evidence_service.DataflowMetadataUnavailable, evidence_service.ReadOnlyCloudAccessError):
        pass

    metrics = None
    try:
        metrics = evidence_service.get_dataflow_job_metrics(entry, settings)
    except (evidence_service.DataflowMetadataUnavailable, evidence_service.ReadOnlyCloudAccessError):
        pass

    return LiveDemoRunnerResponse(summary=summary, metrics=metrics)


@app.get("/")
def index() -> FileResponse:
    """Serves the static dashboard's index page."""
    return FileResponse(STATIC_DIR / "index.html")


app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")
