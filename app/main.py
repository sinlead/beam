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

from app import continuous_query_evidence_service
from app import continuous_query_registry
from app import continuous_query_service
from app import dataflow_evidence_service as evidence_service
from app import language_benchmark_evidence_service
from app import language_benchmark_registry
from app import language_benchmark_service
from app import live_demo_registry, live_demo_service
from app import local_run_store, pii_demo_service, scenario_service
from app import throughput_benchmark_evidence_service
from app import throughput_benchmark_registry
from app import throughput_benchmark_service
from app import throughput_benchmark_sweep_service
from app.api_models import (
    CloudModeStatus,
    ExplanationEntry,
    MetricRow,
    PiiAlgorithmDescriptor,
    PiiHashDemoRecord,
    PiiHashTryRequest,
    PiiHashTryResponse,
    RunCreateRequest,
    RunSummary,
    ScenarioDescriptor,
    TelemetryEvent,
)
from app.cloud_evidence_models import (
    CloudEvidenceStatus,
    CloudExplanationEntry,
    CloudMetricRow,
    CloudPiiHashRow,
    CloudRunSummary,
    CloudTimelineResponse,
    DataflowJobSummary,
    DataflowMetricsResponse,
    ErrorCategory,
)
from app.cloud_job_registry import get_approved_job
from app.continuous_query_models import (
    ContinuousQueryErrorCategory,
    ContinuousQueryResultsResponse,
    ContinuousQueryStatus,
)
from app.explanation_service import build_explanation_rail
from app.language_benchmark_models import (
    LanguageBenchmarkErrorCategory,
    LanguageBenchmarkResultsResponse,
    LanguageBenchmarkRunnerResponse,
    LanguageBenchmarkStatus,
    StartLanguageBenchmarkRequest,
)
from app.live_demo_models import (
    LiveDemoErrorCategory,
    LiveDemoRunnerResponse,
    LiveDemoStatus,
    StartLiveDemoRequest,
)
from app.settings import get_settings
from app.throughput_benchmark_models import (
    StartThroughputBenchmarkRequest,
    ThroughputBenchmarkErrorCategory,
    ThroughputBenchmarkResultsResponse,
    ThroughputBenchmarkRunnerResponse,
    ThroughputBenchmarkStageCounters,
    ThroughputBenchmarkStatus,
    ThroughputBenchmarkSweepErrorCategory,
    ThroughputBenchmarkSweepStatus,
)
from shared.scenario_models import RunMode, ScenarioName
from shared.safety import assert_safe

_ERROR_CATEGORY_STATUS: dict[ErrorCategory, int] = {
    ErrorCategory.CLOUD_EVIDENCE_NOT_CONFIGURED: 409,
    ErrorCategory.DATAFLOW_JOB_UNLINKED: 404,
    ErrorCategory.DATAFLOW_METRICS_UNAVAILABLE: 503,
    ErrorCategory.BIGQUERY_EVIDENCE_UNAVAILABLE: 503,
    ErrorCategory.NO_RUNS_FOUND: 404,
    ErrorCategory.READ_ONLY_CLOUD_ACCESS_DENIED: 503,
    ErrorCategory.PII_HASH_EVIDENCE_NOT_CONFIGURED: 409,
}

_LIVE_DEMO_ERROR_STATUS: dict[LiveDemoErrorCategory, int] = {
    LiveDemoErrorCategory.LIVE_DEMO_NOT_ARMED: 409,
    LiveDemoErrorCategory.LIVE_DEMO_ALREADY_ACTIVE: 409,
    LiveDemoErrorCategory.DATAFLOW_JOB_ALREADY_RUNNING: 409,
    LiveDemoErrorCategory.LIVE_DEMO_NOT_STARTED: 409,
    LiveDemoErrorCategory.INVALID_SCENARIO: 422,
    LiveDemoErrorCategory.CLOUD_SUBMISSION_UNAVAILABLE: 503,
    LiveDemoErrorCategory.CLOUD_EVIDENCE_UNAVAILABLE: 503,
    LiveDemoErrorCategory.PII_HASH_EVIDENCE_NOT_CONFIGURED: 409,
}

_THROUGHPUT_BENCHMARK_ERROR_STATUS: dict[ThroughputBenchmarkErrorCategory, int] = {
    ThroughputBenchmarkErrorCategory.THROUGHPUT_BENCHMARK_NOT_ARMED: 409,
    ThroughputBenchmarkErrorCategory.THROUGHPUT_BENCHMARK_ALREADY_ACTIVE: 409,
    ThroughputBenchmarkErrorCategory.DATAFLOW_JOB_ALREADY_RUNNING: 409,
    ThroughputBenchmarkErrorCategory.THROUGHPUT_BENCHMARK_NOT_STARTED: 409,
    ThroughputBenchmarkErrorCategory.INVALID_SIZE_TIER: 422,
    ThroughputBenchmarkErrorCategory.CLOUD_SUBMISSION_UNAVAILABLE: 503,
    ThroughputBenchmarkErrorCategory.CLOUD_EVIDENCE_UNAVAILABLE: 503,
}


def _safe_error(category: ErrorCategory, message: str) -> HTTPException:
    """Builds a safe, categorized error response -- never a raw exception/stack trace."""
    return HTTPException(
        status_code=_ERROR_CATEGORY_STATUS[category],
        detail={"category": category.value, "message": message},
    )


def _live_demo_error(category: LiveDemoErrorCategory, message: str) -> HTTPException:
    return HTTPException(
        status_code=_LIVE_DEMO_ERROR_STATUS[category],
        detail={"category": category.value, "message": message},
    )


def _throughput_benchmark_error(
    category: ThroughputBenchmarkErrorCategory, message: str
) -> HTTPException:
    return HTTPException(
        status_code=_THROUGHPUT_BENCHMARK_ERROR_STATUS[category],
        detail={"category": category.value, "message": message},
    )


_THROUGHPUT_BENCHMARK_SWEEP_ERROR_STATUS: dict[ThroughputBenchmarkSweepErrorCategory, int] = {
    ThroughputBenchmarkSweepErrorCategory.SWEEP_NOT_ARMED: 409,
    ThroughputBenchmarkSweepErrorCategory.SWEEP_ALREADY_ACTIVE: 409,
    ThroughputBenchmarkSweepErrorCategory.BENCHMARK_ALREADY_ACTIVE: 409,
    ThroughputBenchmarkSweepErrorCategory.SWEEP_NOT_STARTED: 409,
}


def _throughput_benchmark_sweep_error(
    category: ThroughputBenchmarkSweepErrorCategory, message: str
) -> HTTPException:
    return HTTPException(
        status_code=_THROUGHPUT_BENCHMARK_SWEEP_ERROR_STATUS[category],
        detail={"category": category.value, "message": message},
    )


_LANGUAGE_BENCHMARK_ERROR_STATUS: dict[LanguageBenchmarkErrorCategory, int] = {
    LanguageBenchmarkErrorCategory.LANGUAGE_BENCHMARK_NOT_ARMED: 409,
    LanguageBenchmarkErrorCategory.LANGUAGE_BENCHMARK_ALREADY_ACTIVE: 409,
    LanguageBenchmarkErrorCategory.DATAFLOW_JOB_ALREADY_RUNNING: 409,
    LanguageBenchmarkErrorCategory.LANGUAGE_BENCHMARK_NOT_STARTED: 409,
    LanguageBenchmarkErrorCategory.INVALID_LANGUAGE: 422,
    LanguageBenchmarkErrorCategory.CLOUD_SUBMISSION_UNAVAILABLE: 503,
    LanguageBenchmarkErrorCategory.CLOUD_EVIDENCE_UNAVAILABLE: 503,
}


def _language_benchmark_error(category: LanguageBenchmarkErrorCategory, message: str) -> HTTPException:
    return HTTPException(
        status_code=_LANGUAGE_BENCHMARK_ERROR_STATUS[category],
        detail={"category": category.value, "message": message},
    )


_CONTINUOUS_QUERY_ERROR_STATUS: dict[ContinuousQueryErrorCategory, int] = {
    ContinuousQueryErrorCategory.CONTINUOUS_QUERY_NOT_ARMED: 409,
    ContinuousQueryErrorCategory.CONTINUOUS_QUERY_ALREADY_ACTIVE: 409,
    ContinuousQueryErrorCategory.CONTINUOUS_QUERY_NOT_STARTED: 409,
    ContinuousQueryErrorCategory.CLOUD_SUBMISSION_UNAVAILABLE: 503,
    ContinuousQueryErrorCategory.CLOUD_EVIDENCE_UNAVAILABLE: 503,
}


def _continuous_query_error(category: ContinuousQueryErrorCategory, message: str) -> HTTPException:
    return HTTPException(
        status_code=_CONTINUOUS_QUERY_ERROR_STATUS[category],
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
    events: list[TelemetryEvent]
    explanation: list[ExplanationEntry]


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/api/scenarios", response_model=list[ScenarioDescriptor])
def get_scenarios() -> list[ScenarioDescriptor]:
    return scenario_service.list_scenarios()


@app.post("/api/runs", response_model=RunSummary, status_code=201)
def create_run(request: RunCreateRequest) -> RunSummary:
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
    from app.cloud_publish_service import publish_scenario_events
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
    return local_run_store.list_local_runs()


@app.get("/api/runs/{run_id}", response_model=RunSummary)
def get_run(run_id: str) -> RunSummary:
    run = local_run_store.get_local_run(run_id)
    if run is None:
        raise HTTPException(status_code=404, detail="Unknown run_id.")
    return run


@app.get("/api/runs/{run_id}/telemetry", response_model=TelemetryResponse)
def get_run_telemetry(run_id: str) -> TelemetryResponse:
    events = local_run_store.get_local_telemetry(run_id)
    if events is None:
        raise HTTPException(status_code=404, detail="Unknown run_id.")
    for event in events:
        assert_safe(event)
    explanation = build_explanation_rail(events)
    return TelemetryResponse(events=events, explanation=explanation)


@app.get("/api/runs/{run_id}/metrics", response_model=list[MetricRow])
def get_run_metrics(run_id: str) -> list[MetricRow]:
    metrics = local_run_store.get_local_metrics(run_id)
    if metrics is None:
        raise HTTPException(status_code=404, detail="Unknown run_id.")
    for row in metrics:
        assert_safe(row)
    return metrics


@app.get("/api/runs/{run_id}/pii-hash-demo", response_model=list[PiiHashDemoRecord])
def get_run_pii_hash_demo(run_id: str) -> list[PiiHashDemoRecord]:
    records = local_run_store.get_local_pii_hash_demo(run_id)
    if records is None:
        raise HTTPException(status_code=404, detail="Unknown run_id.")
    for record in records:
        assert_safe(record)
    return records


# --- PII encryption-in-flight demo -------------------------------------
#
# The browser may submit only pii_kind, source_value, and hash_algorithm.
# The submitted value is hashed by the real Beam PiiHashDemo transform and
# is never persisted anywhere -- see app/pii_demo_service.py.


@app.get("/api/pii-demo/algorithms", response_model=list[PiiAlgorithmDescriptor])
def get_pii_demo_algorithms() -> list[PiiAlgorithmDescriptor]:
    return pii_demo_service.list_algorithms()


@app.post("/api/pii-demo/try", response_model=PiiHashTryResponse)
def try_pii_demo(request: PiiHashTryRequest) -> PiiHashTryResponse:
    settings = get_settings()
    try:
        return pii_demo_service.run_interactive_hash_demo(
            pii_kind=request.pii_kind,
            source_value=request.source_value,
            hash_algorithm=request.hash_algorithm,
            hmac_key=settings.pii_demo_hmac_key,
        )
    except pii_demo_service.InvalidPiiDemoRequest as exc:
        raise HTTPException(status_code=422, detail=str(exc))


@app.get("/api/cloud-status", response_model=CloudModeStatus)
def get_cloud_status() -> CloudModeStatus:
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


@app.get("/api/cloud/evidence/runs/{run_id}/pii-hash-demo", response_model=list[CloudPiiHashRow])
def get_cloud_evidence_pii_hash_demo(run_id: str) -> list[CloudPiiHashRow]:
    settings = get_settings()
    if not settings.cloud_configuration_complete:
        raise _safe_error(
            ErrorCategory.CLOUD_EVIDENCE_NOT_CONFIGURED, "Cloud evidence is not configured."
        )
    try:
        return evidence_service.get_run_pii_hash_evidence(run_id, settings)
    except evidence_service.UnknownRunId:
        raise HTTPException(status_code=404, detail="Unknown run_id.")
    except evidence_service.PiiHashEvidenceNotConfigured:
        raise _safe_error(
            ErrorCategory.PII_HASH_EVIDENCE_NOT_CONFIGURED,
            "BQ_PII_HASH_TABLE is not configured -- this evidence is optional/opt-in.",
        )
    except evidence_service.BigQueryEvidenceUnavailable:
        raise _safe_error(
            ErrorCategory.BIGQUERY_EVIDENCE_UNAVAILABLE,
            "BigQuery evidence is temporarily unavailable.",
        )


@app.get("/api/cloud/evidence/jobs/{approved_job_id}/summary", response_model=DataflowJobSummary)
def get_cloud_evidence_job_summary(approved_job_id: str) -> DataflowJobSummary:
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
    return live_demo_service.get_status(get_settings())


@app.post("/api/cloud/live-demo/start", response_model=LiveDemoStatus, status_code=202)
def start_live_demo(request: StartLiveDemoRequest) -> LiveDemoStatus:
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


@app.get("/api/cloud/live-demo/pii-hash-demo", response_model=list[CloudPiiHashRow])
def get_live_demo_pii_hash_demo() -> list[CloudPiiHashRow]:
    session = live_demo_registry.get_session()
    if session is None:
        raise _live_demo_error(
            LiveDemoErrorCategory.LIVE_DEMO_NOT_STARTED, "No active live-demo session."
        )
    settings = get_settings()
    try:
        return evidence_service._fetch_run_pii_hash_rows(session.run_id, settings)
    except evidence_service.PiiHashEvidenceNotConfigured:
        raise _live_demo_error(
            LiveDemoErrorCategory.PII_HASH_EVIDENCE_NOT_CONFIGURED,
            "BQ_PII_HASH_TABLE is not configured -- this evidence is optional/opt-in.",
        )
    except evidence_service.BigQueryEvidenceUnavailable:
        raise _live_demo_error(
            LiveDemoErrorCategory.CLOUD_EVIDENCE_UNAVAILABLE,
            "BigQuery evidence is temporarily unavailable.",
        )


@app.get("/api/cloud/live-demo/runner", response_model=LiveDemoRunnerResponse)
def get_live_demo_runner() -> LiveDemoRunnerResponse:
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


# --- Throughput Benchmark control plane -------------------------------------
#
# The browser may submit only a size_tier string. Every other cloud action
# (submit, wait-for-RUNNING, publish, stop) happens only in this backend,
# driven entirely by app/throughput_benchmark_service.py. Entirely separate
# session/job-registry state from the live demo above -- the two control
# planes never share or conflate each other's real Dataflow jobs.


@app.get("/api/cloud/throughput-benchmark/status", response_model=ThroughputBenchmarkStatus)
def get_throughput_benchmark_status() -> ThroughputBenchmarkStatus:
    return throughput_benchmark_service.get_status(get_settings())


@app.post(
    "/api/cloud/throughput-benchmark/start",
    response_model=ThroughputBenchmarkStatus,
    status_code=202,
)
def start_throughput_benchmark(request: StartThroughputBenchmarkRequest) -> ThroughputBenchmarkStatus:
    from pipeline.throughput_benchmark import SIZE_TIERS

    if request.size_tier not in SIZE_TIERS:
        raise _throughput_benchmark_error(
            ThroughputBenchmarkErrorCategory.INVALID_SIZE_TIER,
            "Unknown size_tier. Must be one of: " + ", ".join(SIZE_TIERS),
        )

    settings = get_settings()
    try:
        return throughput_benchmark_service.start_throughput_benchmark(
            request.size_tier, settings, auto_stop=request.auto_stop
        )
    except throughput_benchmark_service.ThroughputBenchmarkNotArmed:
        raise _throughput_benchmark_error(
            ThroughputBenchmarkErrorCategory.THROUGHPUT_BENCHMARK_NOT_ARMED,
            "The throughput-benchmark control plane is not armed.",
        )
    except throughput_benchmark_service.ThroughputBenchmarkAlreadyActive:
        raise _throughput_benchmark_error(
            ThroughputBenchmarkErrorCategory.THROUGHPUT_BENCHMARK_ALREADY_ACTIVE,
            "A throughput-benchmark session is already active.",
        )
    except throughput_benchmark_service.DataflowJobAlreadyRunning:
        raise _throughput_benchmark_error(
            ThroughputBenchmarkErrorCategory.DATAFLOW_JOB_ALREADY_RUNNING,
            "A previously submitted throughput-benchmark Dataflow job is still running.",
        )


@app.post("/api/cloud/throughput-benchmark/stop", response_model=ThroughputBenchmarkStatus)
def stop_throughput_benchmark() -> ThroughputBenchmarkStatus:
    settings = get_settings()
    try:
        return throughput_benchmark_service.stop_throughput_benchmark(settings)
    except throughput_benchmark_service.ThroughputBenchmarkNotStarted:
        raise _throughput_benchmark_error(
            ThroughputBenchmarkErrorCategory.THROUGHPUT_BENCHMARK_NOT_STARTED,
            "No active throughput-benchmark session to stop.",
        )


@app.get("/api/cloud/throughput-benchmark/runner", response_model=ThroughputBenchmarkRunnerResponse)
def get_throughput_benchmark_runner() -> ThroughputBenchmarkRunnerResponse:
    session = throughput_benchmark_registry.get_session()
    if session is None or session.job_id is None:
        raise _throughput_benchmark_error(
            ThroughputBenchmarkErrorCategory.THROUGHPUT_BENCHMARK_NOT_STARTED,
            "No active throughput-benchmark job to inspect.",
        )
    settings = get_settings()
    from app.throughput_benchmark_job_registry import get_latest_benchmark_job

    entry = get_latest_benchmark_job()
    if entry is None or entry.job_id != session.job_id:
        raise _throughput_benchmark_error(
            ThroughputBenchmarkErrorCategory.CLOUD_EVIDENCE_UNAVAILABLE,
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

    # Real, live per-stage progress: how far this job's own
    # ValidateBenchmarkPayload/EncryptBenchmarkPayload counters have
    # gotten, off the same job-metrics call as `metrics` above.
    stage_counters = None
    snapshot = throughput_benchmark_evidence_service.get_job_metrics_snapshot(entry, settings)
    if snapshot is not None:
        stage_counters = ThroughputBenchmarkStageCounters(
            messages_valid=(
                int(snapshot["messages_valid"]) if snapshot["messages_valid"] is not None else None
            ),
            messages_invalid=(
                int(snapshot["messages_invalid"]) if snapshot["messages_invalid"] is not None else None
            ),
            messages_encrypted=(
                int(snapshot["messages_encrypted"]) if snapshot["messages_encrypted"] is not None else None
            ),
        )

    # Real, live re-query of BigQuery -- the actual "verify it landed"
    # step, re-run on every poll.
    rows_confirmed = None
    try:
        rows_confirmed = throughput_benchmark_evidence_service.count_benchmark_rows(
            session.run_id, settings
        )
    except throughput_benchmark_evidence_service.ThroughputBenchmarkEvidenceUnavailable:
        pass

    return ThroughputBenchmarkRunnerResponse(
        summary=summary,
        metrics=metrics,
        stage_counters=stage_counters,
        rows_confirmed_in_bigquery=rows_confirmed,
        expected_row_count=session.published_message_count,
    )


@app.get(
    "/api/cloud/throughput-benchmark/results", response_model=ThroughputBenchmarkResultsResponse
)
def get_throughput_benchmark_results() -> ThroughputBenchmarkResultsResponse:
    settings = get_settings()
    try:
        data_points = throughput_benchmark_evidence_service.list_benchmark_data_points(settings)
    except throughput_benchmark_evidence_service.ThroughputBenchmarkEvidenceUnavailable:
        raise _throughput_benchmark_error(
            ThroughputBenchmarkErrorCategory.CLOUD_EVIDENCE_UNAVAILABLE,
            "BigQuery evidence is temporarily unavailable.",
        )
    return ThroughputBenchmarkResultsResponse(
        data_points=data_points, disclaimer=throughput_benchmark_evidence_service.DISCLAIMER
    )


# --- Throughput Benchmark sweep: run every size sequentially, one button ----
#
# The browser may submit no fields at all -- the size sequence is fixed
# server-side (app.throughput_benchmark_sweep_service.SWEEP_SIZE_TIERS).
# Runs one real Dataflow job at a time via the exact same
# app.throughput_benchmark_service used by the single-run buttons above.


@app.get(
    "/api/cloud/throughput-benchmark/sweep/status", response_model=ThroughputBenchmarkSweepStatus
)
def get_throughput_benchmark_sweep_status() -> ThroughputBenchmarkSweepStatus:
    return throughput_benchmark_sweep_service.get_sweep_status(get_settings())


@app.post(
    "/api/cloud/throughput-benchmark/sweep/start",
    response_model=ThroughputBenchmarkSweepStatus,
    status_code=202,
)
def start_throughput_benchmark_sweep() -> ThroughputBenchmarkSweepStatus:
    settings = get_settings()
    try:
        return throughput_benchmark_sweep_service.start_sweep(settings)
    except throughput_benchmark_sweep_service.ThroughputBenchmarkSweepNotArmed:
        raise _throughput_benchmark_sweep_error(
            ThroughputBenchmarkSweepErrorCategory.SWEEP_NOT_ARMED,
            "The throughput-benchmark control plane is not armed.",
        )
    except throughput_benchmark_sweep_service.ThroughputBenchmarkSweepAlreadyActive:
        raise _throughput_benchmark_sweep_error(
            ThroughputBenchmarkSweepErrorCategory.SWEEP_ALREADY_ACTIVE,
            "A sweep is already in progress.",
        )
    except throughput_benchmark_sweep_service.ThroughputBenchmarkBenchmarkAlreadyActive:
        raise _throughput_benchmark_sweep_error(
            ThroughputBenchmarkSweepErrorCategory.BENCHMARK_ALREADY_ACTIVE,
            "A single benchmark run is already active -- stop it before starting a sweep.",
        )


@app.post(
    "/api/cloud/throughput-benchmark/sweep/stop", response_model=ThroughputBenchmarkSweepStatus
)
def stop_throughput_benchmark_sweep() -> ThroughputBenchmarkSweepStatus:
    settings = get_settings()
    try:
        return throughput_benchmark_sweep_service.stop_sweep(settings)
    except throughput_benchmark_sweep_service.ThroughputBenchmarkSweepNotStarted:
        raise _throughput_benchmark_sweep_error(
            ThroughputBenchmarkSweepErrorCategory.SWEEP_NOT_STARTED,
            "No active sweep to stop.",
        )


# --- Language Benchmark control plane ---------------------------------------
#
# The browser may submit only a language string (PYTHON/JAVA/GO). Every
# other cloud action (submit, wait-for-RUNNING, publish, stop) happens only
# in this backend, driven entirely by app/language_benchmark_service.py.
# Entirely separate session/job-registry state from the throughput
# benchmark and live demo above -- none of the three control planes ever
# share or conflate each other's real Dataflow jobs.


@app.get("/api/cloud/language-benchmark/status", response_model=LanguageBenchmarkStatus)
def get_language_benchmark_status() -> LanguageBenchmarkStatus:
    return language_benchmark_service.get_status(get_settings())


@app.post(
    "/api/cloud/language-benchmark/start", response_model=LanguageBenchmarkStatus, status_code=202
)
def start_language_benchmark(request: StartLanguageBenchmarkRequest) -> LanguageBenchmarkStatus:
    settings = get_settings()
    try:
        return language_benchmark_service.start_language_benchmark(request.language, settings)
    except language_benchmark_service.LanguageBenchmarkNotArmed:
        raise _language_benchmark_error(
            LanguageBenchmarkErrorCategory.LANGUAGE_BENCHMARK_NOT_ARMED,
            "The language-benchmark control plane is not armed.",
        )
    except language_benchmark_service.LanguageBenchmarkAlreadyActive:
        raise _language_benchmark_error(
            LanguageBenchmarkErrorCategory.LANGUAGE_BENCHMARK_ALREADY_ACTIVE,
            "A language-benchmark session is already active.",
        )
    except language_benchmark_service.DataflowJobAlreadyRunning:
        raise _language_benchmark_error(
            LanguageBenchmarkErrorCategory.DATAFLOW_JOB_ALREADY_RUNNING,
            "A previously submitted language-benchmark Dataflow job for this language is still running.",
        )


@app.post("/api/cloud/language-benchmark/stop", response_model=LanguageBenchmarkStatus)
def stop_language_benchmark() -> LanguageBenchmarkStatus:
    settings = get_settings()
    try:
        return language_benchmark_service.stop_language_benchmark(settings)
    except language_benchmark_service.LanguageBenchmarkNotStarted:
        raise _language_benchmark_error(
            LanguageBenchmarkErrorCategory.LANGUAGE_BENCHMARK_NOT_STARTED,
            "No active language-benchmark session to stop.",
        )


@app.get("/api/cloud/language-benchmark/runner", response_model=LanguageBenchmarkRunnerResponse)
def get_language_benchmark_runner() -> LanguageBenchmarkRunnerResponse:
    session = language_benchmark_registry.get_session()
    if session is None or session.job_id is None:
        raise _language_benchmark_error(
            LanguageBenchmarkErrorCategory.LANGUAGE_BENCHMARK_NOT_STARTED,
            "No active language-benchmark job to inspect.",
        )
    settings = get_settings()
    from app.language_benchmark_job_registry import get_latest_benchmark_job

    mode = f"language_benchmark_{session.language.value.lower()}"
    entry = get_latest_benchmark_job(mode)
    if entry is None or entry.job_id != session.job_id:
        raise _language_benchmark_error(
            LanguageBenchmarkErrorCategory.CLOUD_EVIDENCE_UNAVAILABLE,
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

    rows_confirmed = None
    try:
        rows_confirmed = language_benchmark_evidence_service.count_benchmark_rows(
            session.run_id, settings
        )
    except language_benchmark_evidence_service.LanguageBenchmarkEvidenceUnavailable:
        pass

    return LanguageBenchmarkRunnerResponse(
        summary=summary,
        metrics=metrics,
        stage_counters=None,
        rows_confirmed_in_bigquery=rows_confirmed,
        expected_row_count=session.published_message_count,
    )


@app.get("/api/cloud/language-benchmark/results", response_model=LanguageBenchmarkResultsResponse)
def get_language_benchmark_results() -> LanguageBenchmarkResultsResponse:
    settings = get_settings()
    try:
        data_points = language_benchmark_evidence_service.list_language_benchmark_data_points(settings)
    except language_benchmark_evidence_service.LanguageBenchmarkEvidenceUnavailable:
        raise _language_benchmark_error(
            LanguageBenchmarkErrorCategory.CLOUD_EVIDENCE_UNAVAILABLE,
            "BigQuery evidence is temporarily unavailable.",
        )
    return LanguageBenchmarkResultsResponse(
        data_points=data_points, disclaimer=language_benchmark_evidence_service.DISCLAIMER
    )


# --- Continuous Query demo control plane -------------------------------
#
# The browser may submit no fields at all -- there is only one fixed mock
# record (see app/continuous_query_write_service.py). Every cloud action
# (submit, wait-active, write, wait-hashed, stop) happens only in this
# backend, driven entirely by app/continuous_query_service.py. Entirely
# separate session/registry state from every other control plane above.


@app.get("/api/cloud/continuous-query/status", response_model=ContinuousQueryStatus)
def get_continuous_query_status() -> ContinuousQueryStatus:
    return continuous_query_service.get_status(get_settings())


@app.post("/api/cloud/continuous-query/start", response_model=ContinuousQueryStatus, status_code=202)
def start_continuous_query() -> ContinuousQueryStatus:
    settings = get_settings()
    try:
        return continuous_query_service.start_continuous_query_demo(settings)
    except continuous_query_service.ContinuousQueryNotArmed:
        raise _continuous_query_error(
            ContinuousQueryErrorCategory.CONTINUOUS_QUERY_NOT_ARMED,
            "The continuous-query control plane is not armed.",
        )
    except continuous_query_service.ContinuousQueryAlreadyActive:
        raise _continuous_query_error(
            ContinuousQueryErrorCategory.CONTINUOUS_QUERY_ALREADY_ACTIVE,
            "A continuous-query demo session is already active.",
        )


@app.post("/api/cloud/continuous-query/stop", response_model=ContinuousQueryStatus)
def stop_continuous_query() -> ContinuousQueryStatus:
    settings = get_settings()
    try:
        return continuous_query_service.stop_continuous_query_demo(settings)
    except continuous_query_service.ContinuousQueryNotStarted:
        raise _continuous_query_error(
            ContinuousQueryErrorCategory.CONTINUOUS_QUERY_NOT_STARTED,
            "No active continuous-query session to stop.",
        )


@app.get("/api/cloud/continuous-query/results", response_model=ContinuousQueryResultsResponse)
def get_continuous_query_results() -> ContinuousQueryResultsResponse:
    settings = get_settings()
    session = continuous_query_registry.get_session()

    rows: list = []
    data_point = None
    if session is not None:
        try:
            rows = continuous_query_evidence_service.get_run_rows(session.run_id, settings)
        except continuous_query_evidence_service.ContinuousQueryEvidenceUnavailable:
            raise _continuous_query_error(
                ContinuousQueryErrorCategory.CLOUD_EVIDENCE_UNAVAILABLE,
                "BigQuery evidence is temporarily unavailable.",
            )
        data_point = continuous_query_evidence_service.compute_data_point(
            session.run_id, session.job_id, settings
        )

    language_comparison = continuous_query_evidence_service.get_language_comparison(settings)

    return ContinuousQueryResultsResponse(
        rows=rows,
        data_point=data_point,
        language_comparison=language_comparison,
        disclaimer=continuous_query_evidence_service.DISCLAIMER,
    )


@app.get("/")
def index() -> FileResponse:
    return FileResponse(STATIC_DIR / "index.html")


app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")
