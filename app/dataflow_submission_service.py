"""Backend service wrapping the real, gated Dataflow submission capability.

This is the one place (besides ``pipeline.main.run_cloud`` itself) that
knows how to turn sandbox configuration into a submitted Dataflow job.
Every parameter that reaches the actual pipeline submission is derived
from ``Settings`` (server-side environment configuration) -- never from a
browser request. The only external input accepted is a scenario name,
used solely to build a human-readable job name suffix.
"""
from __future__ import annotations

import secrets
import time
from pathlib import Path

from app.settings import PROJECT_ROOT, Settings
from shared.safety import CloudGateError, assert_cloud_gates_open
from shared.scenario_models import ScenarioName


class CloudSubmissionUnavailable(RuntimeError):
    """Raised when a live-demo Dataflow submission cannot proceed safely."""


def build_live_demo_job_name(scenario: ScenarioName) -> str:
    """``sandbox-live-<scenario>-<UTC timestamp>-<short random suffix>``."""
    timestamp = time.strftime("%Y%m%dt%H%M%Sz", time.gmtime())
    suffix = secrets.token_hex(3)
    # Dataflow job names must be lowercase alphanumeric + hyphens only.
    scenario_slug = scenario.value.replace("_", "-")
    return f"sandbox-live-{scenario_slug}-{timestamp}-{suffix}"


def submit_live_demo_job(*, scenario: ScenarioName, settings: Settings) -> dict[str, str]:
    """Submits exactly one real DataflowRunner streaming job for a live demo.

    Requires full cloud configuration, the three synthetic-sandbox cloud
    gates, and a configured dedicated worker service account. Returns
    ``{"job_id": ..., "job_name": ...}``. Never accepts a project, region,
    bucket, topic, subscription, table, or worker count from a caller --
    all of that comes from ``settings`` only.
    """
    if not settings.cloud_configuration_complete:
        raise CloudSubmissionUnavailable("Cloud configuration is incomplete.")
    try:
        assert_cloud_gates_open(
            enable_cloud_mode=settings.enable_cloud_mode,
            execute_cloud_pipeline=settings.execute_cloud_pipeline,
            confirm_synthetic_sandbox_only=settings.confirm_synthetic_sandbox_only,
        )
    except CloudGateError as exc:
        raise CloudSubmissionUnavailable(str(exc)) from exc
    if not settings.dataflow_worker_service_account:
        raise CloudSubmissionUnavailable("Dataflow worker service account is not configured.")

    from pipeline.main import run_cloud

    bucket = settings.gcs_bucket
    project = settings.gcp_project_id
    input_subscription = f"projects/{project}/subscriptions/{settings.pubsub_input_subscription}"
    telemetry_topic = f"projects/{project}/topics/{settings.pubsub_telemetry_topic}"
    metrics_table = f"{project}:{settings.bq_dataset}.{settings.bq_metrics_table}"
    run_events_table = f"{project}:{settings.bq_dataset}.{settings.bq_run_events_table}"
    pii_hash_table = (
        f"{project}:{settings.bq_dataset}.{settings.bq_pii_hash_table}"
        if settings.bq_pii_hash_table
        else None
    )
    job_name = build_live_demo_job_name(scenario)

    try:
        result = run_cloud(
            project=project,
            region=settings.gcp_region,
            temp_location=f"gs://{bucket}/dataflow/temp/",
            staging_location=f"gs://{bucket}/dataflow/staging/",
            input_subscription=input_subscription,
            telemetry_topic=telemetry_topic,
            metrics_table=metrics_table,
            run_events_table=run_events_table,
            setup_file=str(Path(PROJECT_ROOT) / "setup.py"),
            max_num_workers=1,
            job_name=job_name,
            service_account_email=settings.dataflow_worker_service_account,
            pii_hash_table=pii_hash_table,
            pii_hmac_key=settings.pii_demo_hmac_key,
        )
    except Exception as exc:  # noqa: BLE001 - never leak library internals to the API layer
        raise CloudSubmissionUnavailable("Could not submit the Dataflow job.") from exc

    return result
