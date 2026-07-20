"""Backend service wrapping the real, gated throughput-benchmark Dataflow
submission capability.

Mirrors app/dataflow_submission_service.py. Every parameter that reaches
the actual pipeline submission is derived from ``Settings`` (server-side
environment configuration) -- never from a browser request. The only
external input accepted is a size_tier string, used solely to build a
human-readable job name suffix.
"""
from __future__ import annotations

import secrets
import time
from pathlib import Path

from app.settings import PROJECT_ROOT, Settings
from shared.safety import CloudGateError, assert_cloud_gates_open


class ThroughputBenchmarkSubmissionUnavailable(RuntimeError):
    """Raised when a throughput-benchmark Dataflow submission cannot proceed safely."""


def build_throughput_benchmark_job_name(size_tier: str) -> str:
    """``sandbox-throughput-benchmark-<size>-<UTC timestamp>-<short random suffix>``."""
    timestamp = time.strftime("%Y%m%dt%H%M%Sz", time.gmtime())
    suffix = secrets.token_hex(3)
    # Dataflow job names must be lowercase alphanumeric + hyphens only.
    size_slug = size_tier.lower()
    return f"sandbox-throughput-benchmark-{size_slug}-{timestamp}-{suffix}"


def submit_throughput_benchmark_job(*, size_tier: str, settings: Settings) -> dict[str, str]:
    """Submits exactly one real DataflowRunner streaming job for one
    throughput-benchmark run.

    Requires full throughput-benchmark configuration, the three
    synthetic-sandbox cloud gates, and a configured dedicated worker
    service account. Returns ``{"job_id": ..., "job_name": ...}``. Never
    accepts a project, region, bucket, topic, subscription, table, or
    worker count from a caller -- all of that comes from ``settings`` only.
    """
    if not settings.throughput_benchmark_configuration_complete:
        raise ThroughputBenchmarkSubmissionUnavailable("Cloud configuration is incomplete.")
    try:
        assert_cloud_gates_open(
            enable_cloud_mode=settings.enable_cloud_mode,
            execute_cloud_pipeline=settings.execute_cloud_pipeline,
            confirm_synthetic_sandbox_only=settings.confirm_synthetic_sandbox_only,
        )
    except CloudGateError as exc:
        raise ThroughputBenchmarkSubmissionUnavailable(str(exc)) from exc
    if not settings.dataflow_worker_service_account:
        raise ThroughputBenchmarkSubmissionUnavailable(
            "Dataflow worker service account is not configured."
        )

    from pipeline.throughput_benchmark import run_cloud_throughput_benchmark

    bucket = settings.gcs_bucket
    project = settings.gcp_project_id
    input_subscription = (
        f"projects/{project}/subscriptions/{settings.pubsub_benchmark_subscription}"
    )
    results_table = f"{project}:{settings.bq_dataset}.{settings.bq_throughput_benchmark_table}"
    job_name = build_throughput_benchmark_job_name(size_tier)

    try:
        result = run_cloud_throughput_benchmark(
            project=project,
            region=settings.gcp_region,
            temp_location=f"gs://{bucket}/dataflow/temp/",
            staging_location=f"gs://{bucket}/dataflow/staging/",
            input_subscription=input_subscription,
            results_table=results_table,
            setup_file=str(Path(PROJECT_ROOT) / "setup.py"),
            max_num_workers=1,
            job_name=job_name,
            service_account_email=settings.dataflow_worker_service_account,
        )
    except Exception as exc:  # noqa: BLE001 - never leak library internals to the API layer
        raise ThroughputBenchmarkSubmissionUnavailable("Could not submit the Dataflow job.") from exc

    return result
