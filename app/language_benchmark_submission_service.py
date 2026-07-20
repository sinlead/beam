"""Backend service wrapping the real, gated language-benchmark Dataflow
submission capability -- dispatches to one of three implementations
(Python in-process, Java subprocess, Go subprocess) depending on
``language``, but shares one gating/naming/config path across all three.

Mirrors app/throughput_benchmark_submission_service.py. Every parameter
that reaches the actual pipeline submission is derived from ``Settings``
(server-side environment configuration) -- never from a browser request.
The only external input accepted is a ``Language`` value.
"""
from __future__ import annotations

import secrets
import time
from pathlib import Path

from app.language_benchmark_models import Language
from app.settings import PROJECT_ROOT, Settings
from shared.safety import CloudGateError, assert_cloud_gates_open


class LanguageBenchmarkSubmissionUnavailable(RuntimeError):
    """Raised when a language-benchmark Dataflow submission cannot proceed safely."""


def build_language_benchmark_job_name(language: Language) -> str:
    """``sandbox-language-benchmark-<language>-<UTC timestamp>-<short random suffix>``."""
    timestamp = time.strftime("%Y%m%dt%H%M%Sz", time.gmtime())
    suffix = secrets.token_hex(3)
    return f"sandbox-language-benchmark-{language.value.lower()}-{timestamp}-{suffix}"


def submit_language_benchmark_job(*, language: Language, settings: Settings) -> dict[str, str]:
    """Submits exactly one real DataflowRunner streaming job for one
    language-benchmark run, in whichever SDK ``language`` selects.

    Requires full language-benchmark configuration, the three synthetic-
    sandbox cloud gates, and a configured dedicated worker service account.
    Returns ``{"job_id": ..., "job_name": ...}``. Never accepts a project,
    region, bucket, topic, subscription, table, or worker count from a
    caller -- all of that comes from ``settings`` only.
    """
    if not settings.language_benchmark_configuration_complete:
        raise LanguageBenchmarkSubmissionUnavailable("Cloud configuration is incomplete.")
    try:
        assert_cloud_gates_open(
            enable_cloud_mode=settings.enable_cloud_mode,
            execute_cloud_pipeline=settings.execute_cloud_pipeline,
            confirm_synthetic_sandbox_only=settings.confirm_synthetic_sandbox_only,
        )
    except CloudGateError as exc:
        raise LanguageBenchmarkSubmissionUnavailable(str(exc)) from exc
    if not settings.dataflow_worker_service_account:
        raise LanguageBenchmarkSubmissionUnavailable(
            "Dataflow worker service account is not configured."
        )

    bucket = settings.gcs_bucket
    project = settings.gcp_project_id
    region = settings.gcp_region
    staging_location = f"gs://{bucket}/dataflow/staging/"
    temp_location = f"gs://{bucket}/dataflow/temp/"
    results_table = f"{project}:{settings.bq_dataset}.{settings.bq_language_benchmark_table}"
    job_name = build_language_benchmark_job_name(language)
    max_num_workers = 1

    try:
        if language is Language.PYTHON:
            from pipeline.language_benchmark_python import run_cloud_language_benchmark_python

            input_subscription = (
                f"projects/{project}/subscriptions/{settings.pubsub_language_benchmark_subscription}"
            )
            result = run_cloud_language_benchmark_python(
                project=project,
                region=region,
                temp_location=temp_location,
                staging_location=staging_location,
                input_subscription=input_subscription,
                results_table=results_table,
                setup_file=str(Path(PROJECT_ROOT) / "setup.py"),
                max_num_workers=max_num_workers,
                job_name=job_name,
                service_account_email=settings.dataflow_worker_service_account,
            )
        elif language is Language.JAVA:
            from app.language_benchmark_java_submission import submit_language_benchmark_job_java

            input_subscription = (
                f"projects/{project}/subscriptions/{settings.pubsub_language_benchmark_subscription}"
            )
            result = submit_language_benchmark_job_java(
                project=project,
                region=region,
                staging_location=staging_location,
                temp_location=temp_location,
                input_subscription=input_subscription,
                output_table=results_table,
                service_account_email=settings.dataflow_worker_service_account,
                job_name=job_name,
                max_num_workers=max_num_workers,
                settings=settings,
            )
        elif language is Language.GO:
            from app.language_benchmark_go_submission import submit_language_benchmark_job_go

            result = submit_language_benchmark_job_go(
                project=project,
                region=region,
                staging_location=staging_location,
                temp_location=temp_location,
                # Bare subscription name -- pubsubio.Read takes project and
                # subscription separately (see that module's docstring).
                input_subscription=settings.pubsub_language_benchmark_subscription,
                output_table=results_table,
                service_account_email=settings.dataflow_worker_service_account,
                job_name=job_name,
                max_num_workers=max_num_workers,
                settings=settings,
            )
        else:  # pragma: no cover - Language is an exhaustive enum
            raise LanguageBenchmarkSubmissionUnavailable(f"Unsupported language: {language}")
    except Exception as exc:  # noqa: BLE001 - never leak library internals to the API layer
        raise LanguageBenchmarkSubmissionUnavailable("Could not submit the Dataflow job.") from exc

    return result
