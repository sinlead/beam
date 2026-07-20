"""Tests that the real subprocess command lines built for the Java/Go legs
of the Language Benchmark actually contain the flags Dataflow submission
depends on.

Added after a real bug: the Go submission command was missing
--runner=dataflow, so `go run` silently defaulted to the local "prism"
runner instead of submitting to Dataflow -- none of the mocked
service-layer tests caught it because they mock
submit_language_benchmark_job_go itself, never inspecting the constructed
subprocess.run() argv. These tests intercept subprocess.run directly so a
similarly-missing/misspelled flag fails loudly here instead of only
surfacing against a real Dataflow submission.
"""
from __future__ import annotations

from unittest import mock

import pytest

from app.language_benchmark_go_submission import submit_language_benchmark_job_go
from app.language_benchmark_java_submission import submit_language_benchmark_job_java
from app.settings import Settings


def _settings(**overrides) -> Settings:
    base = dict(
        gcp_project_id="sandbox-project",
        gcp_region="northamerica-northeast2",
        gcs_bucket="sandbox-bucket",
        pubsub_input_subscription=None,
        pubsub_telemetry_topic=None,
        pubsub_telemetry_subscription=None,
        bq_dataset="beam_sandbox_demo",
        bq_metrics_table="demo_metrics",
        bq_run_events_table="demo_run_events",
        dataflow_worker_service_account="beam-sandbox-dataflow-worker@sandbox-project.iam.gserviceaccount.com",
        enable_cloud_mode=True,
        execute_cloud_pipeline=True,
        confirm_synthetic_sandbox_only="I_CONFIRM_SYNTHETIC_SANDBOX_ONLY",
        enable_live_dataflow_demo_ui=False,
        live_demo_confirmation=None,
        live_demo_max_runtime_minutes=15,
        language_benchmark_mvn_executable="mvn.cmd",
        language_benchmark_go_executable="go.exe",
        language_benchmark_java_home=None,
    )
    base.update(overrides)
    return Settings(**base)


def _mock_completed_process(stdout: str, returncode: int = 0):
    result = mock.Mock()
    result.returncode = returncode
    result.stdout = stdout
    result.stderr = ""
    return result


def test_go_submission_command_selects_the_dataflow_runner():
    """--runner=dataflow is required -- without it, `go run` defaults to
    the local prism runner and never reaches real Dataflow at all."""
    with mock.patch(
        "subprocess.run",
        return_value=_mock_completed_process("LANGUAGE_BENCHMARK_JOB_ID=job-go-1\n"),
    ) as run_mock:
        result = submit_language_benchmark_job_go(
            project="sandbox-project",
            region="northamerica-northeast2",
            staging_location="gs://sandbox-bucket/dataflow/staging/",
            temp_location="gs://sandbox-bucket/dataflow/temp/",
            input_subscription="sandbox-language-benchmark-events-sub",
            output_table="sandbox-project:beam_sandbox_demo.demo_language_benchmark_results",
            service_account_email="beam-sandbox-dataflow-worker@sandbox-project.iam.gserviceaccount.com",
            job_name="sandbox-language-benchmark-go-x",
            max_num_workers=1,
            settings=_settings(),
        )

    assert result == {"job_id": "job-go-1", "job_name": "sandbox-language-benchmark-go-x"}
    command = run_mock.call_args.args[0]
    assert "--runner=dataflow" in command
    assert "--async" in command
    assert any(arg.startswith("--project=") for arg in command)
    assert any(arg.startswith("--region=") for arg in command)
    assert any(arg == "--input_subscription=sandbox-language-benchmark-events-sub" for arg in command)


def test_go_submission_raises_when_no_job_id_printed():
    with mock.patch(
        "subprocess.run", return_value=_mock_completed_process("no sentinel line here\n")
    ):
        with pytest.raises(Exception):
            submit_language_benchmark_job_go(
                project="sandbox-project",
                region="northamerica-northeast2",
                staging_location="gs://sandbox-bucket/dataflow/staging/",
                temp_location="gs://sandbox-bucket/dataflow/temp/",
                input_subscription="sandbox-language-benchmark-events-sub",
                output_table="sandbox-project:beam_sandbox_demo.demo_language_benchmark_results",
                service_account_email="beam-sandbox-dataflow-worker@sandbox-project.iam.gserviceaccount.com",
                job_name="sandbox-language-benchmark-go-x",
                max_num_workers=1,
                settings=_settings(),
            )


def test_java_submission_command_includes_required_dataflow_options():
    with mock.patch(
        "subprocess.run",
        return_value=_mock_completed_process(
            "LANGUAGE_BENCHMARK_JOB_ID=job-java-1\nLANGUAGE_BENCHMARK_JOB_NAME=sandbox-language-benchmark-java-x\n"
        ),
    ) as run_mock:
        result = submit_language_benchmark_job_java(
            project="sandbox-project",
            region="northamerica-northeast2",
            staging_location="gs://sandbox-bucket/dataflow/staging/",
            temp_location="gs://sandbox-bucket/dataflow/temp/",
            input_subscription="projects/sandbox-project/subscriptions/sandbox-language-benchmark-events-sub",
            output_table="sandbox-project:beam_sandbox_demo.demo_language_benchmark_results",
            service_account_email="beam-sandbox-dataflow-worker@sandbox-project.iam.gserviceaccount.com",
            job_name="sandbox-language-benchmark-java-x",
            max_num_workers=1,
            settings=_settings(),
        )

    assert result == {"job_id": "job-java-1", "job_name": "sandbox-language-benchmark-java-x"}
    command = run_mock.call_args.args[0]
    exec_args = next(arg for arg in command if arg.startswith("-Dexec.args="))
    assert "--project=sandbox-project" in exec_args
    assert "--region=northamerica-northeast2" in exec_args
    assert "--serviceAccount=beam-sandbox-dataflow-worker@sandbox-project.iam.gserviceaccount.com" in exec_args
    assert (
        "--inputSubscription=projects/sandbox-project/subscriptions/sandbox-language-benchmark-events-sub"
        in exec_args
    )


def test_java_submission_raises_when_no_job_id_printed():
    with mock.patch(
        "subprocess.run", return_value=_mock_completed_process("no sentinel line here\n")
    ):
        with pytest.raises(Exception):
            submit_language_benchmark_job_java(
                project="sandbox-project",
                region="northamerica-northeast2",
                staging_location="gs://sandbox-bucket/dataflow/staging/",
                temp_location="gs://sandbox-bucket/dataflow/temp/",
                input_subscription="projects/sandbox-project/subscriptions/sandbox-language-benchmark-events-sub",
                output_table="sandbox-project:beam_sandbox_demo.demo_language_benchmark_results",
                service_account_email="beam-sandbox-dataflow-worker@sandbox-project.iam.gserviceaccount.com",
                job_name="sandbox-language-benchmark-java-x",
                max_num_workers=1,
                settings=_settings(),
            )
