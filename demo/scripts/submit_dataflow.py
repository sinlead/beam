#!/usr/bin/env python
"""Gated future Dataflow streaming job submission script.

By default this script ONLY prints the dry-run command it WOULD run. It
refuses to construct or submit anything unless all of the following are
supplied:

    --enable-cloud-mode
    --execute-dataflow-job
    --confirm-synthetic-sandbox-only I_CONFIRM_SYNTHETIC_SANDBOX_ONLY

It also requires full cloud configuration (see .env.example / preflight_cloud.py).

NOT executed as part of the initial sandbox build task.
"""
from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from dotenv import load_dotenv  # noqa: E402

from demo.shared.safety import REQUIRED_CLOUD_CONFIRMATION, CloudGateError, assert_cloud_gates_open  # noqa: E402

REQUIRED_ENV_VARS = [
    "GCP_PROJECT_ID",
    "GCP_REGION",
    "GCS_BUCKET",
    "PUBSUB_INPUT_SUBSCRIPTION",
    "PUBSUB_TELEMETRY_TOPIC",
    "BQ_DATASET",
    "BQ_METRICS_TABLE",
    "BQ_RUN_EVENTS_TABLE",
]


def build_dry_run_command(env: dict[str, str]) -> str:
    """Render the equivalent CLI command for display, using placeholders for any missing env var."""
    bucket = env.get("GCS_BUCKET", "<SANDBOX_BUCKET>")
    return (
        "python -m demo.pipeline.main "
        "--runner=DataflowRunner "
        "--streaming "
        f"--project={env.get('GCP_PROJECT_ID', '<GCP_PROJECT_ID>')} "
        f"--region={env.get('GCP_REGION', '<GCP_REGION>')} "
        f"--temp_location=gs://{bucket}/dataflow/temp/ "
        f"--staging_location=gs://{bucket}/dataflow/staging/ "
        f"--input_subscription={env.get('PUBSUB_INPUT_SUBSCRIPTION', '<PUBSUB_INPUT_SUBSCRIPTION>')} "
        f"--telemetry_topic={env.get('PUBSUB_TELEMETRY_TOPIC', '<PUBSUB_TELEMETRY_TOPIC>')} "
        f"--metrics_table={env.get('BQ_DATASET', '<BQ_DATASET>')}.{env.get('BQ_METRICS_TABLE', '<BQ_METRICS_TABLE>')} "
        f"--run_events_table={env.get('BQ_DATASET', '<BQ_DATASET>')}.{env.get('BQ_RUN_EVENTS_TABLE', '<BQ_RUN_EVENTS_TABLE>')}"
    )


def main() -> int:
    """Print the dry-run command; only submit the real Dataflow job if config and all gates pass."""
    load_dotenv()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--enable-cloud-mode", action="store_true", default=False)
    parser.add_argument("--execute-dataflow-job", action="store_true", default=False)
    parser.add_argument("--confirm-synthetic-sandbox-only", default=None)
    args = parser.parse_args()

    env = {name: os.environ.get(name, "") for name in REQUIRED_ENV_VARS}
    dry_run_command = build_dry_run_command(env)

    print("Dry-run Dataflow submission command (NOT executed):")
    print(f"  {dry_run_command}")
    print()

    missing_env = [name for name, value in env.items() if not value]
    if missing_env:
        print(f"[REFUSED] Missing required cloud configuration: {missing_env}")
        return 1

    # Only path to a real submission: all three cloud gates must be open.
    try:
        assert_cloud_gates_open(
            enable_cloud_mode=args.enable_cloud_mode,
            execute_cloud_pipeline=args.execute_dataflow_job,
            confirm_synthetic_sandbox_only=args.confirm_synthetic_sandbox_only,
        )
    except CloudGateError as exc:
        print(f"[REFUSED] {exc}")
        print(
            f"Re-run with --enable-cloud-mode --execute-dataflow-job "
            f"--confirm-synthetic-sandbox-only {REQUIRED_CLOUD_CONFIRMATION} "
            "to actually submit (only after the sandbox GCP resources exist)."
        )
        return 1

    print("All gates open and configuration present. Submitting the real Dataflow job...")
    from demo.pipeline.main import run_cloud

    bucket = env["GCS_BUCKET"]
    project = env["GCP_PROJECT_ID"]
    input_subscription = f"projects/{project}/subscriptions/{env['PUBSUB_INPUT_SUBSCRIPTION']}"
    telemetry_topic = f"projects/{project}/topics/{env['PUBSUB_TELEMETRY_TOPIC']}"
    metrics_table = f"{project}:{env['BQ_DATASET']}.{env['BQ_METRICS_TABLE']}"
    run_events_table = f"{project}:{env['BQ_DATASET']}.{env['BQ_RUN_EVENTS_TABLE']}"

    submission = run_cloud(
        project=project,
        region=env["GCP_REGION"],
        temp_location=f"gs://{bucket}/dataflow/temp/",
        staging_location=f"gs://{bucket}/dataflow/staging/",
        input_subscription=input_subscription,
        telemetry_topic=telemetry_topic,
        metrics_table=metrics_table,
        run_events_table=run_events_table,
        setup_file=str(PROJECT_ROOT / "setup.py"),
    )
    job_id = submission["job_id"]
    print(f"[SUBMITTED] Dataflow job id: {job_id}")

    from datetime import datetime, timezone

    from demo.app.cloud_job_registry import JobRegistryEntry, append_job_registry_entry

    append_job_registry_entry(
        JobRegistryEntry(
            job_id=job_id,
            job_name=submission["job_name"],
            region=env["GCP_REGION"],
            submitted_at=datetime.now(timezone.utc).isoformat(),
            job_state_at_submission="SUBMITTED",
            runner="DataflowRunner",
            mode="cloud",
            linked_run_ids=[],
        )
    )
    print(
        "Recorded this submission in runtime/cloud_job_registry.json so the "
        "dashboard's Real Dataflow Evidence tab can safely link to it."
    )
    print(
        "Remember to stop it after your demo: "
        f"python demo/scripts/stop_dataflow.py --job-id {job_id} --confirm-stop-sandbox-job"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
