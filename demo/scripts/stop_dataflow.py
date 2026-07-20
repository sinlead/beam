#!/usr/bin/env python
"""Gated future Dataflow job stop script.

By default this script ONLY prints the dry-run stop command. It requires
both --job-id and --confirm-stop-sandbox-job to actually attempt a stop.

Thin wrapper around app.dataflow_stop_service, which requests
cancellation via the regional Dataflow REST API through an
ADC-authenticated HTTP client -- no gcloud subprocess, no shell command.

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


def build_dry_run_command(job_id: str, project: str, region: str) -> str:
    """Render the equivalent gcloud command for display (this script never shells out to it)."""
    return f"gcloud dataflow jobs cancel {job_id} --project={project} --region={region}"


def main() -> int:
    """Print the dry-run stop command; only request cancellation if both gates and config pass."""
    load_dotenv()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--job-id", default=None, help="The Dataflow job id to stop.")
    parser.add_argument("--confirm-stop-sandbox-job", action="store_true", default=False)
    args = parser.parse_args()

    project = os.environ.get("GCP_PROJECT_ID", "<GCP_PROJECT_ID>")
    region = os.environ.get("GCP_REGION", "<GCP_REGION>")
    job_id = args.job_id or "<JOB_ID>"

    print("Dry-run Dataflow stop command (NOT executed):")
    print(f"  {build_dry_run_command(job_id, project, region)}")
    print()

    # Requires an explicit --job-id (never inferred) plus the confirm flag.
    if not args.job_id or not args.confirm_stop_sandbox_job:
        print("[REFUSED] Both --job-id and --confirm-stop-sandbox-job are required to stop a job.")
        return 1

    if project == "<GCP_PROJECT_ID>" or region == "<GCP_REGION>":
        print("[REFUSED] GCP_PROJECT_ID and GCP_REGION must be set (see .env.example).")
        return 1

    print("Gates satisfied. Requesting Dataflow job cancellation...")
    from demo.app.dataflow_stop_service import DataflowStopUnavailable, request_job_cancellation
    from demo.app.settings import get_settings

    try:
        state_after_request = request_job_cancellation(
            job_id=args.job_id, region=region, settings=get_settings()
        )
    except DataflowStopUnavailable as exc:
        print(f"[FAILED] {exc}")
        return 1

    print(f"[STOPPED] Requested cancellation of job {args.job_id}. Reported state: {state_after_request}")
    print("Cancellation is asynchronous -- check the native Dataflow UI to confirm a terminal state.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
