#!/usr/bin/env python
"""Read-only preflight check for future cloud configuration.

Run only when the user explicitly chooses to, later, after a sandbox GCP
project/resources exist. Verifies presence and basic format of required
configuration. NEVER creates, modifies, or contacts any cloud resource.
"""
from __future__ import annotations

import os
import re
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from dotenv import load_dotenv  # noqa: E402

REQUIRED_VARS = [
    "GCP_PROJECT_ID",
    "GCP_REGION",
    "GCS_BUCKET",
    "PUBSUB_INPUT_SUBSCRIPTION",
    "PUBSUB_TELEMETRY_TOPIC",
    "PUBSUB_TELEMETRY_SUBSCRIPTION",
    "BQ_DATASET",
    "BQ_METRICS_TABLE",
    "BQ_RUN_EVENTS_TABLE",
]

_PROJECT_ID_RE = re.compile(r"^[a-z][a-z0-9-]{4,28}[a-z0-9]$")
_REGION_RE = re.compile(r"^[a-z]+-[a-z]+\d$")
_BUCKET_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{1,61}[a-z0-9]$")


def main() -> int:
    """Check required cloud env vars are present and well-formed; never contacts GCP."""
    load_dotenv()
    print("Read-only cloud preflight check. No cloud resource will be created or contacted.")
    print()

    missing = [name for name in REQUIRED_VARS if not os.environ.get(name)]
    if missing:
        print(f"[FAIL] Missing required configuration: {missing}")
        print("Set these in a local .env file (see .env.example) before proceeding.")
        return 1

    problems = []
    project_id = os.environ["GCP_PROJECT_ID"]
    if not _PROJECT_ID_RE.match(project_id):
        problems.append(f"GCP_PROJECT_ID '{project_id}' does not look like a valid project id")

    region = os.environ["GCP_REGION"]
    if not _REGION_RE.match(region):
        problems.append(f"GCP_REGION '{region}' does not look like a valid region (e.g. us-central1)")

    bucket = os.environ["GCS_BUCKET"]
    if not _BUCKET_RE.match(bucket):
        problems.append(f"GCS_BUCKET '{bucket}' does not look like a valid bucket name")

    if problems:
        for problem in problems:
            print(f"[FAIL] {problem}")
        return 1

    print("[PASS] All required cloud configuration variables are present and well-formed.")
    print()
    print("This script did not create, modify, or contact any cloud resource.")
    print("Next step (only after explicit approval): review demo/infra/README_CLOUD_SETUP.md.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
