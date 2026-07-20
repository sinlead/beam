#!/usr/bin/env python
"""Runs one synthetic scenario through the real Beam pipeline with DirectRunner.

Usage:
    python demo/scripts/run_local_demo.py --scenario healthy_shadow_run

Never calls any cloud API. Never requires ADC, a GCP project, Pub/Sub,
BigQuery, or GCS. Writes only sanitized local artifacts under
runtime/<run_id>/ and prints only a safe aggregate summary.
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from demo.app.local_run_store import get_local_metrics, get_local_telemetry  # noqa: E402
from demo.app import local_run_store  # noqa: E402
from demo.shared.scenario_models import ScenarioName  # noqa: E402


def main() -> None:
    """Parse CLI args, run the chosen scenario locally, and print a sanitized summary."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--scenario",
        required=True,
        choices=[scenario.value for scenario in ScenarioName],
        help="Which of the four deterministic synthetic scenarios to run.",
    )
    args = parser.parse_args()
    scenario = ScenarioName(args.scenario)

    print(f"Running synthetic scenario '{scenario.value}' with DirectRunner...")
    summary = local_run_store.create_local_run(scenario)

    print()
    print("=== Run summary (sanitized) ===")
    print(f"run_id:               {summary.run_id}")
    print(f"scenario:             {summary.scenario.value}")
    print(f"runner:               {summary.runner}")
    print(f"synthetic_shop_id:    {summary.synthetic_shop_id}")
    print(f"metric_date:          {summary.metric_date}")
    print(f"status:               {summary.status}")
    print(f"metric_row_count:     {summary.metric_row_count}")
    print(f"invalid_record_count: {summary.invalid_record_count}")

    metrics = get_local_metrics(summary.run_id) or []
    if metrics:
        row = metrics[0]
        print()
        print("=== Sandbox x1-x6 metrics ===")
        print(f"sessions_count (x1):      {row['sessions_count']}")
        print(f"conversion_rate (x2):     {row['conversion_rate']}")
        print(f"order_count (x3):         {row['order_count']}")
        print(f"average_order_value (x4): {row['average_order_value']}")
        print(f"revenue (x5):             {row['revenue']}")
        print(f"registered_members (x6):  {row['registered_members']}")
        print(f"reconciliation_status:    {row['reconciliation_status']}")

    telemetry = get_local_telemetry(summary.run_id) or []
    print()
    print(f"=== Telemetry timeline ({len(telemetry)} sanitized events) ===")
    for event in telemetry:
        print(
            f"  [{event['sequence']}] {event['stage']:<14} "
            f"status={event['status']:<10} count_delta={event['count_delta']:<4} "
            f"reason={event.get('reason_code') or '-'}"
        )

    artifacts_dir = PROJECT_ROOT / "runtime" / summary.run_id
    print()
    print(f"Sanitized artifacts written to: {artifacts_dir}")
    print("  metrics.jsonl, telemetry.jsonl, invalid_summary.json, run_manifest.json")


if __name__ == "__main__":
    main()
