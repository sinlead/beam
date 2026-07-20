"""Pipeline options shared by DirectRunner (today) and DataflowRunner (future).

Cloud arguments have NO defaults on purpose -- see the "Non-negotiable
sandbox rules" in the project README. Nothing here ever hardcodes a
project id, bucket, topic, subscription, dataset, or table name.
"""
from __future__ import annotations

from apache_beam.options.pipeline_options import PipelineOptions


class SandboxPipelineOptions(PipelineOptions):
    """Adds the sandbox's local + future-cloud arguments to Beam's own options."""

    @classmethod
    def _add_argparse_args(cls, parser) -> None:
        """Register local-mode, cloud-mode, and cloud-confirmation-gate CLI arguments."""
        # --- Local (DirectRunner) mode -------------------------------------
        parser.add_argument(
            "--input_jsonl",
            default=None,
            help="Local path to a synthetic-event JSONL file (local mode only).",
        )
        parser.add_argument(
            "--output_dir",
            default=None,
            help="Local directory to write metrics.jsonl / telemetry.jsonl (local mode only).",
        )
        parser.add_argument("--scenario", default=None, help="Scenario name for this run.")
        parser.add_argument("--run_id", default=None, help="Synthetic run id for this run.")

        # --- Future cloud (DataflowRunner streaming) mode -------------------
        # No defaults are provided for any of these. All must be supplied
        # explicitly by scripts/submit_dataflow.py, which itself refuses to
        # run without the three explicit cloud confirmation gates.
        parser.add_argument("--input_subscription", default=None)
        parser.add_argument("--telemetry_topic", default=None)
        parser.add_argument("--metrics_table", default=None)
        parser.add_argument("--run_events_table", default=None)

        # --- Cloud confirmation gates ---------------------------------------
        parser.add_argument("--enable_cloud_mode", action="store_true", default=False)
        parser.add_argument("--execute_cloud_pipeline", action="store_true", default=False)
        parser.add_argument("--confirm_synthetic_sandbox_only", default=None)
