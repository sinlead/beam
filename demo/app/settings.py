"""Sandbox application settings.

Every cloud-related value is optional and has NO default. Local mode
never reads any of them. Cloud mode reads them only from environment
configuration (never from a browser request) and refuses to operate
unless every required value is present AND the three explicit cloud
gates are set. See shared.safety.assert_cloud_gates_open.
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()

# Repo root (three parents up from demo/app/settings.py) -- where .env/runtime/ live.
PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
RUNTIME_DIR = PROJECT_ROOT / "runtime"

_REQUIRED_CLOUD_VARS = (
    "GCP_PROJECT_ID",
    "GCP_REGION",
    "GCS_BUCKET",
    "PUBSUB_INPUT_SUBSCRIPTION",
    "PUBSUB_TELEMETRY_TOPIC",
    "PUBSUB_TELEMETRY_SUBSCRIPTION",
    "BQ_DATASET",
    "BQ_METRICS_TABLE",
    "BQ_RUN_EVENTS_TABLE",
)


@dataclass(frozen=True)
class Settings:
    """Server-side sandbox configuration, read fresh from the environment."""

    gcp_project_id: str | None
    gcp_region: str | None
    gcs_bucket: str | None
    pubsub_input_subscription: str | None
    pubsub_telemetry_topic: str | None
    pubsub_telemetry_subscription: str | None
    bq_dataset: str | None
    bq_metrics_table: str | None
    bq_run_events_table: str | None
    dataflow_worker_service_account: str | None
    enable_cloud_mode: bool
    execute_cloud_pipeline: bool
    confirm_synthetic_sandbox_only: str | None
    enable_live_dataflow_demo_ui: bool
    live_demo_confirmation: str | None
    live_demo_max_runtime_minutes: int

    @property
    def cloud_configuration_complete(self) -> bool:
        """True only if every required cloud env var is present (not blank)."""
        return all(
            getattr(self, name.lower()) not in (None, "")
            for name in (
                "gcp_project_id",
                "gcp_region",
                "gcs_bucket",
                "pubsub_input_subscription",
                "pubsub_telemetry_topic",
                "pubsub_telemetry_subscription",
                "bq_dataset",
                "bq_metrics_table",
                "bq_run_events_table",
            )
        )

    @property
    def cloud_gates_open(self) -> bool:
        """True only if all three explicit cloud safety gates are set."""
        from demo.shared.safety import REQUIRED_CLOUD_CONFIRMATION

        return (
            self.enable_cloud_mode
            and self.execute_cloud_pipeline
            and self.confirm_synthetic_sandbox_only == REQUIRED_CLOUD_CONFIRMATION
        )

    @property
    def cloud_mode_available(self) -> bool:
        """Whether cloud mode may be used at all right now."""
        return self.cloud_configuration_complete and self.cloud_gates_open

    @property
    def live_demo_armed(self) -> bool:
        """Whether the live-demo control plane is armed.

        Requires the two dedicated live-demo local settings AND the exact
        existing synthetic-sandbox cloud gates. The confirmation string is
        never exposed to the browser -- only the resulting True/False.
        """
        from demo.shared.safety import REQUIRED_CLOUD_CONFIRMATION

        return (
            self.enable_live_dataflow_demo_ui
            and self.live_demo_confirmation == REQUIRED_CLOUD_CONFIRMATION
            and self.cloud_gates_open
        )


def _bool_env(name: str) -> bool:
    """Parses a truthy environment variable ("1"/"true"/"yes"), defaulting to False."""
    return os.environ.get(name, "").strip().lower() in {"1", "true", "yes"}


def _int_env(name: str, default: int) -> int:
    """Parses an integer environment variable, falling back to ``default`` if unset/invalid."""
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError:
        return default


def get_settings() -> Settings:
    """Reads settings fresh from the environment every call.

    Kept cheap and side-effect free so tests can monkeypatch environment
    variables between calls without needing a cache-busting mechanism.
    """
    return Settings(
        gcp_project_id=os.environ.get("GCP_PROJECT_ID"),
        gcp_region=os.environ.get("GCP_REGION"),
        gcs_bucket=os.environ.get("GCS_BUCKET"),
        pubsub_input_subscription=os.environ.get("PUBSUB_INPUT_SUBSCRIPTION"),
        pubsub_telemetry_topic=os.environ.get("PUBSUB_TELEMETRY_TOPIC"),
        pubsub_telemetry_subscription=os.environ.get("PUBSUB_TELEMETRY_SUBSCRIPTION"),
        bq_dataset=os.environ.get("BQ_DATASET"),
        bq_metrics_table=os.environ.get("BQ_METRICS_TABLE"),
        bq_run_events_table=os.environ.get("BQ_RUN_EVENTS_TABLE"),
        dataflow_worker_service_account=os.environ.get("DATAFLOW_WORKER_SERVICE_ACCOUNT"),
        enable_cloud_mode=_bool_env("ENABLE_CLOUD_MODE"),
        execute_cloud_pipeline=_bool_env("EXECUTE_CLOUD_PIPELINE"),
        confirm_synthetic_sandbox_only=os.environ.get("CONFIRM_SYNTHETIC_SANDBOX_ONLY"),
        enable_live_dataflow_demo_ui=_bool_env("ENABLE_LIVE_DATAFLOW_DEMO_UI"),
        live_demo_confirmation=os.environ.get("LIVE_DEMO_CONFIRMATION"),
        live_demo_max_runtime_minutes=_int_env("LIVE_DEMO_MAX_RUNTIME_MINUTES", 15),
    )
