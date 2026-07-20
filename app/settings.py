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

from pipeline.pii_hash import DEFAULT_DEMO_HMAC_KEY

load_dotenv()

PROJECT_ROOT = Path(__file__).resolve().parent.parent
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
# BQ_PII_HASH_TABLE is intentionally NOT in _REQUIRED_CLOUD_VARS: the PII
# hash demo branch always runs locally with no configuration, and in cloud
# mode it stays fully optional (opt-in) so existing cloud/live-demo
# deployments keep working unchanged until this table is explicitly created
# and configured. See pipeline.main.run_cloud's pii_hash_table parameter.


@dataclass(frozen=True)
class Settings:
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
    # Optional, defaulted: existing callers that construct Settings without
    # these two (e.g. test helpers predating this feature) keep working
    # unchanged -- see the _REQUIRED_CLOUD_VARS comment above.
    bq_pii_hash_table: str | None = None
    pii_demo_hmac_key: str = DEFAULT_DEMO_HMAC_KEY
    # Optional, defaulted: throughput benchmark tab (see
    # docs/throughput_benchmark_runbook.md). Dedicated Pub/Sub + BigQuery
    # resources -- never shared with the four-scenario pipeline's own
    # PUBSUB_INPUT_SUBSCRIPTION/BQ_METRICS_TABLE etc.
    pubsub_benchmark_topic: str | None = None
    pubsub_benchmark_subscription: str | None = None
    bq_throughput_benchmark_table: str | None = None
    enable_throughput_benchmark_ui: bool = False
    throughput_benchmark_confirmation: str | None = None
    throughput_benchmark_max_runtime_minutes: int = 10
    throughput_benchmark_message_count: int = 5
    # Optional, defaulted: language benchmark tab (see
    # docs/language_benchmark_runbook.md). Dedicated Pub/Sub + BigQuery
    # resources -- never shared with the throughput-benchmark or
    # four-scenario pipeline's own resources.
    pubsub_language_benchmark_topic: str | None = None
    pubsub_language_benchmark_subscription: str | None = None
    bq_language_benchmark_table: str | None = None
    enable_language_benchmark_ui: bool = False
    language_benchmark_confirmation: str | None = None
    language_benchmark_max_runtime_minutes: int = 10
    language_benchmark_size_tier: str = "10KB"
    language_benchmark_message_count: int = 20
    language_benchmark_mvn_executable: str | None = None
    language_benchmark_go_executable: str | None = None
    language_benchmark_java_home: str | None = None
    # Optional, defaulted: Continuous Query demo tab (see
    # docs/continuous_query_demo_runbook.md). Deliberately the OPPOSITE
    # safety pattern from every other cloud feature here -- raw mock data
    # lands in real BigQuery storage before being hashed. Requires a real
    # BigQuery Enterprise-edition CONTINUOUS reservation assignment
    # (provisioned manually, see the runbook), never created by this code.
    bq_continuous_query_raw_table: str | None = None
    bq_continuous_query_results_table: str | None = None
    continuous_query_reservation_id: str | None = None
    enable_continuous_query_ui: bool = False
    continuous_query_confirmation: str | None = None
    continuous_query_max_runtime_minutes: int = 5
    # Fixed at 20 by default -- matches LANGUAGE_BENCHMARK_MESSAGE_COUNT so
    # this demo's elapsed-time/resource numbers are directly comparable to
    # the Language Benchmark tab's Python data point, message-for-message.
    continuous_query_message_count: int = 20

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
        from shared.safety import REQUIRED_CLOUD_CONFIRMATION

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
        from shared.safety import REQUIRED_CLOUD_CONFIRMATION

        return (
            self.enable_live_dataflow_demo_ui
            and self.live_demo_confirmation == REQUIRED_CLOUD_CONFIRMATION
            and self.cloud_gates_open
        )

    @property
    def throughput_benchmark_configuration_complete(self) -> bool:
        """True only if every required throughput-benchmark env var is
        present (not blank). Unlike bq_pii_hash_table, the results table is
        NOT optional for this feature -- without it there is nowhere to
        write results."""
        return (
            self.gcp_project_id not in (None, "")
            and self.gcp_region not in (None, "")
            and self.gcs_bucket not in (None, "")
            and self.pubsub_benchmark_topic not in (None, "")
            and self.pubsub_benchmark_subscription not in (None, "")
            and self.bq_dataset not in (None, "")
            and self.bq_throughput_benchmark_table not in (None, "")
        )

    @property
    def throughput_benchmark_armed(self) -> bool:
        """Whether the throughput-benchmark control plane is armed.

        Mirrors live_demo_armed's shape: requires the two dedicated local
        settings, the throughput-benchmark-specific resource configuration,
        a configured worker service account, AND the exact existing
        synthetic-sandbox cloud gates.
        """
        from shared.safety import REQUIRED_CLOUD_CONFIRMATION

        return (
            self.enable_throughput_benchmark_ui
            and self.throughput_benchmark_confirmation == REQUIRED_CLOUD_CONFIRMATION
            and self.cloud_gates_open
            and self.throughput_benchmark_configuration_complete
            and bool(self.dataflow_worker_service_account)
        )

    @property
    def language_benchmark_configuration_complete(self) -> bool:
        """True only if every required language-benchmark env var is
        present (not blank). Like the throughput-benchmark table, the
        results table is NOT optional -- without it there is nowhere to
        write results."""
        return (
            self.gcp_project_id not in (None, "")
            and self.gcp_region not in (None, "")
            and self.gcs_bucket not in (None, "")
            and self.pubsub_language_benchmark_topic not in (None, "")
            and self.pubsub_language_benchmark_subscription not in (None, "")
            and self.bq_dataset not in (None, "")
            and self.bq_language_benchmark_table not in (None, "")
        )

    @property
    def language_benchmark_armed(self) -> bool:
        """Whether the language-benchmark control plane is armed.

        Mirrors throughput_benchmark_armed's shape: requires the two
        dedicated local settings, the language-benchmark-specific resource
        configuration, a configured worker service account, AND the exact
        existing synthetic-sandbox cloud gates.
        """
        from shared.safety import REQUIRED_CLOUD_CONFIRMATION

        return (
            self.enable_language_benchmark_ui
            and self.language_benchmark_confirmation == REQUIRED_CLOUD_CONFIRMATION
            and self.cloud_gates_open
            and self.language_benchmark_configuration_complete
            and bool(self.dataflow_worker_service_account)
        )

    @property
    def continuous_query_configuration_complete(self) -> bool:
        """True only if every required continuous-query env var is present
        (not blank). Both tables and the reservation id are required --
        without them there is nowhere to land data or run the query."""
        return (
            self.gcp_project_id not in (None, "")
            and self.gcp_region not in (None, "")
            and self.bq_dataset not in (None, "")
            and self.bq_continuous_query_raw_table not in (None, "")
            and self.bq_continuous_query_results_table not in (None, "")
            and self.continuous_query_reservation_id not in (None, "")
        )

    @property
    def continuous_query_armed(self) -> bool:
        """Whether the Continuous Query demo control plane is armed.

        Mirrors throughput_benchmark_armed's shape, minus the worker
        service account requirement (this feature never submits a Dataflow
        job or uses the sandbox worker identity -- it runs as the
        dashboard's own ADC user, same as every other read-only cloud call
        in this app).
        """
        from shared.safety import REQUIRED_CLOUD_CONFIRMATION

        return (
            self.enable_continuous_query_ui
            and self.continuous_query_confirmation == REQUIRED_CLOUD_CONFIRMATION
            and self.cloud_gates_open
            and self.continuous_query_configuration_complete
        )


def _bool_env(name: str) -> bool:
    return os.environ.get(name, "").strip().lower() in {"1", "true", "yes"}


def _int_env(name: str, default: int) -> int:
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
        bq_pii_hash_table=os.environ.get("BQ_PII_HASH_TABLE") or None,
        pii_demo_hmac_key=os.environ.get("PII_DEMO_HMAC_KEY") or DEFAULT_DEMO_HMAC_KEY,
        dataflow_worker_service_account=os.environ.get("DATAFLOW_WORKER_SERVICE_ACCOUNT"),
        enable_cloud_mode=_bool_env("ENABLE_CLOUD_MODE"),
        execute_cloud_pipeline=_bool_env("EXECUTE_CLOUD_PIPELINE"),
        confirm_synthetic_sandbox_only=os.environ.get("CONFIRM_SYNTHETIC_SANDBOX_ONLY"),
        enable_live_dataflow_demo_ui=_bool_env("ENABLE_LIVE_DATAFLOW_DEMO_UI"),
        live_demo_confirmation=os.environ.get("LIVE_DEMO_CONFIRMATION"),
        live_demo_max_runtime_minutes=_int_env("LIVE_DEMO_MAX_RUNTIME_MINUTES", 15),
        pubsub_benchmark_topic=os.environ.get("PUBSUB_BENCHMARK_TOPIC") or None,
        pubsub_benchmark_subscription=os.environ.get("PUBSUB_BENCHMARK_SUBSCRIPTION") or None,
        bq_throughput_benchmark_table=os.environ.get("BQ_THROUGHPUT_BENCHMARK_TABLE") or None,
        enable_throughput_benchmark_ui=_bool_env("ENABLE_THROUGHPUT_BENCHMARK_UI"),
        throughput_benchmark_confirmation=os.environ.get("THROUGHPUT_BENCHMARK_CONFIRMATION"),
        throughput_benchmark_max_runtime_minutes=_int_env(
            "THROUGHPUT_BENCHMARK_MAX_RUNTIME_MINUTES", 10
        ),
        throughput_benchmark_message_count=_int_env("THROUGHPUT_BENCHMARK_MESSAGE_COUNT", 5),
        pubsub_language_benchmark_topic=os.environ.get("PUBSUB_LANGUAGE_BENCHMARK_TOPIC") or None,
        pubsub_language_benchmark_subscription=(
            os.environ.get("PUBSUB_LANGUAGE_BENCHMARK_SUBSCRIPTION") or None
        ),
        bq_language_benchmark_table=os.environ.get("BQ_LANGUAGE_BENCHMARK_TABLE") or None,
        enable_language_benchmark_ui=_bool_env("ENABLE_LANGUAGE_BENCHMARK_UI"),
        language_benchmark_confirmation=os.environ.get("LANGUAGE_BENCHMARK_CONFIRMATION"),
        language_benchmark_max_runtime_minutes=_int_env(
            "LANGUAGE_BENCHMARK_MAX_RUNTIME_MINUTES", 10
        ),
        language_benchmark_size_tier=os.environ.get("LANGUAGE_BENCHMARK_SIZE_TIER") or "10KB",
        language_benchmark_message_count=_int_env("LANGUAGE_BENCHMARK_MESSAGE_COUNT", 20),
        language_benchmark_mvn_executable=os.environ.get("LANGUAGE_BENCHMARK_MVN_EXECUTABLE") or None,
        language_benchmark_go_executable=os.environ.get("LANGUAGE_BENCHMARK_GO_EXECUTABLE") or None,
        language_benchmark_java_home=os.environ.get("LANGUAGE_BENCHMARK_JAVA_HOME") or None,
        bq_continuous_query_raw_table=os.environ.get("BQ_CONTINUOUS_QUERY_RAW_TABLE") or None,
        bq_continuous_query_results_table=os.environ.get("BQ_CONTINUOUS_QUERY_RESULTS_TABLE") or None,
        continuous_query_reservation_id=os.environ.get("CONTINUOUS_QUERY_RESERVATION_ID") or None,
        enable_continuous_query_ui=_bool_env("ENABLE_CONTINUOUS_QUERY_UI"),
        continuous_query_confirmation=os.environ.get("CONTINUOUS_QUERY_CONFIRMATION"),
        continuous_query_max_runtime_minutes=_int_env("CONTINUOUS_QUERY_MAX_RUNTIME_MINUTES", 5),
        continuous_query_message_count=_int_env("CONTINUOUS_QUERY_MESSAGE_COUNT", 20),
    )
