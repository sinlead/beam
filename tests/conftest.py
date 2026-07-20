import sys
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))


@pytest.fixture(autouse=True)
def _isolated_runtime_dir(tmp_path, monkeypatch):
    """Every test gets its own throwaway runtime dir instead of the real one."""
    import app.local_run_store as local_run_store
    import app.settings as settings

    monkeypatch.setattr(settings, "RUNTIME_DIR", tmp_path)
    monkeypatch.setattr(local_run_store, "RUNTIME_DIR", tmp_path)
    yield tmp_path


@pytest.fixture(autouse=True)
def _no_cloud_env(monkeypatch):
    """Ensure no cloud env vars leak in from the developer's shell or a real
    local .env file during tests. Several scripts call load_dotenv() fresh
    inside their own main(), which would otherwise re-read this project's
    real .env (containing actual sandbox GCP resource names) mid-test."""
    monkeypatch.setattr("dotenv.load_dotenv", lambda *args, **kwargs: False)
    for name in (
        "GCP_PROJECT_ID",
        "GCP_REGION",
        "GCS_BUCKET",
        "PUBSUB_INPUT_SUBSCRIPTION",
        "PUBSUB_TELEMETRY_TOPIC",
        "PUBSUB_TELEMETRY_SUBSCRIPTION",
        "BQ_DATASET",
        "BQ_METRICS_TABLE",
        "BQ_RUN_EVENTS_TABLE",
        "BQ_PII_HASH_TABLE",
        "PII_DEMO_HMAC_KEY",
        "DATAFLOW_WORKER_SERVICE_ACCOUNT",
        "ENABLE_CLOUD_MODE",
        "EXECUTE_CLOUD_PIPELINE",
        "CONFIRM_SYNTHETIC_SANDBOX_ONLY",
        "ENABLE_LIVE_DATAFLOW_DEMO_UI",
        "LIVE_DEMO_CONFIRMATION",
        "LIVE_DEMO_MAX_RUNTIME_MINUTES",
        "PUBSUB_BENCHMARK_TOPIC",
        "PUBSUB_BENCHMARK_SUBSCRIPTION",
        "BQ_THROUGHPUT_BENCHMARK_TABLE",
        "ENABLE_THROUGHPUT_BENCHMARK_UI",
        "THROUGHPUT_BENCHMARK_CONFIRMATION",
        "THROUGHPUT_BENCHMARK_MAX_RUNTIME_MINUTES",
        "THROUGHPUT_BENCHMARK_MESSAGE_COUNT",
        "PUBSUB_LANGUAGE_BENCHMARK_TOPIC",
        "PUBSUB_LANGUAGE_BENCHMARK_SUBSCRIPTION",
        "BQ_LANGUAGE_BENCHMARK_TABLE",
        "ENABLE_LANGUAGE_BENCHMARK_UI",
        "LANGUAGE_BENCHMARK_CONFIRMATION",
        "LANGUAGE_BENCHMARK_MAX_RUNTIME_MINUTES",
        "LANGUAGE_BENCHMARK_SIZE_TIER",
        "LANGUAGE_BENCHMARK_MESSAGE_COUNT",
        "LANGUAGE_BENCHMARK_MVN_EXECUTABLE",
        "LANGUAGE_BENCHMARK_GO_EXECUTABLE",
        "LANGUAGE_BENCHMARK_JAVA_HOME",
        "BQ_CONTINUOUS_QUERY_RAW_TABLE",
        "BQ_CONTINUOUS_QUERY_RESULTS_TABLE",
        "CONTINUOUS_QUERY_RESERVATION_ID",
        "ENABLE_CONTINUOUS_QUERY_UI",
        "CONTINUOUS_QUERY_CONFIRMATION",
        "CONTINUOUS_QUERY_MAX_RUNTIME_MINUTES",
        "CONTINUOUS_QUERY_MESSAGE_COUNT",
    ):
        monkeypatch.delenv(name, raising=False)
    yield
