import sys
from pathlib import Path

import pytest

# tests/demo/conftest.py -> parents: [0]=tests/demo, [1]=tests, [2]=repo root.
PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))


@pytest.fixture(autouse=True)
def _isolated_runtime_dir(tmp_path, monkeypatch):
    """Every test gets its own throwaway runtime dir instead of the real one."""
    import demo.app.local_run_store as local_run_store
    import demo.app.settings as settings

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
        "DATAFLOW_WORKER_SERVICE_ACCOUNT",
        "ENABLE_CLOUD_MODE",
        "EXECUTE_CLOUD_PIPELINE",
        "CONFIRM_SYNTHETIC_SANDBOX_ONLY",
        "ENABLE_LIVE_DATAFLOW_DEMO_UI",
        "LIVE_DEMO_CONFIRMATION",
        "LIVE_DEMO_MAX_RUNTIME_MINUTES",
    ):
        monkeypatch.delenv(name, raising=False)
    yield
