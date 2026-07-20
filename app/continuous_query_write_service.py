"""Writer for the Continuous Query demo's real raw landing rows.

Mirrors app/language_benchmark_publish_service.py's gating pattern, but
writes directly to BigQuery (via a streaming insert) instead of publishing
to Pub/Sub -- this feature's whole point is that the raw mock value lands
in real BigQuery storage, not that it flows through a stream.

Writes a fixed-size batch (``settings.continuous_query_message_count``,
default 20) of rows per run, each tagged with ``message_index``/
``message_count`` -- the same fixed-count convention as
``app.language_benchmark_publish_service``, so this demo's elapsed-time
numbers are directly comparable to the Language Benchmark tab's Python
data point, message-for-message. All 20 rows share the same fixed,
deterministic mock value: reuses the exact same mock PII kind/value
convention as the existing interactive PII encryption-in-flight demo
(app/pii_demo_service.py, pipeline/event_schema.ALLOWED_PII_KINDS) --
never anything resembling real PII, and never a browser-supplied value.
"""
from __future__ import annotations

from datetime import datetime, timezone

from pipeline.event_schema import PII_KIND_PHONE_NUMBER

from app.settings import Settings
from shared.safety import assert_cloud_gates_open, assert_safe

#: Fixed, deterministic mock value -- same one shown by default in the
#: interactive PII demo panel (app/static/app.js's _PII_KIND_SAMPLE_VALUES).
#: Never a browser-supplied value.
MOCK_PII_KIND = PII_KIND_PHONE_NUMBER
MOCK_SOURCE_VALUE = "+1-555-0142"


class ContinuousQueryWriteNotConfigured(RuntimeError):
    """Raised when the raw-row write is attempted without full configuration."""


def write_raw_rows(run_id: str, settings: Settings) -> list[dict]:
    """Writes ``settings.continuous_query_message_count`` real rows to the
    raw landing table in one batch. Requires full continuous-query
    configuration AND all three cloud gates. Returns the rows actually
    written (for the dashboard to echo back immediately, without waiting
    on a re-query)."""
    if not settings.continuous_query_configuration_complete:
        raise ContinuousQueryWriteNotConfigured(
            "Continuous query demo publishing requires GCP_PROJECT_ID, "
            "BQ_CONTINUOUS_QUERY_RAW_TABLE, and related settings to be fully configured."
        )
    assert_cloud_gates_open(
        enable_cloud_mode=settings.enable_cloud_mode,
        execute_cloud_pipeline=settings.execute_cloud_pipeline,
        confirm_synthetic_sandbox_only=settings.confirm_synthetic_sandbox_only,
    )

    from google.cloud import bigquery  # deferred import: never constructed unless gated

    message_count = settings.continuous_query_message_count
    landed_at = datetime.now(timezone.utc)
    rows = []
    for message_index in range(1, message_count + 1):
        row = {
            "run_id": run_id,
            "pii_kind": MOCK_PII_KIND,
            "source_value": MOCK_SOURCE_VALUE,
            "message_index": message_index,
            "message_count": message_count,
            "landed_at": landed_at.isoformat(),
        }
        assert_safe(row)
        rows.append(row)

    client = bigquery.Client(project=settings.gcp_project_id)
    table = f"{settings.gcp_project_id}.{settings.bq_dataset}.{settings.bq_continuous_query_raw_table}"
    errors = client.insert_rows_json(table, rows)
    if errors:
        raise ContinuousQueryWriteNotConfigured(f"BigQuery rejected the raw row insert: {errors}")

    return rows
