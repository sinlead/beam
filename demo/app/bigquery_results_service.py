"""Future BigQuery aggregate results reader. NOT invoked anywhere in this
initial task.

Only ever queries the two sandbox demo tables (demo_metrics,
demo_run_events) with a fixed, parameterized query shape. Never accepts
arbitrary SQL, table names, or dataset names from a browser request.
"""
from __future__ import annotations

from typing import Any

from demo.app.settings import Settings
from demo.shared.safety import assert_cloud_gates_open, assert_safe

_METRICS_QUERY_TEMPLATE = """
SELECT
  run_id, scenario, synthetic_shop_id, metric_date, window_start, window_end,
  sessions_count, conversion_rate, order_count, average_order_value, revenue,
  registered_members, invalid_record_count, reconciliation_status, processed_at
FROM `{project}.{dataset}.{table}`
WHERE run_id = @run_id
ORDER BY processed_at DESC
"""


class BigQueryNotConfigured(RuntimeError):
    """Raised when a BigQuery read is attempted without full configuration."""


def fetch_metrics_for_run(run_id: str, settings: Settings) -> list[dict[str, Any]]:
    """Fetches sanitized aggregate metric rows for one run_id.

    Requires full cloud configuration AND all three cloud gates. Never
    called during this initial task.
    """
    if not settings.cloud_configuration_complete:
        raise BigQueryNotConfigured(
            "BigQuery reads require BQ_DATASET / BQ_METRICS_TABLE and related "
            "settings to be fully configured."
        )
    assert_cloud_gates_open(
        enable_cloud_mode=settings.enable_cloud_mode,
        execute_cloud_pipeline=settings.execute_cloud_pipeline,
        confirm_synthetic_sandbox_only=settings.confirm_synthetic_sandbox_only,
    )

    from google.cloud import bigquery  # deferred import: never constructed unless gated

    client = bigquery.Client(project=settings.gcp_project_id)
    query = _METRICS_QUERY_TEMPLATE.format(
        project=settings.gcp_project_id,
        dataset=settings.bq_dataset,
        table=settings.bq_metrics_table,
    )
    job_config = bigquery.QueryJobConfig(
        query_parameters=[bigquery.ScalarQueryParameter("run_id", "STRING", run_id)]
    )
    rows = [dict(row) for row in client.query(query, job_config=job_config).result()]
    for row in rows:
        assert_safe(row)
    return rows
