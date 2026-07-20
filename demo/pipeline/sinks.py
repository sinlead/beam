"""Sinks for local (DirectRunner) and future cloud (DataflowRunner) modes.

Local sinks are plain JSONL file writers under ``runtime/<run_id>/`` and
are always safe to use. Cloud sinks are gated behind
``shared.safety.assert_cloud_gates_open`` and are never constructed by
anything in this initial task -- they exist only so the pipeline's shape
is ready for a later, explicitly authorized cloud deployment.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Iterable

from demo.shared.safety import assert_cloud_gates_open, assert_safe


def write_jsonl(path: Path, records: Iterable[dict[str, Any]]) -> int:
    """Write sanitized records to a local JSONL file. Returns record count."""
    path.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    with path.open("w", encoding="utf-8") as handle:
        for record in records:
            assert_safe(record)
            handle.write(json.dumps(record, sort_keys=True))
            handle.write("\n")
            count += 1
    return count


def read_jsonl(path: Path) -> list[dict[str, Any]]:
    """Read a local JSONL file back into a list of dicts."""
    records: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if line:
                records.append(json.loads(line))
    return records


def build_cloud_telemetry_sink(
    *,
    telemetry_topic: str,
    enable_cloud_mode: bool,
    execute_cloud_pipeline: bool,
    confirm_synthetic_sandbox_only: str | None,
):
    """Build a ``WriteToPubSub`` transform for sanitized telemetry.

    Not invoked anywhere in this initial task. Requires all three cloud
    gates to be open, and requires ``telemetry_topic`` to come from
    validated configuration -- never from a browser request.
    """
    assert_cloud_gates_open(
        enable_cloud_mode=enable_cloud_mode,
        execute_cloud_pipeline=execute_cloud_pipeline,
        confirm_synthetic_sandbox_only=confirm_synthetic_sandbox_only,
    )
    from apache_beam.io.gcp.pubsub import WriteToPubSub

    return WriteToPubSub(topic=telemetry_topic)


def build_cloud_metrics_sink(
    *,
    metrics_table: str,
    enable_cloud_mode: bool,
    execute_cloud_pipeline: bool,
    confirm_synthetic_sandbox_only: str | None,
):
    """Build a ``WriteToBigQuery`` transform for sanitized aggregate metrics.

    Not invoked anywhere in this initial task. Requires all three cloud
    gates to be open, and requires ``metrics_table`` to come from
    validated configuration -- never from a browser request or arbitrary
    SQL/table name.
    """
    assert_cloud_gates_open(
        enable_cloud_mode=enable_cloud_mode,
        execute_cloud_pipeline=execute_cloud_pipeline,
        confirm_synthetic_sandbox_only=confirm_synthetic_sandbox_only,
    )
    from apache_beam.io.gcp.bigquery import BigQueryDisposition, WriteToBigQuery

    return WriteToBigQuery(
        table=metrics_table,
        write_disposition=BigQueryDisposition.WRITE_APPEND,
        create_disposition=BigQueryDisposition.CREATE_NEVER,
    )
