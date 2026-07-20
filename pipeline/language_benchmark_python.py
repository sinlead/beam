"""LANGUAGE_BENCHMARK stage, Python variant: the same linear
Pub/Sub -> Validate -> Encrypt (SHA-256) -> BigQuery pipeline as
``pipeline/throughput_benchmark.py``, structurally mirrored (not wrapped)
so its graph shape -- 5 top-level transforms: Read, StreamingWindow,
Validate, Encrypt, Write -- exactly matches the Java (``pipeline-java/``)
and Go (``pipeline-go/``) ports of the same workload in
``demo_language_benchmark_results``, for a fair elapsed-time comparison.

Reuses ``pipeline.throughput_benchmark.ValidateBenchmarkPayloadDoFn``
as-is (validation has no language-specific concern). The Encrypt stage is
NOT reused as-is: an earlier version of this module wrapped
``throughput_benchmark``'s unmodified Encrypt step and tagged
``language="PYTHON"`` in a separate step afterward, which gave Python's
pipeline graph one extra hop (6 steps) that Java/Go's hand-written
pipelines never had (they set ``language`` inline inside their own single
Encrypt step) -- a real, if small, confound for a benchmark specifically
about elapsed time. ``EncryptBenchmarkPayloadDoFn`` below is therefore a
deliberate, line-for-line duplicate of
``throughput_benchmark.EncryptBenchmarkPayloadDoFn`` with the language tag
folded directly into the same emitted row, keeping all three pipelines'
shapes identical.
"""
from __future__ import annotations

import time
from datetime import datetime, timezone
from typing import Iterable, Optional

import apache_beam as beam
from apache_beam.options.pipeline_options import StandardOptions

from pipeline.event_schema import METRICS_NAMESPACE
from pipeline.main import _apply_streaming_window
from pipeline.pii_hash import hash_value
from pipeline.throughput_benchmark import DEFAULT_HASH_ALGORITHM, ValidateBenchmarkPayloadDoFn
from shared.safety import assert_safe

#: Must match the exact string this pipeline's Java/Go counterparts write,
#: so the dashboard's per-language results view keys on the same value.
LANGUAGE = "PYTHON"


class EncryptBenchmarkPayloadDoFn(beam.DoFn):
    """ENCRYPT stage. Structurally identical to
    ``pipeline.throughput_benchmark.EncryptBenchmarkPayloadDoFn`` (same
    hash computation, same dropped-payload guarantee, same emitted field
    set), except ``language`` is set directly on the row here -- mirroring
    how ``LanguageBenchmarkJava.EncryptBenchmarkPayloadFn`` (Java) and
    ``encryptFn`` (Go) set their own language constant inline, in the same
    step, rather than as a separate step afterward.
    """

    def __init__(self, *, hash_algorithm: str = DEFAULT_HASH_ALGORITHM) -> None:
        self._hash_algorithm = hash_algorithm
        self._encrypted_counter = beam.metrics.Metrics.counter(
            METRICS_NAMESPACE, "throughput_benchmark_messages_encrypted"
        )

    def process(self, message) -> Iterable[dict]:
        attributes = message.attributes
        try:
            published_at = datetime.fromisoformat(attributes["published_at"])
        except ValueError:
            published_at = datetime.now(timezone.utc)
        processed_at = datetime.now(timezone.utc)
        latency_ms = max(0, int((processed_at - published_at).total_seconds() * 1000))

        digest = hash_value(message.data.hex(), self._hash_algorithm)

        row = {
            "run_id": attributes["run_id"],
            "language": LANGUAGE,
            "size_tier": attributes["size_tier"],
            "message_size_bytes": int(attributes["message_size_bytes"]),
            "message_index": int(attributes["message_index"]),
            "message_count": int(attributes["message_count"]),
            "hash_algorithm": self._hash_algorithm,
            "hash_value": digest,
            "window_start": published_at.isoformat(),
            "window_end": processed_at.isoformat(),
            "end_to_end_latency_ms": latency_ms,
            # Structural guarantee, not a measurement: submission always
            # sets max_num_workers=1, which caps autoscaling at exactly
            # one worker.
            "worker_count": 1,
            "estimated_cost_usd": None,
            "run_date": processed_at.date().isoformat(),
            "processed_at": processed_at.isoformat(),
        }
        assert_safe(row)
        self._encrypted_counter.inc()
        yield row


def build_language_benchmark_pipeline(
    raw_messages: beam.PCollection,
    *,
    hash_algorithm: str = DEFAULT_HASH_ALGORITHM,
) -> dict[str, beam.PCollection]:
    """Wires Validate -> Encrypt (language-tagged) -- 2 transforms, same
    shape as the Java/Go legs' Validate -> Encrypt pair.

    Returns a dict with a single ``benchmark_results`` PCollection, same
    contract as
    ``pipeline.throughput_benchmark.build_throughput_benchmark_pipeline``.
    """
    validated = raw_messages | "ValidateBenchmarkPayload" >> beam.ParDo(
        ValidateBenchmarkPayloadDoFn()
    )
    encrypted = validated | "EncryptBenchmarkPayload" >> beam.ParDo(
        EncryptBenchmarkPayloadDoFn(hash_algorithm=hash_algorithm)
    )
    return {"benchmark_results": encrypted}


def run_cloud_language_benchmark_python(
    *,
    project: str,
    region: str,
    temp_location: str,
    staging_location: str,
    input_subscription: str,
    results_table: str,
    setup_file: str,
    max_num_workers: int = 1,
    job_name: Optional[str] = None,
    service_account_email: Optional[str] = None,
    hash_algorithm: str = DEFAULT_HASH_ALGORITHM,
) -> dict[str, str]:
    """Submits the real, gated DataflowRunner streaming job for the Python
    leg of the language benchmark.

    Only ever called from
    ``app.language_benchmark_submission_service.submit_language_benchmark_job``,
    and only after ``shared.safety.assert_cloud_gates_open`` has already
    passed. Returns ``{"job_id": ..., "job_name": ...}``. Structurally
    mirrors ``pipeline.throughput_benchmark.run_cloud_throughput_benchmark``
    -- same options construction, same one-shot streaming window, same
    5-step graph shape (Read, StreamingWindow, Validate, Encrypt, Write) as
    the Java/Go legs -- pointed at the dedicated results table.
    """
    from apache_beam.io.gcp.bigquery import BigQueryDisposition, WriteToBigQuery
    from apache_beam.io.gcp.pubsub import ReadFromPubSub

    job_name = job_name or f"sandbox-language-benchmark-python-{int(time.time())}"
    options_kwargs = dict(
        flags=[],
        runner="DataflowRunner",
        project=project,
        region=region,
        temp_location=temp_location,
        staging_location=staging_location,
        setup_file=setup_file,
        max_num_workers=max_num_workers,
        job_name=job_name,
        allow_unsafe_triggers=True,
    )
    if service_account_email:
        options_kwargs["service_account_email"] = service_account_email
    pipeline_options = beam.options.pipeline_options.PipelineOptions(**options_kwargs)
    pipeline_options.view_as(StandardOptions).streaming = True

    pipeline = beam.Pipeline(options=pipeline_options)
    raw_messages = pipeline | "ReadFromPubSub" >> ReadFromPubSub(
        subscription=input_subscription, with_attributes=True
    )
    windowed = _apply_streaming_window(raw_messages)
    outcomes = build_language_benchmark_pipeline(windowed, hash_algorithm=hash_algorithm)

    (
        outcomes["benchmark_results"]
        | "WriteLanguageBenchmarkResultToBigQuery"
        >> WriteToBigQuery(
            table=results_table,
            write_disposition=BigQueryDisposition.WRITE_APPEND,
            create_disposition=BigQueryDisposition.CREATE_NEVER,
        )
    )

    result = pipeline.run()
    return {"job_id": result.job_id(), "job_name": job_name}
