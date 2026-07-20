"""THROUGHPUT_BENCHMARK stage: a deliberately linear pipeline used to measure
real Dataflow ingestion latency/throughput at four payload-size tiers.

Pub/Sub -> validate -> encrypt (SHA-256) -> BigQuery. No branching, no
aggregation stage, no in-pipeline cost/throughput computation -- this is a
presentation-material benchmark, entirely separate from the four synthetic
scenarios in pipeline.main.build_pipeline and shares no state with it.

Message content is synthetic filler bytes (``os.urandom``); no meaning is
ever attached to them. Only their one-way hash plus small size/timing
metadata ever reach BigQuery -- the raw bytes are dropped inside
EncryptBenchmarkPayloadDoFn and never written to any sink. One BigQuery row
is written per message (not one aggregated row per run); throughput/cost
are computed later, at read time, from the real rows plus a real read-only
Dataflow API call -- see app/throughput_benchmark_evidence_service.py.
"""
from __future__ import annotations

import os
import time
from datetime import datetime, timezone
from typing import Iterable, NamedTuple, Optional

import apache_beam as beam
from apache_beam.options.pipeline_options import StandardOptions

from pipeline.event_schema import METRICS_NAMESPACE
from pipeline.main import _apply_streaming_window
from pipeline.pii_hash import ALGORITHM_SHA256, hash_value
from shared.safety import assert_safe

#: The selectable payload-size tiers (bytes), ordered smallest-first --
#: this order is reused directly for the sweep sequence (see
#: app.throughput_benchmark_sweep_service.SWEEP_SIZE_TIERS). "10MB" is
#: deliberately set a bit below Pub/Sub's published 10,485,760-byte
#: per-message hard limit (see Google Cloud Pub/Sub quotas and limits
#: documentation), leaving ~85KB of headroom for the small attribute set
#: carried alongside the message body; every other tier is far under that
#: limit already. Each message is published independently, so this
#: per-message cap is the only limit that matters here -- no chunking is
#: ever needed.
SIZE_TIERS: dict[str, int] = {
    "1KB": 1_024,
    "10KB": 10_240,
    "20KB": 20_480,
    "50KB": 51_200,
    "100KB": 102_400,
    "1MB": 1_048_576,
    "2MB": 2_097_152,
    "5MB": 5_242_880,
    "10MB": 10_400_000,
}

#: Fixed for this demo -- the dashboard tab has only a size dropdown, no
#: algorithm dropdown. Reuses the exact same one-way hash function the PII
#: encryption-in-flight demo uses (pipeline.pii_hash.hash_value).
DEFAULT_HASH_ALGORITHM = ALGORITHM_SHA256

_REQUIRED_ATTRIBUTES: tuple[str, ...] = (
    "run_id",
    "size_tier",
    "message_size_bytes",
    "message_index",
    "message_count",
    "published_at",
)

#: Reason codes for a dropped (invalid) benchmark message. Never forwarded
#: downstream -- see ValidateBenchmarkPayloadDoFn -- only counted.
REASON_MISSING_ATTRIBUTE = "MISSING_ATTRIBUTE"
REASON_INVALID_SIZE_TIER = "INVALID_SIZE_TIER"
REASON_SIZE_MISMATCH = "SIZE_MISMATCH"
REASON_INVALID_MESSAGE_INDEX = "INVALID_MESSAGE_INDEX"


def generate_benchmark_payload(size_bytes: int) -> bytes:
    """Returns ``size_bytes`` of synthetic filler content.

    No meaning is ever attached to these bytes -- only their length and
    hash matter for this benchmark. Never derived from, or resembling,
    any real data.
    """
    return os.urandom(size_bytes)


def validate_benchmark_message(
    data: bytes, attributes: dict[str, str]
) -> tuple[bool, Optional[str]]:
    """Pure structural validation of one Pub/Sub message for this pipeline.

    Returns ``(is_valid, reason_code_or_none)``. Mirrors the shape of
    ``pipeline.validation.validate_event`` without sharing its schema --
    this pipeline's messages are size-tier/index metadata, not synthetic
    session/order/customer events.
    """
    for field in _REQUIRED_ATTRIBUTES:
        if not attributes.get(field):
            return False, REASON_MISSING_ATTRIBUTE

    if attributes["size_tier"] not in SIZE_TIERS:
        return False, REASON_INVALID_SIZE_TIER

    try:
        declared_size = int(attributes["message_size_bytes"])
        message_index = int(attributes["message_index"])
        message_count = int(attributes["message_count"])
    except (TypeError, ValueError):
        return False, REASON_INVALID_MESSAGE_INDEX

    if declared_size != len(data):
        return False, REASON_SIZE_MISMATCH
    if message_count < 1 or not (1 <= message_index <= message_count):
        return False, REASON_INVALID_MESSAGE_INDEX

    return True, None


class _BenchmarkMessage(NamedTuple):
    """Inter-stage carrier between validate and encrypt.

    Kept as a plain NamedTuple (not a dict) so it is structurally
    impossible to pass this -- filler bytes included -- through
    ``shared.safety.assert_safe`` (which walks dict/list/tuple keys) and
    have it look like a sanctioned, safety-checked record. Only the dict
    built in ``EncryptBenchmarkPayloadDoFn``, after the bytes are dropped,
    is ever checked and emitted.
    """

    attributes: dict[str, str]
    data: bytes


class ValidateBenchmarkPayloadDoFn(beam.DoFn):
    """VALIDATE stage.

    Invalid messages are silently dropped but counted -- no tagged
    output, no branch, so the pipeline graph stays strictly linear
    (Pub/Sub -> Validate -> Encrypt -> BigQuery, no invalid-record fan-out
    unlike pipeline.main's four-scenario pipeline).
    """

    def __init__(self) -> None:
        self._valid_counter = beam.metrics.Metrics.counter(
            METRICS_NAMESPACE, "throughput_benchmark_messages_valid"
        )
        self._invalid_counter = beam.metrics.Metrics.counter(
            METRICS_NAMESPACE, "throughput_benchmark_messages_invalid"
        )

    def process(self, message) -> Iterable[_BenchmarkMessage]:
        attributes = dict(message.attributes or {})
        data = bytes(message.data or b"")
        is_valid, _reason_code = validate_benchmark_message(data, attributes)
        if is_valid:
            self._valid_counter.inc()
            yield _BenchmarkMessage(attributes=attributes, data=data)
        else:
            self._invalid_counter.inc()


class EncryptBenchmarkPayloadDoFn(beam.DoFn):
    """ENCRYPT stage.

    Computes a one-way hash of the payload and drops the payload itself --
    the raw filler bytes never appear in the emitted row, exactly like
    ``pipeline.pii_hash_demo.PiiHashDoFn`` drops ``source_value``.
    ``estimated_cost_usd`` is always emitted as ``None``: a worker cannot
    know a still-running streaming job's total billable duration, so cost
    is computed later, at read time, from the real job's measured
    wall-clock duration -- never guessed here.
    """

    def __init__(self, *, hash_algorithm: str = DEFAULT_HASH_ALGORITHM) -> None:
        self._hash_algorithm = hash_algorithm
        self._encrypted_counter = beam.metrics.Metrics.counter(
            METRICS_NAMESPACE, "throughput_benchmark_messages_encrypted"
        )

    def process(self, message: _BenchmarkMessage) -> Iterable[dict]:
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
            "size_tier": attributes["size_tier"],
            "message_size_bytes": int(attributes["message_size_bytes"]),
            "message_index": int(attributes["message_index"]),
            "message_count": int(attributes["message_count"]),
            "hash_algorithm": self._hash_algorithm,
            "hash_value": digest,
            "window_start": published_at.isoformat(),
            "window_end": processed_at.isoformat(),
            "end_to_end_latency_ms": latency_ms,
            # Structural guarantee, not a measurement: run_cloud_throughput_
            # benchmark always submits with max_num_workers=1 (see below),
            # which caps autoscaling at exactly one worker.
            "worker_count": 1,
            "estimated_cost_usd": None,
            "run_date": processed_at.date().isoformat(),
            "processed_at": processed_at.isoformat(),
        }
        assert_safe(row)
        self._encrypted_counter.inc()
        yield row


def build_throughput_benchmark_pipeline(
    raw_messages: beam.PCollection,
    *,
    hash_algorithm: str = DEFAULT_HASH_ALGORITHM,
) -> dict[str, beam.PCollection]:
    """Wires the linear Validate -> Encrypt transform graph.

    Returns a dict with a single ``benchmark_results`` PCollection -- the
    only sanctioned output. Callers (``run_cloud_throughput_benchmark``,
    or a test) are responsible for attaching a sink.
    """
    validated = raw_messages | "ValidateBenchmarkPayload" >> beam.ParDo(
        ValidateBenchmarkPayloadDoFn()
    )
    encrypted = validated | "EncryptBenchmarkPayload" >> beam.ParDo(
        EncryptBenchmarkPayloadDoFn(hash_algorithm=hash_algorithm)
    )
    return {"benchmark_results": encrypted}


def run_cloud_throughput_benchmark(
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
    """Submits the real, gated DataflowRunner streaming job for one
    throughput-benchmark run.

    Only ever called from
    ``app.throughput_benchmark_submission_service.submit_throughput_benchmark_job``,
    and only after ``shared.safety.assert_cloud_gates_open`` has already
    passed. Returns ``{"job_id": ..., "job_name": ...}``.

    Mirrors ``pipeline.main.run_cloud``'s DataflowRunner options
    construction and reuses its exact one-shot streaming-window helper
    (``_apply_streaming_window``) -- this pipeline publishes one bounded
    synthetic batch per run, same as the rest of this sandbox, not a
    continuous stream.
    """
    from apache_beam.io.gcp.bigquery import BigQueryDisposition, WriteToBigQuery
    from apache_beam.io.gcp.pubsub import ReadFromPubSub

    job_name = job_name or f"sandbox-throughput-benchmark-{int(time.time())}"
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
        # Same one-shot AfterProcessingTime trigger pattern as
        # pipeline.main.run_cloud -- see _apply_streaming_window.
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
    outcomes = build_throughput_benchmark_pipeline(windowed, hash_algorithm=hash_algorithm)

    (
        outcomes["benchmark_results"]
        | "WriteBenchmarkResultToBigQuery"
        >> WriteToBigQuery(
            table=results_table,
            write_disposition=BigQueryDisposition.WRITE_APPEND,
            create_disposition=BigQueryDisposition.CREATE_NEVER,
        )
    )

    result = pipeline.run()
    return {"job_id": result.job_id(), "job_name": job_name}
