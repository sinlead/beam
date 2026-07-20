"""Assembles the shared Beam pipeline used by both DirectRunner (today)
and DataflowRunner (future, gated).

Logical stages (see README.md for the full architecture diagram):

    Read synthetic events
      -> Parse and normalize
      -> Split off PII encryption-demo records (event_type == "pii_demo")
      -> Validate
      -> invalid aggregate telemetry branch
      -> split session / order / customer event types
      -> DBT-compatible order filter
      -> Key by run_id + synthetic_shop_id + metric_date
      -> Aggregate
      -> Semantic x1-x6-style metric output
      -> Sanitized telemetry events
      -> Safe sinks

    The PII encryption-demo branch (pipeline.pii_hash_demo) is split off
    immediately after parsing, before Validate, so it can never affect the
    four scenarios' validation, filtering, aggregation, or metrics. It
    hashes its mock sensitive value and drops the source value before it
    reaches any sink.
"""
from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Iterable

import apache_beam as beam
from apache_beam.io.textio import ReadFromText, WriteToText
from apache_beam.options.pipeline_options import StandardOptions

from pipeline.aggregation import (
    ORIGIN_CUSTOMER,
    ORIGIN_INVALID_STRUCTURAL,
    ORIGIN_ORDER_ELIGIBLE,
    ORIGIN_ORDER_EXCLUDED,
    ORIGIN_RUN_MARKER,
    ORIGIN_SESSION,
    AggregateAndEmit,
    tag_origin,
)
from pipeline.order_filter import OrderFilter
from pipeline.parsing import ParseNormalize
from pipeline.pii_hash import DEFAULT_DEMO_HMAC_KEY
from pipeline.pii_hash_demo import PiiHashDemo, SplitPiiDemo
from pipeline.validation import Validate

_EVENT_TYPE_ORIGIN = {
    "session": ORIGIN_SESSION,
    "customer": ORIGIN_CUSTOMER,
    "run_marker": ORIGIN_RUN_MARKER,
}


class TagEligibleOriginDoFn(beam.DoFn):
    """Tags each FILTER-stage 'eligible' record with its aggregation origin.

    Session/customer/run_marker events pass through as-is; order events
    reaching this point already passed the DBT-compatible filter, so they
    are tagged ORIGIN_ORDER_ELIGIBLE.
    """

    def process(self, event: dict) -> Iterable[dict]:
        event_type = event.get("event_type")
        origin = _EVENT_TYPE_ORIGIN.get(event_type, ORIGIN_ORDER_ELIGIBLE)
        yield tag_origin(event, origin)


def build_pipeline(
    raw_messages: beam.PCollection,
    *,
    pii_hmac_key: str = DEFAULT_DEMO_HMAC_KEY,
) -> dict[str, beam.PCollection]:
    """Wires the shared transform graph onto a PCollection of raw JSON strings.

    Returns a dict with PCollections for ``metrics``, ``telemetry``,
    ``invalid_summary``, and ``pii_hash_demo`` -- the only four sanctioned
    outputs of this pipeline. Callers (local demo script or future cloud
    submission) are responsible for attaching sinks.
    """
    parsed = raw_messages | "ParseNormalize" >> ParseNormalize()
    # These two step names are deliberately literal/obvious: they are what
    # shows up as named boxes in the real Dataflow job graph in the GCP
    # Console, so "encryption happens inside this Dataflow pipeline" is
    # visible there, not just asserted in this dashboard.
    split = parsed.parsed | "IsolateMockPiiForEncryption" >> SplitPiiDemo()
    validated = split.standard | "Validate" >> Validate()
    pii_hash_demo = split.pii_demo | "EncryptPiiWithSha256" >> PiiHashDemo(hmac_key=pii_hmac_key)

    filtered = validated.valid | "OrderFilter" >> OrderFilter()

    eligible_tagged = filtered.eligible | "TagEligibleOrigin" >> beam.ParDo(
        TagEligibleOriginDoFn()
    )
    excluded_tagged = filtered.excluded | "TagExcludedOrigin" >> beam.Map(
        tag_origin, ORIGIN_ORDER_EXCLUDED
    )
    invalid_tagged = validated.invalid | "TagInvalidOrigin" >> beam.Map(
        tag_origin, ORIGIN_INVALID_STRUCTURAL
    )

    flattened = (
        eligible_tagged,
        excluded_tagged,
        invalid_tagged,
    ) | "FlattenForAggregation" >> beam.Flatten()

    outcomes = flattened | "AggregateAndEmit" >> AggregateAndEmit()

    return {
        "metrics": outcomes.metrics,
        "telemetry": outcomes.telemetry,
        "invalid_summary": outcomes.invalid_summary,
        "pii_hash_demo": pii_hash_demo,
        # Exposed for tests/debugging only, never written to a sink directly.
        "unparseable": parsed.unparseable,
    }


def _write_jsonl_sink(pcoll: beam.PCollection, path: Path, label: str) -> None:
    """Writes a PCollection of dicts to exactly one local file at ``path``.

    Uses num_shards=1 and an empty shard template so DirectRunner produces
    the exact filename the dashboard/tests expect, with no shard suffix.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    stem = str(path.with_suffix(""))
    suffix = path.suffix
    (
        pcoll
        | f"{label}ToJson" >> beam.Map(lambda record: json.dumps(record, sort_keys=True))
        | f"{label}Write"
        >> WriteToText(
            file_path_prefix=stem,
            file_name_suffix=suffix,
            shard_name_template="",
            num_shards=1,
        )
    )


def run_local(*, input_jsonl: Path, output_dir: Path) -> None:
    """Runs the full sandbox pipeline locally with DirectRunner.

    Reads synthetic events from ``input_jsonl`` (one JSON object per line)
    and writes ``metrics.jsonl``, ``telemetry.jsonl``,
    ``invalid_summary.json``, and ``pii_hash_demo.jsonl`` under
    ``output_dir``. Never touches any cloud API, credential, or network
    resource.
    """
    # flags=[] is required: without it, PipelineOptions parses sys.argv,
    # which under pytest/uvicorn/etc. contains unrelated host-process args.
    pipeline_options = beam.options.pipeline_options.PipelineOptions(
        flags=[], runner="DirectRunner"
    )
    pipeline_options.view_as(StandardOptions).streaming = False

    with beam.Pipeline(options=pipeline_options) as pipeline:
        raw_messages = pipeline | "ReadLocalEvents" >> ReadFromText(str(input_jsonl))
        outcomes = build_pipeline(raw_messages)
        _write_jsonl_sink(outcomes["metrics"], output_dir / "metrics.jsonl", "Metrics")
        _write_jsonl_sink(outcomes["telemetry"], output_dir / "telemetry.jsonl", "Telemetry")
        _write_jsonl_sink(
            outcomes["invalid_summary"], output_dir / "invalid_summary.json", "InvalidSummary"
        )
        _write_jsonl_sink(
            outcomes["pii_hash_demo"], output_dir / "pii_hash_demo.jsonl", "PiiHashDemo"
        )


def _apply_streaming_window(pcoll: beam.PCollection) -> beam.PCollection:
    """Windows a real Pub/Sub stream so GroupByKey can actually fire.

    Uses the GlobalWindow with a one-shot processing-time trigger (fires
    once, ~20s after the first element for a given key arrives) rather
    than a repeating trigger, since this sandbox publishes one bounded
    synthetic batch per run rather than a continuous stream. Accumulating
    mode means the single firing includes every element seen so far.
    """
    from apache_beam.transforms import trigger
    from apache_beam.transforms.window import GlobalWindows

    return pcoll | "StreamingWindow" >> beam.WindowInto(
        GlobalWindows(),
        trigger=trigger.AfterProcessingTime(20),
        accumulation_mode=trigger.AccumulationMode.ACCUMULATING,
    )


def _prepare_metrics_for_bigquery(row: dict) -> dict:
    """Projects a metric row down to exactly the demo_metrics BigQuery schema.

    ``run_state`` is a local-dashboard-only convenience field (see
    pipeline/aggregation.py) that was deliberately left out of
    infra/bigquery_schema.sql, so it must never be sent to BigQuery.
    conversion_rate is a FLOAT64 column, but pipeline.metrics serializes
    all Decimal fields as strings for deterministic local JSON output --
    convert it back to a real float here.
    """
    prepared = dict(row)
    prepared.pop("run_state", None)
    if prepared.get("conversion_rate") is not None:
        prepared["conversion_rate"] = float(prepared["conversion_rate"])
    return prepared


def run_cloud(
    *,
    project: str,
    region: str,
    temp_location: str,
    staging_location: str,
    input_subscription: str,
    telemetry_topic: str,
    metrics_table: str,
    run_events_table: str,
    setup_file: str,
    max_num_workers: int = 1,
    job_name: str | None = None,
    service_account_email: str | None = None,
    pii_hash_table: str | None = None,
    pii_hmac_key: str = DEFAULT_DEMO_HMAC_KEY,
) -> dict[str, str]:
    """Submits the real, gated DataflowRunner streaming job.

    Only ever called from the dataflow submission service, and only
    after shared.safety.assert_cloud_gates_open has already passed.
    Returns ``{"job_id": ..., "job_name": ...}``. Never called from tests
    or from local mode.

    ``job_name`` and ``service_account_email`` are optional so this
    function keeps working for the original ad hoc submission path; the
    live-demo control plane always supplies both explicitly (a
    deterministic sandbox-* job name and the dedicated sandbox worker
    service account -- never a browser-supplied value).

    ``pii_hash_table`` is optional and defaults to ``None``: the PII
    encryption-demo branch always runs as part of this same pipeline, but
    is only written to BigQuery if a table is explicitly configured
    (``BQ_PII_HASH_TABLE``). Leaving it unset keeps every existing cloud
    behavior identical to before this branch existed.
    """
    from apache_beam.io.gcp.bigquery import BigQueryDisposition, WriteToBigQuery
    from apache_beam.io.gcp.pubsub import ReadFromPubSub, WriteToPubSub

    job_name = job_name or f"beam-sandbox-demo-{int(time.time())}"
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
        # This sandbox intentionally uses a one-shot AfterProcessingTime
        # trigger (see _apply_streaming_window): one bounded synthetic
        # batch per run, fired exactly once, not a continuous stream that
        # needs safe late-data handling. Beam flags that pattern as
        # "unsafe" by default; it's the correct, understood choice here.
        allow_unsafe_triggers=True,
    )
    if service_account_email:
        options_kwargs["service_account_email"] = service_account_email
    pipeline_options = beam.options.pipeline_options.PipelineOptions(**options_kwargs)
    pipeline_options.view_as(StandardOptions).streaming = True

    pipeline = beam.Pipeline(options=pipeline_options)
    raw_messages = pipeline | "ReadFromPubSub" >> ReadFromPubSub(subscription=input_subscription)
    windowed = _apply_streaming_window(raw_messages)
    outcomes = build_pipeline(windowed, pii_hmac_key=pii_hmac_key)

    (
        outcomes["metrics"]
        | "PrepareMetricsForBigQuery" >> beam.Map(_prepare_metrics_for_bigquery)
        | "WriteMetricsToBigQuery"
        >> WriteToBigQuery(
            table=metrics_table,
            write_disposition=BigQueryDisposition.WRITE_APPEND,
            create_disposition=BigQueryDisposition.CREATE_NEVER,
        )
    )
    (
        outcomes["telemetry"]
        | "TelemetryToJsonBytes"
        >> beam.Map(lambda event: json.dumps(event, sort_keys=True).encode("utf-8"))
        | "WriteTelemetryToPubSub" >> WriteToPubSub(topic=telemetry_topic)
    )
    (
        outcomes["telemetry"]
        | "WriteRunEventsToBigQuery"
        >> WriteToBigQuery(
            table=run_events_table,
            write_disposition=BigQueryDisposition.WRITE_APPEND,
            create_disposition=BigQueryDisposition.CREATE_NEVER,
        )
    )
    if pii_hash_table:
        (
            outcomes["pii_hash_demo"]
            | "WriteSha256HashToBigQuery"
            >> WriteToBigQuery(
                table=pii_hash_table,
                write_disposition=BigQueryDisposition.WRITE_APPEND,
                create_disposition=BigQueryDisposition.CREATE_NEVER,
            )
        )

    result = pipeline.run()
    return {"job_id": result.job_id(), "job_name": job_name}
