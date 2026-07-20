"""Backend service for the interactive PII encryption-in-flight demo.

The hash returned by ``run_interactive_hash_demo`` is computed by literally
running the mock record through the same Beam ``PiiHashDemo`` transform used
by every local and cloud pipeline run (``pipeline.pii_hash_demo``) -- this
is the real transform, not a reimplementation of its hashing logic. The
submitted ``source_value`` exists only for the duration of that one
DirectRunner pipeline run, in memory and in a scratch temp file that is
deleted immediately after; it is never written to ``runtime/``, published,
or sent to BigQuery.
"""
from __future__ import annotations

import json
import tempfile
from pathlib import Path

import apache_beam as beam
from apache_beam.io.textio import WriteToText

from app.api_models import PiiAlgorithmDescriptor, PiiHashTryResponse
from pipeline.event_schema import ALLOWED_PII_KINDS
from pipeline.pii_hash import ALGORITHM_LABELS, DEFAULT_DEMO_HMAC_KEY, SUPPORTED_ALGORITHMS
from pipeline.pii_hash_demo import PiiHashDemo
from pipeline.sinks import read_jsonl


class InvalidPiiDemoRequest(ValueError):
    """Raised when the browser submits an unknown pii_kind/hash_algorithm."""


def list_algorithms() -> list[PiiAlgorithmDescriptor]:
    return [
        PiiAlgorithmDescriptor(algorithm=algorithm, label=ALGORITHM_LABELS[algorithm])
        for algorithm in SUPPORTED_ALGORITHMS
    ]


def run_interactive_hash_demo(
    *,
    pii_kind: str,
    source_value: str,
    hash_algorithm: str,
    hmac_key: str = DEFAULT_DEMO_HMAC_KEY,
) -> PiiHashTryResponse:
    """Runs exactly one mock record through the real PiiHashDemo transform."""
    if pii_kind not in ALLOWED_PII_KINDS:
        raise InvalidPiiDemoRequest(f"Unknown pii_kind: {pii_kind}")
    if hash_algorithm not in SUPPORTED_ALGORITHMS:
        raise InvalidPiiDemoRequest(f"Unknown hash_algorithm: {hash_algorithm}")
    if not source_value:
        raise InvalidPiiDemoRequest("source_value must be non-empty.")

    record = {
        "run_id": "interactive-try-it",
        "scenario": "pii_hash_demo_try_it",
        "synthetic_shop_id": 0,
        "metric_date": "1970-01-01",
        "sequence": 1,
        "pii_kind": pii_kind,
        "source_value": source_value,
        "hash_algorithm": hash_algorithm,
    }

    with tempfile.TemporaryDirectory() as tmp_dir:
        output_stem = str(Path(tmp_dir) / "try_it_result")
        pipeline_options = beam.options.pipeline_options.PipelineOptions(
            flags=[], runner="DirectRunner"
        )
        with beam.Pipeline(options=pipeline_options) as pipeline:
            (
                pipeline
                | "TryItSource" >> beam.Create([record])
                | "TryItPiiHashDemo" >> PiiHashDemo(hmac_key=hmac_key)
                | "TryItToJson" >> beam.Map(lambda r: json.dumps(r, sort_keys=True))
                | "TryItWrite"
                >> WriteToText(
                    file_path_prefix=output_stem,
                    file_name_suffix=".jsonl",
                    shard_name_template="",
                    num_shards=1,
                )
            )
        results = read_jsonl(Path(f"{output_stem}.jsonl"))

    hashed = results[0]
    return PiiHashTryResponse(
        pii_kind=hashed["pii_kind"],
        source_value=source_value,
        hash_algorithm=hashed["hash_algorithm"],
        hash_value=hashed["hash_value"],
    )
