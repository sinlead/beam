"""Tests for pipeline/language_benchmark_python.py: the Python leg of the
Language Benchmark tab. No cloud credentials needed -- pure functions plus
a DirectRunner (TestPipeline) exercise of the transform graph only.
"""
from __future__ import annotations

from datetime import datetime, timezone

import apache_beam as beam
from apache_beam.io.gcp.pubsub import PubsubMessage
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.util import assert_that, equal_to

from pipeline.language_benchmark_python import LANGUAGE, build_language_benchmark_pipeline
from pipeline.pii_hash import hash_value
from pipeline.throughput_benchmark import DEFAULT_HASH_ALGORITHM, SIZE_TIERS, generate_benchmark_payload
from shared.safety import assert_safe


def _valid_attributes(size_tier: str = "10KB", *, size_bytes=None, index=1, count=1) -> dict[str, str]:
    return {
        "run_id": "run-language-benchmark-test",
        "size_tier": size_tier,
        "message_size_bytes": str(size_bytes if size_bytes is not None else SIZE_TIERS[size_tier]),
        "message_index": str(index),
        "message_count": str(count),
        "published_at": datetime.now(timezone.utc).isoformat(),
    }


def test_language_constant_is_python():
    assert LANGUAGE == "PYTHON"


def test_pipeline_produces_one_row_tagged_with_language_and_no_raw_payload():
    attributes = _valid_attributes()
    data = generate_benchmark_payload(SIZE_TIERS["10KB"])
    message = PubsubMessage(data=data, attributes=attributes)
    expected_hash = hash_value(data.hex(), DEFAULT_HASH_ALGORITHM)

    with TestPipeline() as pipeline:
        raw = pipeline | "CreateInput" >> beam.Create([message])
        outcomes = build_language_benchmark_pipeline(raw)

        def _check(rows):
            rows = list(rows)
            assert len(rows) == 1
            row = rows[0]
            assert_safe(row)
            assert "data" not in row
            assert row["language"] == "PYTHON"
            assert row["run_id"] == "run-language-benchmark-test"
            assert row["size_tier"] == "10KB"
            assert row["hash_value"] == expected_hash
            assert row["worker_count"] == 1
            assert row["estimated_cost_usd"] is None

        assert_that(outcomes["benchmark_results"], _check)


def test_pipeline_silently_drops_invalid_messages():
    bad_attributes = _valid_attributes(size_bytes=999)  # deliberate mismatch
    data = generate_benchmark_payload(SIZE_TIERS["10KB"])
    message = PubsubMessage(data=data, attributes=bad_attributes)

    with TestPipeline() as pipeline:
        raw = pipeline | "CreateInput" >> beam.Create([message])
        outcomes = build_language_benchmark_pipeline(raw)
        assert_that(outcomes["benchmark_results"], equal_to([]))
