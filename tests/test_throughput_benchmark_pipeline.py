"""Tests for pipeline/throughput_benchmark.py: the linear Pub/Sub -> validate
-> encrypt -> BigQuery benchmark pipeline. No cloud credentials needed --
pure functions plus a DirectRunner (TestPipeline) exercise of the transform
graph only.
"""
from __future__ import annotations

from datetime import datetime, timezone

import apache_beam as beam
from apache_beam.io.gcp.pubsub import PubsubMessage
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.util import assert_that, equal_to

from pipeline.pii_hash import hash_value
from pipeline.throughput_benchmark import (
    DEFAULT_HASH_ALGORITHM,
    REASON_INVALID_MESSAGE_INDEX,
    REASON_INVALID_SIZE_TIER,
    REASON_MISSING_ATTRIBUTE,
    REASON_SIZE_MISMATCH,
    SIZE_TIERS,
    build_throughput_benchmark_pipeline,
    generate_benchmark_payload,
    validate_benchmark_message,
)
from shared.safety import assert_safe

_PUBSUB_MESSAGE_SIZE_LIMIT_BYTES = 10_485_760


def _valid_attributes(size_tier: str = "10KB", *, size_bytes=None, index=1, count=1) -> dict[str, str]:
    return {
        "run_id": "run-throughput-benchmark-test",
        "size_tier": size_tier,
        "message_size_bytes": str(size_bytes if size_bytes is not None else SIZE_TIERS[size_tier]),
        "message_index": str(index),
        "message_count": str(count),
        "published_at": datetime.now(timezone.utc).isoformat(),
    }


# --- Pure functions ----------------------------------------------------------


def test_size_tiers_exact_byte_counts():
    assert SIZE_TIERS == {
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


def test_10mb_tier_stays_under_pubsub_message_size_limit():
    assert SIZE_TIERS["10MB"] < _PUBSUB_MESSAGE_SIZE_LIMIT_BYTES


def test_generate_benchmark_payload_returns_exact_byte_count():
    for size_bytes in SIZE_TIERS.values():
        payload = generate_benchmark_payload(size_bytes)
        assert isinstance(payload, bytes)
        assert len(payload) == size_bytes


def test_generate_benchmark_payload_is_not_deterministic():
    # Two independently generated payloads of the same size must not be
    # byte-identical -- confirms this is real random filler, not a fixture.
    first = generate_benchmark_payload(1024)
    second = generate_benchmark_payload(1024)
    assert first != second


def test_validate_benchmark_message_accepts_well_formed_message():
    attributes = _valid_attributes()
    data = generate_benchmark_payload(SIZE_TIERS["10KB"])
    is_valid, reason = validate_benchmark_message(data, attributes)
    assert is_valid is True
    assert reason is None


def test_validate_benchmark_message_rejects_missing_attribute():
    attributes = _valid_attributes()
    del attributes["run_id"]
    data = generate_benchmark_payload(SIZE_TIERS["10KB"])
    is_valid, reason = validate_benchmark_message(data, attributes)
    assert is_valid is False
    assert reason == REASON_MISSING_ATTRIBUTE


def test_validate_benchmark_message_rejects_unknown_size_tier():
    attributes = _valid_attributes()
    attributes["size_tier"] = "1GB"
    data = generate_benchmark_payload(SIZE_TIERS["10KB"])
    is_valid, reason = validate_benchmark_message(data, attributes)
    assert is_valid is False
    assert reason == REASON_INVALID_SIZE_TIER


def test_validate_benchmark_message_rejects_size_mismatch():
    attributes = _valid_attributes(size_bytes=999)
    data = generate_benchmark_payload(SIZE_TIERS["10KB"])
    is_valid, reason = validate_benchmark_message(data, attributes)
    assert is_valid is False
    assert reason == REASON_SIZE_MISMATCH


def test_validate_benchmark_message_rejects_out_of_range_index():
    attributes = _valid_attributes(index=6, count=5)
    data = generate_benchmark_payload(SIZE_TIERS["10KB"])
    is_valid, reason = validate_benchmark_message(data, attributes)
    assert is_valid is False
    assert reason == REASON_INVALID_MESSAGE_INDEX


def test_validate_benchmark_message_rejects_non_numeric_index():
    attributes = _valid_attributes()
    attributes["message_index"] = "not-a-number"
    data = generate_benchmark_payload(SIZE_TIERS["10KB"])
    is_valid, reason = validate_benchmark_message(data, attributes)
    assert is_valid is False
    assert reason == REASON_INVALID_MESSAGE_INDEX


# --- Pipeline-level (DirectRunner) -------------------------------------------


def test_pipeline_produces_one_safe_hash_only_row_per_valid_message():
    attributes = _valid_attributes()
    data = generate_benchmark_payload(SIZE_TIERS["10KB"])
    message = PubsubMessage(data=data, attributes=attributes)
    expected_hash = hash_value(data.hex(), DEFAULT_HASH_ALGORITHM)

    with TestPipeline() as pipeline:
        raw = pipeline | "CreateInput" >> beam.Create([message])
        outcomes = build_throughput_benchmark_pipeline(raw)

        def _check(rows):
            rows = list(rows)
            assert len(rows) == 1
            row = rows[0]
            assert_safe(row)
            assert "data" not in row
            assert row["run_id"] == "run-throughput-benchmark-test"
            assert row["size_tier"] == "10KB"
            assert row["message_size_bytes"] == SIZE_TIERS["10KB"]
            assert row["message_index"] == 1
            assert row["message_count"] == 1
            assert row["hash_algorithm"] == DEFAULT_HASH_ALGORITHM
            assert row["hash_value"] == expected_hash
            assert row["worker_count"] == 1
            assert row["estimated_cost_usd"] is None
            assert row["end_to_end_latency_ms"] >= 0

        assert_that(outcomes["benchmark_results"], _check)


def test_pipeline_silently_drops_invalid_messages():
    bad_attributes = _valid_attributes(size_bytes=999)  # deliberate mismatch
    data = generate_benchmark_payload(SIZE_TIERS["10KB"])
    message = PubsubMessage(data=data, attributes=bad_attributes)

    with TestPipeline() as pipeline:
        raw = pipeline | "CreateInput" >> beam.Create([message])
        outcomes = build_throughput_benchmark_pipeline(raw)
        assert_that(outcomes["benchmark_results"], equal_to([]))


def test_pipeline_handles_multiple_messages_across_size_tiers():
    messages = []
    for size_tier in SIZE_TIERS:
        data = generate_benchmark_payload(SIZE_TIERS[size_tier])
        attributes = _valid_attributes(size_tier)
        messages.append(PubsubMessage(data=data, attributes=attributes))

    with TestPipeline() as pipeline:
        raw = pipeline | "CreateInput" >> beam.Create(messages)
        outcomes = build_throughput_benchmark_pipeline(raw)

        def _check(rows):
            rows = list(rows)
            assert len(rows) == len(SIZE_TIERS)
            seen_tiers = {row["size_tier"] for row in rows}
            assert seen_tiers == set(SIZE_TIERS)
            for row in rows:
                assert_safe(row)

        assert_that(outcomes["benchmark_results"], _check)
