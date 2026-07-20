"""PARSE_NORMALIZE stage: turn raw JSON bytes/text into a normalized dict.

This is the only stage that touches raw wire bytes. Anything that fails
to parse as JSON, or fails a minimal shape check, is dropped into the
"unparseable" tagged output as a sanitized telemetry delta only -- the
raw bytes themselves are never forwarded downstream, logged, or exposed
to the browser.
"""
from __future__ import annotations

import json
from typing import Any, Iterable

import apache_beam as beam
from apache_beam.pvalue import TaggedOutput

from demo.pipeline.event_schema import METRICS_NAMESPACE

TAG_PARSED = "parsed"
TAG_UNPARSEABLE = "unparseable"


class ParseNormalizeDoFn(beam.DoFn):
    """Parses one raw JSON message into a normalized event dict.

    Emits to the ``parsed`` tag on success, or ``unparseable`` (a count
    only, never the raw bytes) on failure.
    """

    def __init__(self) -> None:
        self._failed_counter = beam.metrics.Metrics.counter(
            METRICS_NAMESPACE, "parse_normalize_failure"
        )
        self._source_session_read = beam.metrics.Metrics.counter(
            METRICS_NAMESPACE, "source_session_events_read"
        )
        self._source_order_read = beam.metrics.Metrics.counter(
            METRICS_NAMESPACE, "source_order_events_read"
        )
        self._source_customer_read = beam.metrics.Metrics.counter(
            METRICS_NAMESPACE, "source_customer_events_read"
        )

    def process(self, element: Any) -> Iterable[Any]:
        """Decode, JSON-parse, and normalize one raw message, or route it to unparseable."""
        raw = element
        if isinstance(raw, (bytes, bytearray)):
            raw = raw.decode("utf-8", errors="strict")
        try:
            record = json.loads(raw)
            if not isinstance(record, dict):
                raise ValueError("parsed JSON is not an object")
        except Exception:  # noqa: BLE001 - deliberately broad, sanitized outcome
            self._failed_counter.inc()
            yield TaggedOutput(TAG_UNPARSEABLE, {"reason": "UNPARSEABLE_MESSAGE"})
            return

        normalized = _normalize(record)
        event_type = normalized.get("event_type")
        if event_type == "session":
            self._source_session_read.inc()
        elif event_type == "order":
            self._source_order_read.inc()
        elif event_type == "customer":
            self._source_customer_read.inc()
        # Main output must be yielded bare (untagged) -- wrapping it in
        # TaggedOutput(TAG_PARSED, ...) would silently route it nowhere,
        # since TAG_PARSED is only an *alias* for the untagged output
        # (see the `main=` kwarg below), not a real registered side tag.
        yield normalized


def _normalize(record: dict) -> dict:
    """Coerce known numeric-ish fields to their expected Python types."""
    normalized = dict(record)
    if "synthetic_shop_id" in normalized and normalized["synthetic_shop_id"] is not None:
        normalized["synthetic_shop_id"] = int(normalized["synthetic_shop_id"])
    if "sequence" in normalized and normalized["sequence"] is not None:
        normalized["sequence"] = int(normalized["sequence"])
    if "session_count" in normalized and normalized["session_count"] is not None:
        normalized["session_count"] = int(normalized["session_count"])
    return normalized


class ParseNormalize(beam.PTransform):
    """Composite PARSE_NORMALIZE transform with tagged parsed/unparseable output."""

    def expand(self, pcoll):
        """Apply ParseNormalizeDoFn, exposing parsed (main) and unparseable (tagged) outputs."""
        return pcoll | "ParseNormalizeDoFn" >> beam.ParDo(ParseNormalizeDoFn()).with_outputs(
            TAG_UNPARSEABLE, main=TAG_PARSED
        )
