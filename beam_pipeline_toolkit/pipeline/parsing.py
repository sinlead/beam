"""PARSE_NORMALIZE stage: turn raw JSON bytes/text into a normalized dict.

This module owns only the JSON-decode + tagged parsed/unparseable-output
mechanics, so a malformed wire message never propagates raw bytes
downstream. Caller-specific field coercion is injected via
``normalize_fn``.
"""
from __future__ import annotations

import json
from typing import Any, Callable, Iterable

import apache_beam as beam
from apache_beam.pvalue import TaggedOutput

TAG_PARSED = "parsed"
TAG_UNPARSEABLE = "unparseable"

NormalizeFn = Callable[[dict], dict]


def _identity(record: dict) -> dict:
    """Default no-op ``normalize_fn``: return the record unchanged."""
    return record


class ParseNormalizeDoFn(beam.DoFn):
    """Parses one raw JSON message into a normalized event dict.

    Emits to the ``parsed`` tag on success, or ``unparseable`` (a count
    only, never the raw bytes) on failure.
    """

    def __init__(self, *, metrics_namespace: str, normalize_fn: NormalizeFn = _identity) -> None:
        """Store the caller's normalize function and set up per-namespace counters."""
        self._normalize_fn = normalize_fn
        self._parsed_counter = beam.metrics.Metrics.counter(metrics_namespace, "messages_parsed")
        self._failed_counter = beam.metrics.Metrics.counter(metrics_namespace, "messages_unparseable")

    def process(self, element: Any) -> Iterable[Any]:
        """Decode and JSON-parse one raw message, routing failures to the unparseable tag."""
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

        self._parsed_counter.inc()
        # Main output must be yielded bare (untagged) -- wrapping it in
        # TaggedOutput(TAG_PARSED, ...) would silently route it nowhere,
        # since TAG_PARSED is only an *alias* for the untagged output
        # (see the `main=` kwarg below), not a real registered side tag.
        yield self._normalize_fn(record)


class ParseNormalize(beam.PTransform):
    """Composite PARSE_NORMALIZE transform with tagged parsed/unparseable output."""

    def __init__(self, *, metrics_namespace: str, normalize_fn: NormalizeFn = _identity) -> None:
        """Store the metrics namespace and caller-supplied normalize function."""
        super().__init__()
        self._metrics_namespace = metrics_namespace
        self._normalize_fn = normalize_fn

    def expand(self, pcoll):
        """Wire the ParseNormalizeDoFn with tagged parsed/unparseable outputs."""
        return pcoll | "ParseNormalizeDoFn" >> beam.ParDo(
            ParseNormalizeDoFn(metrics_namespace=self._metrics_namespace, normalize_fn=self._normalize_fn)
        ).with_outputs(TAG_UNPARSEABLE, main=TAG_PARSED)
