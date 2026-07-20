"""VALIDATE stage: structural checks on normalized events, fully pluggable.

Only structural / range checks belong in ``validate_fn`` -- anything
needing a grouped view of records sharing a key (e.g. duplicate-record
detection) belongs in your own ``build_outcome_fn`` instead (see
``beam_pipeline_toolkit.pipeline.aggregation``).

Invalid records are tagged and forwarded on the ``invalid`` output so a
caller's ``build_outcome_fn`` can still count/summarize them -- this
module makes no promise about which fields are safe to persist from an
invalid record, so keep any downstream summary aggregate-only (counts,
reason codes), never a re-serialization of the raw record.
"""
from __future__ import annotations

from typing import Callable, Iterable, Optional

import apache_beam as beam
from apache_beam.pvalue import TaggedOutput

TAG_VALID = "valid"
TAG_INVALID = "invalid"

ValidateFn = Callable[[dict], "tuple[bool, Optional[str]]"]


class ValidateDoFn(beam.DoFn):
    """Beam DoFn that applies the caller's ``validate_fn`` and tags each record valid/invalid."""

    def __init__(
        self, *, metrics_namespace: str, validate_fn: ValidateFn, record_kind_field: str = "event_type"
    ) -> None:
        """Store the caller's validate function and lazily-populated per-kind counter caches."""
        self._validate_fn = validate_fn
        self._record_kind_field = record_kind_field
        self._metrics_namespace = metrics_namespace
        self._valid_counters: "dict[str, Any]" = {}
        self._invalid_counters: "dict[str, Any]" = {}

    def _counter(self, cache: dict, kind: str, suffix: str):
        """Return the counter for ``kind``, creating and caching it on first use."""
        if kind not in cache:
            cache[kind] = beam.metrics.Metrics.counter(self._metrics_namespace, f"{kind}_events_{suffix}")
        return cache[kind]

    def process(self, event: dict) -> Iterable[TaggedOutput]:
        """Validate one event, incrementing the matching valid/invalid counter."""
        is_valid, reason_code = self._validate_fn(event)
        kind = str(event.get(self._record_kind_field, "unknown"))
        if is_valid:
            self._counter(self._valid_counters, kind, "valid").inc()
            # Bare yield: TAG_VALID is only an alias for the untagged main
            # output (see the `main=` kwarg on with_outputs below).
            yield event
        else:
            self._counter(self._invalid_counters, kind, "invalid").inc()
            yield TaggedOutput(TAG_INVALID, {**event, "reason_code": reason_code})


class Validate(beam.PTransform):
    """Composite VALIDATE transform with tagged valid/invalid output."""

    def __init__(
        self, *, metrics_namespace: str, validate_fn: ValidateFn, record_kind_field: str = "event_type"
    ) -> None:
        """Store the metrics namespace and caller-supplied validate function."""
        super().__init__()
        self._metrics_namespace = metrics_namespace
        self._validate_fn = validate_fn
        self._record_kind_field = record_kind_field

    def expand(self, pcoll):
        """Wire the ValidateDoFn with tagged valid/invalid outputs."""
        return pcoll | "ValidateDoFn" >> beam.ParDo(
            ValidateDoFn(
                metrics_namespace=self._metrics_namespace,
                validate_fn=self._validate_fn,
                record_kind_field=self._record_kind_field,
            )
        ).with_outputs(TAG_INVALID, main=TAG_VALID)
