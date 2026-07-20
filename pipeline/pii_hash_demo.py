"""PII_HASH stage: encrypt-in-flight demo for a mock sensitive value.

Demonstrates that Beam/Dataflow can take a raw, sensitive-looking value (a
mock phone number or person name -- never a real one) and irreversibly hash
it *during the pipeline run*, before it reaches any sink. The source value
is generated here, carried only as far as ``PiiHashDoFn``, and is dropped
there -- it is never written to a local file, never published, and never
reaches BigQuery. Only the resulting hash (plus non-sensitive routing
metadata) survives past this stage.

This is a self-contained branch: records tagged ``event_type ==
EVENT_TYPE_PII_DEMO`` are split off the normal parsed-event stream in
``pipeline.main.build_pipeline`` *before* ``pipeline.validation.Validate``,
so this demo can never affect the four scenarios' validation, filtering,
aggregation, or metrics.
"""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Iterable

import apache_beam as beam
from apache_beam.pvalue import TaggedOutput

from pipeline.event_schema import (
    EVENT_TYPE_PII_DEMO,
    METRICS_NAMESPACE,
    PII_KIND_PERSON_NAME,
    PII_KIND_PHONE_NUMBER,
)
from pipeline.pii_hash import DEFAULT_DEMO_HMAC_KEY, ALGORITHM_SHA256, hash_value
from shared.safety import assert_safe

TAG_PII_DEMO = "pii_demo"
TAG_STANDARD = "standard"

#: Two obviously-fake mock "sensitive" source values used by every
#: automatic per-run PII hash demo. The phone number uses the NANP
#: 555-01XX range reserved for fictional use; the name is deliberately
#: implausible. Neither is derived from, or resembles, any real person.
_MOCK_PII_SOURCE_VALUES: tuple[tuple[str, str], ...] = (
    (PII_KIND_PHONE_NUMBER, "+1-555-0142"),
    (PII_KIND_PERSON_NAME, "Jamie Q. Sandbox"),
)


def generate_pii_demo_records(
    *,
    run_id: str,
    scenario: str,
    synthetic_shop_id: int,
    metric_date: str,
    algorithm: str = ALGORITHM_SHA256,
    sequence_start: int = 1,
) -> list[dict[str, Any]]:
    """Builds the mock PII demo input records for one run.

    These are ordinary pipeline *input* records (like any synthetic event)
    -- the source value genuinely flows into the pipeline as raw input, and
    is only stripped out once ``PiiHashDoFn`` computes its hash.
    """
    records = []
    for offset, (kind, source_value) in enumerate(_MOCK_PII_SOURCE_VALUES):
        record = {
            "event_type": EVENT_TYPE_PII_DEMO,
            "run_id": run_id,
            "scenario": scenario,
            "synthetic_shop_id": synthetic_shop_id,
            "metric_date": metric_date,
            "sequence": sequence_start + offset,
            "pii_kind": kind,
            "source_value": source_value,
            "hash_algorithm": algorithm,
        }
        assert_safe(record)
        records.append(record)
    return records


class SplitPiiDemoDoFn(beam.DoFn):
    """Routes ``event_type == EVENT_TYPE_PII_DEMO`` records to their own tag.

    Every other record passes through unchanged on the main (``TAG_STANDARD``)
    output, so the existing session/order/customer/run_marker path is
    completely unaffected by this demo.
    """

    def process(self, event: dict) -> Iterable[Any]:
        if event.get("event_type") == EVENT_TYPE_PII_DEMO:
            yield TaggedOutput(TAG_PII_DEMO, event)
        else:
            # Bare yield: TAG_STANDARD is only an alias for the untagged
            # main output (see the `main=` kwarg on with_outputs below).
            yield event


class SplitPiiDemo(beam.PTransform):
    """Composite transform splitting the parsed stream into standard/pii_demo."""

    def expand(self, pcoll):
        return pcoll | "SplitPiiDemoDoFn" >> beam.ParDo(SplitPiiDemoDoFn()).with_outputs(
            TAG_PII_DEMO, main=TAG_STANDARD
        )


class PiiHashDoFn(beam.DoFn):
    """Computes the deterministic, one-way hash and drops the source value.

    ``source_value`` never appears in the emitted record -- this is the
    "encryption in flight" step: raw in, hash out, nothing else survives.
    """

    def __init__(self, *, hmac_key: str = DEFAULT_DEMO_HMAC_KEY) -> None:
        self._hmac_key = hmac_key
        self._records_hashed = beam.metrics.Metrics.counter(
            METRICS_NAMESPACE, "pii_hash_demo_records_hashed"
        )

    def process(self, record: dict) -> Iterable[dict]:
        algorithm = record["hash_algorithm"]
        digest = hash_value(record["source_value"], algorithm, hmac_key=self._hmac_key)
        hashed = {
            "run_id": record.get("run_id"),
            "scenario": record.get("scenario"),
            "synthetic_shop_id": record.get("synthetic_shop_id"),
            "metric_date": record.get("metric_date"),
            "sequence": record.get("sequence"),
            "pii_kind": record.get("pii_kind"),
            "hash_algorithm": algorithm,
            "hash_value": digest,
            "hashed_at": datetime.now(timezone.utc).isoformat(),
        }
        assert_safe(hashed)
        self._records_hashed.inc()
        yield hashed


class PiiHashDemo(beam.PTransform):
    """Composite PII_HASH transform: mock PII record in, hash-only record out."""

    def __init__(self, *, hmac_key: str = DEFAULT_DEMO_HMAC_KEY) -> None:
        super().__init__()
        self._hmac_key = hmac_key

    def expand(self, pcoll):
        # This inner step name is what a real Dataflow job graph shows when
        # the outer "EncryptPiiWithSha256" box (see pipeline.main) is
        # expanded -- deliberately literal for the same reason.
        return pcoll | "ComputeSha256Hash" >> beam.ParDo(PiiHashDoFn(hmac_key=self._hmac_key))
