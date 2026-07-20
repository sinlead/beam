"""Shared constants describing the pipeline's internal event/telemetry shape.

These constants are the contract between parsing, validation, aggregation,
telemetry, and the sinks. Keeping them in one module means every stage
agrees on the same stage names, status values, and counter namespace.
"""
from __future__ import annotations

#: Beam metrics namespace used for every counter in this sandbox.
METRICS_NAMESPACE = "sandbox_beam_demo"

#: Allowed sanitized telemetry pipeline stages.
STAGE_SOURCE_READ = "SOURCE_READ"
STAGE_PARSE_NORMALIZE = "PARSE_NORMALIZE"
STAGE_VALIDATE = "VALIDATE"
STAGE_FILTER = "FILTER"
STAGE_AGGREGATE = "AGGREGATE"
STAGE_METRICS = "METRICS"
STAGE_RECONCILIATION = "RECONCILIATION"
STAGE_PII_HASH = "PII_HASH"

ALLOWED_STAGES = frozenset(
    {
        STAGE_SOURCE_READ,
        STAGE_PARSE_NORMALIZE,
        STAGE_VALIDATE,
        STAGE_FILTER,
        STAGE_AGGREGATE,
        STAGE_METRICS,
        STAGE_RECONCILIATION,
        STAGE_PII_HASH,
    }
)

#: Allowed sanitized telemetry status values.
STATUS_WAITING = "WAITING"
STATUS_ACTIVE = "ACTIVE"
STATUS_PASS = "PASS"
STATUS_WARNING = "WARNING"
STATUS_MISMATCH = "MISMATCH"
STATUS_COMPLETED = "COMPLETED"

ALLOWED_STATUSES = frozenset(
    {
        STATUS_WAITING,
        STATUS_ACTIVE,
        STATUS_PASS,
        STATUS_WARNING,
        STATUS_MISMATCH,
        STATUS_COMPLETED,
    }
)

#: Required top-level fields on every synthetic event, mirroring
#: shared.scenario_models.SyntheticEvent, checked structurally by the
#: pipeline's own validation stage (which operates on plain dicts, since
#: that is what arrives over Pub/Sub / from JSONL).
REQUIRED_EVENT_FIELDS = (
    "event_id",
    "run_id",
    "scenario",
    "event_type",
    "synthetic_shop_id",
    "event_time",
    "metric_date",
    "user_marker",
    "sequence",
)

#: Invalid-record reason codes.
REASON_DUPLICATE_SESSION_DAY = "DUPLICATE_SESSION_DAY"
REASON_MISSING_FIELD = "MISSING_FIELD"
REASON_INVALID_SHOP_ID = "INVALID_SHOP_ID"
REASON_INVALID_DATE = "INVALID_DATE"
REASON_INVALID_SESSION_COUNT = "INVALID_SESSION_COUNT"
REASON_INVALID_AMOUNT = "INVALID_AMOUNT"

#: DBT-compatible order filter exclusion reason codes (sandbox semantics
#: only; not a claim of connection to any real production dbt model).
EXCLUSION_CANCELLED = "CANCELLED_ORDER_STATUS"
EXCLUSION_RETURN_STATUS = "UNSUPPORTED_RETURN_STATUS"
EXCLUSION_USER_MARKER = "NON_ELIGIBLE_USER_MARKER"

#: Run-level status values written to the local run manifest.
RUN_STATE_COMPLETED = "COMPLETED"
RUN_STATE_COMPLETED_WITH_WARNING = "COMPLETED_WITH_VALIDATION_WARNING"
RUN_STATE_FAILED = "FAILED"

#: Reconciliation outcomes surfaced on the metric row.
RECONCILIATION_FULL_MATCH = "FULL_MATCH"
RECONCILIATION_SIMULATED_MISMATCH = "SIMULATED_MISMATCH"

#: Event type used to route mock PII encryption-demo records off the
#: normal session/order/customer/run_marker path, before STAGE_VALIDATE,
#: so they can never affect the four scenarios' metrics or tests.
EVENT_TYPE_PII_DEMO = "pii_demo"

#: The two mock sensitive-value "kinds" the PII hash demo illustrates.
#: Values only (never used as a dict key), so they never trip
#: shared.safety's forbidden-key substring scan.
PII_KIND_PHONE_NUMBER = "phone_number"
PII_KIND_PERSON_NAME = "person_name"

ALLOWED_PII_KINDS = frozenset({PII_KIND_PHONE_NUMBER, PII_KIND_PERSON_NAME})

#: Logical x1-x6 sandbox metric mapping. Documented here as the single
#: source of truth: this is demo/sandbox semantics, not Cyberbiz
#: production semantics.
X_MAPPING = {
    "x1": "sessions_count",
    "x2": "conversion_rate",
    "x3": "order_count",
    "x4": "average_order_value",
    "x5": "revenue",
    "x6": "registered_members",
}
