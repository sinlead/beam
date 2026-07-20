# beam_pipeline_toolkit

A reusable Apache Beam pipeline framework: generic parse -> validate ->
aggregate -> sink wiring, a Dataflow control-plane API (submit / stop /
read job evidence), and a small safety layer (a recursive PII/secret leak
guard, and a "require explicit confirmation before any real cloud action"
gate) -- plus an optional, ready-to-adapt e-commerce domain extension.

Nothing in `pipeline/`, `controlplane/`, or `safety/` knows about
sessions, orders, customers, shops, or any other business concept. That
lives in `ecommerce/`, which is built *on top of* the generic core using
the same public API a real caller would use.

## Why this split

The same Beam transform graph (parse -> validate -> aggregate -> sink)
and the same Dataflow submit/stop/evidence mechanics show up in most
event-pipeline projects. What differs is the business logic: what a
valid record looks like, how records get grouped, what a metric row
means. This package pushes exactly that seam into caller-supplied
functions and a couple of small config objects, so the framework itself
never needs to change when your business rules do.

## Layout

```
beam_pipeline_toolkit/
  pipeline/         Generic Beam pipeline: parse, validate, aggregate, sinks, run manifest
  controlplane/      Generic Dataflow control-plane API: submit, stop, read job evidence
  safety/            Leak guard (forbidden-key scanner) + cloud-action gate
  ecommerce/         Optional e-commerce domain layer built on the above
```

## Quick start: building your own pipeline

```python
import apache_beam as beam
from beam_pipeline_toolkit.pipeline.main import build_pipeline, run_local
from beam_pipeline_toolkit.pipeline.schema import PipelineSchema
from beam_pipeline_toolkit.pipeline.telemetry import build_telemetry_event

schema = PipelineSchema(
    metrics_namespace="my_app",
    allowed_stages=frozenset({"AGGREGATE"}),
    allowed_statuses=frozenset({"PASS"}),
)

def validate_fn(event: dict) -> tuple[bool, str | None]:
    if event.get("amount", -1) < 0:
        return False, "NEGATIVE_AMOUNT"
    return True, None

def key_fn(event: dict) -> tuple:
    return (event["run_id"], event["account_id"])

def build_outcome_fn(key, records):
    run_id, account_id = key
    valid = [r for r in records if r.get("_origin") == "valid"]
    total = sum(r["amount"] for r in valid)
    telemetry = [build_telemetry_event(
        schema=schema, run_id=run_id, stage="AGGREGATE", record_kind=None,
        count_delta=len(valid), status="PASS", sequence=1,
    )]
    return {
        "metrics": {"run_id": run_id, "account_id": account_id, "total": total},
        "telemetry": telemetry,
        "invalid_summary": None,
    }

def pipeline_builder(raw_messages):
    return build_pipeline(
        raw_messages, schema=schema, validate_fn=validate_fn,
        key_fn=key_fn, build_outcome_fn=build_outcome_fn,
    )

run_local(
    input_jsonl=Path("events.jsonl"),
    output_dir=Path("out/"),
    pipeline_builder=pipeline_builder,
    output_sinks={"metrics": ("metrics.jsonl", "Metrics"), "telemetry": ("telemetry.jsonl", "Telemetry")},
)
```

`build_pipeline` covers the common case (parse -> validate -> tag
valid/invalid -> key -> group -> `build_outcome_fn`). If you need an
extra business-rule filter stage between validation and aggregation
(e.g. an order-validity policy), compose `ParseNormalize` / `Validate` /
`AggregateAndEmit` directly instead -- see `ecommerce/pipeline.py` for a
complete worked example of exactly that.

## Running on Dataflow

```python
from beam_pipeline_toolkit.pipeline.main import run_cloud
from beam_pipeline_toolkit.pipeline.sinks import build_cloud_bigquery_sink, build_cloud_pubsub_sink
from beam_pipeline_toolkit.safety.cloud_gate import assert_gates_open
from beam_pipeline_toolkit.controlplane.dataflow_submit import generate_job_name, submit_job

def gate_check():
    assert_gates_open(
        flags={"--enable-cloud-mode": settings.enable_cloud_mode, "--execute-cloud-pipeline": settings.execute_pipeline},
        confirmation=settings.confirmation, expected_confirmation="I_CONFIRM_MY_APP",
    )

def attach_sinks(outcomes):
    outcomes["metrics"] | "WriteMetrics" >> build_cloud_bigquery_sink(table=metrics_table, gate_check=gate_check)
    outcomes["telemetry"] | "WriteTelemetry" >> build_cloud_pubsub_sink(topic=telemetry_topic, gate_check=gate_check)

result = submit_job(
    gate_check=gate_check,
    submit_fn=lambda: run_cloud(
        project=project, region=region, temp_location=temp, staging_location=staging,
        job_name=generate_job_name("my-app"), input_subscription=subscription,
        setup_file="setup.py", pipeline_builder=pipeline_builder, attach_sinks=attach_sinks,
    ),
)
```

## Reading job evidence

```python
from beam_pipeline_toolkit.controlplane.dataflow_evidence import get_dataflow_job_summary, get_dataflow_job_metrics
from beam_pipeline_toolkit.controlplane.dataflow_stop import request_job_cancellation

summary = get_dataflow_job_summary(project=project, region=region, job_id=job_id)
counters = get_dataflow_job_metrics(project=project, region=region, job_id=job_id, expected_counter_names=("orders_valid",))
request_job_cancellation(project=project, job_id=job_id, region=region)
```

## Safety

- `beam_pipeline_toolkit.safety.leak_guard`: a recursive forbidden-key
  scanner. Call `assert_safe(obj)` on anything about to be persisted or
  transmitted (a metric row, a telemetry event, a run manifest). It ships
  with a generic default substring list (`email`, `phone`, `customer_id`,
  `token`, `secret`, ...); construct your own `LeakGuard` with
  `allowed_key_exceptions`/a narrower or wider `forbidden_substrings` for
  your own app rather than editing this package.
- `beam_pipeline_toolkit.safety.cloud_gate`: `assert_gates_open(flags=...,
  confirmation=..., expected_confirmation=...)` -- the single choke point
  every cloud-resource-building code path should call immediately before
  constructing a client. Supports any number of boolean flags plus an
  optional exact-match confirmation string.

## The e-commerce domain layer (`beam_pipeline_toolkit.ecommerce`)

An optional, ready-to-adapt extension for e-commerce-shaped pipelines:
sessions, orders, customers, and a semantic daily metric row
(`sessions_count`, `conversion_rate`, `order_count`,
`average_order_value`, `revenue`, `registered_members`).

- `schemas.py` -- `SessionRecord` / `OrderRecord` / `CustomerRecord` /
  `DailyMetricRow` / `InvalidRecord` NamedTuples.
- `metrics.py` -- `compute_daily_metrics(...)`, Decimal-safe money math.
- `order_policies.py` -- the pluggable order-validity policy pattern.
  Different reporting paths can disagree about which orders count
  (cancelled? returned? a `deleted_at` flag your own system uses?); model
  each candidate rule as its own function and choose explicitly, or run
  two policies over the same data to see exactly where they diverge. Two
  generic policies ship (`exclude_cancelled_and_returned`,
  `accept_all_orders`) -- write your own for your actual business rules.
- `validation.py` -- `build_validate_fn(required_fields=...)` and
  `deduplicate_sessions(...)`.
- `pipeline.py` -- `build_ecommerce_pipeline(...)`, a complete worked
  example composing all of the above with the generic core. Copy it into
  your own app and swap in your real field names/business rules, or call
  it directly if this shape already fits.

None of this is Cyberbiz-specific -- no company's particular field
names, table schemas, or business rules are hardcoded here. It exists so
an e-commerce pipeline doesn't start from a blank page, not as a
drop-in replacement for your own domain modeling.

## Testing

`tests/toolkit/` exercises this package with deliberately trivial,
made-up business logic (a "widget count per warehouse" pipeline) as well
as the e-commerce domain layer, to prove genericity and double as living
documentation for the extension points.
