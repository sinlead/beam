# Dataflow Submission Plan (Future, Gated)

**No Dataflow job is submitted by this document or by this initial task.**

## Cloud Storage bucket prefixes

A future DataflowRunner submission needs a sandbox-only bucket with these
prefixes:

```
gs://<SANDBOX_BUCKET>/dataflow/temp/
gs://<SANDBOX_BUCKET>/dataflow/staging/
gs://<SANDBOX_BUCKET>/dataflow/output/
gs://<SANDBOX_BUCKET>/dataflow/invalid/
```

`temp/` and `staging/` are Beam/Dataflow's own working directories. `output/`
may only ever contain sanitized aggregate metric artifacts (mirrors of what
also lands in BigQuery) and run-manifest-style artifacts. `invalid/` may only
ever contain sanitized aggregate invalid-record summaries. **Neither path may
ever contain raw synthetic events or raw invalid rows.**

## Required pipeline arguments

The pipeline (see `pipeline/options.py`) requires all of the following
explicitly -- none have defaults:

```
--streaming
--runner=DataflowRunner
--project
--region
--temp_location
--staging_location
--input_subscription
--telemetry_topic
--metrics_table
--run_events_table
```

## Submission gates

`scripts/submit_dataflow.py` refuses to submit anything unless ALL of the
following are supplied:

```
--enable-cloud-mode
--execute-dataflow-job
--confirm-synthetic-sandbox-only I_CONFIRM_SYNTHETIC_SANDBOX_ONLY
```

By default (no flags), the script only prints the dry-run command it would
run. It also refuses if any required cloud environment variable is missing.

## Example dry-run command shape

```
python -m pipeline.main \
  --runner=DataflowRunner \
  --streaming \
  --project=<GCP_PROJECT_ID> \
  --region=<GCP_REGION> \
  --temp_location=gs://<SANDBOX_BUCKET>/dataflow/temp/ \
  --staging_location=gs://<SANDBOX_BUCKET>/dataflow/staging/ \
  --input_subscription=<PUBSUB_INPUT_SUBSCRIPTION> \
  --telemetry_topic=<PUBSUB_TELEMETRY_TOPIC> \
  --metrics_table=<BQ_DATASET>.<BQ_METRICS_TABLE> \
  --run_events_table=<BQ_DATASET>.<BQ_RUN_EVENTS_TABLE>
```

## Stopping the job

Use `scripts/stop_dataflow.py --job-id <JOB_ID> --confirm-stop-sandbox-job`.
By default it only prints the dry-run `gcloud dataflow jobs cancel` command.

## Checklist before first real submission

1. Sandbox GCP project, billing, and budget alert exist and are approved.
2. Pub/Sub topics/subscriptions created (see `pubsub_resource_plan.md`).
3. BigQuery dataset/tables created (see `bigquery_schema.sql`).
4. Sandbox bucket created with the four prefixes above.
5. `.env` populated with real (sandbox-only) resource names.
6. `python scripts/preflight_cloud.py` passes.
7. Worker count and machine type kept conservative (see `cost_and_cleanup_plan.md`).
8. A specific person is responsible for stopping the job after the demo.
