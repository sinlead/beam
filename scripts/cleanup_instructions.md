# Cleanup Instructions

These steps apply only once the user has approved a real sandbox GCP deployment.
Nothing here is executed automatically, and none of it applies to the current
local-only project state.

## After each demo session

1. Stop the streaming Dataflow job:
   ```
   python scripts/stop_dataflow.py --job-id <JOB_ID> --confirm-stop-sandbox-job
   ```
2. Confirm in the Dataflow UI that the job shows `Cancelled` / `Drained`.
3. Note the job's run time for the cost log.

## Periodic cleanup (e.g. weekly during active demo use)

1. Delete or truncate sandbox BigQuery tables (`demo_metrics`, `demo_run_events`)
   that are no longer needed for a demo:
   ```
   -- Run manually in the BigQuery console, sandbox project only.
   -- DELETE FROM `<SANDBOX_DATASET>.demo_metrics` WHERE TRUE;
   -- DELETE FROM `<SANDBOX_DATASET>.demo_run_events` WHERE TRUE;
   ```
2. Delete unused objects under the sandbox bucket's Dataflow prefixes:
   ```
   gs://<SANDBOX_BUCKET>/dataflow/temp/
   gs://<SANDBOX_BUCKET>/dataflow/staging/
   gs://<SANDBOX_BUCKET>/dataflow/output/
   gs://<SANDBOX_BUCKET>/dataflow/invalid/
   ```
3. Delete the sandbox Pub/Sub subscriptions/topics if the sandbox is being
   decommissioned entirely (see `infra/pubsub_resource_plan.md`).

## Full sandbox teardown

1. Confirm no Dataflow job is running.
2. Delete the sandbox BigQuery dataset.
3. Delete the sandbox Pub/Sub topics and subscriptions.
4. Delete the sandbox Cloud Storage bucket.
5. Revoke/delete the sandbox service account and any custom IAM bindings.
6. Optionally delete the entire sandbox GCP project.

See `infra/cost_and_cleanup_plan.md` for the full checklist and rationale.
