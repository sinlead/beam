# Cost and Cleanup Plan

No exact cloud costs are claimed here -- pricing changes and depends on
region, worker count, and run duration. This is a checklist of habits and
guardrails, to be followed once a real sandbox deployment exists.

## Before enabling anything

- Use a separate, billing-enabled sandbox GCP project only -- never a
  production or shared project.
- Create a budget alert on that sandbox project before enabling any API.

## While running demos

- Run a single streaming Dataflow job at a time for a short demo session.
- Keep worker limits conservative (small `--max_num_workers`, modest
  machine type) -- this sandbox's synthetic event volume is tiny by design.
- Explicitly stop the streaming job after each demo using
  `scripts/stop_dataflow.py --job-id <JOB_ID> --confirm-stop-sandbox-job`.
- Never leave a streaming Dataflow job running overnight or over a weekend
  by accident -- treat "did I stop the job?" as a mandatory last step of
  every demo session.

## Periodic cleanup

- Delete or set expiration policies on sandbox BigQuery tables so stale
  demo data doesn't accumulate indefinitely.
- Delete Pub/Sub topics/subscriptions and Cloud Storage artifacts under the
  sandbox bucket's `dataflow/` prefixes when a round of testing is done.
- Periodically confirm no orphaned Dataflow jobs, subscriptions, or bucket
  objects remain from earlier sessions.

## Full teardown

See `scripts/cleanup_instructions.md` for the exact manual steps (stop job,
delete BigQuery tables, delete Pub/Sub resources, delete bucket, revoke IAM,
optionally delete the sandbox project entirely).
