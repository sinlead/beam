# Future Cloud Setup (Not Performed in This Task)

This directory documents what a **later, explicitly approved** cloud
deployment of this sandbox would require. Nothing in this directory has been
executed. No GCP project, API, bucket, topic, subscription, dataset, table,
or IAM binding has been created by this initial task.

## Order of operations (future)

1. **Create or approve the sandbox GCP project.** Separate billing account
   or at least a separate, clearly labeled sandbox project. Never reuse a
   Cyberbiz production project.
2. **Enable required APIs** (Pub/Sub, BigQuery, Dataflow, Cloud Storage) --
   manually, by the user, not by any script in this repository.
3. **Create the Cloud Storage bucket** with the four prefixes described in
   `dataflow_submission_plan.md`.
4. **Create the Pub/Sub topics and subscriptions** described in
   `pubsub_resource_plan.md`.
5. **Apply the BigQuery schema** in `bigquery_schema.sql` to a new
   `beam_sandbox_demo` dataset (or your chosen sandbox dataset name).
6. **Set up IAM** per the categories in `iam_role_plan.md` -- least
   privilege, scoped only to sandbox resources.
7. **Populate a local `.env`** (copied from `.env.example`, never committed)
   with the real sandbox resource names.
8. **Run `python scripts/preflight_cloud.py`** to confirm configuration is
   complete and well-formed. Still no resources are created by this step.
9. **Review `dataflow_submission_plan.md`** and, only when ready, run
   `scripts/submit_dataflow.py` with all three explicit gates.
10. **After every demo**, follow `cost_and_cleanup_plan.md` and
    `scripts/cleanup_instructions.md` to stop the job and avoid runaway cost.

## Files in this directory

| File | Purpose |
|---|---|
| `bigquery_schema.sql` | DDL plan for `demo_metrics` / `demo_run_events` (not executed) |
| `pubsub_resource_plan.md` | Placeholder topic/subscription names and their roles |
| `iam_role_plan.md` | Minimum IAM access categories, no real identities |
| `dataflow_submission_plan.md` | Required pipeline arguments, gates, dry-run shape |
| `cost_and_cleanup_plan.md` | Cost-control habits and cleanup checklist |

## Safety reminder

Every script referenced above (`preflight_cloud.py`, `submit_dataflow.py`,
`stop_dataflow.py`) is read-only or gated by design. None of them will
create, modify, or contact a cloud resource without explicit, exact
confirmation flags -- see the "Non-negotiable sandbox rules" in the top-level
`README.md`.
