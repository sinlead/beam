# Pub/Sub Sandbox Resource Plan

**No resources are created by this document or by this initial task.** This is
a plan for a later, explicitly approved deployment.

## Placeholder resource names

```
INPUT_TOPIC=sandbox-synthetic-events
INPUT_SUBSCRIPTION=sandbox-synthetic-events-sub
TELEMETRY_TOPIC=sandbox-pipeline-telemetry
TELEMETRY_SUBSCRIPTION=sandbox-dashboard-telemetry-sub
```

These are demo/sandbox names only. The real, deployed names (including the
sandbox project id they live in) will be recorded in a local `.env` file
(never committed) once the user creates the sandbox project.

## Roles

- **`sandbox-synthetic-events` (topic) + `-sub` (subscription)**
  The dashboard's cloud publisher (`app/cloud_publish_service.py`) publishes
  only the four deterministic synthetic event sets here. The future
  DataflowRunner streaming pipeline reads from the subscription. Nothing
  else publishes to this topic, and nothing the browser sends is ever
  forwarded here directly -- only the fixed synthetic event generators are.

- **`sandbox-pipeline-telemetry` (topic) + `sandbox-dashboard-telemetry-sub`
  (subscription)**
  The Beam pipeline publishes only sanitized stage telemetry events here
  (see `pipeline/telemetry.py` for the exact schema). The dashboard backend's
  cloud telemetry subscriber (`app/cloud_telemetry_service.py`) consumes from
  the subscription and stores only sanitized in-memory run state for the
  browser to poll. Raw Pub/Sub message metadata (ack ids, publish time,
  ordering keys, subscription name) is never exposed to the browser.

## Message shape

Input topic messages: exactly one `shared.scenario_models.SyntheticEvent`
per message, JSON-encoded, plus the safe message attributes `run_id`,
`scenario`, `synthetic_shop_id`, `metric_date`, `sequence`.

Telemetry topic messages: exactly one sanitized telemetry event matching
`pipeline/telemetry.py`'s `TELEMETRY_FIELDS` -- never a raw synthetic event,
never a raw invalid record.

## Creation checklist (future, manual, after approval)

1. Confirm the sandbox GCP project id and region.
2. Create the two topics and two subscriptions listed above using `gcloud`
   or the console -- not from any code in this repository.
3. Record the real resource names in a local `.env` (see `.env.example`).
4. Run `python scripts/preflight_cloud.py` to confirm configuration is
   complete and well-formed (still no resources created by this check).
