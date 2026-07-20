# Live Dataflow Demo Runbook

This runbook covers the dashboard's **Real Dataflow Live Demo** control
panel: a button that submits one real, synthetic-only Dataflow streaming
job, waits for it to actually reach `RUNNING`, publishes one predefined
scenario's deterministic synthetic events, and then displays only real
BigQuery/Dataflow evidence as it arrives.

It is disabled by default. Nothing in this document causes anything to
run automatically -- every step below is a manual, local action you take
only when you intend to run a real (still fully synthetic) demo.

## 1. How to arm the local dashboard

Arming requires editing your **local** `.env` file (never committed --
see `.gitignore`). It is never set automatically by any script.

Add, or set, both of the following in `.env`:

```
ENABLE_LIVE_DATAFLOW_DEMO_UI=true
LIVE_DEMO_CONFIRMATION=I_CONFIRM_SYNTHETIC_SANDBOX_ONLY
```

The confirmation string must match **exactly**. In addition, the
existing synthetic-sandbox cloud gates must also be set:

```
ENABLE_CLOUD_MODE=true
EXECUTE_CLOUD_PIPELINE=true
CONFIRM_SYNTHETIC_SANDBOX_ONLY=I_CONFIRM_SYNTHETIC_SANDBOX_ONLY
```

...and the full set of cloud configuration variables from `.env.example`
(project, region, bucket, Pub/Sub resources, BigQuery tables, and the
dedicated `DATAFLOW_WORKER_SERVICE_ACCOUNT`) must already be filled in
with your sandbox project's real values.

Until all of this is set, the dashboard shows **Arming status: DISARMED**
and the Start button stays disabled -- this is the safe default.

## 2. How to start the dashboard locally

```powershell
.venv\Scripts\python scripts\run_dashboard.py
```

Then open http://127.0.0.1:8000/ and select the **Real Dataflow Evidence**
tab. The live demo control panel is at the top of that tab.

## 3. How to run one live demo

1. Choose one of the four scenarios in the scenario selector.
2. Click **Start Live Dataflow Demo**.
3. Wait for **Runner state** to actually reach `RUNNING`. This step calls
   the real Dataflow API repeatedly in the background -- no synthetic
   event is published before this is confirmed.
4. Wait for **Business evidence** to move from `WAITING` through
   `RECEIVING` to a real outcome (`FULL_MATCH`, `COMPLETED_WITH_VALIDATION_WARNING`,
   or `SIMULATED_MISMATCH` depending on the scenario chosen).
5. Optionally inspect the native Dataflow UI: use the job link surfaced
   by the dashboard's Runner Inspector panel (built server-side from your
   configured project/region -- never typed in by hand).
6. Click **Stop Live Demo**. Do this promptly -- see section 9.

## 4. Expected dashboard states

```
DISARMED                     -> arm via .env as described in section 1
ARMED                        -> ready; choose a scenario and start
SUBMITTING_DATAFLOW_JOB      -> backend is submitting the real job
WAITING_FOR_RUNNER           -> job submitted; waiting for RUNNING
RUNNER_RUNNING               -> runner confirmed RUNNING
PUBLISHING_SYNTHETIC_EVENTS  -> backend is publishing to Pub/Sub
WAITING_FOR_CLOUD_EVIDENCE   -> published; waiting on BigQuery rows
LIVE_EVIDENCE_RECEIVED       -> demo_run_events rows have appeared
BUSINESS_OUTCOME_AVAILABLE   -> demo_metrics row has appeared
STOPPING_RUNNER              -> cancellation requested, awaiting terminal state
RUNNER_STOPPED                -> confirmed terminal; evidence preserved
FAILED_SAFE                  -> could not proceed safely; nothing left inconsistent
```

## 5. What to do if runner startup is slow

Dataflow worker provisioning (cold start) can genuinely take several
minutes -- this is normal, not a bug. The dashboard shows this exact
message during `WAITING_FOR_RUNNER`. If it has been more than ~10
minutes with no change, check the native Dataflow UI job link for
errors, and consider clicking **Stop Live Demo** and trying again.

## 6. What to do if BigQuery evidence is delayed

Streaming inserts into BigQuery can lag behind actual processing by up
to roughly a minute in normal conditions. The dashboard shows
`WAITING_FOR_CLOUD_EVIDENCE` during this gap -- it does not fabricate a
row. If evidence has not appeared after several minutes with the runner
confirmed `RUNNING`, check the native Dataflow UI for processing errors.

## 7. How to verify runner cancellation

After clicking **Stop Live Demo**, the dashboard shows `STOPPING_RUNNER`
until the Dataflow API reports a terminal state, then `RUNNER_STOPPED`.
To double-check independently, open the native Dataflow UI job link and
confirm the job's state is `Cancelled` (or another terminal state).
Business evidence already written to BigQuery is never deleted by this
process.

## 8. Reminder: synthetic sandbox data only

Every event this feature publishes is one of the four predefined,
fully-fictional scenario event sets. Nothing here ever touches Cyberbiz
data, customer data, merchant data, real orders, or any production
system. All real cloud activity happens only inside your own configured
sandbox GCP project.

## 9. Reminder: stop the job immediately after the demonstration

A live demo starts a **billable streaming Dataflow job**. Click
**Stop Live Demo** as soon as you're done presenting. A backend watchdog
(`LIVE_DEMO_MAX_RUNTIME_MINUTES`, default 15) will request cancellation
automatically if you forget, but do not rely on it -- stop the job
yourself right after the demo.

## 10. PII encryption-in-flight demo in the real cloud pipeline

The dashboard's "Try It: PII Encryption-in-Flight Demo" panel and the
per-run "PII Encryption-in-Flight" table (both on the Local DirectRunner
Evidence tab) work with no configuration -- they run the real
`pipeline.pii_hash_demo.PiiHashDemo` Beam transform locally via
DirectRunner. Every local run and every live-demo cloud run also passes
two mock records (a fake phone number, a fake name) through this exact
same transform branch; only the resulting SHA-256 (or HMAC-SHA-256) hash
survives, never the source value.

`demo_pii_hash_events` has been created in this sandbox's real BigQuery
dataset and `BQ_PII_HASH_TABLE` is set, so every **new** live demo job
from now on writes the hash to real BigQuery too (see the "PII
Encryption-in-Flight (real BigQuery)" section on the Real Dataflow
Evidence tab). This was an explicit opt-in step (see git/session history
for when it was activated) -- leaving `BQ_PII_HASH_TABLE` unset in a
fresh clone keeps every other cloud feature, including the live demo,
working exactly as it did before this feature existed.

### How to point this out to a non-technical audience

After starting a live demo, click **Open native Dataflow job** (Real
Dataflow Evidence tab) to open Google's own Dataflow Console page for
that job -- this is Google's UI, not this dashboard's. In the job graph,
look for the step named **`EncryptPiiWithSha256`**. That box is the
actual Beam/Dataflow transform that hashes the mock PII value inside the
running pipeline, in GCP, before anything reaches BigQuery -- clicking it
shows real element counts (2 in, 2 out) confirmed by Google, not by this
dashboard. The step immediately after it, **`WriteSha256HashToBigQuery`**,
is the one that persists only the hash. Neither step ever has "source
value" as an output -- that's the point being demonstrated.
