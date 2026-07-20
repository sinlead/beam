# Throughput Benchmark Runbook

This runbook covers the dashboard's **Throughput Benchmark** tab: a
control panel that submits one real, synthetic-only Dataflow streaming
job running a deliberately linear pipeline (Pub/Sub -> Validate -> Encrypt
-> BigQuery, no branching), publishes a fixed, small number of
synthetic filler-byte messages at one of four payload-size tiers (10 KB /
100 KB / 1 MB / 10 MB), and then displays real, measured ingestion
latency, throughput, worker resource indices, and an estimated cost --
one data point per size tier, accumulated across runs.

It is disabled by default and entirely separate from the **Real Dataflow
Evidence** tab's Live Dataflow Demo control panel: separate Pub/Sub
topic/subscription, separate BigQuery table, separate local job registry.
Neither feature can conflate the other's real Dataflow jobs. Nothing in
this document causes anything to run automatically -- every step below is
a manual, local action you take only when you intend to run a real (still
fully synthetic) benchmark.

## 1. How to arm the local dashboard

Arming requires editing your **local** `.env` file (never committed --
see `.gitignore`), and first provisioning three real, dedicated GCP
resources this feature needs that do not already exist in the sandbox:

1. A dedicated Pub/Sub topic + subscription (e.g.
   `sandbox-throughput-benchmark-events` /
   `sandbox-throughput-benchmark-events-sub`) -- never reuse the existing
   `PUBSUB_INPUT_SUBSCRIPTION` topic, since this pipeline's messages are
   raw filler bytes with metadata in attributes, not the JSON scenario
   event shape the rest of the sandbox uses.
2. The `demo_throughput_benchmark_results` BigQuery table, from the DDL
   block in `infra/bigquery_schema.sql` (replace `<SANDBOX_PROJECT_ID>`
   first). Unlike `demo_pii_hash_events`, this table is **required**, not
   optional -- without it there is nowhere for a benchmark run to write
   results.

Then add, or set, in `.env`:

```
PUBSUB_BENCHMARK_TOPIC=sandbox-throughput-benchmark-events
PUBSUB_BENCHMARK_SUBSCRIPTION=sandbox-throughput-benchmark-events-sub
BQ_THROUGHPUT_BENCHMARK_TABLE=demo_throughput_benchmark_results
ENABLE_THROUGHPUT_BENCHMARK_UI=true
THROUGHPUT_BENCHMARK_CONFIRMATION=I_CONFIRM_SYNTHETIC_SANDBOX_ONLY
```

The confirmation string must match **exactly**. In addition, the existing
synthetic-sandbox cloud gates, the full base cloud configuration
(project, region, bucket, `BQ_DATASET`), and
`DATAFLOW_WORKER_SERVICE_ACCOUNT` must already be set -- exactly the same
prerequisites the Live Dataflow Demo requires (see
`docs/live_dataflow_demo_runbook.md` section 1).

Until all of this is set, the dashboard shows **Arming status: DISARMED**
and the Start button stays disabled -- this is the safe default.

## 2. How to start the dashboard locally

```powershell
.venv\Scripts\python scripts\run_dashboard.py
```

Then open http://127.0.0.1:8000/ and select the **Throughput Benchmark**
tab.

## 3. How to run one benchmark

1. Choose one of the four payload sizes in the dropdown.
2. Click **Start Throughput Benchmark**.
3. Wait for **Runner state** to actually reach `RUNNING`. This step calls
   the real Dataflow API repeatedly in the background -- no benchmark
   message is published before this is confirmed.
4. Wait for **Result** to move from `WAITING` through `RECEIVING` to
   `RESULT_AVAILABLE` -- this means every published message's row has
   been confirmed in BigQuery, and the results table below now shows a
   real latency/throughput/resource/cost data point for that size.
5. Optionally click **Open native Dataflow job** to inspect the real job
   graph in Google's own Dataflow Console -- built server-side from your
   configured project/region, never typed in by hand. Look for
   `ValidateBenchmarkPayload`, `EncryptBenchmarkPayload`, and
   `WriteBenchmarkResultToBigQuery` as named boxes in the graph.
6. Click **Stop Benchmark**. Do this promptly -- see section 9.
7. Repeat for the other three sizes, one at a time, to build up all four
   data points. Re-running a size **replaces** its row in the results
   table with the latest run -- it does not append a second row.

## 4. Expected dashboard states

```
DISARMED                       -> arm via .env as described in section 1
ARMED                          -> ready; choose a size and start
SUBMITTING_DATAFLOW_JOB        -> backend is submitting the real job
WAITING_FOR_RUNNER             -> job submitted; waiting for RUNNING
RUNNER_RUNNING                 -> runner confirmed RUNNING
PUBLISHING_BENCHMARK_MESSAGES  -> backend is publishing to Pub/Sub
WAITING_FOR_CLOUD_EVIDENCE     -> published; waiting on BigQuery rows
RESULT_AVAILABLE               -> every row confirmed; data point available
STOPPING_RUNNER                -> cancellation requested, awaiting terminal state
RUNNER_STOPPED                  -> confirmed terminal; evidence preserved
FAILED_SAFE                    -> could not proceed safely; nothing left inconsistent
```

## 5. What to do if runner startup is slow

Dataflow worker provisioning (cold start) can genuinely take several
minutes -- this is normal, not a bug. The dashboard shows this exact
message during `WAITING_FOR_RUNNER`. If it has been more than ~10 minutes
with no change, check the native Dataflow UI job link for errors, and
consider clicking **Stop Benchmark** and trying again.

## 6. What to do if BigQuery evidence is delayed

Streaming inserts into BigQuery can lag behind actual processing by up to
roughly a minute in normal conditions. The dashboard shows
`WAITING_FOR_CLOUD_EVIDENCE` during this gap -- it does not fabricate a
row. If evidence has not appeared after several minutes with the runner
confirmed `RUNNING`, check the native Dataflow UI for processing errors.

## 7. How to verify runner cancellation

After clicking **Stop Benchmark**, the dashboard shows `STOPPING_RUNNER`
until the Dataflow API reports a terminal state, then `RUNNER_STOPPED`.
To double-check independently, open the native Dataflow UI job link and
confirm the job's state is `Cancelled` (or another terminal state).
Result rows already written to BigQuery are never deleted by this
process, and the results table keeps showing that size's data point.

## 8. Reminder: synthetic filler content only, still real infrastructure

Every message this feature publishes is `os.urandom`-generated filler
bytes -- no meaning is ever attached to them, and they are never derived
from or resembling any real data. Only their SHA-256 hash and small
size/timing metadata reach BigQuery; the filler bytes themselves are
dropped inside the pipeline before any sink. All real cloud activity
(Pub/Sub, Dataflow, BigQuery) happens only inside your own configured
sandbox GCP project -- nothing here ever touches Cyberbiz data, customer
data, merchant data, real orders, or any production system.

## 9. Reminder: stop the job immediately after each size

A benchmark run starts a **billable streaming Dataflow job**, same as the
Live Dataflow Demo. Click **Stop Benchmark** as soon as its result is
confirmed. A backend watchdog
(`THROUGHPUT_BENCHMARK_MAX_RUNTIME_MINUTES`, default 10) will request
cancellation automatically if you forget, but do not rely on it -- stop
the job yourself right after each size's result appears, before moving
on to the next size.

## 10. Cost estimate methodology and the accumulation model

**"Est. Cost (USD)" is a computed approximation, not real billing.**
Dataflow does not expose real per-job billing via any API. The dashboard
computes it from Dataflow's own reported cumulative billable resource
usage for the job -- the `TotalVcpuTime` / `TotalMemoryUsage` system
metrics (`Service-cpu_num_seconds` / `Service-mem_mb_seconds` in the raw
API response) -- multiplied by published $/vCPU-hour and $/GB-hour rates.
This is Dataflow's own real billing basis, not a wall-clock-duration
approximation. The same read also surfaces `CurrentVcpuCount` /
`CurrentMemoryUsage` for the vCPU/Memory columns, and (when they exactly
match a known machine shape) a best-effort machine-type label.

This pipeline always submits without a fixed `machine_type` pipeline
option, so Dataflow's Runner v2 / Streaming Engine "Auto VM Selection"
picks the worker's VM shape dynamically -- `environment.workerPools[].
machineType` on the job resource itself is always `null` for these jobs
(confirmed against a real running job), so vCPU/memory/cost can only come
from the metrics read described above, never from that field.

The two dollar-rate constants live in `app/throughput_benchmark_pricing.py`
and are **deliberately left unset** in source control -- until you fill
them in (from the live rate card at https://cloud.google.com/dataflow/pricing
for your region, with a cited snapshot date in the code comment), every
cost estimate reads "not available" rather than showing an unverified
number. Always cross-check real spend in the GCP Billing console before
relying on this number for a presentation.

**Accumulation model:** the results table shows at most four rows -- one
per size tier, drawn from that tier's most recently registered real job.
Running a size again overwrites its row with the new run's numbers; it
never appends a duplicate row for the same size. The underlying BigQuery
table (`demo_throughput_benchmark_results`) does keep every historical
row from every run, in case you want to query further history directly
in BigQuery -- only the dashboard's *display* collapses to "latest per
size."
