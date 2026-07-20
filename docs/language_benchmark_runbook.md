# Language Benchmark Runbook

This runbook covers the dashboard's **Language Benchmark** tab: three
buttons that each submit the exact same small, fixed-size synthetic
workload (Pub/Sub -> Validate -> Encrypt SHA-256 -> BigQuery, no branching)
as a real Dataflow streaming job, once each via the Beam **Python**,
**Java**, and **Go** SDKs (all pinned to Beam **2.74.0**), so real elapsed
time, worker resource usage, and an estimated cost can be compared side by
side for the identical workload across languages.

It is disabled by default and entirely separate from the **Throughput
Benchmark** and **Real Dataflow Evidence** tabs: separate Pub/Sub
topic/subscription, separate BigQuery table, separate local job registry.
None of the three control planes can conflate each other's real Dataflow
jobs. Nothing in this document causes anything to run automatically --
every step below is a manual, local action you take only when you intend
to run a real (still fully synthetic) benchmark.

## 1. Toolchain prerequisites

Unlike the rest of this sandbox (pure Python), this tab shells out to two
more local toolchains:

- **Java 17 (JDK) + Maven 3.9+** -- to compile and submit
  `pipeline-java/` via `mvn compile exec:java`. No Docker required: Dataflow
  manages the Java worker harness container server-side.
- **Go 1.22+** -- to build and submit `pipeline-go/` via
  `go run ./cmd/languagebenchmark`. No Docker required either: the Go SDK
  cross-compiles a Linux/amd64 worker binary itself when submitting from a
  non-Linux machine (confirmed in `dataflowlib.Execute`'s "cross-compile as
  last resort" path) -- it just needs a working Go compiler locally, which
  supports cross-compilation out of the box.

If `mvn`/`go` are not on the PATH the FastAPI dashboard process itself was
started with (a real trap: installing them via winget/an installer updates
the registry PATH, but a terminal/IDE already running won't see that until
restarted), set absolute paths in `.env`:

```
LANGUAGE_BENCHMARK_MVN_EXECUTABLE=C:\tools\apache-maven-3.9.16\bin\mvn.cmd
LANGUAGE_BENCHMARK_GO_EXECUTABLE=C:\Program Files\Go\bin\go.exe
LANGUAGE_BENCHMARK_JAVA_HOME=C:\Program Files\Eclipse Adoptium\jdk-17.0.19.10-hotspot
```

Verify locally before arming:

```powershell
mvn -version
go version
```

## 2. How to arm the local dashboard

Arming requires editing your **local** `.env` file (never committed), and
first provisioning two real, dedicated GCP resources this feature needs:

1. A dedicated Pub/Sub topic + subscription (e.g.
   `sandbox-language-benchmark-events` /
   `sandbox-language-benchmark-events-sub`) -- never reuse the
   throughput-benchmark's or four-scenario pipeline's own topics.
2. The `demo_language_benchmark_results` BigQuery table, from the DDL
   block in `infra/bigquery_schema.sql` (replace `<SANDBOX_PROJECT_ID>`
   first). Required (not optional) -- without it there is nowhere for a
   benchmark run to write results.

Then add, or set, in `.env`:

```
PUBSUB_LANGUAGE_BENCHMARK_TOPIC=sandbox-language-benchmark-events
PUBSUB_LANGUAGE_BENCHMARK_SUBSCRIPTION=sandbox-language-benchmark-events-sub
BQ_LANGUAGE_BENCHMARK_TABLE=demo_language_benchmark_results
ENABLE_LANGUAGE_BENCHMARK_UI=true
LANGUAGE_BENCHMARK_CONFIRMATION=I_CONFIRM_SYNTHETIC_SANDBOX_ONLY
```

The confirmation string must match **exactly**. In addition, the existing
synthetic-sandbox cloud gates, the full base cloud configuration (project,
region, bucket), and `DATAFLOW_WORKER_SERVICE_ACCOUNT` must already be set
-- the same prerequisites the Throughput Benchmark tab requires (see
`docs/throughput_benchmark_runbook.md` section 1).

Until all of this is set (and the toolchains in section 1 are on PATH or
configured via the three `LANGUAGE_BENCHMARK_*_EXECUTABLE`/`_JAVA_HOME`
vars), the dashboard shows **Arming status: DISARMED** and all three
language buttons stay disabled -- this is the safe default.

## 3. How to run the benchmark

```powershell
.venv\Scripts\python scripts\run_dashboard.py
```

Open http://127.0.0.1:8000/ and select the **Language Benchmark** tab.

1. Click **Run Python Benchmark** (or Java, or Go).
2. Wait for **Runner state** to reach `RUNNING` -- worker cold start can
   take several minutes; no benchmark message is published before this is
   confirmed.
3. Wait for **Result** to reach `RESULT_AVAILABLE` -- every published
   message's row has been confirmed in BigQuery.
4. Unlike the Throughput Benchmark tab, **every language button here
   auto-stops on its own** once the result is confirmed -- you do not need
   to click Stop afterward (though you can click it earlier to cancel a
   run in progress).
5. Optionally click **Open native Dataflow job** to inspect the real job
   graph for whichever language just ran.
6. Repeat for the other two languages, one at a time (only one language
   benchmark can ever run at once, by design) to build up all three rows
   in the results table.

Re-running a language **replaces** its row in the results table with the
latest run -- it does not append a second row. The underlying BigQuery
table keeps every historical row.

## 4. Expected dashboard states

Same state machine as the Throughput Benchmark tab (see that runbook's
section 4) -- `DISARMED -> ARMED -> SUBMITTING_DATAFLOW_JOB ->
WAITING_FOR_RUNNER -> RUNNER_RUNNING -> PUBLISHING_BENCHMARK_MESSAGES ->
WAITING_FOR_CLOUD_EVIDENCE -> RESULT_AVAILABLE -> STOPPING_RUNNER ->
RUNNER_STOPPED` (or `FAILED_SAFE` on any unsafe failure).

## 5. Reading the results table

Columns mirror the Throughput Benchmark results table (Messages, Time to
Result, Avg E2E Latency, Throughput, Workers, vCPU, Memory, Est. Cost,
Runner State, Job), with **Language** in place of Size. There is
deliberately **no computed "winner" column** -- compare the numbers
yourself. All three rows represent the identical fixed-size, fixed-count
synthetic workload (same `LANGUAGE_BENCHMARK_SIZE_TIER` /
`LANGUAGE_BENCHMARK_MESSAGE_COUNT`, same Beam release), so the comparison
is apples-to-apples.

Per-stage Validate/Encrypt counters are intentionally **not** shown for
this tab (unlike Throughput Benchmark's step-by-step canvas): each SDK
reports custom counters through its own namespace/registration mechanics,
and showing a per-language count that might not line up 1:1 across
Python/Java/Go could silently mislead. Only the two facts guaranteed
consistent across all three languages are shown: real Dataflow resource
usage (`dataflow/v1b3` system metrics, identical mechanism regardless of
SDK) and a real BigQuery row re-query.

## 6. Cost, safety, and troubleshooting

Same cost-estimate methodology, disclaimers, and troubleshooting guidance
as `docs/throughput_benchmark_runbook.md` sections 5-6 and 10 apply
identically here (worker cold start, BigQuery streaming-insert lag,
`app/throughput_benchmark_pricing.py`'s unset-by-default rate constants).

Additional language-specific notes:

- **Java** submission (`mvn compile exec:java`) is the most mature/lowest-risk
  path -- if it fails, check the Maven output isn't blocked by a stale
  `pipeline-java/target/` from a previous failed build (`mvn clean` first).
- **Go** submission cross-compiles a worker binary as part of `go run`,
  which can take longer than Java/Python on a cold Go module cache the
  first time. If it hangs, confirm `go build ./...` succeeds standalone in
  `pipeline-go/` first.
- Both Java and Go submissions run as real local subprocesses from this
  backend -- if `LANGUAGE_BENCHMARK_MVN_EXECUTABLE`/`_GO_EXECUTABLE` point
  at the wrong path, the button will fail with
  `CLOUD_SUBMISSION_UNAVAILABLE` rather than silently doing nothing.
