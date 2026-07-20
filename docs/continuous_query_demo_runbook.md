# Continuous Query Demo Runbook

This runbook covers the dashboard's **Continuous Query Demo** tab (tab 5).

**This tab deliberately demonstrates the OPPOSITE safety pattern from every
other tab in this dashboard.** A BigQuery Continuous Query reads *from* an
existing table (via `APPENDS()`), so a raw mock value must land in real,
queryable BigQuery storage first, and only gets hashed afterward by a
second, separate write. Contrast this with the PII Encryption-in-Flight
demo (Local DirectRunner Evidence tab / `pipeline/pii_hash_demo.py`), where
the raw value is hashed in worker memory and never reaches any sink at
all. This tab exists purely to show why a Continuous Query is not a
substitute for in-flight encryption when the raw value itself must never
touch storage -- not to recommend this pattern for anything sensitive.

## 1. Real infrastructure this feature requires

Unlike every other feature in this sandbox, this one requires enabling a
**BigQuery Enterprise-edition capacity reservation** -- a billing model
this project has never used before (everything else is plain on-demand
BigQuery). Real, cited cost basis: Enterprise edition is $0.06/slot-hour,
but an **autoscale-only reservation with baseline=0** bills *only* while
slots are actually consumed (near-$0 at rest) -- confirmed by provisioning
one during development. A continuous query for this tiny demo consumes on
the order of a handful of slots for well under a minute per run.

**The catch:** a running continuous query does not scale to zero on its
own and does not stop by itself (a user-run continuous query runs for up
to 2 days if never cancelled). This tab's control plane treats its
watchdog auto-cancel as load-bearing, not just a backstop -- see section 5.

### 1.1 Create the reservation (one-time, manual)

```powershell
bq mk --project_id=<PROJECT_ID> --location=<REGION> `
  --reservation --slots=0 --edition=ENTERPRISE --autoscale_max_slots=100 `
  sandbox-continuous-query-reservation
```

`--autoscale_max_slots` (not `--max_slots`/`--scaling_mode`) is the
generally-available autoscaling flag -- `--max_slots` requires a separate
private "Max Slots" program enrollment and will fail with "Cannot use max
slots without enabling reservation-based fairness" otherwise.

### 1.2 Assign it to CONTINUOUS job type (one-time, manual)

```powershell
bq mk --reservation_assignment --project_id=<PROJECT_ID> --location=<REGION> `
  --reservation_id=<PROJECT_ID>:<REGION>.sandbox-continuous-query-reservation `
  --job_type=CONTINUOUS --assignee_type=PROJECT --assignee_id=<PROJECT_ID>
```

### 1.3 Create the two tables (one-time, manual)

From `infra/bigquery_schema.sql` -- `demo_continuous_query_raw` and
`demo_continuous_query_results` (replace `<SANDBOX_PROJECT_ID>` first).

### 1.4 Verify (read-only)

```powershell
bq show --project_id=<PROJECT_ID> --location=<REGION> --reservation sandbox-continuous-query-reservation
```

Confirm `autoscaleCurrentSlots: 0` before and after every demo run -- if it
ever stays non-zero for more than a couple of minutes after a run
finishes, that is a real cost signal worth investigating immediately (see
section 6).

## 2. How to arm the local dashboard

```
BQ_CONTINUOUS_QUERY_RAW_TABLE=demo_continuous_query_raw
BQ_CONTINUOUS_QUERY_RESULTS_TABLE=demo_continuous_query_results
CONTINUOUS_QUERY_RESERVATION_ID=sandbox-continuous-query-reservation
ENABLE_CONTINUOUS_QUERY_UI=true
CONTINUOUS_QUERY_CONFIRMATION=I_CONFIRM_SYNTHETIC_SANDBOX_ONLY
```

Plus the existing base cloud configuration and the three synthetic-sandbox
cloud gates (same prerequisites as every other cloud tab).

## 3. How the demo works

1. Click **Run Continuous Query Demo**.
2. Backend submits a real Continuous Query job (via the BigQuery REST API
   directly -- the installed `google-cloud-bigquery` client version may not
   yet expose a typed `continuous` field, so this uses an ADC-authenticated
   HTTP session, same pattern as `app/dataflow_stop_service.py`):
   ```sql
   INSERT INTO `<results_table>`
     (run_id, pii_kind, hash_algorithm, hash_value, message_index, message_count, encrypted_at)
   SELECT run_id, pii_kind, 'sha256', TO_HEX(SHA256(source_value)),
     message_index, message_count, CURRENT_TIMESTAMP()
   FROM APPENDS(TABLE `<raw_table>`, TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 2 MINUTE))
   ```
   `message_index` is carried through so the evidence reader can join each
   raw row to its own hash on `(run_id, message_index)` -- joining on
   `run_id` alone would cross-join all 20 raw rows against all 20 hash
   rows for the same run (400 rows) instead of pairing each message with
   its own result.
   The 2-minute margin on `start_timestamp` is required: passing
   `CURRENT_TIMESTAMP()` with no margin races the job's actual start and
   fails with "Invalid timestamp bounds" (confirmed against a real
   submission during development).
3. Backend polls until the job reports `RUNNING`.
4. Backend writes a batch of `CONTINUOUS_QUERY_MESSAGE_COUNT` (default 20,
   matching `LANGUAGE_BENCHMARK_MESSAGE_COUNT`) real rows in one call, each
   tagged with `message_index`/`message_count` -- all sharing the same
   fixed, deterministic mock value (the same mock phone number already
   used by the interactive PII demo, `+1-555-0142`) -- into
   `demo_continuous_query_raw` via a real streaming insert.
5. Backend polls `demo_continuous_query_results` until all 20 hashed rows
   have landed.
6. The moment they have, the backend auto-cancels the continuous query
   job and confirms a terminal state.

The step-flow diagram lights up live through all five steps, driven only
by these real, backend-confirmed facts -- never a browser timer.

## 4. What the results panel shows

Both the raw landing row (`pii_kind`, `source_value` -- yes, the raw mock
value is deliberately shown, since its landing in real storage is the
whole point) and the hashed result row, side by side, plus a comparison
against the Language Benchmark tab's already-collected real Python data
point (reused read-only, never re-run from this tab). Elapsed time is
directly comparable; BigQuery slot-milliseconds and Dataflow vCPU/memory
are each engine's own native resource unit and are never converted into
each other.

## 5. Safety and cost

- Every run auto-stops (cancels the continuous query job) the instant the
  hashed row is confirmed -- typically well under a minute.
- A watchdog (`CONTINUOUS_QUERY_MAX_RUNTIME_MINUTES`, default 5) force-
  cancels the job if anything hangs -- treated as load-bearing here, since
  a continuous query does not stop on its own.
- After any manual testing outside the dashboard (e.g. `bq query
  --continuous=true` from a terminal), always independently verify
  `autoscaleCurrentSlots` returns to 0 via `bq show --reservation`, and
  check `bq ls -j` for any job still in `RUNNING`/`PENDING` state -- do not
  trust the dashboard's own session state alone, same principle as
  verifying real Dataflow billing state elsewhere in this project.

## 5.1 Known behavior: `autoscaleCurrentSlots` lags after a run

Observed repeatedly during development: after a run completes and the job
is confirmed cancelled, `bq show --reservation` can keep reporting a
non-trivial `autoscaleCurrentSlots` value (e.g. 50) for up to roughly ten
minutes, even though `bq ls -j -a` confirms no job is `RUNNING`/`PENDING`
anywhere in the project. This appears to be delayed autoscaler reporting,
not real ongoing billing -- it always eventually settled to 0 on its own,
and never once coincided with an actual running job. Still, always check
`bq ls -j -a` for `RUNNING`/`PENDING` state directly (real ground truth)
rather than trusting the reservation's slot reading alone if you want to
confirm nothing is billing right now.

## 6. If the reservation won't scale down

If `autoscaleCurrentSlots` stays non-zero for several minutes with no
active job:
1. `bq ls -j --project_id=<PROJECT_ID> -a` and cancel any lingering
   `RUNNING`/`PENDING` job with `bq cancel`.
2. If it still doesn't clear, delete the reservation assignment and
   reservation outright (`bq rm --reservation_assignment` /
   `bq rm --reservation`) -- any running job using it will fail, which is
   an acceptable outcome for stopping unexpected cost.
