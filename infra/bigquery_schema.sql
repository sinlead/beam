-- Sandbox BigQuery schema plan. DO NOT EXECUTE automatically.
--
-- This file documents the future sandbox dataset/table shape for a
-- synthetic-only demo. It must be applied manually, later, only after the
-- user has created (or approved creating) the sandbox GCP project and
-- dataset. Replace <SANDBOX_PROJECT_ID> before running anything here.
--
-- Suggested dataset name: beam_sandbox_demo
--
-- No raw-event table is defined. No table here may ever store PII,
-- identifiers beyond synthetic sandbox identifiers, raw payloads,
-- credentials, logs, or stack traces.

CREATE SCHEMA IF NOT EXISTS `<SANDBOX_PROJECT_ID>.beam_sandbox_demo`
OPTIONS (
  description = "Synthetic-only Beam/Dataflow sandbox demo dataset. Not connected to any production data."
);

CREATE TABLE IF NOT EXISTS `<SANDBOX_PROJECT_ID>.beam_sandbox_demo.demo_metrics` (
  run_id STRING NOT NULL,
  scenario STRING NOT NULL,
  synthetic_shop_id INT64 NOT NULL,
  metric_date DATE NOT NULL,
  window_start TIMESTAMP NOT NULL,
  window_end TIMESTAMP NOT NULL,
  sessions_count INT64 NOT NULL,
  conversion_rate FLOAT64 NOT NULL,
  order_count INT64 NOT NULL,
  average_order_value NUMERIC NOT NULL,
  revenue NUMERIC NOT NULL,
  registered_members INT64 NOT NULL,
  invalid_record_count INT64 NOT NULL,
  reconciliation_status STRING NOT NULL,
  processed_at TIMESTAMP NOT NULL
)
PARTITION BY metric_date
OPTIONS (
  description = "Sandbox x1-x6 style aggregate daily metrics. Synthetic data only."
);

CREATE TABLE IF NOT EXISTS `<SANDBOX_PROJECT_ID>.beam_sandbox_demo.demo_run_events` (
  run_id STRING NOT NULL,
  scenario STRING NOT NULL,
  synthetic_shop_id INT64 NOT NULL,
  metric_date DATE NOT NULL,
  stage STRING NOT NULL,
  event_type STRING,
  count_delta INT64 NOT NULL,
  status STRING NOT NULL,
  reason_code STRING,
  event_time TIMESTAMP NOT NULL,
  sequence INT64 NOT NULL
)
PARTITION BY metric_date
OPTIONS (
  description = "Sandbox sanitized stage telemetry, mirrored from the telemetry Pub/Sub topic. Synthetic data only."
);

-- Optional table for the PII encryption-in-flight demo (pipeline/pii_hash_demo.py).
-- Only ever receives the irreversible hash of a mock sensitive value (a fake
-- phone number / fake name) -- the raw source value is dropped inside the
-- Dataflow pipeline before this table is ever written to. Creating this
-- table and setting BQ_PII_HASH_TABLE in .env is entirely optional: the
-- rest of the sandbox (including the existing live demo) works identically
-- whether or not this table exists.
CREATE TABLE IF NOT EXISTS `<SANDBOX_PROJECT_ID>.beam_sandbox_demo.demo_pii_hash_events` (
  run_id STRING NOT NULL,
  scenario STRING NOT NULL,
  synthetic_shop_id INT64 NOT NULL,
  metric_date DATE NOT NULL,
  sequence INT64 NOT NULL,
  pii_kind STRING NOT NULL,
  hash_algorithm STRING NOT NULL,
  hash_value STRING NOT NULL,
  hashed_at TIMESTAMP NOT NULL
)
PARTITION BY metric_date
OPTIONS (
  description = "PII encryption-in-flight demo: irreversible hash of a mock sensitive value only. Never stores a raw value. Synthetic data only."
);

-- Required table for the Throughput Benchmark tab (pipeline/throughput_benchmark.py).
-- A deliberately linear, separate pipeline -- Pub/Sub -> Validate -> Encrypt ->
-- BigQuery, no branching -- used to measure real Dataflow ingestion latency
-- and throughput at four payload-size tiers (10KB/100KB/1MB/10MB). One row
-- per synthetic filler-byte message; the filler bytes themselves are never
-- written here, only their SHA-256 hash plus small size/timing metadata.
-- estimated_cost_usd is ALWAYS NULL from the pipeline -- the dashboard
-- computes a cost estimate at read time from the real job's measured
-- duration, never inside the running job itself. Unlike demo_pii_hash_events,
-- this table is NOT optional: BQ_THROUGHPUT_BENCHMARK_TABLE must be set for
-- the Throughput Benchmark tab to arm at all.
CREATE TABLE IF NOT EXISTS `<SANDBOX_PROJECT_ID>.beam_sandbox_demo.demo_throughput_benchmark_results` (
  run_id STRING NOT NULL,
  size_tier STRING NOT NULL,
  message_size_bytes INT64 NOT NULL,
  message_index INT64 NOT NULL,
  message_count INT64 NOT NULL,
  hash_algorithm STRING NOT NULL,
  hash_value STRING NOT NULL,
  window_start TIMESTAMP NOT NULL,
  window_end TIMESTAMP NOT NULL,
  end_to_end_latency_ms INT64 NOT NULL,
  worker_count INT64 NOT NULL,
  estimated_cost_usd FLOAT64,
  run_date DATE NOT NULL,
  processed_at TIMESTAMP NOT NULL
)
PARTITION BY run_date
OPTIONS (
  description = "Throughput benchmark: one row per synthetic filler-byte message (hash + size/timing metadata only, never the raw payload). Synthetic data only."
);

-- Required table for the Language Benchmark tab (pipeline/language_benchmark_python.py,
-- pipeline-java/, pipeline-go/). Same shape as demo_throughput_benchmark_results
-- (one row per synthetic filler-byte message, hash + size/timing metadata
-- only) plus a `language` column, so the exact same fixed-size, fixed-count
-- synthetic workload can be compared across three separate real Dataflow
-- jobs -- one Beam Python SDK, one Beam Java SDK, one Beam Go SDK -- all
-- pinned to Beam 2.74.0. Never shared with demo_throughput_benchmark_results:
-- a different pipeline (three different pipelines, in fact) with different
-- code paths per language must never be conflated with the single-language
-- throughput-benchmark history. Required (not optional): without this table
-- there is nowhere for a language-benchmark run to write results.
CREATE TABLE IF NOT EXISTS `<SANDBOX_PROJECT_ID>.beam_sandbox_demo.demo_language_benchmark_results` (
  run_id STRING NOT NULL,
  language STRING NOT NULL,
  size_tier STRING NOT NULL,
  message_size_bytes INT64 NOT NULL,
  message_index INT64 NOT NULL,
  message_count INT64 NOT NULL,
  hash_algorithm STRING NOT NULL,
  hash_value STRING NOT NULL,
  window_start TIMESTAMP NOT NULL,
  window_end TIMESTAMP NOT NULL,
  end_to_end_latency_ms INT64 NOT NULL,
  worker_count INT64 NOT NULL,
  estimated_cost_usd FLOAT64,
  run_date DATE NOT NULL,
  processed_at TIMESTAMP NOT NULL
)
PARTITION BY run_date
OPTIONS (
  description = "Cross-language benchmark: identical fixed-size synthetic workload run once each via Beam Python/Java/Go SDKs (hash + size/timing metadata only, never the raw payload). Synthetic data only."
);

-- Required tables for the Continuous Query demo tab (app/continuous_query_service.py).
--
-- DELIBERATELY THE OPPOSITE PATTERN from every other table in this file: this
-- demo exists specifically to show that a BigQuery Continuous Query cannot
-- encrypt-in-flight the way the Beam/Dataflow pipelines above do, because a
-- continuous query reads FROM an existing BigQuery table (via APPENDS()), so
-- the raw mock value must land in real, queryable BigQuery storage FIRST,
-- and only gets hashed afterward, by a second, separate write. Contrast this
-- with pipeline/pii_hash_demo.py, where the raw mock value is hashed in
-- worker memory and NEVER reaches any sink.
--
-- demo_continuous_query_raw holds the raw mock value only transiently (rows
-- are still real, persisted BigQuery data, however briefly) -- reuses the
-- exact same mock kind/value convention as the existing PII encryption-in-
-- flight demo (pipeline/pii_hash_demo.py's phone_number/person_name mocks),
-- never anything resembling real PII.
-- message_index/message_count let this table hold a fixed-size batch (20,
-- matching the Language Benchmark tab's default) per run_id, the same
-- fixed-count convention as demo_language_benchmark_results, so the two
-- are directly comparable message-for-message.
CREATE TABLE IF NOT EXISTS `<SANDBOX_PROJECT_ID>.beam_sandbox_demo.demo_continuous_query_raw` (
  run_id STRING NOT NULL,
  pii_kind STRING NOT NULL,
  source_value STRING NOT NULL,
  message_index INT64,
  message_count INT64,
  landed_at TIMESTAMP NOT NULL
)
OPTIONS (
  description = "Continuous Query demo: raw mock PII-like value landed in real BigQuery storage before hashing -- deliberately demonstrates the pattern the rest of this sandbox avoids. Synthetic mock values only, same convention as demo_pii_hash_events."
);

-- demo_continuous_query_results holds only the resulting hash, written by
-- the continuous query itself (never by application code) -- the same
-- hash-only guarantee as demo_pii_hash_events, just arrived at via a
-- fundamentally different (and, for this specific guarantee, weaker)
-- architecture.
CREATE TABLE IF NOT EXISTS `<SANDBOX_PROJECT_ID>.beam_sandbox_demo.demo_continuous_query_results` (
  run_id STRING NOT NULL,
  pii_kind STRING NOT NULL,
  hash_algorithm STRING NOT NULL,
  hash_value STRING NOT NULL,
  message_index INT64,
  message_count INT64,
  encrypted_at TIMESTAMP NOT NULL
)
OPTIONS (
  description = "Continuous Query demo: hash-only result written by the continuous query reading demo_continuous_query_raw via APPENDS(). Synthetic data only."
);
