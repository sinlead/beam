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

