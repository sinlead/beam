"""Future cloud telemetry subscriber service. NOT invoked anywhere in this
initial task.

Subscribes only to the configured sandbox telemetry subscription, accepts
only the safe telemetry schema, rejects forbidden keys, and stores only
sanitized in-memory run state for dashboard retrieval. Never exposes
Pub/Sub message metadata, ack ids, subscription names, or raw bytes.
"""
from __future__ import annotations

import json
import threading
from typing import Any, Optional

from demo.app.settings import Settings
from demo.pipeline.event_schema import ALLOWED_STAGES, ALLOWED_STATUSES
from demo.pipeline.telemetry import TELEMETRY_FIELDS
from demo.shared.safety import SafetyViolation, assert_cloud_gates_open, assert_safe


class CloudTelemetryNotConfigured(RuntimeError):
    """Raised when the telemetry subscriber is used without full configuration."""


class InMemoryTelemetryStore:
    """Sanitized, in-memory-only store of telemetry events keyed by run_id.

    Deduplicates by (run_id, sequence) so a redelivered Pub/Sub message
    never double-counts.
    """

    def __init__(self) -> None:
        """Initializes an empty, thread-safe store."""
        self._lock = threading.Lock()
        self._events_by_run: dict[str, dict[int, dict[str, Any]]] = {}

    def ingest(self, raw_message_body: bytes) -> bool:
        """Validates and stores one telemetry message. Returns True if accepted."""
        try:
            record = json.loads(raw_message_body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return False
        if not isinstance(record, dict):
            return False
        if set(record.keys()) - set(TELEMETRY_FIELDS):
            return False
        if record.get("stage") not in ALLOWED_STAGES:
            return False
        if record.get("status") not in ALLOWED_STATUSES:
            return False
        try:
            assert_safe(record)
        except SafetyViolation:
            return False

        run_id = record.get("run_id")
        sequence = record.get("sequence")
        if not run_id or sequence is None:
            return False

        with self._lock:
            run_events = self._events_by_run.setdefault(run_id, {})
            run_events[sequence] = record  # last-write-wins de-dup on redelivery
        return True

    def get_run_telemetry(self, run_id: str) -> Optional[list[dict[str, Any]]]:
        """Returns a run's stored telemetry events in sequence order, or None if unknown."""
        with self._lock:
            run_events = self._events_by_run.get(run_id)
            if run_events is None:
                return None
            return sorted(run_events.values(), key=lambda event: event["sequence"])


_STORE = InMemoryTelemetryStore()


def get_store() -> InMemoryTelemetryStore:
    """Returns the process-wide in-memory telemetry store singleton."""
    return _STORE


def start_cloud_telemetry_subscriber(settings: Settings):
    """Starts a streaming pull from the sandbox telemetry subscription.

    Requires full cloud configuration AND all three cloud gates. Never
    called during this initial task.
    """
    if not settings.cloud_configuration_complete:
        raise CloudTelemetryNotConfigured(
            "Cloud telemetry requires PUBSUB_TELEMETRY_SUBSCRIPTION and related "
            "settings to be fully configured."
        )
    assert_cloud_gates_open(
        enable_cloud_mode=settings.enable_cloud_mode,
        execute_cloud_pipeline=settings.execute_cloud_pipeline,
        confirm_synthetic_sandbox_only=settings.confirm_synthetic_sandbox_only,
    )

    from google.cloud import pubsub_v1  # deferred import: never constructed unless gated

    subscriber = pubsub_v1.SubscriberClient()
    subscription_path = subscriber.subscription_path(
        settings.gcp_project_id, settings.pubsub_telemetry_subscription
    )

    def _callback(message) -> None:
        """Ingests one pulled message, acking only if it passes validation."""
        accepted = _STORE.ingest(message.data)
        if accepted:
            message.ack()
        else:
            message.nack()

    return subscriber.subscribe(subscription_path, callback=_callback)
