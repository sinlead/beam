"""Future cloud publisher service. NOT invoked anywhere in this initial task.

Publishes only the deterministic synthetic events produced by
``shared.synthetic_events.generate_scenario_events`` for one of the four
known scenarios. Never accepts arbitrary browser JSON, free-text, or
form data as message content.
"""
from __future__ import annotations

import json
from typing import Any

from app.settings import Settings
from pipeline.pii_hash_demo import generate_pii_demo_records
from shared.safety import assert_cloud_gates_open, assert_safe
from shared.scenario_models import (
    SCENARIO_METRIC_DATE,
    SCENARIO_SHOP_ID,
    ScenarioName,
)
from shared.synthetic_events import generate_scenario_events


class CloudPublishNotConfigured(RuntimeError):
    """Raised when cloud publishing is attempted without full configuration."""


def publish_scenario_events(scenario: ScenarioName, run_id: str, settings: Settings) -> int:
    """Publishes the deterministic synthetic event set for ``scenario``.

    Requires full cloud configuration AND all three cloud gates. Returns
    the number of messages published. Never called during this initial
    task -- exists only so a later, explicitly authorized cloud
    deployment has a ready, safety-gated implementation.
    """
    if not settings.cloud_configuration_complete:
        raise CloudPublishNotConfigured(
            "Cloud publishing requires GCP_PROJECT_ID, PUBSUB_INPUT_SUBSCRIPTION derived "
            "topic, and related settings to be fully configured."
        )
    assert_cloud_gates_open(
        enable_cloud_mode=settings.enable_cloud_mode,
        execute_cloud_pipeline=settings.execute_cloud_pipeline,
        confirm_synthetic_sandbox_only=settings.confirm_synthetic_sandbox_only,
    )

    from google.cloud import pubsub_v1  # deferred import: never constructed unless gated

    events = generate_scenario_events(scenario, run_id)
    # Two mock PII encryption-demo records ride alongside the scenario's own
    # events on the same topic; pipeline.main.build_pipeline splits them off
    # by event_type before Validate, so they never affect scenario metrics.
    pii_demo_records = generate_pii_demo_records(
        run_id=run_id,
        scenario=scenario.value,
        synthetic_shop_id=SCENARIO_SHOP_ID[scenario],
        metric_date=SCENARIO_METRIC_DATE[scenario],
    )
    records = [event.model_dump(mode="json") for event in events] + pii_demo_records
    publisher = pubsub_v1.PublisherClient()
    topic_path = _input_topic_path(settings)

    # publisher.publish() is asynchronous and returns a Future immediately;
    # it must be waited on, or messages can be silently dropped if the
    # calling process exits before the underlying batch actually flushes.
    futures = []
    for record in records:
        assert_safe(record)
        attributes = _safe_attributes(record)
        future = publisher.publish(topic_path, json.dumps(record).encode("utf-8"), **attributes)
        futures.append(future)

    published = 0
    for future in futures:
        future.result(timeout=60)  # raises if the publish actually failed
        published += 1
    return published


def _input_topic_path(settings: Settings) -> str:
    # The input topic name itself is a fixed sandbox placeholder resolved
    # from validated settings, never from browser input.
    from google.cloud import pubsub_v1

    publisher = pubsub_v1.PublisherClient()
    return publisher.topic_path(settings.gcp_project_id, "sandbox-synthetic-events")


def _safe_attributes(record: dict[str, Any]) -> dict[str, str]:
    return {
        "run_id": str(record["run_id"]),
        "scenario": str(record["scenario"]),
        "synthetic_shop_id": str(record["synthetic_shop_id"]),
        "metric_date": str(record["metric_date"]),
        "sequence": str(record["sequence"]),
    }
