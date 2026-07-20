"""Static, safe descriptions of the four sandbox scenarios."""
from __future__ import annotations

from demo.app.api_models import ScenarioDescriptor
from demo.shared.scenario_models import SCENARIO_METRIC_DATE, SCENARIO_SHOP_ID, ScenarioName

_DESCRIPTIONS: dict[ScenarioName, tuple[str, str]] = {
    ScenarioName.HEALTHY_SHADOW_RUN: (
        "Healthy Shadow Run",
        "A fully clean synthetic day: no invalid records, no excluded "
        "orders, reconciliation FULL_MATCH. Demonstrates the happy path "
        "through every pipeline stage.",
    ),
    ScenarioName.VALIDATION_REJECTION: (
        "Validation Rejection",
        "Includes a deliberately duplicated synthetic session-day key. "
        "Demonstrates the VALIDATE stage detecting and isolating a bad "
        "record without corrupting the aggregate metrics.",
    ),
    ScenarioName.ORDER_FILTER_EXCLUSIONS: (
        "Order Filter Exclusions",
        "Includes synthetic orders excluded for a cancelled status, an "
        "unsupported return status, and a non-eligible user marker. "
        "Demonstrates the sandbox DBT-compatible order filter and its "
        "orders_dbt_compatible / orders_excluded counters.",
    ),
    ScenarioName.RECONCILIATION_MISMATCH: (
        "Reconciliation Mismatch",
        "SIMULATED MISMATCH: the pipeline processes its synthetic input "
        "correctly, but the dashboard compares the result against a "
        "separately defined synthetic reporting contract that is "
        "deliberately off by one order. This is an intentionally "
        "constructed sandbox scenario, not a real production mismatch.",
    ),
}


def list_scenarios() -> list[ScenarioDescriptor]:
    """Returns descriptors for all four fixed sandbox scenarios."""
    return [
        ScenarioDescriptor(
            name=scenario,
            title=title,
            description=description,
            synthetic_shop_id=SCENARIO_SHOP_ID[scenario],
            metric_date=SCENARIO_METRIC_DATE[scenario],
        )
        for scenario, (title, description) in _DESCRIPTIONS.items()
    ]


def is_known_scenario(name: str) -> bool:
    """True if ``name`` is a valid ScenarioName value."""
    try:
        ScenarioName(name)
    except ValueError:
        return False
    return True
