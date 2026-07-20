"""Sanitized request/response models for the dashboard API.

None of these models may ever carry a forbidden field (see
shared.safety.FORBIDDEN_KEY_SUBSTRINGS). tests/test_forbidden_data.py
and tests/test_dashboard_api.py both assert this at runtime, not just by
convention.
"""
from __future__ import annotations

from typing import Any, Optional

from pydantic import BaseModel

from shared.scenario_models import RunMode, ScenarioName


class RunCreateRequest(BaseModel):
    """The ONLY two fields a browser may ever submit to create a run."""

    scenario: ScenarioName
    mode: RunMode

    model_config = {"extra": "forbid"}


class ScenarioDescriptor(BaseModel):
    name: ScenarioName
    title: str
    description: str
    synthetic_shop_id: int
    metric_date: str


class RunSummary(BaseModel):
    run_id: str
    scenario: ScenarioName
    mode: RunMode
    runner: str
    synthetic_shop_id: int
    metric_date: str
    started_at: str
    completed_at: Optional[str]
    status: str
    metric_row_count: int
    invalid_record_count: int


class TelemetryEvent(BaseModel):
    run_id: str
    scenario: str
    stage: str
    event_type: Optional[str]
    count_delta: int
    status: str
    reason_code: Optional[str]
    event_time: str
    sequence: int


class MetricRow(BaseModel):
    run_id: str
    scenario: str
    synthetic_shop_id: int
    metric_date: str
    window_start: str
    window_end: str
    sessions_count: int
    conversion_rate: str
    order_count: int
    average_order_value: str
    revenue: str
    registered_members: int
    invalid_record_count: int
    reconciliation_status: str
    run_state: str
    processed_at: str


class ExplanationEntry(BaseModel):
    elapsed_seconds: float
    stage: str
    headline: str
    what_happened: str
    why_it_matters: str
    concept: str
    status: str


class CloudModeStatus(BaseModel):
    configured: bool
    message: str


class ErrorResponse(BaseModel):
    detail: str
