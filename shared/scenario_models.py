"""Typed, safety-checked models for the sandbox's synthetic event schema.

Every model in this module represents sandbox/demo semantics only. Nothing
here claims to model real Cyberbiz production data, shop identifiers,
orders, or customers.
"""
from __future__ import annotations

from datetime import date as date_cls
from datetime import datetime
from decimal import Decimal, InvalidOperation
from enum import Enum
from typing import Optional

from pydantic import BaseModel, field_validator, model_validator

from shared.safety import ALLOWED_SYNTHETIC_SHOP_IDS, assert_safe


class ScenarioName(str, Enum):
    HEALTHY_SHADOW_RUN = "healthy_shadow_run"
    VALIDATION_REJECTION = "validation_rejection"
    ORDER_FILTER_EXCLUSIONS = "order_filter_exclusions"
    RECONCILIATION_MISMATCH = "reconciliation_mismatch"


class EventType(str, Enum):
    SESSION = "session"
    ORDER = "order"
    CUSTOMER = "customer"
    RUN_MARKER = "run_marker"


class RunMode(str, Enum):
    LOCAL = "local"
    CLOUD = "cloud"


#: Scenario -> fixed synthetic shop id used by that scenario only.
SCENARIO_SHOP_ID: dict[ScenarioName, int] = {
    ScenarioName.HEALTHY_SHADOW_RUN: 90001,
    ScenarioName.VALIDATION_REJECTION: 90002,
    ScenarioName.ORDER_FILTER_EXCLUSIONS: 90003,
    ScenarioName.RECONCILIATION_MISMATCH: 90004,
}

#: Scenario -> fixed synthetic metric date used by that scenario only.
SCENARIO_METRIC_DATE: dict[ScenarioName, str] = {
    ScenarioName.HEALTHY_SHADOW_RUN: "2026-07-01",
    ScenarioName.VALIDATION_REJECTION: "2026-07-02",
    ScenarioName.ORDER_FILTER_EXCLUSIONS: "2026-07-03",
    ScenarioName.RECONCILIATION_MISMATCH: "2026-07-04",
}


class SyntheticEvent(BaseModel):
    """The one unified synthetic event schema used by every scenario."""

    event_id: str
    run_id: str
    scenario: ScenarioName
    event_type: EventType
    synthetic_shop_id: int
    event_time: str
    metric_date: str
    amount: Optional[str] = None
    user_marker: str = "None"
    order_status: Optional[str] = None
    return_status: Optional[str] = None
    sequence: int
    session_count: Optional[int] = None

    model_config = {"extra": "forbid"}

    @field_validator("synthetic_shop_id")
    @classmethod
    def _check_shop_id(cls, v: int) -> int:
        if v not in ALLOWED_SYNTHETIC_SHOP_IDS:
            raise ValueError(
                f"synthetic_shop_id {v} is outside the sandbox range 90001-90004"
            )
        return v

    @field_validator("metric_date")
    @classmethod
    def _check_metric_date(cls, v: str) -> str:
        date_cls.fromisoformat(v)
        return v

    @field_validator("event_time")
    @classmethod
    def _check_event_time(cls, v: str) -> str:
        datetime.fromisoformat(v.replace("Z", "+00:00"))
        return v

    @field_validator("sequence")
    @classmethod
    def _check_sequence(cls, v: int) -> int:
        if v <= 0:
            raise ValueError("sequence must be a positive integer")
        return v

    @field_validator("amount")
    @classmethod
    def _check_amount(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return v
        try:
            Decimal(v)
        except InvalidOperation as exc:
            raise ValueError(f"amount '{v}' is not a valid decimal string") from exc
        return v

    @field_validator("session_count")
    @classmethod
    def _check_session_count(cls, v: Optional[int]) -> Optional[int]:
        if v is not None and v < 0:
            raise ValueError("session_count must be non-negative")
        return v

    @model_validator(mode="after")
    def _check_safety(self) -> "SyntheticEvent":
        assert_safe(self.model_dump())
        return self


class ExpectedReportingContract(BaseModel):
    """A separately defined, synthetic 'what a report would expect' contract.

    Used only by the Reconciliation Mismatch scenario to demonstrate a
    deliberately constructed sandbox discrepancy. This is never a claim
    about real production reporting.
    """

    scenario: ScenarioName
    synthetic_shop_id: int
    metric_date: str
    expected_order_count: int
    note: str

    model_config = {"extra": "forbid"}

    @model_validator(mode="after")
    def _check_safety(self) -> "ExpectedReportingContract":
        assert_safe(self.model_dump())
        return self
