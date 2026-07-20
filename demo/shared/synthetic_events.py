"""Deterministic synthetic event generators for the four sandbox scenarios.

Every event produced here is 100% fictional. Nothing is derived from, or
connected to, any real Cyberbiz shop, order, customer, or credential.

Given the same ``run_id``, each scenario always produces the exact same
sequence of events, which is what makes the expected aggregate metrics in
README.md / tests reproducible.
"""
from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Optional

from demo.shared.safety import assert_safe
from demo.shared.scenario_models import (
    SCENARIO_METRIC_DATE,
    SCENARIO_SHOP_ID,
    EventType,
    ExpectedReportingContract,
    ScenarioName,
    SyntheticEvent,
)

# Fixed namespace so event_id generation is deterministic across processes.
_EVENT_ID_NAMESPACE = uuid.UUID("9c6c6b1a-2f2f-4e6a-9a8a-6b1b6c6e6f10")


def _event_id(run_id: str, sequence: int) -> str:
    """Deterministically derive an event_id from run_id + sequence (same inputs, same id)."""
    return str(uuid.uuid5(_EVENT_ID_NAMESPACE, f"{run_id}:{sequence}"))


def _event_time(metric_date: str, sequence: int) -> str:
    """Deterministically derive an event_time within metric_date from the sequence number."""
    # Deterministic synthetic timestamp: sandbox day + sequence-derived offset.
    base = datetime.fromisoformat(metric_date).replace(tzinfo=timezone.utc)
    seconds_offset = sequence * 7
    return base.replace(
        hour=(seconds_offset // 3600) % 24,
        minute=(seconds_offset // 60) % 60,
        second=seconds_offset % 60,
    ).isoformat()


def _make(
    *,
    scenario: ScenarioName,
    run_id: str,
    event_type: EventType,
    sequence: int,
    amount: Optional[str] = None,
    user_marker: str = "None",
    order_status: Optional[str] = None,
    return_status: Optional[str] = None,
    session_count: Optional[int] = None,
) -> SyntheticEvent:
    """Build one SyntheticEvent for ``scenario``, using its fixed shop id and metric date."""
    shop_id = SCENARIO_SHOP_ID[scenario]
    metric_date = SCENARIO_METRIC_DATE[scenario]
    return SyntheticEvent(
        event_id=_event_id(run_id, sequence),
        run_id=run_id,
        scenario=scenario,
        event_type=event_type,
        synthetic_shop_id=shop_id,
        event_time=_event_time(metric_date, sequence),
        metric_date=metric_date,
        amount=amount,
        user_marker=user_marker,
        order_status=order_status,
        return_status=return_status,
        sequence=sequence,
        session_count=session_count,
    )


def _healthy_shadow_run(run_id: str) -> list[SyntheticEvent]:
    """Generate the fully clean scenario: one session, 43 eligible orders, 6 customers."""
    scenario = ScenarioName.HEALTHY_SHADOW_RUN
    events: list[SyntheticEvent] = []
    seq = 1
    events.append(
        _make(scenario=scenario, run_id=run_id, event_type=EventType.RUN_MARKER, sequence=seq)
    )
    seq += 1
    events.append(
        _make(
            scenario=scenario,
            run_id=run_id,
            event_type=EventType.SESSION,
            sequence=seq,
            session_count=2400,
        )
    )
    seq += 1
    for _ in range(43):
        events.append(
            _make(
                scenario=scenario,
                run_id=run_id,
                event_type=EventType.ORDER,
                sequence=seq,
                amount="280.50",
                user_marker="None",
                order_status="paid",
                return_status="no_need",
            )
        )
        seq += 1
    for _ in range(6):
        events.append(
            _make(scenario=scenario, run_id=run_id, event_type=EventType.CUSTOMER, sequence=seq)
        )
        seq += 1
    return events


def _validation_rejection(run_id: str) -> list[SyntheticEvent]:
    """Generate a scenario with a duplicate synthetic session-day key to trigger validation."""
    scenario = ScenarioName.VALIDATION_REJECTION
    events: list[SyntheticEvent] = []
    seq = 1
    events.append(
        _make(
            scenario=scenario,
            run_id=run_id,
            event_type=EventType.SESSION,
            sequence=seq,
            session_count=1500,
        )
    )
    seq += 1
    # Intentional duplicate synthetic session-day key: a second session
    # event for the same (synthetic_shop_id, metric_date) pair. The
    # pipeline's validation stage must detect and reject this as
    # DUPLICATE_SESSION_DAY rather than silently double-counting sessions.
    events.append(
        _make(
            scenario=scenario,
            run_id=run_id,
            event_type=EventType.SESSION,
            sequence=seq,
            session_count=1500,
        )
    )
    seq += 1
    for _ in range(20):
        events.append(
            _make(
                scenario=scenario,
                run_id=run_id,
                event_type=EventType.ORDER,
                sequence=seq,
                amount="100.00",
                user_marker="None",
                order_status="paid",
                return_status="no_need",
            )
        )
        seq += 1
    for _ in range(4):
        events.append(
            _make(scenario=scenario, run_id=run_id, event_type=EventType.CUSTOMER, sequence=seq)
        )
        seq += 1
    return events


def _order_filter_exclusions(run_id: str) -> list[SyntheticEvent]:
    """Generate a scenario with orders excluded by each of the three filter reasons."""
    scenario = ScenarioName.ORDER_FILTER_EXCLUSIONS
    events: list[SyntheticEvent] = []
    seq = 1
    events.append(
        _make(
            scenario=scenario,
            run_id=run_id,
            event_type=EventType.SESSION,
            sequence=seq,
            session_count=500,
        )
    )
    seq += 1
    for _ in range(10):
        events.append(
            _make(
                scenario=scenario,
                run_id=run_id,
                event_type=EventType.ORDER,
                sequence=seq,
                amount="50.00",
                user_marker="None",
                order_status="paid",
                return_status="no_need",
            )
        )
        seq += 1
    # Excluded: cancelled order status.
    events.append(
        _make(
            scenario=scenario,
            run_id=run_id,
            event_type=EventType.ORDER,
            sequence=seq,
            amount="50.00",
            user_marker="None",
            order_status="cancelled",
            return_status="no_need",
        )
    )
    seq += 1
    # Excluded: unsupported return status.
    events.append(
        _make(
            scenario=scenario,
            run_id=run_id,
            event_type=EventType.ORDER,
            sequence=seq,
            amount="50.00",
            user_marker="None",
            order_status="paid",
            return_status="unsupported",
        )
    )
    seq += 1
    # Excluded: non-eligible user marker.
    events.append(
        _make(
            scenario=scenario,
            run_id=run_id,
            event_type=EventType.ORDER,
            sequence=seq,
            amount="50.00",
            user_marker="guest",
            order_status="paid",
            return_status="no_need",
        )
    )
    seq += 1
    for _ in range(2):
        events.append(
            _make(scenario=scenario, run_id=run_id, event_type=EventType.CUSTOMER, sequence=seq)
        )
        seq += 1
    return events


def _reconciliation_mismatch(run_id: str) -> list[SyntheticEvent]:
    """Generate a clean-processing scenario paired with a deliberately mismatched reporting contract."""
    scenario = ScenarioName.RECONCILIATION_MISMATCH
    events: list[SyntheticEvent] = []
    seq = 1
    events.append(
        _make(
            scenario=scenario,
            run_id=run_id,
            event_type=EventType.SESSION,
            sequence=seq,
            session_count=800,
        )
    )
    seq += 1
    for _ in range(15):
        events.append(
            _make(
                scenario=scenario,
                run_id=run_id,
                event_type=EventType.ORDER,
                sequence=seq,
                amount="60.00",
                user_marker="None",
                order_status="paid",
                return_status="no_need",
            )
        )
        seq += 1
    for _ in range(3):
        events.append(
            _make(scenario=scenario, run_id=run_id, event_type=EventType.CUSTOMER, sequence=seq)
        )
        seq += 1
    return events


_GENERATORS = {
    ScenarioName.HEALTHY_SHADOW_RUN: _healthy_shadow_run,
    ScenarioName.VALIDATION_REJECTION: _validation_rejection,
    ScenarioName.ORDER_FILTER_EXCLUSIONS: _order_filter_exclusions,
    ScenarioName.RECONCILIATION_MISMATCH: _reconciliation_mismatch,
}


def generate_scenario_events(scenario: ScenarioName, run_id: str) -> list[SyntheticEvent]:
    """Deterministically generate the full synthetic event set for a scenario."""
    events = _GENERATORS[scenario](run_id)
    for event in events:
        assert_safe(event.model_dump())
    return events


def get_expected_reporting_contract(
    scenario: ScenarioName,
) -> Optional[ExpectedReportingContract]:
    """Return the separately defined synthetic reporting contract, if any.

    Only the Reconciliation Mismatch scenario defines one, and it is
    deliberately off by one order from what the pipeline will actually
    compute. This exists purely to demonstrate a SIMULATED sandbox
    mismatch; it is never a claim about real production reconciliation.
    """
    if scenario != ScenarioName.RECONCILIATION_MISMATCH:
        return None
    contract = ExpectedReportingContract(
        scenario=scenario,
        synthetic_shop_id=SCENARIO_SHOP_ID[scenario],
        metric_date=SCENARIO_METRIC_DATE[scenario],
        expected_order_count=14,
        note=(
            "SIMULATED MISMATCH: this is an intentionally constructed sandbox "
            "reporting contract that differs from the pipeline's actual "
            "computed order_count by exactly one order. It is not a real "
            "production reconciliation discrepancy."
        ),
    )
    assert_safe(contract.model_dump())
    return contract
