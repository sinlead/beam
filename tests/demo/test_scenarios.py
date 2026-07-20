import pytest

from demo.shared.safety import assert_safe
from demo.shared.scenario_models import ScenarioName
from demo.shared.synthetic_events import generate_scenario_events, get_expected_reporting_contract


@pytest.mark.parametrize("scenario", list(ScenarioName))
def test_scenario_events_are_safe(scenario):
    events = generate_scenario_events(scenario, run_id="test-run")
    for event in events:
        assert_safe(event.model_dump())


@pytest.mark.parametrize("scenario", list(ScenarioName))
def test_scenario_generation_is_deterministic(scenario):
    first = generate_scenario_events(scenario, run_id="fixed-run-id")
    second = generate_scenario_events(scenario, run_id="fixed-run-id")
    assert [e.model_dump(mode="json") for e in first] == [
        e.model_dump(mode="json") for e in second
    ]


def test_healthy_shadow_run_event_counts():
    events = generate_scenario_events(ScenarioName.HEALTHY_SHADOW_RUN, run_id="r")
    orders = [e for e in events if e.event_type.value == "order"]
    customers = [e for e in events if e.event_type.value == "customer"]
    sessions = [e for e in events if e.event_type.value == "session"]
    assert len(orders) == 43
    assert len(customers) == 6
    assert len(sessions) == 1
    assert sessions[0].session_count == 2400


def test_validation_rejection_has_duplicate_session_day():
    events = generate_scenario_events(ScenarioName.VALIDATION_REJECTION, run_id="r")
    sessions = [e for e in events if e.event_type.value == "session"]
    assert len(sessions) == 2
    assert sessions[0].synthetic_shop_id == sessions[1].synthetic_shop_id
    assert sessions[0].metric_date == sessions[1].metric_date


def test_order_filter_exclusions_has_three_excluded_orders():
    events = generate_scenario_events(ScenarioName.ORDER_FILTER_EXCLUSIONS, run_id="r")
    orders = [e for e in events if e.event_type.value == "order"]
    cancelled = [o for o in orders if o.order_status == "cancelled"]
    unsupported_return = [o for o in orders if o.return_status == "unsupported"]
    non_eligible_user = [o for o in orders if o.user_marker != "None"]
    assert len(cancelled) == 1
    assert len(unsupported_return) == 1
    assert len(non_eligible_user) == 1


def test_reconciliation_mismatch_contract_differs_by_one_order():
    events = generate_scenario_events(ScenarioName.RECONCILIATION_MISMATCH, run_id="r")
    orders = [e for e in events if e.event_type.value == "order"]
    contract = get_expected_reporting_contract(ScenarioName.RECONCILIATION_MISMATCH)
    assert contract is not None
    assert abs(contract.expected_order_count - len(orders)) == 1
    assert "SIMULATED MISMATCH" in contract.note


@pytest.mark.parametrize(
    "scenario",
    [
        ScenarioName.HEALTHY_SHADOW_RUN,
        ScenarioName.VALIDATION_REJECTION,
        ScenarioName.ORDER_FILTER_EXCLUSIONS,
    ],
)
def test_other_scenarios_have_no_reporting_contract(scenario):
    assert get_expected_reporting_contract(scenario) is None
