import pytest
from pydantic import ValidationError

from demo.shared.scenario_models import EventType, ScenarioName, SyntheticEvent


def _base_kwargs(**overrides):
    kwargs = dict(
        event_id="evt-1",
        run_id="run-1",
        scenario=ScenarioName.HEALTHY_SHADOW_RUN,
        event_type=EventType.SESSION,
        synthetic_shop_id=90001,
        event_time="2026-07-01T00:00:00+00:00",
        metric_date="2026-07-01",
        user_marker="None",
        sequence=1,
        session_count=100,
    )
    kwargs.update(overrides)
    return kwargs


def test_valid_event_constructs():
    event = SyntheticEvent(**_base_kwargs())
    assert event.synthetic_shop_id == 90001


def test_rejects_shop_id_outside_sandbox_range():
    with pytest.raises(ValidationError):
        SyntheticEvent(**_base_kwargs(synthetic_shop_id=12345))


def test_rejects_invalid_metric_date():
    with pytest.raises(ValidationError):
        SyntheticEvent(**_base_kwargs(metric_date="not-a-date"))


def test_rejects_non_positive_sequence():
    with pytest.raises(ValidationError):
        SyntheticEvent(**_base_kwargs(sequence=0))


def test_rejects_invalid_amount():
    with pytest.raises(ValidationError):
        SyntheticEvent(**_base_kwargs(event_type=EventType.ORDER, amount="not-a-decimal"))


def test_rejects_negative_session_count():
    with pytest.raises(ValidationError):
        SyntheticEvent(**_base_kwargs(session_count=-1))


@pytest.mark.parametrize(
    "forbidden_field",
    ["customer_id", "email", "payload", "token", "secret", "credential", "service_account"],
)
def test_rejects_forbidden_extra_fields(forbidden_field):
    with pytest.raises(ValidationError):
        SyntheticEvent(**_base_kwargs(**{forbidden_field: "x"}))
