import pytest

from demo.pipeline.event_schema import STAGE_VALIDATE, STATUS_PASS
from demo.pipeline.telemetry import build_telemetry_event
from demo.shared.safety import SafetyViolation, assert_safe, is_safe


def test_build_telemetry_event_is_safe():
    event = build_telemetry_event(
        run_id="run-1",
        scenario="healthy_shadow_run",
        stage=STAGE_VALIDATE,
        event_type="session",
        count_delta=1,
        status=STATUS_PASS,
        sequence=1,
    )
    assert_safe(event)


def test_build_telemetry_event_rejects_unknown_stage():
    with pytest.raises(ValueError):
        build_telemetry_event(
            run_id="run-1",
            scenario="healthy_shadow_run",
            stage="NOT_A_STAGE",
            event_type=None,
            count_delta=1,
            status=STATUS_PASS,
            sequence=1,
        )


def test_build_telemetry_event_rejects_unknown_status():
    with pytest.raises(ValueError):
        build_telemetry_event(
            run_id="run-1",
            scenario="healthy_shadow_run",
            stage=STAGE_VALIDATE,
            event_type=None,
            count_delta=1,
            status="NOT_A_STATUS",
            sequence=1,
        )


@pytest.mark.parametrize(
    "forbidden_key",
    ["customer_id", "email", "raw_payload", "token", "secret", "credential", "traceback"],
)
def test_assert_safe_rejects_forbidden_keys(forbidden_key):
    with pytest.raises(SafetyViolation):
        assert_safe({"run_id": "run-1", forbidden_key: "value"})


def test_assert_safe_rejects_forbidden_keys_nested():
    with pytest.raises(SafetyViolation):
        assert_safe({"run_id": "run-1", "nested": {"list": [{"email": "x@example.com"}]}})


def test_is_safe_true_for_clean_object():
    assert is_safe({"run_id": "run-1", "scenario": "healthy_shadow_run", "count_delta": 3})


def test_is_safe_false_for_forbidden_object():
    assert not is_safe({"customer_id": "123"})
