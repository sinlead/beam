from demo.pipeline.event_schema import (
    REASON_INVALID_AMOUNT,
    REASON_INVALID_DATE,
    REASON_INVALID_SESSION_COUNT,
    REASON_INVALID_SHOP_ID,
    REASON_MISSING_FIELD,
)
from demo.pipeline.validation import validate_event


def _valid_session_event(**overrides):
    event = {
        "event_id": "evt-1",
        "run_id": "run-1",
        "scenario": "healthy_shadow_run",
        "event_type": "session",
        "synthetic_shop_id": 90001,
        "event_time": "2026-07-01T00:00:00+00:00",
        "metric_date": "2026-07-01",
        "user_marker": "None",
        "sequence": 1,
        "session_count": 100,
    }
    event.update(overrides)
    return event


def test_valid_event_passes():
    is_valid, reason = validate_event(_valid_session_event())
    assert is_valid is True
    assert reason is None


def test_missing_field_is_invalid():
    event = _valid_session_event()
    del event["metric_date"]
    is_valid, reason = validate_event(event)
    assert is_valid is False
    assert reason == REASON_MISSING_FIELD


def test_shop_id_outside_range_is_invalid():
    is_valid, reason = validate_event(_valid_session_event(synthetic_shop_id=1))
    assert is_valid is False
    assert reason == REASON_INVALID_SHOP_ID


def test_bad_date_is_invalid():
    is_valid, reason = validate_event(_valid_session_event(metric_date="not-a-date"))
    assert is_valid is False
    assert reason == REASON_INVALID_DATE


def test_negative_session_count_is_invalid():
    is_valid, reason = validate_event(_valid_session_event(session_count=-5))
    assert is_valid is False
    assert reason == REASON_INVALID_SESSION_COUNT


def test_order_with_bad_amount_is_invalid():
    event = _valid_session_event(event_type="order", amount="not-a-decimal")
    del event["session_count"]
    is_valid, reason = validate_event(event)
    assert is_valid is False
    assert reason == REASON_INVALID_AMOUNT


def test_order_with_missing_amount_is_invalid():
    event = _valid_session_event(event_type="order")
    del event["session_count"]
    is_valid, reason = validate_event(event)
    assert is_valid is False
    assert reason == REASON_INVALID_AMOUNT
