from demo.pipeline.event_schema import (
    EXCLUSION_CANCELLED,
    EXCLUSION_RETURN_STATUS,
    EXCLUSION_USER_MARKER,
)
from demo.pipeline.order_filter import classify_order


def _order(**overrides):
    order = {
        "user_marker": "None",
        "order_status": "paid",
        "return_status": "no_need",
    }
    order.update(overrides)
    return order


def test_eligible_order_is_dbt_compatible():
    is_eligible, reason = classify_order(_order())
    assert is_eligible is True
    assert reason is None


def test_eligible_order_with_refused_return_status():
    is_eligible, reason = classify_order(_order(return_status="refused"))
    assert is_eligible is True
    assert reason is None


def test_cancelled_order_excluded():
    is_eligible, reason = classify_order(_order(order_status="cancelled"))
    assert is_eligible is False
    assert reason == EXCLUSION_CANCELLED


def test_unsupported_return_status_excluded():
    is_eligible, reason = classify_order(_order(return_status="unsupported"))
    assert is_eligible is False
    assert reason == EXCLUSION_RETURN_STATUS


def test_non_eligible_user_marker_excluded():
    is_eligible, reason = classify_order(_order(user_marker="guest"))
    assert is_eligible is False
    assert reason == EXCLUSION_USER_MARKER
