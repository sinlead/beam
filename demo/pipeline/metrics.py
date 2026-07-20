"""METRICS stage: sandbox x1-x6 style metric computation.

Logical mapping (sandbox/demo semantics only, not Cyberbiz production
semantics):

    sessions_count       -> x1
    conversion_rate      -> x2
    order_count          -> x3
    average_order_value  -> x4
    revenue              -> x5
    registered_members   -> x6

All money math uses ``Decimal`` internally. Decimal values are serialized
as deterministic strings for local JSON output.
"""
from __future__ import annotations

from decimal import ROUND_HALF_UP, Decimal
from typing import Any

_CONVERSION_RATE_QUANT = Decimal("0.0000000001")  # 10 decimal places
_MONEY_QUANT = Decimal("0.01")


def compute_metrics(
    *,
    sessions_count: int,
    order_count: int,
    revenue: Decimal,
    registered_members: int,
) -> dict[str, Any]:
    """Pure computation of the sandbox x1-x6 metric set.

    - average_order_value = revenue / order_count where order_count > 0, else 0
    - conversion_rate = order_count / sessions_count where sessions_count > 0, else 0
    """
    if order_count > 0:
        average_order_value = (revenue / Decimal(order_count)).quantize(
            _MONEY_QUANT, rounding=ROUND_HALF_UP
        )
    else:
        average_order_value = Decimal("0.00")

    if sessions_count > 0:
        conversion_rate = (Decimal(order_count) / Decimal(sessions_count)).quantize(
            _CONVERSION_RATE_QUANT, rounding=ROUND_HALF_UP
        )
    else:
        conversion_rate = Decimal("0")

    return {
        "sessions_count": sessions_count,
        "conversion_rate": conversion_rate,
        "order_count": order_count,
        "average_order_value": average_order_value,
        "revenue": revenue.quantize(_MONEY_QUANT, rounding=ROUND_HALF_UP),
        "registered_members": registered_members,
    }


def decimal_to_json_string(value: Decimal) -> str:
    """Deterministic string serialization for Decimal values in local JSON output."""
    return format(value, "f")


def serialize_metric_row(row: dict[str, Any]) -> dict[str, Any]:
    """Return a JSON-safe copy of a metric row, with Decimals as strings."""
    serialized = {}
    for key, value in row.items():
        if isinstance(value, Decimal):
            serialized[key] = decimal_to_json_string(value)
        else:
            serialized[key] = value
    return serialized
