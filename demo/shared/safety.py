"""Recursive safety validator shared by every layer of the sandbox.

This module is the single source of truth for "what a forbidden field
looks like." It is imported by scenario generation, pipeline validation,
API response models, telemetry construction, and locally persisted
artifacts so that no layer can silently reintroduce a sensitive field.

The sandbox only ever carries synthetic, aggregate-safe data. If any of
the substrings below show up as part of a dict key anywhere in an object
graph, the object is rejected outright rather than sanitized, because
silent stripping could hide a real integration mistake.
"""
from __future__ import annotations

from typing import Any

# Substrings are matched case-insensitively against every dict key found
# anywhere in a nested object graph (dict / list / tuple). Substrings are
# used (rather than exact-name matches) because forbidden concepts show up
# under many spellings (customer_id, customerId, customer_email, ...).
FORBIDDEN_KEY_SUBSTRINGS: tuple[str, ...] = (
    "customer_id",
    "email",
    "name",
    "phone",
    "address",
    "payload",
    "raw",
    "token",
    "secret",
    "credential",
    "service_account",
    "traceback",
    "stack",
    "log",
)

# A small allow-list of field names that would otherwise trip the
# substring scan above but are explicitly part of the sandbox's safe
# schema. Keeping this list short and explicit is itself a safety
# control: every exception must be justified here, in one place.
_ALLOWED_KEY_EXCEPTIONS: frozenset[str] = frozenset(
    {
        "scenario",  # contains no forbidden substring, listed for clarity
        "name",  # ScenarioDescriptor.name: the scenario identifier, never a person's name
        "job_name",  # Dataflow job name (e.g. "beam-sandbox-demo-123"), never a person's name
        "namespace",  # Beam metrics namespace string (e.g. "sandbox_beam_demo")
    }
)


class SafetyViolation(ValueError):
    """Raised when a forbidden key is found anywhere in an object graph."""

    def __init__(self, key_path: str, matched_substring: str):
        self.key_path = key_path
        self.matched_substring = matched_substring
        super().__init__(
            f"Forbidden key '{key_path}' matched banned substring "
            f"'{matched_substring}'. Sandbox data must stay synthetic and "
            f"aggregate-safe; this key must be removed, not renamed."
        )


def _check_key(key: str, path: str) -> None:
    """Raise SafetyViolation if ``key`` (unless allow-listed) contains a forbidden substring."""
    if key in _ALLOWED_KEY_EXCEPTIONS:
        return
    lowered = key.lower()
    for banned in FORBIDDEN_KEY_SUBSTRINGS:
        if banned in lowered:
            raise SafetyViolation(path, banned)


def assert_safe(obj: Any, _path: str = "$") -> None:
    """Recursively assert that ``obj`` contains no forbidden keys.

    Walks dicts, lists, and tuples. Raises :class:`SafetyViolation` on the
    first forbidden key found. Safe to call on scenario definitions, API
    response bodies, telemetry events, metric rows, and any artifact about
    to be written to disk, Pub/Sub, or BigQuery.
    """
    if isinstance(obj, dict):
        for key, value in obj.items():
            key_str = str(key)
            _check_key(key_str, f"{_path}.{key_str}")
            assert_safe(value, f"{_path}.{key_str}")
    elif isinstance(obj, (list, tuple)):
        for index, item in enumerate(obj):
            assert_safe(item, f"{_path}[{index}]")
    # Scalars (str/int/float/bool/None/Decimal/etc.) carry no keys.


def is_safe(obj: Any) -> bool:
    """Non-raising convenience wrapper around :func:`assert_safe`."""
    try:
        assert_safe(obj)
    except SafetyViolation:
        return False
    return True


ALLOWED_SYNTHETIC_SHOP_IDS: frozenset[int] = frozenset({90001, 90002, 90003, 90004})


def assert_allowed_shop_id(shop_id: int) -> None:
    """Raise SafetyViolation if ``shop_id`` is outside the fixed synthetic range 90001-90004."""
    if shop_id not in ALLOWED_SYNTHETIC_SHOP_IDS:
        raise SafetyViolation(
            "$.synthetic_shop_id", f"shop_id {shop_id} outside sandbox range 90001-90004"
        )


#: The exact confirmation string required to unlock any cloud-resource-building
#: code path (Pub/Sub client, BigQuery client, Dataflow submission). Anything
#: less than an exact match must be refused.
REQUIRED_CLOUD_CONFIRMATION = "I_CONFIRM_SYNTHETIC_SANDBOX_ONLY"


class CloudGateError(RuntimeError):
    """Raised when cloud-resource-building code is invoked without all three gates."""


def assert_cloud_gates_open(
    *,
    enable_cloud_mode: bool,
    execute_cloud_pipeline: bool,
    confirm_synthetic_sandbox_only: str | None,
) -> None:
    """Raise :class:`CloudGateError` unless all three cloud gates are present.

    This is the single choke point every cloud-resource-building code path
    (Pub/Sub publisher/subscriber client, BigQuery client, Dataflow
    submission) must call before constructing any client or transform.
    """
    missing: list[str] = []
    if not enable_cloud_mode:
        missing.append("--enable-cloud-mode")
    if not execute_cloud_pipeline:
        missing.append("--execute-cloud-pipeline")
    if confirm_synthetic_sandbox_only != REQUIRED_CLOUD_CONFIRMATION:
        missing.append(
            f"--confirm-synthetic-sandbox-only {REQUIRED_CLOUD_CONFIRMATION}"
        )
    if missing:
        raise CloudGateError(
            "Refusing to build any cloud resource. Missing/invalid gate(s): "
            + ", ".join(missing)
        )
