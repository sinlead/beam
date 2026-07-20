"""Deterministic, one-way hashing used by the PII encryption-in-flight demo.

Demonstrates that a Beam/Dataflow transform can take a raw sensitive-looking
value (a mock phone number or name) and turn it into a deterministic,
irreversible digest *before* it ever reaches a sink -- the same input always
produces the same output, but the output cannot be used to recover the
input.

Both algorithms below are one-way (there is no decrypt function, by design):

* ``sha256``      -- a plain SHA-256 digest of the value.
* ``hmac_sha256``  -- a keyed SHA-256 (HMAC) digest of the value.

``sha256`` alone is deterministic but, for a low-entropy value like a phone
number, is vulnerable to a dictionary attack: an attacker can hash every
possible phone number and match the result. ``hmac_sha256`` is still
deterministic and one-way, but the secret key makes that dictionary attack
infeasible without also knowing the key. This module exists to let the demo
show that difference side by side, not to recommend either as production key
management.
"""
from __future__ import annotations

import hashlib
import hmac

ALGORITHM_SHA256 = "sha256"
ALGORITHM_HMAC_SHA256 = "hmac_sha256"

SUPPORTED_ALGORITHMS: tuple[str, ...] = (ALGORITHM_SHA256, ALGORITHM_HMAC_SHA256)

ALGORITHM_LABELS: dict[str, str] = {
    ALGORITHM_SHA256: "SHA-256 (plain hash)",
    ALGORITHM_HMAC_SHA256: "HMAC-SHA-256 (keyed hash)",
}

#: A fixed, clearly non-secret sandbox key used only to illustrate keyed
#: hashing in this demo. Never treat this as real secret/key management --
#: a real deployment would source this from a secret manager, not source
#: code.
DEFAULT_DEMO_HMAC_KEY = "sandbox-pii-demo-hmac-key-v1"


class UnsupportedHashAlgorithm(ValueError):
    """Raised when an unknown algorithm identifier is requested."""


def hash_value(
    value: str,
    algorithm: str,
    *,
    hmac_key: str = DEFAULT_DEMO_HMAC_KEY,
) -> str:
    """Returns the deterministic, one-way hex digest of ``value``.

    Same ``(value, algorithm[, hmac_key])`` always produces the same
    digest; there is no corresponding "unhash" -- by design, the digest
    cannot be used to recover ``value``.
    """
    encoded = value.encode("utf-8")
    if algorithm == ALGORITHM_SHA256:
        return hashlib.sha256(encoded).hexdigest()
    if algorithm == ALGORITHM_HMAC_SHA256:
        return hmac.new(hmac_key.encode("utf-8"), encoded, hashlib.sha256).hexdigest()
    raise UnsupportedHashAlgorithm(f"Unsupported hash algorithm: {algorithm}")
