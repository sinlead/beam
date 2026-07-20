import pytest

from pipeline.pii_hash import (
    ALGORITHM_HMAC_SHA256,
    ALGORITHM_SHA256,
    UnsupportedHashAlgorithm,
    hash_value,
)


def test_sha256_is_deterministic():
    assert hash_value("+1-555-0142", ALGORITHM_SHA256) == hash_value(
        "+1-555-0142", ALGORITHM_SHA256
    )


def test_hmac_sha256_is_deterministic():
    assert hash_value("+1-555-0142", ALGORITHM_HMAC_SHA256, hmac_key="k") == hash_value(
        "+1-555-0142", ALGORITHM_HMAC_SHA256, hmac_key="k"
    )


def test_sha256_and_hmac_sha256_differ_for_same_input():
    plain = hash_value("+1-555-0142", ALGORITHM_SHA256)
    keyed = hash_value("+1-555-0142", ALGORITHM_HMAC_SHA256)
    assert plain != keyed


def test_hmac_sha256_differs_with_different_keys():
    first = hash_value("+1-555-0142", ALGORITHM_HMAC_SHA256, hmac_key="key-one")
    second = hash_value("+1-555-0142", ALGORITHM_HMAC_SHA256, hmac_key="key-two")
    assert first != second


def test_different_source_values_produce_different_hashes():
    assert hash_value("+1-555-0142", ALGORITHM_SHA256) != hash_value(
        "+1-555-0199", ALGORITHM_SHA256
    )


def test_hash_output_is_hex_sha256_length():
    digest = hash_value("Jamie Q. Sandbox", ALGORITHM_SHA256)
    assert len(digest) == 64
    int(digest, 16)  # raises ValueError if not valid hex


def test_unsupported_algorithm_raises():
    with pytest.raises(UnsupportedHashAlgorithm):
        hash_value("+1-555-0142", "md5")
