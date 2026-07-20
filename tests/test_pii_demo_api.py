from fastapi.testclient import TestClient

from app.main import app
from shared.safety import assert_safe

client = TestClient(app)


def test_list_algorithms_returns_sha256_and_hmac_sha256():
    response = client.get("/api/pii-demo/algorithms")
    assert response.status_code == 200
    algorithms = {entry["algorithm"] for entry in response.json()}
    assert algorithms == {"sha256", "hmac_sha256"}


def test_try_pii_demo_is_deterministic():
    body = {
        "pii_kind": "phone_number",
        "source_value": "+1-555-0177",
        "hash_algorithm": "sha256",
    }
    first = client.post("/api/pii-demo/try", json=body)
    second = client.post("/api/pii-demo/try", json=body)
    assert first.status_code == 200
    assert second.status_code == 200
    assert first.json()["hash_value"] == second.json()["hash_value"]
    assert_safe(first.json())


def test_try_pii_demo_algorithms_produce_different_hashes():
    base = {"pii_kind": "person_name", "source_value": "Jamie Q. Sandbox"}
    sha256_result = client.post("/api/pii-demo/try", json={**base, "hash_algorithm": "sha256"})
    hmac_result = client.post("/api/pii-demo/try", json={**base, "hash_algorithm": "hmac_sha256"})
    assert sha256_result.json()["hash_value"] != hmac_result.json()["hash_value"]


def test_try_pii_demo_rejects_unknown_kind():
    response = client.post(
        "/api/pii-demo/try",
        json={"pii_kind": "not_a_real_kind", "source_value": "x", "hash_algorithm": "sha256"},
    )
    assert response.status_code == 422


def test_try_pii_demo_rejects_unknown_algorithm():
    response = client.post(
        "/api/pii-demo/try",
        json={"pii_kind": "phone_number", "source_value": "+1-555-0177", "hash_algorithm": "md5"},
    )
    assert response.status_code == 422


def test_try_pii_demo_rejects_extra_fields():
    response = client.post(
        "/api/pii-demo/try",
        json={
            "pii_kind": "phone_number",
            "source_value": "+1-555-0177",
            "hash_algorithm": "sha256",
            "extra_field": "not allowed",
        },
    )
    assert response.status_code == 422


def test_run_pii_hash_demo_endpoint_has_hash_only_records():
    create_response = client.post(
        "/api/runs", json={"scenario": "healthy_shadow_run", "mode": "local"}
    )
    run_id = create_response.json()["run_id"]

    response = client.get(f"/api/runs/{run_id}/pii-hash-demo")
    assert response.status_code == 200
    records = response.json()
    assert len(records) == 2
    kinds = {record["pii_kind"] for record in records}
    assert kinds == {"phone_number", "person_name"}
    for record in records:
        assert "source_value" not in record
        assert_safe(record)


def test_run_pii_hash_demo_endpoint_unknown_run_id_is_404():
    response = client.get("/api/runs/does-not-exist/pii-hash-demo")
    assert response.status_code == 404
