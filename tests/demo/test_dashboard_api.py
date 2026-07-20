from fastapi.testclient import TestClient

from demo.app.main import app
from demo.shared.safety import assert_safe

client = TestClient(app)


def test_health():
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_scenarios_lists_exactly_four():
    response = client.get("/api/scenarios")
    assert response.status_code == 200
    scenarios = response.json()
    assert len(scenarios) == 4
    names = {s["name"] for s in scenarios}
    assert names == {
        "healthy_shadow_run",
        "validation_rejection",
        "order_filter_exclusions",
        "reconciliation_mismatch",
    }


def test_create_local_run_and_fetch_details():
    response = client.post("/api/runs", json={"scenario": "healthy_shadow_run", "mode": "local"})
    assert response.status_code == 201
    run = response.json()
    assert_safe(run)
    assert run["scenario"] == "healthy_shadow_run"
    assert run["runner"] == "DirectRunner"
    assert run["status"] == "COMPLETED"

    run_id = run["run_id"]

    detail_response = client.get(f"/api/runs/{run_id}")
    assert detail_response.status_code == 200
    assert_safe(detail_response.json())

    metrics_response = client.get(f"/api/runs/{run_id}/metrics")
    assert metrics_response.status_code == 200
    metrics = metrics_response.json()
    assert len(metrics) == 1
    assert_safe(metrics)
    assert metrics[0]["sessions_count"] == 2400

    telemetry_response = client.get(f"/api/runs/{run_id}/telemetry")
    assert telemetry_response.status_code == 200
    telemetry_payload = telemetry_response.json()
    assert_safe(telemetry_payload)
    assert len(telemetry_payload["events"]) > 0
    assert len(telemetry_payload["explanation"]) > 0


def test_list_runs_after_creating_one():
    client.post("/api/runs", json={"scenario": "order_filter_exclusions", "mode": "local"})
    response = client.get("/api/runs")
    assert response.status_code == 200
    runs = response.json()
    assert any(r["scenario"] == "order_filter_exclusions" for r in runs)


def test_unknown_run_id_returns_404():
    response = client.get("/api/runs/does-not-exist")
    assert response.status_code == 404


def test_unknown_scenario_rejected():
    response = client.post("/api/runs", json={"scenario": "not_a_real_scenario", "mode": "local"})
    assert response.status_code == 422


def test_cloud_mode_without_gates_returns_409():
    response = client.post(
        "/api/runs", json={"scenario": "healthy_shadow_run", "mode": "cloud"}
    )
    assert response.status_code == 409
    assert_safe(response.json())


def test_create_run_rejects_extra_fields():
    response = client.post(
        "/api/runs",
        json={
            "scenario": "healthy_shadow_run",
            "mode": "local",
            "project": "should-not-be-allowed",
        },
    )
    assert response.status_code == 422


def test_cloud_status_reports_not_configured():
    response = client.get("/api/cloud-status")
    assert response.status_code == 200
    body = response.json()
    assert body["configured"] is False
