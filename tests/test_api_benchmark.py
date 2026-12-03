from fastapi.testclient import TestClient
import pytest 

from fleetpilot.api import create_app
from fleetpilot.benchmark import replay, scenarios
from fleetpilot.scheduler import Strategy


def test_api_workflow_and_metrics(tmp_path):
    with TestClient(create_app(tmp_path / "api.sqlite")) as client:
        assert client.get("/health").json()["mode"] == "simulator"
        assert len(client.get("/models").json()) == 4
        assert all(gpu["profile"]["synthetic"] for gpu in client.get("/gpus").json())
        response = client.post("/jobs", json={"tenant": "demo", "model": "embed-small"})
        assert response.status_code == 201
        job = response.json()["id"]
        result = client.post("/schedule", json={"strategy": "first-fit", "advance_ms": 1000})
        assert result.status_code == 200
        assert result.json()["dispatched"] == 1
        assert client.get("/jobs").json()[0]["status"] == "completed"
        decisions = client.get("/decisions?limit=1").json()
        assert decisions[0]["job"] == job
        assert client.get(f"/decisions?after={decisions[0]['id']}").json()[0]["outcome"] == "placed"
        assert client.get("/events").json()[-1]["event"] == "job_completed"
        assert client.post("/gpus/gpu-01/health", json={"healthy": False}).json()["phase"] == "down"
        assert client.post("/gpus/nope/health", json={"healthy": False}).status_code == 404
        metrics = client.get("/metrics")
        assert metrics.status_code == 200
        assert 'fleetpilot_jobs{status="completed"} 1.0' in metrics.text
        assert "fleetpilot_gpu_used_vram_mib" in metrics.text


@pytest.mark.parametrize("overrides", [
    {"tenant": "  "}, {"priority": True}, {"priority": 4}, {"units": 0},
    {"slo_ms": "1000"}, {"model": "unknown"}, {"unexpected": 1},
])
def test_invalid_job_body(tmp_path, overrides):
    with TestClient(create_app(tmp_path / "api.sqlite")) as client:
        response = client.post("/jobs", json={"tenant": "demo", "model": "embed-small", **overrides})
        assert response.status_code == 422
        assert client.get("/jobs").json() == []


def test_benchmark_determinism_and_outcome_accounting(tmp_path):
    first = scenarios(42)
    assert first == scenarios(42)
    assert first != scenarios(43)
    assert len(first[-1].health_changes) == 4
    a = replay(first[0], Strategy.BALANCED, tmp_path / "a.sqlite")
    b = replay(first[0], Strategy.BALANCED, tmp_path / "b.sqlite")
    assert a == b
    assert a["submitted"] == a["completed"] + a["rejected"] + a["expired"]
    assert a["completed"] <= a["placed"] <= a["submitted"]
    assert 0 < a["busy_fraction"] <= 1
    assert 0 < a["compute_slot_fraction"] <= a["busy_fraction"]
    assert a["simulated_cost_usd"] > 0
