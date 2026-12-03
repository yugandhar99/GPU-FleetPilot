from fastapi.testclient import TestClient 
import pytest

from fleetpilot.advanced.benchmark import scenarios, summarize
from fleetpilot.advanced.engine import Engine
from fleetpilot.api import create_app

BODY = {"tenant": "gold", "model": "text-small", "prompt_tokens": 96, "output_tokens": 12,
        "prefix": "synthetic-label", "prefix_tokens": 64, "deadline_ms": 800}


def test_advanced_api_integration_and_existing_health(tmp_path):
    with TestClient(create_app(tmp_path / "api.sqlite")) as client:
        assert client.get("/health").json()["mode"] == "simulator"
        assert client.get("/inference/backends").json()[0]["kind"] == "simulator"
        new = client.post("/advanced/jobs", json=BODY)
        assert new.status_code == 201
        job_id = new.json()["id"]
        assert client.get(f"/advanced/jobs/{job_id}").json()["status"] == "queued"
        step = client.post("/advanced/batches/advance", json={"advance_ms": 10}).json()
        assert step["mode"] == "continuous" and step["synthetic"]
        batch = client.get("/advanced/batches").json()
        gpu = next(gpu for gpu in batch["gpus"] if gpu["active"])
        assert gpu["active_phases"] == {"loading": 1}
        assert client.get("/gpus").json()[0]["used_vram_mib"] == 0
        assert any(placement["models"] for placement in client.get("/advanced/placements").json())
        active = next(g for g in client.get("/advanced/memory").json() if g["allocated_mib"])
        assert active["categories_mib"]["activation"] > 0
        live_cache = next(g for g in client.get("/advanced/kv-cache").json() if g["active_pages"])
        assert live_cache["page_mib"] > 0
        assert client.post(f"/advanced/placements/{gpu['id']}/text-small/unload").status_code == 409
        client.post("/advanced/batches/advance", json={"advance_ms": 500})
        job = client.get(f"/advanced/jobs/{job_id}").json()
        assert job["status"] == "completed"
        assert 0 < job["ttft_ms"] < job["latency_ms"]
        events = client.get("/advanced/decisions").json()
        assert any(event["event"] == "placed" and event["candidates"] for event in events)
        assert client.get(f"/advanced/decisions?after={events[0]['id']}&limit=1").json() == events[1:2]
        assert client.post(f"/advanced/placements/{gpu['id']}/text-small/unload").status_code == 200
        metrics = client.get("/metrics").text
        for name in ("fleetpilot_jobs", "fleetpilot_inference_latency_seconds",
                     "fleetpilot_advanced_sim_batch_size", "fleetpilot_advanced_sim_model_load_seconds",
                     "fleetpilot_advanced_sim_output_tokens_per_second", "fleetpilot_advanced_sim_kv_hit_ratio"):
            assert name in metrics


def test_fault_recommendation_cancel_and_recovery(tmp_path):
    with TestClient(create_app(tmp_path / "api.sqlite")) as client:
        job_id = client.post("/advanced/jobs", json=BODY).json()["id"]
        client.post("/advanced/batches/advance", json={"advance_ms": 10})
        active = next(gpu for gpu in client.get("/advanced/batches").json()["gpus"] if gpu["active"])
        oom = client.post(f"/advanced/gpus/{active['id']}/fault", json={"action": "oom"})
        assert oom.json()["memory"]["allocated_mib"] == 0
        assert client.get(f"/advanced/jobs/{job_id}").json()["status"] == "queued"
        recommendations = client.get("/advanced/recommendations").json()
        assert {r["action"] for r in recommendations} >= {"inspect_simulated_gpu", "reduce_slots_or_context_limit"}
        assert client.post(f"/advanced/jobs/{job_id}/cancel").json()["status"] == "cancelled"
        restored = client.post(f"/advanced/gpus/{active['id']}/fault", json={"action": "recover"})
        assert restored.json()["health"] == "healthy"


@pytest.mark.parametrize("changes", [
    {"prompt_tokens": 0}, {"output_tokens": True}, {"tenant": "unsafe tenant"},
    {"priority": 4}, {"prefix_tokens": 97}, {"prefix_tokens": 0}, {"deadline_ms": 120001},
])
def test_advanced_api_validates_workload_parameters(tmp_path, changes):
    with TestClient(create_app(tmp_path / "api.sqlite")) as client:
        assert client.post("/advanced/jobs", json={**BODY, **changes}).status_code == 422
        assert client.get("/advanced/batches").json()["counts"] == {}


def test_benchmark_inputs_are_seeded_and_trace_covers_all_scenarios():
    baseline = scenarios(42)
    assert [case.inputs() for case in baseline] == [case.inputs() for case in scenarios(42)]
    assert baseline[0].inputs() != scenarios(43)[0].inputs()
    assert len(baseline) == 7
    assert len(baseline[1].timeline) == 100
    assert {timestamp for timestamp, _ in baseline[1].timeline} == {0}
    assert {"oom", "interrupt", "down", "slow", "recover"} <= {
        item[1] for _, item in baseline[-1].timeline if isinstance(item, tuple)
    }


@pytest.mark.parametrize("mode", ["static", "continuous", "stage2"])
def test_benchmark_replay_accounts_for_latency_throughput_and_safety(tmp_path, mode):
    case = scenarios(42)[0]
    engine = Engine(tmp_path / "e.sqlite", case.config.model_copy(update={"mode": mode}))
    snapshot = engine.replay(case.timeline, case.horizon_ms)
    results = summarize(snapshot)
    assert sum(results["statuses"].values()) == results["submitted"] == 32
    assert results["completed"] > 0 and results["memory_safety_passed"]
    assert results["latency_ms"]["p50"] <= results["latency_ms"]["p95"] <= results["latency_ms"]["p99"]
    assert results["tokens_per_second"] == results["completed_output_tokens"] * 1000 / case.horizon_ms
    assert results["kv_lookups"] == 0 if mode == "stage2" else results["kv_lookups"] > 0
