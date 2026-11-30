from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
import sqlite3

import pytest

from fleetpilot.catalog import PROFILES
from fleetpilot.scheduler import Strategy
from fleetpilot.simulator import Simulator


def submit(sim, tenant="team", model="embed-small", priority=1, slo=5_000, units=1):
    return sim.submit(tenant, model, priority, slo, units)


def jobs(sim):
    return {row["id"]: row for row in sim.snapshot()["jobs"]}


@pytest.mark.parametrize(("strategy", "expected"), [
    (Strategy.FIRST_FIT, "gpu-01"),
    (Strategy.LEAST_LOADED, "gpu-03"),
    (Strategy.COST_AWARE, "gpu-04"),
    (Strategy.LATENCY_AWARE, "gpu-03"),
    (Strategy.BALANCED, "gpu-03"),
])
def test_strategy_uses_evidence(tmp_path, strategy, expected):
    sim = Simulator(tmp_path / "test.sqlite")
    job = submit(sim)
    sim.schedule(strategy)
    assert jobs(sim)[job.id]["gpu"] == expected
    decision = sim.history(decisions=True)[-1]
    assert len(decision["evidence"]["candidates"]) == 4
    assert decision["estimated_cost_usd"] > 0


def test_vram_guard_batching_loading_release_and_eviction(tmp_path):
    profile = replace(PROFILES["L4"], memory_mib=16_000)
    sim = Simulator(tmp_path / "test.sqlite", {"a": "L4"}, profiles={"L4": profile})
    first = submit(sim, model="text-7b")
    second = submit(sim, model="text-7b")
    sim.schedule()
    gpu = sim.snapshot()["gpus"][0]
    assert gpu["active_jobs"] == [first.id]
    assert gpu["used_vram_mib"] == 15_500
    assert gpu["phase"] == "loading"
    sim.schedule(advance_ms=211)
    assert sim.snapshot()["gpus"][0]["phase"] == "inference"
    sim.schedule(advance_ms=1_000)
    assert jobs(sim)[second.id]["status"] == "completed"
    assert sim.snapshot()["gpus"][0]["used_vram_mib"] == 14_000
    vision = submit(sim, model="vision-base")
    sim.schedule()
    gpu = sim.snapshot()["gpus"][0]
    assert gpu["active_jobs"] == [vision.id]
    assert gpu["used_vram_mib"] == 5_700
    assert gpu["resident_models"] == ["vision-base"]


def test_incompatible_capacity_and_intrinsic_slo(tmp_path):
    sim = Simulator(tmp_path / "test.sqlite", {"a": "L4", "b": "Edge-S"})
    assert submit(sim, model="code-13b").reason == "no_compatible_gpu"
    assert submit(sim, model="text-7b", units=16).reason == "no_compatible_gpu"
    assert submit(sim, slo=1).reason == "slo_below_minimum_runtime"


def test_priority_and_tenant_rotation(tmp_path):
    sim = Simulator(tmp_path / "test.sqlite", {"a": "Edge-S"}, running_limit=1)
    alpha = [submit(sim, "a", model="vision-base") for _ in range(2)]
    bravo = submit(sim, "b", model="vision-base")
    high = submit(sim, "c", model="embed-small", priority=3)
    sim.schedule(advance_ms=4_000)
    dispatch = [event["jobs"] for event in sim.history(decisions=False)
                if event["event"] == "batch_dispatched"]
    assert dispatch == [[high.id], [alpha[0].id], [bravo.id], [alpha[1].id]]


def test_batch_reserves_slots_for_other_tenants_at_equal_priority(tmp_path):
    sim = Simulator(tmp_path / "test.sqlite", {"a": "Edge-S"})
    lead = submit(sim, "alpha")
    submit(sim, "alpha")
    peer = submit(sim, "bravo")
    sim.schedule()
    assert sim.snapshot()["gpus"][0]["active_jobs"] == [lead.id, peer.id]


def test_quota_and_deadline(tmp_path):
    sim = Simulator(tmp_path / "test.sqlite", {"a": "L4", "b": "L4"},
                    outstanding_limit=2, running_limit=1)
    submit(sim, model="text-7b")
    second = submit(sim, model="text-7b", slo=400)
    assert submit(sim).reason == "outstanding_quota"
    sim.schedule(advance_ms=400)
    assert jobs(sim)[second.id]["status"] == "expired"
    assert jobs(sim)[second.id]["queue_wait_ms"] == 400
    assert any(row["reason"] == "running_quota" for row in sim.history(decisions=True))


def test_slo_constrains_accelerator_and_batch_size(tmp_path):
    sim = Simulator(tmp_path / "test.sqlite", {"a": "L4", "b": "H100"})
    urgent = submit(sim, model="text-7b", slo=190)
    peer = submit(sim, model="text-7b", slo=190)
    sim.schedule(Strategy.FIRST_FIT)
    assert jobs(sim)[urgent.id]["gpu"] == "b"
    assert jobs(sim)[peer.id]["status"] == "queued"
    sim.schedule(advance_ms=190)
    assert jobs(sim)[urgent.id]["finished_ms"] == 183
    assert jobs(sim)[peer.id]["status"] == "expired"


def test_failure_requeue_restart_recovery_and_cost(tmp_path):
    path = tmp_path / "test.sqlite"
    fleet = {"a": "Edge-S"}
    sim = Simulator(path, fleet)
    job = submit(sim)
    sim.schedule(advance_ms=80)
    assert sim.set_health("a", False)["used_vram_mib"] == 0
    sim.set_health("a", False)
    reopened = Simulator(path, fleet)
    assert jobs(reopened)[job.id]["status"] == "queued"
    reopened.schedule(advance_ms=40)
    reopened.set_health("a", True)
    reopened.schedule(advance_ms=1_000)
    result = jobs(reopened)[job.id]
    assert result["status"] == "completed"
    assert result["attempts"] == 2
    assert result["queue_wait_ms"] == 40
    gpu = reopened.snapshot()["gpus"][0]
    assert gpu["busy_ms"] == 290
    assert gpu["compute_slot_ms"] == 100
    assert result["cost_usd"] == pytest.approx(gpu["estimated_busy_cost_usd"])
    events = reopened.history(decisions=False)
    assert sum(row["event"] == "job_requeued" for row in events) == 1
    assert sum(row["event"] == "gpu_recovered" for row in events) == 1


def test_failure_can_move_job_and_expire_without_recovery(tmp_path):
    sim = Simulator(tmp_path / "test.sqlite", {"a": "L4", "b": "L4"})
    job = submit(sim)
    sim.schedule(Strategy.FIRST_FIT, 10)
    sim.set_health("a", False)
    sim.schedule(Strategy.FIRST_FIT)
    assert jobs(sim)[job.id]["gpu"] == "b"
    sim.set_health("b", False)
    sim.schedule(advance_ms=5_000)
    assert jobs(sim)[job.id]["status"] == "expired"


def test_concurrent_writers_enforce_capacity_and_unique_ids(tmp_path):
    path = tmp_path / "test.sqlite"
    fleet = {"a": "L4"}
    first, second = (Simulator(path, fleet, outstanding_limit=4) for _ in range(2))

    def worker(index):
        simulator = first if index % 2 else second
        job = submit(simulator, model="text-7b", units=4)
        simulator.schedule()
        return job.id

    with ThreadPoolExecutor(max_workers=8) as pool:
        ids = list(pool.map(worker, range(20)))
    assert len(set(ids)) == 20
    counts = [row["status"] for row in jobs(first).values()]
    assert counts.count("running") == 1
    assert counts.count("queued") == 3
    assert counts.count("rejected") == 16
    gpu = first.snapshot()["gpus"][0]
    assert gpu["used_vram_mib"] == 20_000
    assert len(gpu["active_jobs"]) == 1


def test_failed_transaction_rolls_back_state_and_audit(tmp_path):
    path = tmp_path / "test.sqlite"
    sim = Simulator(path)
    with sqlite3.connect(path) as db:
        db.execute("""CREATE TRIGGER break_audit BEFORE INSERT ON audit_events
                      BEGIN SELECT RAISE(ABORT, 'audit unavailable'); END""")
    with pytest.raises(sqlite3.IntegrityError):
        submit(sim)
    assert sim.snapshot()["jobs"] == []
    assert sim.history(decisions=True) == []


def test_database_configuration_cannot_reinterpret_gpu_capacity(tmp_path):
    path = tmp_path / "test.sqlite"
    Simulator(path)
    smaller = PROFILES | {"L4": replace(PROFILES["L4"], memory_mib=1)}
    with pytest.raises(ValueError, match="configuration differs"):
        Simulator(path, profiles=smaller)
