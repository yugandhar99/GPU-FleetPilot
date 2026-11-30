"""Deterministic reliability invariants and integration with inference history."""

import asyncio
from concurrent.futures import ThreadPoolExecutor

import pytest

from fleetpilot.advanced.schema import default_config
from fleetpilot.inference.backends import Backend, Discovery, ProviderError
from fleetpilot.inference.schema import BackendConfig, InferenceRequest
from fleetpilot.inference.service import InferenceService
from fleetpilot.kube.placement import Node
from fleetpilot.kube.schema import RESOURCE
from fleetpilot.reliability.health import HealthPolicy, initial, observe
from fleetpilot.reliability.kubernetes import classify
from fleetpilot.reliability.metrics import summarize
from fleetpilot.reliability.store import Conflict, Policy, Recovery, Workload


class Clock:
    now = 100.0

    def __call__(self):
        return self.now

    def step(self, seconds):
        self.now += seconds


@pytest.fixture
def recovery(tmp_path):
    return Recovery(tmp_path / "recovery.sqlite", Policy(lease=1.0, retry_delay=0.25), clock=Clock())


def request(key="job", tenant="gold", model="text-small", **changes):
    return Workload(**{"key": key, "tenant": tenant, "model": model, "prompt_tokens": 16,
                       "output_tokens": 4, "deadline_ms": 15_000, **changes})


@pytest.mark.parametrize(("signal", "expected"), [
    ("oom", "degraded"), ("thermal_throttling", "degraded"), ("model_load_failure", "degraded"),
    ("device_reset", "unavailable"), ("worker_crash", "unavailable"),
    ("hardware_unavailable", "unavailable"), ("memory_corruption", "quarantined"),
])
def test_synthetic_signal_health(signal, expected):
    after = observe(initial(), signal, 1, HealthPolicy())
    assert after == {"state": expected, "failures": 1, "successes": 0, "until": 3.0}


@pytest.mark.parametrize("first", ["oom", "thermal_throttling", "model_load_failure"])
def test_consecutive_failures_trip_threshold(first):
    policy = HealthPolicy()
    previous = observe(initial(), first, 1, policy)
    assert observe(previous, first, 2, policy)["state"] == "unavailable"


@pytest.mark.parametrize("successes", [1, 2, 3, 5])
def test_cooldown_and_recovery_samples(successes):
    policy = HealthPolicy(successes=successes)
    waiting = observe(initial(), "device_reset", 10, policy)
    assert observe(waiting, None, 11.9, policy) == waiting
    for index in range(successes):
        waiting = observe(waiting, None, 12 + index, policy)
        assert waiting["state"] == ("healthy" if index + 1 == successes else "recovering")


def test_quarantine_requires_ack_and_new_cooldown():
    policy = HealthPolicy()
    quarantine = observe(initial(), "memory_corruption", 0, policy)
    assert observe(quarantine, None, 100, policy) == quarantine
    after = observe(quarantine, None, 100, policy, acknowledge=True)
    assert after["state"] == "recovering"
    assert observe(after, None, 101, policy) == after
    assert observe(after, "oom", 102, policy)["state"] == "unavailable"


@pytest.mark.parametrize("signal", ["oom", "device_reset", "memory_corruption", "hardware_unavailable",
                                    "worker_crash", "model_load_failure"])
def test_failover_releases_allocation_and_fences_failed_worker(recovery, signal):
    job = recovery.submit(request())
    first = recovery.claim("original")
    recovery.advance(first, checkpoint=1)
    recovery.fault(first["gpu"], signal, expected=first)
    assert recovery.snapshot()["accelerators"][first["gpu"]]["allocated_mib"] == 0
    with pytest.raises(Conflict, match="stale"):
        recovery.advance(first, checkpoint=2)
    assert recovery.claim("alternate") is None
    recovery.clock.step(0.25)
    second = recovery.claim("alternate")
    assert second["id"] == job["id"] and second["attempt"] == 2 and second["gpu"] != first["gpu"]
    for checkpoint in range(1, 4):
        result = recovery.advance(second, checkpoint=checkpoint)
    assert result["result"] == {"kind": "synthetic", "attempt": 2}
    assert result["lost"] == 1
    assert sum(gpu["allocated_mib"] for gpu in recovery.snapshot()["accelerators"].values()) == 0


@pytest.mark.parametrize("operation", ["heartbeat", "checkpoint", "fault"])
def test_expired_worker_is_fenced_after_controller_restart(recovery, operation):
    recovery.submit(request())
    lease = recovery.claim("old")
    recovery.clock.step(1)
    restarted = Recovery(recovery.path, recovery.policy, clock=recovery.clock)
    assert restarted.claim("new") is None
    recovery.clock.step(0.25)
    second = restarted.claim("new")
    assert second["attempt"] == 2
    with pytest.raises(Conflict, match="stale"):
        if operation == "fault":
            restarted.fault(lease["gpu"], "oom", expected=lease)
        else:
            restarted.advance(lease, checkpoint=1 if operation == "checkpoint" else None)


def test_checkpoint_replay_and_out_of_order(recovery):
    recovery.submit(request())
    lease = recovery.claim("worker")
    with pytest.raises(Conflict, match="out of order"):
        recovery.advance(lease, checkpoint=2)
    assert recovery.advance(lease, checkpoint=1)["progress"] == 1
    assert recovery.advance(lease, checkpoint=1)["progress"] == 1


def test_heartbeat_extends_lease(recovery):
    recovery.submit(request())
    lease = recovery.claim("worker")
    recovery.clock.step(0.75)
    assert recovery.advance(lease)["expires"] == 101.75
    recovery.clock.step(0.5)
    assert recovery.advance(lease, checkpoint=1)["progress"] == 1


def test_concurrent_idempotency_and_single_result(recovery):
    with ThreadPoolExecutor(max_workers=4) as pool:
        jobs = list(pool.map(lambda _: recovery.submit(request(steps=1)), range(8)))
        assert len({job["id"] for job in jobs}) == 1
        leases = list(pool.map(lambda n: recovery.claim(str(n)), range(4)))
        lease, = [lease for lease in leases if lease]
        assert recovery.advance(lease, checkpoint=1)["status"] == "completed"
        assert recovery.submit(request(steps=1))["status"] == "completed"
        with pytest.raises(Conflict):
            recovery.advance(lease, checkpoint=1)
    with pytest.raises(Conflict, match="different"):
        recovery.submit(request(steps=2))
    assert len([event for event in recovery.history() if event["kind"] == "result_committed"]) == 1


def test_failure_avoids_incompatible_gpu(recovery):
    recovery.submit(request(model="code-medium"))
    first = recovery.claim("worker")
    recovery.fault(first["gpu"], "device_reset")
    recovery.clock.step(2)
    assert recovery.claim("worker") is None
    recovery.fault(first["gpu"], None)
    assert recovery.claim("worker") is None
    recovery.fault(first["gpu"], None)
    assert recovery.claim("worker")["gpu"] == first["gpu"]


@pytest.mark.parametrize("kind", ["unknown", "oversized"])
def test_rejects_incompatible_workload(recovery, kind):
    with pytest.raises(ValueError, match="does not fit"):
        recovery.submit(request(model="missing") if kind == "unknown"
                        else request(model="code-medium", prompt_tokens=8192, output_tokens=1024))
    assert not recovery.snapshot()["jobs"]


def test_shared_residency_lasts_until_last_owner(recovery):
    recovery.submit(request("one", steps=1))
    recovery.submit(request("two", steps=1))
    first, second = recovery.claim("one"), recovery.claim("two")
    assert first["gpu"] == second["gpu"]
    def weights():
        return recovery.snapshot()["accelerators"][first["gpu"]]["categories_mib"]["weights"]
    assert weights() == 2600
    recovery.advance(first, checkpoint=1)
    assert weights() == 2600
    recovery.advance(second, checkpoint=1)
    assert weights() == 0


def test_exponential_backoff_and_dead_letter(recovery):
    recovery.submit(request())
    for attempt in range(1, 4):
        lease = recovery.claim("worker")
        assert lease["attempt"] == attempt
        recovery.fault(lease["gpu"], "oom")
        assert recovery.claim("worker") is None
        recovery.clock.step(0.25 * 2 ** (attempt - 1))
        for name in recovery.config.gpus:
            recovery.fault(name, None)
    assert recovery.snapshot()["jobs"][lease["id"]]["status"] == "dead_letter"


@pytest.mark.parametrize("running", [True, False])
def test_deadline_never_commits_late_result(recovery, running):
    job = recovery.submit(request(deadline_ms=250))
    lease = recovery.claim("worker") if running else None
    recovery.clock.step(0.25)
    if lease:
        with pytest.raises(Conflict):
            recovery.advance(lease, checkpoint=1)
    assert recovery.claim("next") is None
    assert recovery.snapshot()["jobs"][job["id"]]["status"] == "dead_letter"


def test_queue_saturation_audited(tmp_path):
    config = default_config().model_copy(update={"queue_limit": 1})
    recovery = Recovery(tmp_path / "queue.sqlite", config=config)
    recovery.submit(request())
    with pytest.raises(Conflict):
        recovery.submit(request("other"))
    assert recovery.snapshot()["rejected"] == 1
    assert recovery.history()[-1]["kind"] == "queue_rejected"


def test_tenant_priority_and_fairness(recovery):
    recovery.submit(request("gold-1", priority=3, deadline_ms=5000))
    recovery.submit(request("gold-2", priority=3, deadline_ms=7000))
    recovery.submit(request("silver-1", tenant="silver", priority=3, deadline_ms=8000))
    assert [recovery.claim("worker")["request"]["tenant"] for _ in range(3)] == ["gold", "silver", "gold"]


@pytest.mark.parametrize(("status", "category"), [
    ({"phase": "Pending"}, "pod_pending"),
    ({"phase": "Pending", "conditions": [{"reason": "Unschedulable", "message": RESOURCE}]},
     "virtual_accelerator_unschedulable"),
    ({"phase": "Pending", "conditions": [{"reason": "Unschedulable", "message": "Insufficient CPU"}]},
     "pod_unschedulable"),
    ({"phase": "Running", "containerStatuses": [{"state": {"waiting": {"reason": "CrashLoopBackOff"}}}]},
     "crash_loop_backoff"),
    ({"phase": "Failed", "containerStatuses": [{"state": {"terminated": {"exitCode": 42}}}]},
     "pod_failed"),
    ({"phase": "Failed", "reason": "Evicted"}, "pod_failed"),
    ({"phase": "Running"}, None),
    ({"phase": "Succeeded"}, None),
])
def test_pod_failure_classification(status, category):
    observation = classify({}, [{"status": status}], None)
    assert (observation[0] if observation else None) == category


@pytest.mark.parametrize(("ready", "schedulable", "healthy", "category"), [
    (False, True, True, "node_not_ready"),
    (True, False, True, "accelerator_unavailable"),
    (True, True, False, "accelerator_unavailable"),
    (True, True, True, None),
])
def test_node_failure_classification(ready, schedulable, healthy, category):
    observation = classify({}, [], Node("worker", "gpu-a", 2, 0, ready, schedulable, healthy))
    assert (observation[0] if observation else None) == category


@pytest.mark.parametrize("condition", ["Failed", "FailureTarget"])
def test_job_failure_conditions(condition):
    assert classify({"status": {"conditions": [{"type": condition, "status": "True",
                                                "reason": "BackoffLimitExceeded"}]}}, [], None) == (
        "job_failed", {"reason": "BackoffLimitExceeded"})


class Scripted(Backend):
    def __init__(self, identifier, failure):
        super().__init__(BackendConfig(id=identifier, kind="simulator", models={"test": "test"}))
        self.failure = failure
        self.calls = 0

    async def discover(self):
        return Discovery("ready", ("test",))

    async def execute(self, request, model, emit):
        self.calls += 1
        if self.failure:
            raise self.failure
        emit("ok")
        return 1


def online_request():
    return InferenceRequest(model="test", tenant="gold", messages=[{"role": "user", "content": "hello"}])


@pytest.mark.parametrize("error", [TimeoutError(), ProviderError("lost_response", ambiguous=True)])
def test_ambiguous_failure_is_reviewed_without_cross_backend_replay(tmp_path, error):
    first, second = Scripted("a", error), Scripted("b", None)

    async def execute():
        service = InferenceService(tmp_path / "online.sqlite", [first, second],
                                   breaker_policy=HealthPolicy(failures=1))
        await service.start()
        try:
            row, job, _ = service.submit(online_request(), "shared")
            await asyncio.wait_for(job.done.wait(), 2)
            assert first.calls == 1 and second.calls == 0
            assert row["ambiguous"] and service.history.dead_letters(10, 0)[0]["id"] == row["id"]
            assert service.history.review(row["id"], "provider evidence incomplete")[
                "manual_review"]["disposition"] == "closed_without_replay"
            assert not service.submit(online_request(), "shared")[2]
            with pytest.raises(ValueError):
                service.history.review(row["id"], "duplicate review")
            assert "a" in service.quarantined
        finally:
            await service.close()

    asyncio.run(execute())


def test_safe_failure_retries_compatible_backend_and_persists_breaker(tmp_path):
    first, second = Scripted("a", ProviderError("not_dispatched", safe_to_retry=True)), Scripted("b", None)

    async def execute():
        path = tmp_path / "online.sqlite"
        policy = HealthPolicy(failures=1, cooldown=20)
        service = InferenceService(path, [first, second], breaker_policy=policy)
        await service.start()
        try:
            row, job, _ = service.submit(online_request(), "safe")
            await asyncio.wait_for(job.done.wait(), 2)
            assert row["status"] == "completed" and row["attempts"] == 2 and row["backend"] == "b"
            assert not service.backend_views()[0]["ready"]
        finally:
            await service.close()
        restarted = InferenceService(path, [first, second], breaker_policy=policy)
        try:
            await restarted.start()
            assert restarted.backend_views()[0]["breaker"]["state"] == "unavailable"
            assert restarted.history.find(row["id"])["output"] == "ok"
        finally:
            await restarted.close()

    asyncio.run(execute())


def test_metrics_distinguish_failure_cost_and_lost_work(recovery):
    recovery.submit(request(steps=2))
    first = recovery.claim("worker")
    recovery.advance(first, checkpoint=1)
    recovery.clock.step(0.5)
    recovery.fault(first["gpu"], "oom")
    recovery.clock.step(0.25)
    second = recovery.claim("worker")
    recovery.clock.step(0.25)
    recovery.advance(second, checkpoint=1)
    recovery.advance(second, checkpoint=2)
    result = summarize(recovery.snapshot())
    assert result["mean_recovery_seconds"] == result["p95_recovery_seconds"] == 0.5
    assert result["retry_attempts"] == result["lost_steps"] == 1
    assert result["simulated_cost_usd"] > 0
    assert result["tenant_fairness"] == result["slo_attainment"] == 1


def test_enabled_api_audit_and_metrics(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from fleetpilot.api import create_app

    monkeypatch.setenv("FLEETPILOT_RECOVERY_POLICY", '{"poll":0.05,"cooldown":0.0}')
    with TestClient(create_app(tmp_path / "api.sqlite")) as client:
        assert client.get("/reliability/accelerators").json()["source"] == "synthetic"
        endpoint = "/reliability/accelerators/gpu-a/fault"
        assert client.post(endpoint, json={"signal": "memory_corruption"}).status_code == 400
        assert client.post(endpoint, json={"signal": "memory_corruption", "confirm": True}).json()[
            "health"]["state"] == "quarantined"
        assert client.get("/reliability/failures").json()["synthetic"][0]["signal"] == "memory_corruption"
        assert client.post("/reliability/accelerators/gpu-a/recover?confirm=true").status_code == 200
        row = client.post("/reliability/workloads", json=request(steps=1).model_dump()).json()
        assert "worker" not in row
        assert client.get(f"/reliability/workloads/{row['id']}").status_code == 200
        assert client.post("/reliability/reconciliation").json()["ok"]
        assert client.get("/reliability/incidents").status_code == 200
        assert "fleetpilot_recovery_completed" in client.get("/metrics").text


def test_reliability_api_disabled_by_default(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from fleetpilot.api import create_app

    monkeypatch.delenv("FLEETPILOT_RECOVERY_POLICY", raising=False)
    with TestClient(create_app(tmp_path / "api.sqlite")) as client:
        assert client.get("/reliability/accelerators").status_code == 503
        assert "fleetpilot_recovery_completed" not in client.get("/metrics").text


def test_thermal_throttling_halves_checkpoint_rate_without_freeing_memory(recovery):
    recovery.submit(request())
    lease = recovery.claim("worker")
    recovery.fault(lease["gpu"], "thermal_throttling")
    assert recovery.advance(lease, checkpoint=1, apply_throttling=True)["progress"] == 0
    assert recovery.advance(lease, checkpoint=1, apply_throttling=True)["progress"] == 1
    assert recovery.snapshot()["accelerators"][lease["gpu"]]["allocated_mib"] > 0


def test_urgent_slo_can_preempt_queue_rank(recovery):
    recovery.submit(request("high", priority=3))
    urgent = recovery.submit(request("urgent", priority=0, deadline_ms=500))
    assert recovery.claim("worker")["id"] == urgent["id"]


def test_failed_allocation_does_not_change_existing_vram(tmp_path):
    config = default_config()
    config = config.model_copy(update={"gpus": {"gpu-a": config.gpus["gpu-a"]}})
    recovery = Recovery(tmp_path / "memory.sqlite", config=config)
    recovery.submit(request("first", model="code-medium"))
    recovery.claim("worker")
    recovery.submit(request("second", model="text-small", prompt_tokens=8000))
    before = recovery.snapshot()["accelerators"]
    assert recovery.claim("worker") is None
    assert recovery.snapshot()["accelerators"] == before


def test_provider_cannot_mark_ambiguous_error_safe(tmp_path):
    first = Scripted("a", ProviderError("ambiguous", safe_to_retry=True, ambiguous=True))
    second = Scripted("b", None)

    async def execute():
        service = InferenceService(tmp_path / "online.sqlite", [first, second])
        await service.start()
        try:
            row, job, _ = service.submit(online_request(), "conflicting-flag")
            await asyncio.wait_for(job.done.wait(), 2)
            assert row["ambiguous"] and row["attempts"] == 1 and second.calls == 0
        finally:
            await service.close()

    asyncio.run(execute())


def test_worker_fault_is_scoped_to_its_current_accelerator(recovery):
    recovery.submit(request())
    lease = recovery.claim("worker")
    other = next(name for name in recovery.config.gpus if name != lease["gpu"])
    with pytest.raises(Conflict, match="different accelerator"):
        recovery.fault(other, "device_reset", expected=lease)
    assert recovery.snapshot()["accelerators"][other]["state"] == "healthy"
