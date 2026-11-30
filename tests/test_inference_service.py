import asyncio

import pytest

from fleetpilot.inference.backends import Backend, Discovery, ProviderError
from fleetpilot.inference.history import History
from fleetpilot.inference.schema import BackendConfig, InferenceRequest
from fleetpilot.inference.service import AdmissionError, InferenceService, Pending, queue_rank


class Stub(Backend):
    def __init__(self, name="a", *, state="ready", models=("model",), emit_error=None, started=None,
                 release=None, calls=None, **config):
        super().__init__(BackendConfig(id=name, kind="mock", **config))
        self.state = state
        self.models = models
        self.error = emit_error
        self.started = started
        self.release = release
        self.calls = [] if calls is None else calls
        self.concurrent = 0
        self.peak = 0

    async def discover(self):
        return Discovery(self.state, self.models)

    async def execute(self, request, model, emit):
        self.calls.append((self.config.id, model, request.tenant))
        self.concurrent += 1
        self.peak = max(self.peak, self.concurrent)
        try:
            if self.started:
                self.started.set()
            if self.release:
                await self.release.wait()
            if self.error:
                raise self.error
            emit("test")
            return 1
        finally:
            self.concurrent -= 1


def req(**kwargs):
    return InferenceRequest(**({"model": "model", "deadline_ms": 1000,
                                "messages": [{"role": "user", "content": "private marker"}]} | kwargs))


async def done(job):
    await asyncio.wait_for(job.done.wait(), 2)
    return job.row


@pytest.mark.parametrize(("strategy", "expected"), [
    ("first-fit", "a"), ("least-loaded", "b"), ("latency-aware", "b"), ("cost-aware", "a"),
    ("balanced", "b"),
])
def test_shared_ranking_routes_using_candidate_evidence(tmp_path, strategy, expected):
    async def run():
        a = Stub("a", latency_ms=90)
        b = Stub("b", latency_ms=20, hourly_usd=0.2, capacity=3)
        service = InferenceService(tmp_path / "test.sqlite", [a, b])
        await service.start()
        try:
            _, job, _ = service.submit(req(strategy=strategy), None)
            assert (await done(job))["backend"] == expected
            events = service.history.audit(job.row["id"])
            assert events[1]["evidence"]["selected"] == expected
            assert len(events[1]["evidence"]["candidates"]) == 2
        finally:
            await service.close()
    asyncio.run(run())


def test_discovery_alias_and_loading_transition(tmp_path):
    async def run():
        backend = Stub(state="loading", models=("provider-model",))
        backend.config.models["model"] = "provider-model"
        service = InferenceService(tmp_path / "test.sqlite", [backend])
        await service.start()
        try:
            with pytest.raises(AdmissionError, match="model_not_ready"):
                service.submit(req(), None)
            backend.state = "ready"
            await service.refresh()
            _, job, _ = service.submit(req(), None)
            assert (await done(job))["status"] == "completed"
            assert backend.calls == [("a", "provider-model", "default")]
        finally:
            await service.close()
    asyncio.run(run())


def test_connect_failure_falls_back_without_duplicate_execution(tmp_path):
    async def run():
        calls = []
        a = Stub("a", calls=calls, emit_error=ProviderError("connect", safe_to_retry=True))
        b = Stub("b", calls=calls)
        service = InferenceService(tmp_path / "test.sqlite", [a, b])
        await service.start()
        try:
            _, job, _ = service.submit(req(strategy="first-fit"), None)
            row = await done(job)
            assert row["backend"] == "b"
            assert row["attempts"] == 2 and row["queue_wait_ms"] >= 25
            assert [call[0] for call in calls] == ["a", "b"]
            assert [x["event"] for x in service.history.audit(row["id"])] == [
                "admitted", "dispatched", "retry_scheduled", "dispatched", "completed"
            ]
        finally:
            await service.close()
    asyncio.run(run())


def test_retry_budget_and_exponential_delays(tmp_path):
    async def run():
        backend = Stub(emit_error=ProviderError("connect", safe_to_retry=True))
        service = InferenceService(tmp_path / "test.sqlite", [backend], retries=2)
        await service.start()
        try:
            _, job, _ = service.submit(req(), None)
            row = await done(job)
            assert row["attempts"] == 3 and row["status"] == "failed"
            retries = [event["evidence"]["backoff_ms"] for event in service.history.audit(row["id"])
                       if event["event"] == "retry_scheduled"]
            assert retries == [25, 50]
            assert service.quarantined == {}
        finally:
            await service.close()
    asyncio.run(run())


@pytest.mark.parametrize("timeout", [False, True])
def test_ambiguous_attempt_blocks_retry_and_quarantines_backend(tmp_path, timeout):
    async def run():
        path = tmp_path / "test.sqlite"
        a = Stub("a", timeout_s=0.025, release=asyncio.Event() if timeout else None,
                 emit_error=None if timeout else ProviderError("partial", ambiguous=True))
        b = Stub("b")
        service = InferenceService(path, [a, b])
        await service.start()
        try:
            _, job, _ = service.submit(req(strategy="first-fit"), "stable")
            row = await done(job)
            assert row["ambiguous"] and row["attempts"] == 1
            assert b.calls == []
            assert service.backend_views()[0]["state"] == "quarantined"
            assert service.submit(req(strategy="first-fit"), "stable")[0]["id"] == row["id"]
        finally:
            await service.close()
        restored = InferenceService(path, [a, b])
        try:
            assert restored.quarantined == {"a": "provider_timeout" if timeout else "partial"}
            restored.clear_quarantine("a")
            assert restored.history.quarantine() == {}
        finally:
            await restored.close()
    asyncio.run(run())


def test_queue_limit_expiry_and_running_cancel_drains_slot(tmp_path):
    async def run():
        started = asyncio.Event()
        release = asyncio.Event()
        backend = Stub(started=started, release=release, latency_ms=5)
        service = InferenceService(tmp_path / "test.sqlite", [backend], queue_limit=1)
        await service.start()
        try:
            _, active, _ = service.submit(req(), None)
            await started.wait()
            _, queued, _ = service.submit(req(deadline_ms=25), None)
            with pytest.raises(AdmissionError, match="queue_full"):
                service.submit(req(), None)
            assert service.cancel(active.row["id"])["cancel_requested"]
            assert service.backend_views()[0]["available_slots"] == 0
            assert (await done(queued))["status"] == "expired"
            release.set()
            assert (await done(active))["status"] == "cancelled"
            assert len(backend.calls) == 1
        finally:
            release.set()
            await service.close()
    asyncio.run(run())


def test_queued_cancel_and_tenant_admission_limit(tmp_path):
    async def run():
        service = InferenceService(tmp_path / "test.sqlite", [Stub()], tenant_outstanding=1)
        await service.start()
        try:
            _, job, _ = service.submit(req(), None)
            with pytest.raises(AdmissionError, match="tenant_quota"):
                service.submit(req(), None)
            assert service.cancel(job.row["id"])["status"] == "cancelled"
            assert (await done(job))["attempts"] == 0
        finally:
            await service.close()
    asyncio.run(run())


def test_per_tenant_and_backend_concurrency_with_immediate_redispatch(tmp_path):
    async def run():
        release = asyncio.Event()
        backend = Stub(capacity=2, release=release)
        service = InferenceService(tmp_path / "test.sqlite", [backend], tenant_running=1)
        await service.start()
        try:
            jobs = [service.submit(req(tenant=tenant), None)[1] for tenant in ["a", "a", "b", "c"]]
            for _ in range(100):
                if len(backend.calls) == 2:
                    break
                await asyncio.sleep(0.001)
            assert backend.calls == [("a", "model", "a"), ("a", "model", "b")]
            release.set()
            await asyncio.gather(*(done(job) for job in jobs))
            assert backend.peak == 2
            assert len(backend.calls) == 4
        finally:
            release.set()
            await service.close()
    asyncio.run(run())


def test_old_low_priority_job_can_outrank_new_high_priority_traffic():
    low = Pending(req(tenant="low", priority=0), {"id": "a"}, 0, 2, 0, 0)
    high = Pending(req(tenant="high", priority=3), {"id": "b"}, 0.8, 2, 0.8, 0.8)
    assert queue_rank(high, 0.8, 0.3, {}) < queue_rank(low, 0.8, 0.3, {})
    assert queue_rank(low, 1, 0.3, {"high": 10}) < queue_rank(high, 1, 0.3, {"high": 10})


def test_restart_history_preserves_claim_and_marks_running_ambiguous(tmp_path):
    path = tmp_path / "test.sqlite"
    first = History(path)
    row = {"id": "one", "tenant": "tenant", "status": "queued", "model": "model", "priority": 1}
    first.insert(row, "key", "hash")
    row.update(status="running", backend="a")
    first.save(row, "dispatched", {})
    with pytest.raises(RuntimeError, match="another inference dispatcher"):
        History(path)
    first.close()
    restored = History(path)
    try:
        row, digest = restored.match("tenant", "key")
        assert row["status"] == "interrupted" and row["ambiguous"]
        assert digest == "hash"
        assert restored.quarantine() == {"a": "dispatcher_restart"}
    finally:
        restored.close()
