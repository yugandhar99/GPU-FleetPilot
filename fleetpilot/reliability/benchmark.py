"""Repeat identical synthetic workloads under controlled failure scenarios."""

import argparse
import asyncio
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from fleetpilot.advanced.schema import default_config
from fleetpilot.inference.backends import Backend, Discovery
from fleetpilot.inference.schema import BackendConfig, InferenceRequest
from fleetpilot.inference.service import AdmissionError, InferenceService

from .metrics import summarize
from .store import Conflict, Policy, Recovery, Workload

SCENARIOS = ("healthy", "memory_exhaustion", "worker_crash", "queue_saturation",
             "repeated_model_loading_failure", "restart_during_recovery")


class Clock:
    def __init__(self):
        self.tick = 0

    def __call__(self):
        return self.tick / 4


def trial(path, scenario):
    clock = Clock()
    config = default_config().model_copy(update={"queue_limit": 12, "tenant_outstanding": 8})
    policy = Policy(lease=0.75, cooldown=0.75, poll=0.25, retry_delay=0.25)
    store = Recovery(path, policy, config, clock=clock)
    tenants = ("gold", "silver", "bronze")
    active = {}
    injected = 0
    for tick in range(80):
        clock.tick = tick
        for name in config.gpus:
            store.fault(name, None)
        if tick < 6:
            for index, tenant in enumerate(tenants):
                request = Workload(key=f"{tick}-{index}", tenant=tenant, model="text-small", steps=3,
                                   prompt_tokens=32, output_tokens=8, deadline_ms=3000)
                try:
                    store.submit(request)
                except Conflict:
                    continue

        for identifier, lease in list(active.items()):
            try:
                current = store.advance(lease, checkpoint=lease["progress"] + 1)
                if current["status"] == "completed":
                    del active[identifier]
                else:
                    active[identifier] = current
            except Conflict:
                del active[identifier]

        if scenario in {"memory_exhaustion", "worker_crash", "restart_during_recovery"} and tick == 1 and active:
            first = next(iter(active.values()))
            if scenario != "worker_crash":
                store.fault(first["gpu"], "oom" if scenario == "memory_exhaustion" else "device_reset")
            if scenario in {"restart_during_recovery", "worker_crash"}:
                active.clear()
            if scenario == "restart_during_recovery":
                store = Recovery(path, policy, config, clock=clock)
            injected += 1

        if scenario == "queue_saturation" and tick < 5:
            injected = 1
            continue
        while len(active) < 6 and (lease := store.claim(f"worker-{tick}")):
            if (scenario == "repeated_model_loading_failure" and lease["request"]["key"] == "0-0"
                    and injected < 3):
                store.fault(lease["gpu"], "model_load_failure", expected=lease)
                injected += 1
            else:
                active[lease["id"]] = lease
    snapshot = store.snapshot()
    if any(job["status"] in {"queued", "running"} for job in snapshot["jobs"].values()):
        raise RuntimeError("benchmark ended before all admitted jobs reached terminal states")
    return {"offered": 18, "injections": injected, **summarize(snapshot)}


class TimeoutBackend(Backend):
    def __init__(self, timeout):
        super().__init__(BackendConfig(id="local", kind="simulator", models={"test": "test"}))
        self.timeout = timeout
        self.calls = 0

    async def discover(self):
        return Discovery("ready", ("test",))

    async def execute(self, request, model, emit):
        self.calls += 1
        if self.timeout and self.calls == 2:
            raise TimeoutError
        emit("synthetic")
        return 1


async def online_trial(path, timeout):
    backend = TimeoutBackend(timeout)
    service = InferenceService(path, [backend], breaker_policy=Policy(failures=1))
    try:
        await service.start()
        rows = []
        rejected = 0
        for index in range(6):
            try:
                row, job, _ = service.submit(InferenceRequest(model="test", tenant="gold",
                    messages=[{"role": "user", "content": "benchmark"}]), str(index))
            except AdmissionError:
                rejected += 1
                continue
            await asyncio.wait_for(job.done.wait(), 2)
            rows.append(row)
        return {"offered": 6, "completed": sum(row["status"] == "completed" for row in rows),
                "failed": sum(row["status"] != "completed" for row in rows), "rejected": rejected,
                "ambiguous": sum(row["ambiguous"] for row in rows), "provider_calls": backend.calls,
                "retry_attempts": sum(max(0, row["attempts"] - 1) for row in rows)}
    finally:
        await service.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifacts", type=Path, default=Path("artifacts"))
    directory = parser.parse_args().artifacts
    directory.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix="stage5-benchmark-", dir=directory) as temporary:
        root = Path(temporary)
        results = {scenario: trial(root / f"{scenario}.sqlite", scenario) for scenario in SCENARIOS}
        results["online_healthy"] = asyncio.run(online_trial(root / "online-healthy.sqlite", False))
        results["backend_timeout"] = asyncio.run(online_trial(root / "backend-timeout.sqlite", True))
        print(json.dumps({"source": "synthetic", "logical_step_seconds": 0.25, "scenarios": results}, indent=2))


if __name__ == "__main__":
    main()
