"""Measure an identical burst under fixed and autoscaled concurrency."""

import argparse
from heapq import heappop, heappush
import json
from math import ceil
from pathlib import Path
from tempfile import mkdtemp
from time import monotonic, sleep

from fleetpilot.advanced.engine import Engine

from .client import Kubernetes
from .controller import Controller, TERMINAL
from .lab import CONTROLLER, ROOT
from .scaling import recommend
from .schema import OWNER, Policy, Workload


def p95(samples):
    return round(sorted(samples)[ceil(len(samples) * 0.95) - 1], 3) if samples else None


def synthetic(policy, count):
    # Logical clock. Assume zero binding delay, five-second jobs and four healthy slots.
    state, active, queued, wait, completion, queue_area = None, [], count, [], [], 0
    peak = 0
    for tick in range(5 * count + 1):
        while active and active[0] <= tick:
            completion.append(heappop(active))
        if len(completion) == count:
            return {"completed": count, "makespan_seconds": tick, "p95_queue_seconds": p95(wait),
                    "p95_completion_seconds": p95(completion), "assumed_binding_seconds": 0,
                    "queue_job_seconds": queue_area, "peak_replicas": peak}
        state = recommend(policy, state, now=tick, queued=queued, active=len(active), capacity=4)
        peak = max(peak, state["replicas"])
        starts = min(queued, max(0, state["replicas"] - len(active)))
        for _ in range(starts):
            heappush(active, tick + 5)
            wait.append(tick)
        queued -= starts
        queue_area += queued
    raise RuntimeError("synthetic burst did not finish")


def live_trial(controller, count):
    start = monotonic()
    identifiers = [controller.submit(Workload(tenant="benchmark", key=str(index), model="text-small",
                                             prompt_tokens=16, output_tokens=4, seconds=5))["id"]
                   for index in range(count)]
    own = []
    queue_area = 0
    peak = 0
    last_sample = start
    last_depth = count
    try:
        while monotonic() - start < count * 15 + 60:
            controller.reconcile()
            own = [controller.get(identifier) for identifier in identifiers]
            now = monotonic()
            queue_area += last_depth * (now - last_sample)
            last_sample = now
            last_depth = sum(job["status"] == "queued" for job in own)
            peak = max(peak, controller.state("autoscaling")["replicas"])
            if all(job["status"] in TERMINAL for job in own):
                break
            sleep(controller.policy.poll_seconds)
        completed = [job for job in own if job["status"] == "completed"]
        if len(completed) != count:
            raise RuntimeError(f"only {len(completed)}/{count} Jobs completed")
        scheduling = [max(0, job["scheduled_at"] - job["submitted_at"]) for job in completed
                      if job.get("scheduled_at") is not None]
        return {"completed": count, "observed_bindings": len(scheduling),
                "makespan_seconds": round(monotonic() - start, 3),
                "p95_queue_seconds": p95([job["submitted_at"] - job["created_at"] for job in completed]),
                "p95_reservation_to_binding_seconds": p95(scheduling),
                "p95_completion_seconds": p95([job["finished_at"] - job["created_at"] for job in completed]),
                "queue_job_seconds": round(queue_area, 3), "peak_replicas": peak}
    finally:
        for identifier in identifiers:
            if controller.get(identifier)["status"] not in TERMINAL:
                controller.cancel(identifier)
        until = monotonic() + 30
        while monotonic() < until:
            controller.reconcile()
            _, jobs, pods = controller.client.snapshot(controller.owner)
            if not jobs and not any(pod["metadata"].get("labels", {}).get(OWNER)
                                    == controller.owner for pod in pods):
                break
            sleep(0.5)
        else:
            raise RuntimeError(f"benchmark cleanup is incomplete; controller database: {controller.path}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kind", action="store_true", help="run CPU-only workloads on the local lab")
    parser.add_argument("--count", type=int, default=12)
    args = parser.parse_args()
    if not 1 <= args.count <= 32:
        parser.error("--count must be between 1 and 32")
    policies = {"fixed": Policy(minimum=1, maximum=1), "autoscaled": Policy()}
    if args.kind:
        path = ROOT / "artifacts" / "kind-benchmark"
        path.mkdir(mode=0o700, parents=True, exist_ok=True)
        client = Kubernetes(CONTROLLER)
        try:
            run = Path(mkdtemp(dir=path))
            results = {}
            for name, policy in policies.items():
                db = run / f"{name}.sqlite"
                results[name] = live_trial(Controller(db, Engine(db), client, policy), args.count)
        finally:
            client.close()
    else:
        results = {name: synthetic(policy, args.count) for name, policy in policies.items()}
    print(json.dumps({"mode": "kind_cpu_workload" if args.kind else "synthetic_logical_clock", **results}, indent=2))


if __name__ == "__main__":
    main()
