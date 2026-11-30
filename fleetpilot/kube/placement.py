"""Bridge the simulator's placement advice to real Kubernetes node candidates."""

from collections import Counter
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal

from fleetpilot.advanced.placement import fits_empty, probe
from fleetpilot.advanced.state import Job

from .schema import HEALTH, POOL, PROFILE, RESOURCE, Workload


@dataclass
class Node:
    name: str
    profile: str
    slots: int
    used: int
    ready: bool
    schedulable: bool
    accelerator_healthy: bool

    @property
    def free(self) -> int:
        return max(0, self.slots - self.used) if self.available else 0

    @property
    def available(self) -> bool:
        return self.ready and self.schedulable and self.accelerator_healthy


def live(pod: dict) -> bool:
    return pod.get("status", {}).get("phase") not in {"Succeeded", "Failed"}


def inventory(nodes: list[dict], pods: list[dict], profiles: set[str]) -> dict[str, Node]:
    used = Counter()
    for pod in pods:
        spec = pod["spec"]
        if live(pod) and spec.get("nodeName"):
            requests = sum(int(Decimal(container.get("resources", {}).get("requests", {}).get(RESOURCE, 0)))
                           for container in spec["containers"])
            used[spec["nodeName"]] += requests
    result = {}
    for node in nodes:
        metadata = node["metadata"]
        labels = metadata.get("labels", {})
        profile = labels.get(PROFILE)
        if labels.get(POOL) != "true" or profile not in profiles:
            continue
        status = node.get("status", {})
        name = metadata["name"]
        ready = any(condition["type"] == "Ready" and condition["status"] == "True"
                    for condition in status.get("conditions", []))
        result[name] = Node(name, profile, int(Decimal(status.get("allocatable", {}).get(RESOURCE, 0))),
                            used[name], ready, not node.get("spec", {}).get("unschedulable", False),
                            labels.get(HEALTH) == "healthy")
    return result


def simulation_job(identifier: str, request: Workload, now: int) -> Job:
    return Job(id=identifier, submitted_ms=now, queued_ms=now,
               **request.model_dump(exclude={"key", "seconds"}))


def compatible(engine, request: Workload) -> bool:
    job = simulation_job("kube-admission", request, 0)
    return request.model in engine.config.models and any(
        fits_empty(engine.config, gpu, job) for gpu in engine.config.gpus
    )


def recommend(engine, identifier: str, request: Workload, nodes: dict[str, Node],
              free: dict[str, int]) -> dict:
    with engine.store.transaction() as (_, state):
        job = simulation_job(identifier, request, state.now_ms)
        plans = {}
        for node in nodes.values():
            if free[node.name] > 0:
                gpu = state.gpus[node.profile]
                plans[node.profile] = probe(engine.config, gpu, job, state.now_ms,
                                            [state.jobs[key] for key in gpu.active])
        selected = sorted((node for node in nodes.values() if free[node.name] > 0
                           and plans[node.profile].reason is None),
                          key=lambda node: (plans[node.profile].score, -free[node.name], node.name))
        return {"preferred": selected[0].name if selected else None,
                "eligible": [node.name for node in selected],
                "profiles": [plan.evidence() for plan in plans.values()],
                "reason": None if selected else ("simulation_declined" if plans else "no_free_virtual_slots")}


def scheduled_at(pod: dict) -> float | None:
    for condition in pod.get("status", {}).get("conditions", []):
        if condition["type"] == "PodScheduled" and condition["status"] == "True":
            timestamp = condition.get("lastTransitionTime")
            if timestamp:
                return datetime.fromisoformat(timestamp.replace("Z", "+00:00")).timestamp()
    return None
