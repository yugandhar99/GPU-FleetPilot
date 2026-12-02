"""Placement estimates and independently selectable scheduling policies."""

from dataclasses import dataclass 
from enum import StrEnum
from math import ceil

from .catalog import MODELS, Model, Profile
from .state import GPU, Job


class Strategy(StrEnum):
    FIRST_FIT = "first-fit"
    LEAST_LOADED = "least-loaded"
    COST_AWARE = "cost-aware"
    LATENCY_AWARE = "latency-aware"
    BALANCED = "balanced"


def placement_score(
    strategy: Strategy, identifier: str, *, load: float, slots: int, runtime: float,
    cost: float, remaining_ms: float, pressure: float,
) -> tuple[float | str, ...]:
    scores = {
        Strategy.FIRST_FIT: (),
        Strategy.LEAST_LOADED: (load, -slots),
        Strategy.COST_AWARE: (cost, runtime),
        Strategy.LATENCY_AWARE: (runtime, cost),
        Strategy.BALANCED: (0.50 * runtime / remaining_ms +
                            0.30 * cost / 0.001 + 0.20 * pressure,),
    }
    return (*scores[strategy], identifier)


def duration(profile: Profile, model: Model, jobs: list[Job], warm: bool) -> tuple[int, int]:
    load = 0 if warm else ceil(model.load_ms / profile.speed)
    inference = ceil(model.base_ms * max(job.units for job in jobs) *
                     (1 + 0.18 * (len(jobs) - 1)) / profile.speed)
    return load, inference


def compatible(profile: Profile, model: Model, job: Job) -> bool:
    return (model.workload in profile.capabilities and
            model.weights_mib + model.scratch_mib * job.units <= profile.memory_mib)


@dataclass(frozen=True)
class Candidate:
    gpu: str
    reason: str | None
    warm: bool
    used_mib: int
    capacity_mib: int
    available_slots: int
    evict: tuple[str, ...]
    runtime_ms: int
    estimated_finish_ms: int
    estimated_cost_usd: float
    score: tuple[float | str, ...]


def evaluate(
    gpu: GPU, profile: Profile, job: Job, now: int, strategy: Strategy,
) -> Candidate:
    model = MODELS[job.model]
    warm = job.model in gpu.resident
    resident_mib = sum(MODELS[name].weights_mib for name in gpu.resident)
    scratch = model.scratch_mib * job.units
    used_mib = resident_mib + (0 if warm else model.weights_mib) + scratch
    evict = []
    for name in sorted(gpu.resident, key=lambda key: (gpu.resident[key], key)):
        if used_mib <= profile.memory_mib:
            break
        if name != job.model:
            evict.append(name)
            used_mib -= MODELS[name].weights_mib

    load, inference = duration(profile, model, [job], warm)
    runtime = load + inference
    cost = runtime * profile.hourly_usd / 3_600_000
    finish = max(now, gpu.finish_ms if gpu.active else now) + runtime
    reason = None
    if not compatible(profile, model, job):
        reason = "incompatible_profile" if model.workload not in profile.capabilities else "insufficient_vram"
    elif not gpu.healthy:
        reason = "gpu_unhealthy"
    elif gpu.active:
        reason = "gpu_busy"
    elif finish > job.deadline:
        reason = "projected_slo_miss"

    score = placement_score(
        strategy, gpu.id, load=resident_mib / profile.memory_mib, slots=profile.slots,
        runtime=runtime, cost=cost, remaining_ms=job.deadline - now,
        pressure=used_mib / profile.memory_mib,
    )
    return Candidate(gpu.id, reason, warm, used_mib, profile.memory_mib,
                     profile.slots - len(gpu.active) if gpu.healthy else 0,
                     tuple(evict), runtime, finish, cost, score)
