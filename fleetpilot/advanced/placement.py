"""Memory-aware placement probes and eviction planning."""

from dataclasses import dataclass, field
import json
from math import ceil

from fleetpilot.scheduler import placement_score

from .memory import Memory
from .schema import Config
from .state import GPU, Job


def model_owner(model: str) -> str:
    return f"model:{model}"


def prefix_key(job: Job) -> str:
    return json.dumps([job.tenant, job.model, job.prefix, job.prefix_tokens], separators=(",", ":"))


@dataclass
class Plan:
    gpu: str
    reason: str | None = None
    memory: Memory | None = None
    evicted_prefixes: list[str] = field(default_factory=list)
    evicted_models: list[str] = field(default_factory=list)
    reused_prefix: str | None = None
    reused_tokens: int = 0
    warm: bool = False
    runtime_ms: int = 0
    cost_usd: float = 0.0
    score: tuple = ()
    available_mib: int = 0
    largest_free_mib: int = 0

    def evidence(self) -> dict:
        return {"gpu": self.gpu, "reason": self.reason, "warm": self.warm,
                "runtime_ms": self.runtime_ms, "estimated_cost_usd": self.cost_usd,
                "available_mib": self.available_mib, "largest_free_mib": self.largest_free_mib,
                "reused_tokens": self.reused_tokens, "evicted_models": self.evicted_models,
                "evicted_prefixes": len(self.evicted_prefixes), "score": self.score}


def fits_empty(config: Config, gpu_id: str, job: Job) -> bool:
    gpu = config.gpus[gpu_id]
    model = config.models[job.model]
    kv = ceil((job.prompt_tokens + job.output_tokens) / model.tokens_per_page) * config.page_mib
    return (job.model in gpu.models and model.weights_mib + model.runtime_mib + model.activation_mib + kv
            <= gpu.capacity_mib - gpu.headroom_mib)


def idle_models(gpu: GPU, active_models: set[str], preserve: str) -> list[str]:
    return sorted((name for name in gpu.residents if name not in active_models and name != preserve),
                  key=lambda name: (gpu.residents[name].last_used_ms, name))


def idle_prefixes(gpu: GPU, preserve: str | None) -> list[str]:
    return sorted((key for key in gpu.cache if key != preserve),
                  key=lambda key: (gpu.cache[key].touched_ms, key))


def probe(config: Config, gpu: GPU, job: Job, now: int, active: list[Job],
          *, allow_join_static: bool = False) -> Plan:
    spec = config.gpus[gpu.id]
    stats = gpu.memory.stats(config.page_mib)
    plan = Plan(gpu.id, available_mib=stats["available_mib"], largest_free_mib=stats["largest_free_mib"])
    if not fits_empty(config, gpu.id, job):
        plan.reason = "incompatible_or_oversize"
    elif gpu.health not in {"healthy", "slow"}:
        plan.reason = f"gpu_{gpu.health}"
    elif len(gpu.active) >= spec.slots or (config.mode == "static" and gpu.active and not allow_join_static):
        plan.reason = "batch_capacity"
    if plan.reason:
        return plan
    model = config.models[job.model]
    resident = gpu.residents.get(job.model)
    plan.warm = resident is not None and resident.ready_ms <= now
    key = prefix_key(job)
    prefix = gpu.cache.get(key) if config.mode != "stage2" and job.prefix else None
    if prefix:
        plan.reused_prefix = key
        plan.reused_tokens = prefix.tokens
    load = max(0, resident.ready_ms - now) if resident else ceil(model.load_ms / config.tick_ms) * config.tick_ms
    slower = 2 if gpu.health == "slow" else 1
    prefill_work = job.prompt_tokens + job.decoded - plan.reused_tokens
    initial_prefill_budget = max(1, spec.prefill_tokens // slower)
    if config.mode == "stage2":
        initial_prefill_budget = max(1, initial_prefill_budget // spec.slots)
    decode_rounds = ceil(max(1, len(gpu.active) + 1) / spec.decode_tokens) * slower
    plan.runtime_ms = load + (ceil(prefill_work / initial_prefill_budget)
                              + (job.output_tokens - job.decoded) * decode_rounds) * config.tick_ms
    plan.cost_usd = plan.runtime_ms * spec.hourly_usd / 3_600_000
    # Completion exactly at the deadline is allowed. These estimates are advisory beyond eligibility.
    if plan.runtime_ms > job.deadline - now + config.tick_ms:
        plan.reason = "projected_deadline"
        return plan
    memory = Memory(spec.capacity_mib, spec.headroom_mib, gpu.memory.blocks)
    evict_prefixes = idle_prefixes(gpu, plan.reused_prefix)
    active_models = {request.model for request in active}
    evict_models = idle_models(gpu, active_models, job.model)
    # Reserve the first scheduling quantum. Subsequent pages are allocated on demand.
    pages = max(1, ceil(min(job.prompt_tokens + job.decoded,
                            plan.reused_tokens + min(model.tokens_per_page, prefill_work))
                        / model.tokens_per_page))
    while True:
        trial = Memory(spec.capacity_mib, spec.headroom_mib, memory.blocks)
        owner = model_owner(job.model)
        if prefix:
            trial.transfer_pages(prefix.owner, job.id, prefix.pages)
        fixed = resident is not None or (
            trial.allocate(owner, "weights", model.weights_mib)
            and trial.allocate(owner, "runtime", model.runtime_mib)
        )
        if fixed and trial.allocate(job.id, "activation", model.activation_mib) and trial.allocate_pages(
            job.id, pages - (prefix.pages if prefix else 0), config.page_mib
        ):
            plan.memory = trial
            break
        if evict_prefixes:
            victim = evict_prefixes.pop(0)
            memory.release(gpu.cache[victim].owner)
            plan.evicted_prefixes.append(victim)
            continue
        if evict_models:
            victim = evict_models.pop(0)
            memory.release(model_owner(victim))
            plan.evicted_models.append(victim)
            for cached_key, cached in gpu.cache.items():
                if cached.model == victim and cached_key not in plan.evicted_prefixes:
                    memory.release(cached.owner)
                    plan.evicted_prefixes.append(cached_key)
            continue
        plan.reason = "memory_pressure" if memory.stats(config.page_mib)["available_pages"] else "cache_exhausted"
        return plan
    if config.mode != "stage2":
        # Size the cohort against expected context growth before committing any changes.
        # Idle cache and idle models are reclaimable. Existing live allocations are protected.
        protected_models = active_models | {job.model}
        protected = {model_owner(name) for name in protected_models} | {item.id for item in active} | {job.id}
        growth_memory = Memory(spec.capacity_mib, spec.headroom_mib,
                               [block for block in plan.memory.blocks if block.owner in protected])
        demand = sum(ceil((item.prompt_tokens + item.output_tokens) /
                          config.models[item.model].tokens_per_page) - item.pages for item in active)
        demand += ceil((job.prompt_tokens + job.output_tokens) / model.tokens_per_page) - pages
        if demand > growth_memory.stats(config.page_mib)["available_pages"]:
            plan.reason = "projected_kv_pressure"
            plan.memory = None
            return plan
    new_stats = plan.memory.stats(config.page_mib)
    pressure = new_stats["allocated_mib"] / (spec.capacity_mib - spec.headroom_mib)
    plan.score = placement_score(config.strategy, gpu.id, load=len(gpu.active) / spec.slots,
                                 slots=spec.slots - len(gpu.active), runtime=plan.runtime_ms,
                                 cost=plan.cost_usd, remaining_ms=max(1, job.deadline - now), pressure=pressure)
    return plan
