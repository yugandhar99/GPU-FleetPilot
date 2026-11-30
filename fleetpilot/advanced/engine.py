"""Deterministic scheduling, paged execution and recovery."""

from collections import Counter, defaultdict
from collections.abc import Iterable
from copy import copy
from dataclasses import asdict
import json
from math import ceil
from pathlib import Path

from .memory import Memory
from .placement import Plan, fits_empty, idle_models, idle_prefixes, model_owner, prefix_key, probe
from .schema import Config, Fault, RequestSpec, default_config
from .state import GPU, Job, Prefix, Resident, State, Store


def effective_priority(job: Job, now: int, aging_ms: int) -> int:
    return min(3, job.priority + max(0, (now - job.queued_ms) // aging_ms))


class Engine:
    def __init__(self, path: str | Path, config: Config | None = None):
        self.config = Config.model_validate(config.model_dump()) if config else default_config()
        self.store = Store(path, self.config)
        with self.store.transaction() as (_, state):
            self._validate(state)

    @staticmethod
    def _event(state: State, event: str, **evidence: object) -> None:
        state.events.append({"time_ms": state.now_ms, "event": event, **evidence})

    def _admit(self, state: State, request: RequestSpec) -> Job:
        identifier = f"adv-{state.next_id:09d}"
        state.next_id += 1
        job = Job(id=identifier, submitted_ms=state.now_ms, queued_ms=state.now_ms, **request.model_dump())
        live = [item for item in state.jobs.values() if item.status in {"queued", "running"}]
        if job.model not in self.config.models:
            job.reason = "unknown_model"
        elif not any(fits_empty(self.config, gpu, job) for gpu in state.gpus):
            job.reason = "incompatible_or_oversize"
        elif sum(item.tenant == job.tenant for item in live) >= self.config.tenant_outstanding:
            job.reason = "tenant_quota"
        elif len(live) >= self.config.queue_limit:
            job.reason = "queue_limit"
        if job.reason:
            job.status = "rejected"
            job.finished_ms = state.now_ms
        state.jobs[identifier] = job
        self._event(state, job.status, job=identifier, tenant=job.tenant, model=job.model, reason=job.reason)
        return job

    def submit(self, request: RequestSpec) -> dict:
        with self.store.transaction(write=True) as (_, state):
            job = self._admit(state, request)
            self._validate(state)
            return self._job_view(job, state)

    def _charge(self, state: State, tenant: str, units: float) -> None:
        state.served[tenant] = state.served.get(tenant, 0) + units / self.config.tenant_weights.get(tenant, 1)

    def _rank(self, state: State, job: Job, *, queued: bool) -> tuple:
        if self.config.mode == "stage2":
            priority = effective_priority(job, state.now_ms, self.config.aging_ms) if queued else 0
            return (-priority, state.last_served.get(job.tenant, 0) if queued else 0, job.submitted_ms, job.id)
        if queued:
            if state.now_ms - job.queued_ms >= 4 * self.config.aging_ms:
                return (-4, job.queued_ms, job.submitted_ms, job.id)
            priority = effective_priority(job, state.now_ms, self.config.aging_ms)
        else:
            priority = 0
        return (-priority, state.served.get(job.tenant, 0), job.submitted_ms, job.id)

    def _evict_prefix(self, state: State, gpu: GPU, key: str, reason: str) -> None:
        prefix = gpu.cache.pop(key)
        gpu.memory.release(prefix.owner)
        gpu.cache_evictions += 1
        self._event(state, "prefix_evicted", gpu=gpu.id, tenant=prefix.tenant, model=prefix.model, reason=reason)

    def _evict_model(self, state: State, gpu: GPU, model: str, reason: str) -> None:
        for key in list(gpu.cache):
            if gpu.cache[key].model == model:
                self._evict_prefix(state, gpu, key, reason)
        gpu.memory.release(model_owner(model))
        del gpu.residents[model]
        gpu.model_evictions += 1
        self._observe_memory(gpu)
        self._event(state, "model_evicted", gpu=gpu.id, model=model, reason=reason)

    def _place(self, state: State, job: Job, plan: Plan) -> None:
        gpu = state.gpus[plan.gpu]
        model = self.config.models[job.model]
        for key in plan.evicted_prefixes:
            self._evict_prefix(state, gpu, key, "admission")
        for name in plan.evicted_models:
            self._evict_model(state, gpu, name, "admission")
        if plan.memory is None:
            raise RuntimeError("placement has no reservation")
        gpu.memory = plan.memory
        if job.model not in gpu.residents:
            delay = ceil(model.load_ms / self.config.tick_ms) * self.config.tick_ms
            gpu.residents[job.model] = Resident(state.now_ms + delay, state.now_ms, state.now_ms)
            gpu.model_loads += 1
            self._event(state, "model_loading", gpu=gpu.id, model=job.model, ready_ms=state.now_ms + delay)
        gpu.residents[job.model].last_used_ms = state.now_ms
        if job.prefix and self.config.mode != "stage2":
            gpu.cache_lookups += 1
        if plan.reused_prefix:
            del gpu.cache[plan.reused_prefix]
            gpu.cache_hits += 1
            job.cache_hit_tokens += plan.reused_tokens
            self._event(state, "prefix_reused", job=job.id, gpu=gpu.id, tokens=plan.reused_tokens)
        job.prefilled = plan.reused_tokens
        job.pages = sum(block.owner == job.id and block.kind == "kv" for block in gpu.memory.blocks)
        job.status = "running"
        job.gpu = gpu.id
        job.attempts += 1
        job.queue_wait_ms += state.now_ms - job.queued_ms
        job.started_ms = state.now_ms
        job.deferral = None
        gpu.active.append(job.id)
        self._observe_memory(gpu)
        self._charge(state, job.tenant, 1)
        state.last_served[job.tenant] = state.next_service
        state.next_service += 1

    def _release(self, state: State, gpu: GPU, job: Job, *, cache: bool = False,
                 when: int | None = None) -> None:
        if cache and job.prefix and self.config.max_cached_prefixes and self.config.mode != "stage2":
            spec = self.config.models[job.model]
            pages = job.prefix_tokens // spec.tokens_per_page
            if pages:
                key = prefix_key(job)
                if key in gpu.cache:
                    self._evict_prefix(state, gpu, key, "replaced")
                while len(gpu.cache) >= self.config.max_cached_prefixes:
                    self._evict_prefix(state, gpu, idle_prefixes(gpu, None)[0], "cache_limit")
                owner = f"prefix:{job.id}"
                gpu.memory.transfer_pages(job.id, owner, pages)
                gpu.cache[key] = Prefix(owner, job.tenant, job.model, job.prefix,
                                        pages * spec.tokens_per_page, pages, state.now_ms)
        gpu.memory.release(job.id)
        gpu.active.remove(job.id)
        gpu.residents[job.model].last_used_ms = state.now_ms if when is None else when
        job.gpu = None
        job.pages = 0
        self._observe_memory(gpu)

    def _finish(self, state: State, job: Job, status: str, reason: str | None = None,
                *, when: int | None = None) -> None:
        finished = state.now_ms if when is None else when
        if job.gpu:
            self._release(state, state.gpus[job.gpu], job, cache=status == "completed", when=finished)
        elif job.status == "queued":
            job.queue_wait_ms += finished - job.queued_ms
        job.status = status
        job.reason = reason
        job.finished_ms = finished
        self._event(state, status, job=job.id, reason=reason, finished_ms=finished, time_ms=finished)

    def _requeue(self, state: State, gpu: GPU, job: Job, reason: str, *, preempt: bool = False) -> None:
        if job.requeues >= self.config.max_requeues or job.deadline <= state.now_ms:
            self._finish(state, job, "failed", reason)
            return
        self._release(state, gpu, job)
        job.requeues += 1
        job.preemptions += int(preempt)
        job.status = "queued"
        job.queued_ms = state.now_ms
        job.eligible_ms = state.now_ms + self.config.tick_ms * 2 ** min(job.requeues - 1, 3)
        job.prefilled = 0
        job.deferral = None
        self._event(state, "preempted" if preempt else "requeued", job=job.id, gpu=gpu.id,
                    reason=reason, decoded=job.decoded, eligible_ms=job.eligible_ms)

    def _preempt(self, state: State, job: Job) -> bool:
        if self.config.mode != "continuous" or job.queued_ms >= state.now_ms:
            return False
        long_wait = state.now_ms - job.queued_ms >= 4 * self.config.aging_ms
        priority = 4 if long_wait else effective_priority(job, state.now_ms, self.config.aging_ms)
        eligible = []
        for gpu in state.gpus.values():
            if gpu.health not in {"healthy", "slow"} or not fits_empty(self.config, gpu.id, job):
                continue
            if len(gpu.active) != self.config.gpus[gpu.id].slots or state.now_ms < gpu.preempt_after_ms:
                continue
            for identifier in gpu.active:
                victim = state.jobs[identifier]
                if (victim.tenant != job.tenant and victim.priority < priority
                        and victim.requeues < self.config.max_requeues
                        and victim.output_tokens - victim.decoded > 2
                        and victim.started_ms is not None
                        and state.now_ms - victim.started_ms >= 2 * self.config.tick_ms):
                    eligible.append((victim.priority, victim.decoded, victim.id, gpu.id))
        for _, _, identifier, gpu_id in sorted(eligible):
            gpu = state.gpus[gpu_id]
            victim = state.jobs[identifier]
            # Verify that removing this reservation makes the waiting placement feasible.
            preview = copy(gpu)
            preview.active = [key for key in gpu.active if key != identifier]
            preview.memory = Memory(gpu.memory.capacity, gpu.memory.headroom,
                                    [block for block in gpu.memory.blocks if block.owner != identifier])
            trial = probe(self.config, preview, job, state.now_ms,
                          [state.jobs[key] for key in preview.active])
            if trial.reason or (not long_wait and job.deadline - state.now_ms >
                                trial.runtime_ms + 4 * self.config.tick_ms):
                continue
            self._requeue(state, gpu, victim, "weighted_priority", preempt=True)
            gpu.preempt_after_ms = state.now_ms + max(self.config.aging_ms, 4 * self.config.tick_ms)
            return True
        return False

    @staticmethod
    def _models(state: State, gpu: GPU) -> set[str]:
        return {state.jobs[key].model for key in gpu.active}

    def _dispatch(self, state: State) -> None:
        blocked = {gpu.id for gpu in state.gpus.values() if gpu.active} if self.config.mode == "static" else set()
        running = Counter(job.tenant for job in state.jobs.values() if job.status == "running")
        queue = [job for job in state.jobs.values() if job.status == "queued" and job.eligible_ms <= state.now_ms]
        parked = set()
        while queue:
            job = min(queue, key=lambda item: self._rank(state, item, queued=True))
            queue.remove(job)
            if running[job.tenant] >= self.config.tenant_running:
                if job.deferral != "tenant_slots":
                    self._event(state, "deferred", job=job.id, reason="tenant_slots")
                    job.deferral = "tenant_slots"
                continue
            tried_preemption = False
            while True:
                plans = []
                for gpu in state.gpus.values():
                    if gpu.id in blocked:
                        plans.append(Plan(gpu.id, reason="static_cohort"))
                    else:
                        plans.append(probe(self.config, gpu, job, state.now_ms,
                                           [state.jobs[key] for key in gpu.active], allow_join_static=True))
                selected = min((plan for plan in plans if plan.reason is None),
                               key=lambda item: item.score, default=None)
                if selected or tried_preemption:
                    break
                tried_preemption = True
                before = {key for gpu in state.gpus.values() for key in gpu.active}
                if not self._preempt(state, job):
                    break
                after = {key for gpu in state.gpus.values() for key in gpu.active}
                for key in before - after:
                    running[state.jobs[key].tenant] -= 1
            if selected:
                self._place(state, job, selected)
                running[job.tenant] += 1
                self._event(state, "placed", job=job.id, gpu=selected.gpu, mode=self.config.mode,
                            strategy=self.config.strategy.value, candidates=[item.evidence() for item in plans])
                continue
            reasons = ",".join(sorted({item.reason for item in plans if item.reason}))
            if job.deferral != reasons:
                for plan in plans:
                    if plan.reason in {"cache_exhausted", "memory_pressure", "projected_kv_pressure"} and plan.gpu not in parked:
                        state.gpus[plan.gpu].placement_memory_denials += 1
                        parked.add(plan.gpu)
                self._event(state, "deferred", job=job.id, reason=reasons, candidates=[item.evidence() for item in plans])
                job.deferral = reasons

    def _grow(self, state: State, gpu: GPU, job: Job, tokens: int) -> bool:
        model = self.config.models[job.model]
        need = ceil(tokens / model.tokens_per_page) - job.pages
        if need <= 0:
            return True
        prefixes = idle_prefixes(gpu, None)
        models = idle_models(gpu, self._models(state, gpu), job.model)
        while not gpu.memory.allocate_pages(job.id, need, self.config.page_mib):
            if prefixes:
                self._evict_prefix(state, gpu, prefixes.pop(0), "kv_growth")
            elif models:
                self._evict_model(state, gpu, models.pop(0), "kv_growth")
            else:
                gpu.cache_allocation_failures += 1
                self._requeue(state, gpu, job, "kv_exhausted")
                return False
        job.pages += need
        self._observe_memory(gpu)
        return True

    def _observe_memory(self, gpu: GPU) -> None:
        memory = gpu.memory.stats(self.config.page_mib)
        gpu.peak_allocated_mib = max(gpu.peak_allocated_mib, memory["allocated_mib"])
        gpu.peak_fragmented_mib = max(gpu.peak_fragmented_mib, memory["fragmented_mib"])

    def _execute_gpu(self, state: State, gpu: GPU) -> None:
        spec = self.config.gpus[gpu.id]
        gpu.batch_peak = max(gpu.batch_peak, len(gpu.active))
        loading = False
        for name, model in gpu.residents.items():
            if not model.loaded:
                if model.ready_ms <= state.now_ms:
                    model.loaded = True
                    gpu.model_load_ms += model.ready_ms - model.load_started_ms
                    self._event(state, "model_ready", gpu=gpu.id, model=name)
                else:
                    loading = True
        self._observe_memory(gpu)
        if loading or gpu.active:
            gpu.busy_ticks += 1
        if not gpu.active:
            return
        gpu.batch_slots_ticks += len(gpu.active)
        gpu.batch_ticks += 1
        if gpu.health == "slow":
            prefill, gpu.prefill_credit = divmod(spec.prefill_tokens + gpu.prefill_credit, 2)
            decode, gpu.decode_credit = divmod(spec.decode_tokens + gpu.decode_credit, 2)
        else:
            prefill, decode = spec.prefill_tokens, spec.decode_tokens

        prepared = [state.jobs[key] for key in gpu.active
                    if gpu.residents[state.jobs[key].model].ready_ms <= state.now_ms]
        decoding = [job for job in prepared if job.prefilled >= job.prompt_tokens + job.decoded]
        prefilling = [job for job in prepared if job not in decoding]
        prefill_used = decode_used = 0
        while decoding and decode_used < decode:
            job = min(decoding, key=lambda item: self._rank(state, item, queued=False))
            decoding.remove(job)
            if not self._grow(state, gpu, job, job.prompt_tokens + job.decoded + 1):
                continue
            job.decoded += 1
            job.prefilled += 1  # This decode also adds its new context token to the KV-cache.
            decode_used += 1
            if job.first_token_ms is None:
                job.first_token_ms = state.now_ms
            if job.last_token_ms is not None:
                job.token_gap_ms += state.now_ms - job.last_token_ms
            job.last_token_ms = state.now_ms
            self._charge(state, job.tenant, 1 / spec.decode_tokens)
            if job.decoded == job.output_tokens:
                self._finish(state, job, "completed")
        while prefilling and prefill_used < prefill:
            job = min(prefilling, key=lambda item: self._rank(state, item, queued=False))
            share = max(1, prefill // spec.slots) if self.config.mode == "stage2" else ceil(
                (prefill - prefill_used) / len(prefilling)
            )
            prefilling.remove(job)
            demand = job.prompt_tokens + job.decoded - job.prefilled
            count = min(share, prefill - prefill_used, demand)
            # Under pressure, consume the slots in already-held pages before asking for more.
            token_capacity = (job.pages + gpu.memory.stats(self.config.page_mib)["available_pages"]) * (
                self.config.models[job.model].tokens_per_page
            )
            if job.prefilled < token_capacity < job.prefilled + count:
                count = token_capacity - job.prefilled
            if self._grow(state, gpu, job, job.prefilled + count):
                job.prefilled += count
                prefill_used += count
                self._charge(state, job.tenant, count / spec.prefill_tokens)
        gpu.prefill_work_tokens += prefill_used
        gpu.decode_work_tokens += decode_used
        gpu.compute += (prefill_used / spec.prefill_tokens + decode_used / spec.decode_tokens) / 2

    def _expire(self, state: State, until: int) -> None:
        for job in state.jobs.values():
            if job.status in {"queued", "running"} and job.deadline <= until:
                self._finish(state, job, "expired", "deadline", when=job.deadline)

    def _advance(self, state: State, target: int) -> None:
        if type(target) is not int or not state.now_ms <= target <= state.now_ms + 120_000:
            raise ValueError("invalid simulation target")
        while state.next_tick <= target:
            state.now_ms = state.next_tick
            self._expire(state, state.now_ms - 1)
            self._dispatch(state)
            for gpu in state.gpus.values():
                self._execute_gpu(state, gpu)
            self._expire(state, state.now_ms)
            state.next_tick += self.config.tick_ms
        state.now_ms = target
        self._expire(state, target)

    def advance(self, delta_ms: int) -> dict:
        if type(delta_ms) is not int or not 0 <= delta_ms <= 120_000:
            raise ValueError("invalid simulation advance")
        with self.store.transaction(write=True) as (_, state):
            self._advance(state, state.now_ms + delta_ms)
            self._validate(state)
            return self._summary(state)

    def cancel(self, identifier: str) -> dict:
        with self.store.transaction(write=True) as (_, state):
            job = state.jobs[identifier]
            if job.status in {"queued", "running"}:
                self._finish(state, job, "cancelled", "user_cancelled")
            self._validate(state)
            return self._job_view(job, state)

    def unload(self, gpu_id: str, model: str) -> dict:
        with self.store.transaction(write=True) as (_, state):
            gpu = state.gpus[gpu_id]
            if model not in gpu.residents:
                raise KeyError(model)
            if model in self._models(state, gpu):
                raise ValueError("model has active requests")
            self._evict_model(state, gpu, model, "operator")
            self._validate(state)
            return self._gpu_view(gpu, state.now_ms)

    def _fault(self, state: State, gpu_id: str, action: Fault) -> None:
        gpu = state.gpus[gpu_id]
        if action not in {"oom", "down", "slow", "interrupt", "recover"}:
            raise ValueError("unknown GPU fault")
        if action == "slow" and gpu.health not in {"healthy", "slow"}:
            raise ValueError("recover GPU before simulating a slowdown")
        gpu.health = {"recover": "healthy", "interrupt": "interrupted"}.get(action, action)
        gpu.prefill_credit = gpu.decode_credit = 0
        self._event(state, "gpu_fault", gpu=gpu_id, action=action)
        if action in {"oom", "down", "interrupt"}:
            if action == "oom":
                gpu.cache_allocation_failures += 1
            for key in gpu.active.copy():
                self._requeue(state, gpu, state.jobs[key], action)
            for name in list(gpu.residents):
                self._evict_model(state, gpu, name, action)

    def fault(self, gpu_id: str, action: Fault) -> dict:
        with self.store.transaction(write=True) as (_, state):
            self._fault(state, gpu_id, action)
            self._validate(state)
            return self._gpu_view(state.gpus[gpu_id], state.now_ms)

    def replay(self, timeline: Iterable[tuple[int, RequestSpec | tuple[str, Fault]]], horizon: int) -> dict:
        with self.store.transaction(write=True) as (_, state):
            if state.now_ms or state.jobs:
                raise ValueError("scenario replay requires a fresh simulator")
            for timestamp, action in timeline:
                self._advance(state, timestamp)
                if isinstance(action, RequestSpec):
                    self._admit(state, action)
                else:
                    self._fault(state, *action)
            self._advance(state, horizon)
            self._validate(state)
            return self._view(state)

    def _validate(self, state: State) -> None:
        seen = set()
        for gpu in state.gpus.values():
            spec = self.config.gpus[gpu.id]
            gpu.memory.validate()
            if len(gpu.active) > spec.slots or len(set(gpu.active)) != len(gpu.active) or seen.intersection(gpu.active):
                raise ValueError("overlapping or over-capacity batch membership")
            if gpu.health not in {"healthy", "slow"} and (gpu.active or gpu.residents or gpu.cache):
                raise ValueError("offline GPU retains allocations")
            seen.update(gpu.active)
            expected: dict[str, Counter] = {}
            for model in gpu.residents:
                if model not in spec.models:
                    raise ValueError("incompatible resident model")
                model_spec = self.config.models[model]
                expected[model_owner(model)] = Counter({("weights", model_spec.weights_mib): 1,
                                                        ("runtime", model_spec.runtime_mib): 1})
            for key, prefix in gpu.cache.items():
                if (prefix.model not in gpu.residents or prefix.pages <= 0 or prefix.owner in expected
                        or prefix.tokens != prefix.pages * self.config.models[prefix.model].tokens_per_page
                        or json.loads(key)[:3] != [prefix.tenant, prefix.model, prefix.label]):
                    raise ValueError("unowned or invalid cache prefix")
                expected[prefix.owner] = Counter({("kv", self.config.page_mib): prefix.pages})
            for key in gpu.active:
                job = state.jobs[key]
                if job.gpu != gpu.id or job.model not in gpu.residents or job.status != "running":
                    raise ValueError("inconsistent active job")
                model_spec = self.config.models[job.model]
                if (job.pages < 1 or job.prefilled > job.pages * model_spec.tokens_per_page
                        or job.prefilled > job.prompt_tokens + job.decoded):
                    raise ValueError("invalid active KV accounting")
                expected[key] = Counter({("activation", model_spec.activation_mib): 1,
                                         ("kv", self.config.page_mib): job.pages})
            actual: dict[str, Counter] = defaultdict(Counter)
            for block in gpu.memory.blocks:
                actual[block.owner][(block.kind, block.size)] += 1
            if actual != expected:
                raise ValueError("VRAM ownership reconciliation failed")
        running = [job for job in state.jobs.values() if job.status == "running"]
        if ({job.id for job in running} != seen
                or any(job.gpu or job.pages for job in state.jobs.values() if job.status != "running")
                or max(Counter(job.tenant for job in running).values(), default=0) > self.config.tenant_running):
            raise ValueError("job ownership reconciliation failed")

    @staticmethod
    def _phase(job: Job, state: State) -> str:
        if job.status != "running":
            return job.status
        gpu = state.gpus[job.gpu]
        if gpu.residents[job.model].ready_ms > state.now_ms:
            return "loading"
        return "prefill" if job.prefilled < job.prompt_tokens + job.decoded else "decode"

    def _job_view(self, job: Job, state: State) -> dict:
        return {**asdict(job), "phase": self._phase(job, state),
                "latency_ms": job.finished_ms - job.submitted_ms if job.finished_ms is not None else None,
                "ttft_ms": job.first_token_ms - job.submitted_ms if job.first_token_ms is not None else None,
                "mean_itl_ms": job.token_gap_ms / (job.decoded - 1) if job.decoded > 1 else None}

    def _gpu_view(self, gpu: GPU, now: int) -> dict:
        spec = self.config.gpus[gpu.id]
        memory = gpu.memory.stats(self.config.page_mib)
        ticks = now // self.config.tick_ms
        return {"id": gpu.id, "synthetic": True, "health": gpu.health, "memory": memory,
                "placements": {model: {"state": "ready" if resident.ready_ms <= now else "loading",
                                       **asdict(resident)} for model, resident in gpu.residents.items()},
                "active": gpu.active.copy(), "slots": spec.slots,
                "prefill_tokens_per_tick": spec.prefill_tokens, "decode_tokens_per_tick": spec.decode_tokens,
                "batch_peak": gpu.batch_peak, "mean_batch_size": (
                    gpu.batch_slots_ticks / gpu.batch_ticks if gpu.batch_ticks else 0.0),
                "peak_allocated_mib": gpu.peak_allocated_mib, "peak_fragmented_mib": gpu.peak_fragmented_mib,
                "placement_memory_denials": gpu.placement_memory_denials,
                "busy_fraction": gpu.busy_ticks / ticks if ticks else 0.0,
                "busy_seconds": gpu.busy_ticks * self.config.tick_ms / 1000,
                "compute_utilization": gpu.compute / ticks if ticks else 0.0,
                "estimated_cost_usd": gpu.busy_ticks * self.config.tick_ms * spec.hourly_usd / 3_600_000,
                "model_loads": gpu.model_loads, "model_load_ms": gpu.model_load_ms,
                "model_evictions": gpu.model_evictions,
                "prefill_work_tokens": gpu.prefill_work_tokens, "decode_work_tokens": gpu.decode_work_tokens,
                "overlapped_slot_seconds": (gpu.batch_slots_ticks - gpu.batch_ticks) * self.config.tick_ms / 1000,
                "cache": {"hits": gpu.cache_hits, "lookups": gpu.cache_lookups, "cached_prefixes": len(gpu.cache),
                          "idle_pages": sum(item.pages for item in gpu.cache.values()),
                          "active_pages": memory["categories_mib"]["kv"] // self.config.page_mib
                          - sum(item.pages for item in gpu.cache.values()),
                          "hit_rate": gpu.cache_hits / gpu.cache_lookups if gpu.cache_lookups else 0.0,
                          "evictions": gpu.cache_evictions, "allocation_failures": gpu.cache_allocation_failures}}

    def _summary(self, state: State) -> dict:
        counts = Counter(job.status for job in state.jobs.values())
        return {"mode": self.config.mode, "synthetic": True, "now_ms": state.now_ms,
                "tick_ms": self.config.tick_ms,
                "strategy": self.config.strategy.value, "counts": dict(counts),
                "gpus": [{**self._gpu_view(gpu, state.now_ms),
                          "active_phases": dict(Counter(self._phase(state.jobs[key], state) for key in gpu.active))}
                         for gpu in state.gpus.values()]}

    def _view(self, state: State) -> dict:
        return {**self._summary(state), "jobs": [self._job_view(job, state) for job in state.jobs.values()]}

    def snapshot(self) -> dict:
        with self.store.transaction() as (_, state):
            return self._view(state)

    def history(self, after: int = 0, limit: int = 100) -> list[dict]:
        with self.store.transaction() as (db, _):
            rows = db.execute("SELECT id,payload FROM advanced_events WHERE id>? ORDER BY id LIMIT ?", (after, limit))
            return [{"id": identifier, **json.loads(data)} for identifier, data in rows]
