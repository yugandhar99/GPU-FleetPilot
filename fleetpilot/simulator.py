"""Deterministic event advancement, admission, dispatch and failure handling.""" 

from collections import Counter
from dataclasses import asdict
import json
import logging
from math import isfinite
from pathlib import Path

from .catalog import DEFAULT_FLEET, MODELS, PROFILES, Profile
from .scheduler import Candidate, Strategy, compatible, duration, evaluate
from .state import GPU, Job, State, Store

LOGGER = logging.getLogger(__name__)


class Simulator:
    def __init__(
        self, path: str | Path, fleet: dict[str, str] | None = None, *,
        profiles: dict[str, Profile] | None = None, outstanding_limit: int = 64,
        running_limit: int = 4,
    ) -> None:
        self.profiles = dict(PROFILES if profiles is None else profiles)
        fleet = dict(DEFAULT_FLEET if fleet is None else fleet)
        if (not fleet or any(not key or profile not in self.profiles for key, profile in fleet.items())
                or outstanding_limit < 1 or running_limit < 1):
            raise ValueError("invalid fleet or tenant quotas")
        if any(not p.synthetic or p.name != key or p.memory_mib < 1 or p.slots < 1
               or not isfinite(p.speed) or p.speed <= 0
               or not isfinite(p.hourly_usd) or p.hourly_usd < 0
               for key, p in self.profiles.items()):
            raise ValueError("invalid synthetic profile")
        self.outstanding_limit = outstanding_limit
        self.running_limit = running_limit
        configuration = {
            "fleet": fleet,
            "profiles": {key: asdict(profile) for key, profile in self.profiles.items()},
            "models": {key: asdict(model) for key, model in MODELS.items()},
            "outstanding_limit": outstanding_limit,
            "running_limit": running_limit,
        }
        self.store = Store(path, fleet, json.loads(json.dumps(configuration)))

    @staticmethod
    def _event(state: State, event: str, **fields: object) -> None:
        state.events.append({"time_ms": state.now_ms, "event": event, **fields})

    @staticmethod
    def _log(events: list[dict]) -> None:
        for event in events:
            LOGGER.info("%s", json.dumps(event, sort_keys=True))

    def submit(self, tenant: str, model: str, priority: int, slo_ms: int, units: int) -> Job:
        if (not isinstance(tenant, str) or not 1 <= len(tenant) <= 64 or
                not tenant.strip() or not isinstance(model, str) or model not in MODELS or
                type(priority) is not int or not 0 <= priority <= 3 or
                type(slo_ms) is not int or not 1 <= slo_ms <= 3_600_000 or
                type(units) is not int or not 1 <= units <= 16):
            raise ValueError("invalid job")
        tenant = tenant.strip()
        with self.store.transaction(write=True) as (_, state):
            job = Job(f"job-{state.next_id:09d}", tenant, model, priority, slo_ms, units,
                      state.now_ms, queued_since_ms=state.now_ms)
            state.next_id += 1
            state.jobs[job.id] = job
            spec = MODELS[model]
            valid = [self.profiles[gpu.profile] for gpu in state.gpus.values()
                     if compatible(self.profiles[gpu.profile], spec, job)]
            outstanding = sum(other.tenant == tenant and other.status in {"queued", "running"}
                              for other in state.jobs.values())
            if not valid:
                job.reason = "no_compatible_gpu"
            elif min(duration(profile, spec, [job], True)[1] for profile in valid) > slo_ms:
                job.reason = "slo_below_minimum_runtime"
            elif outstanding > self.outstanding_limit:
                job.reason = "outstanding_quota"
            if job.reason:
                job.status = "rejected"
                job.finished_ms = state.now_ms
            state.decisions.append({
                "time_ms": state.now_ms, "job": job.id, "outcome": job.status,
                "strategy": None, "reason": job.reason, "estimated_cost_usd": None,
                "evidence": {"compatible_profiles": sorted({p.name for p in valid}),
                             "outstanding_including_request": outstanding,
                             "outstanding_limit": self.outstanding_limit,
                             "slo_ms": slo_ms, "priority": priority},
            })
            self._event(state, "job_submitted", job=job.id, tenant=tenant,
                        status=job.status, reason=job.reason)
        self._log(state.events)
        return job

    @staticmethod
    def _queue(state: State) -> list[Job]:
        return [job for job in state.jobs.values() if job.status == "queued"]

    @staticmethod
    def _fair_key(state: State, job: Job) -> tuple:
        return (-job.priority, state.last_served.get(f"{job.priority}:{job.tenant}", 0),
                job.submitted_ms, job.id)

    def _record(
        self, state: State, job: Job, strategy: Strategy, outcome: str, reason: str | None,
        *, candidates: list[Candidate] | None = None, **evidence: object,
    ) -> None:
        state.decisions.append({
            "time_ms": state.now_ms, "job": job.id, "outcome": outcome,
            "strategy": strategy.value, "reason": reason, "estimated_cost_usd":
                evidence.pop("estimated_cost_usd", None),
            "evidence": {"deadline_ms": job.deadline, "priority": job.priority,
                         "candidates": [asdict(candidate) for candidate in candidates or []],
                         **evidence},
        })

    def _dispatch(self, state: State, strategy: Strategy) -> int:
        running = Counter(job.tenant for job in state.jobs.values() if job.status == "running")
        dispatched = 0
        deferred: set[str] = set()
        while True:
            waiting = sorted(self._queue(state), key=lambda job: self._fair_key(state, job))
            job = next((job for job in waiting if job.id not in deferred), None)
            if job is None:
                return dispatched
            if running[job.tenant] >= self.running_limit:
                self._record(state, job, strategy, "deferred", "running_quota",
                             running=running[job.tenant], running_limit=self.running_limit)
                deferred.add(job.id)
                continue
            candidates = [evaluate(gpu, self.profiles[gpu.profile], job, state.now_ms, strategy)
                          for gpu in sorted(state.gpus.values(), key=lambda gpu: gpu.id)]
            choice = min((candidate for candidate in candidates if candidate.reason is None),
                         key=lambda candidate: candidate.score, default=None)
            if choice is None:
                self._record(state, job, strategy, "deferred", "no_eligible_gpu", candidates=candidates)
                deferred.add(job.id)
                continue
            gpu = state.gpus[choice.gpu]
            profile = self.profiles[gpu.profile]
            model = MODELS[job.model]
            batch = [job]
            batch_counts = Counter({job.tenant: 1})
            memory = choice.used_mib
            # Keep cache evictions selected for the lead job. Followers use remaining VRAM.
            followers = [item for item in waiting if item.id != job.id and
                         item.model == job.model and item.priority == job.priority]
            while followers and len(batch) < min(profile.slots, model.batch_limit):
                follower = min(followers, key=lambda item: (
                    batch_counts[item.tenant], self._fair_key(state, item)
                ))
                followers.remove(follower)
                if running[follower.tenant] + batch_counts[follower.tenant] >= self.running_limit:
                    continue
                extra = model.scratch_mib * follower.units
                if memory + extra > profile.memory_mib:
                    continue
                trial = [*batch, follower]
                load, inference = duration(profile, model, trial, choice.warm)
                if state.now_ms + load + inference > min(item.deadline for item in trial):
                    continue
                batch.append(follower)
                batch_counts[follower.tenant] += 1
                memory += extra
            load, inference = duration(profile, model, batch, choice.warm)
            for name in choice.evict:
                del gpu.resident[name]
            gpu.resident[model.name] = state.now_ms
            gpu.active = [item.id for item in batch]
            gpu.started_ms = state.now_ms
            gpu.ready_ms = state.now_ms + load
            gpu.finish_ms = gpu.ready_ms + inference
            cost = (load + inference) * profile.hourly_usd / (3_600_000 * len(batch))
            for item in batch:
                item.status = "running"
                item.gpu = gpu.id
                item.attempts += 1
                item.queue_wait_ms += state.now_ms - item.queued_since_ms
                if item.first_started_ms is None:
                    item.first_started_ms = state.now_ms
                running[item.tenant] += 1
                state.service_order += 1
                state.last_served[f"{item.priority}:{item.tenant}"] = state.service_order
                self._record(state, item, strategy, "placed", None,
                             candidates=candidates if item is job else None,
                             gpu=gpu.id, batch=gpu.active.copy(), lead_job=job.id,
                             load_ms=load, inference_ms=inference, projected_finish_ms=gpu.finish_ms,
                             reserved_mib=memory, capacity_mib=profile.memory_mib,
                             evicted=list(choice.evict), estimated_cost_usd=cost)
            self._event(state, "batch_dispatched", gpu=gpu.id, jobs=gpu.active.copy(),
                        model=model.name, strategy=strategy.value, ready_ms=gpu.ready_ms,
                        finish_ms=gpu.finish_ms, reserved_mib=memory)
            dispatched += len(batch)

    def _release(self, state: State, gpu: GPU, *, failed: bool) -> None:
        elapsed = state.now_ms - gpu.started_ms
        gpu.busy_ms += elapsed
        gpu.compute_slot_ms += max(0, state.now_ms - gpu.ready_ms) * len(gpu.active)
        cost = elapsed * self.profiles[gpu.profile].hourly_usd / (3_600_000 * len(gpu.active))
        for job_id in gpu.active:
            job = state.jobs[job_id]
            job.cost_usd += cost
            if failed:
                job.status = "queued"
                job.queued_since_ms = state.now_ms
                job.gpu = None
                self._event(state, "job_requeued", job=job_id, gpu=gpu.id, attempt=job.attempts)
            else:
                job.status = "completed"
                job.finished_ms = state.now_ms
                self._event(state, "job_completed", job=job_id, gpu=gpu.id, cost_usd=job.cost_usd)
        gpu.active.clear()

    def _expire(self, state: State, strategy: Strategy) -> None:
        for job in self._queue(state):
            if job.deadline <= state.now_ms:
                job.status = "expired"
                job.reason = "slo_deadline_elapsed"
                job.finished_ms = state.now_ms
                job.queue_wait_ms += state.now_ms - job.queued_since_ms
                self._record(state, job, strategy, "expired", job.reason)
                self._event(state, "job_expired", job=job.id)

    def schedule(self, strategy: Strategy | str = Strategy.BALANCED, advance_ms: int = 0) -> dict:
        strategy = Strategy(strategy)
        if type(advance_ms) is not int or not 0 <= advance_ms <= 86_400_000:
            raise ValueError("advance_ms outside simulator bounds")
        with self.store.transaction(write=True) as (_, state):
            target = state.now_ms + advance_ms
            dispatched = 0
            while True:
                for gpu in state.gpus.values():
                    if gpu.active and gpu.finish_ms <= state.now_ms:
                        self._release(state, gpu, failed=False)
                self._expire(state, strategy)
                dispatched += self._dispatch(state, strategy)
                if state.now_ms == target:
                    break
                state.now_ms = min(
                    target,
                    min((gpu.finish_ms for gpu in state.gpus.values() if gpu.active), default=target),
                    min((job.deadline for job in self._queue(state)), default=target),
                )
            result = {"now_ms": state.now_ms, "dispatched": dispatched, "strategy": strategy.value}
        self._log(state.events)
        return result

    def set_health(self, gpu_id: str, healthy: bool) -> dict:
        if type(healthy) is not bool:
            raise ValueError("healthy must be a boolean")
        with self.store.transaction(write=True) as (_, state):
            gpu = state.gpus[gpu_id]
            if gpu.healthy != healthy:
                if not healthy:
                    if gpu.active:
                        self._release(state, gpu, failed=True)
                    gpu.resident.clear()
                gpu.healthy = healthy
                self._event(state, "gpu_recovered" if healthy else "gpu_failed", gpu=gpu_id)
            result = self._gpu_view(state, gpu)
        self._log(state.events)
        return result

    def _gpu_view(self, state: State, gpu: GPU) -> dict:
        profile = self.profiles[gpu.profile]
        active = [state.jobs[key] for key in gpu.active]
        used = sum(MODELS[key].weights_mib for key in gpu.resident) + sum(
            MODELS[job.model].scratch_mib * job.units for job in active
        )
        busy = gpu.busy_ms + (state.now_ms - gpu.started_ms if active else 0)
        loading = bool(active) and state.now_ms < gpu.ready_ms
        return {
            "id": gpu.id, "profile": asdict(profile), "healthy": gpu.healthy,
            "capacity_mib": profile.memory_mib, "used_vram_mib": used,
            "resident_models": sorted(gpu.resident), "active_jobs": gpu.active.copy(),
            "available_slots": profile.slots - len(active) if gpu.healthy else 0,
            "accepting_new_batch": gpu.healthy and not active,
            "compute_utilization": len(active) / profile.slots if not loading else 0.0,
            "phase": "down" if not gpu.healthy else "loading" if loading else "inference" if active else "idle",
            "queue_depth": sum(compatible(profile, MODELS[job.model], job) for job in self._queue(state)),
            "busy_ms": busy,
            "compute_slot_ms": gpu.compute_slot_ms +
            (max(0, state.now_ms - gpu.ready_ms) * len(active) if active else 0),
            "estimated_busy_cost_usd": busy * profile.hourly_usd / 3_600_000,
        }

    def snapshot(self) -> dict:
        with self.store.transaction() as (_, state):
            return {"now_ms": state.now_ms, "gpus": [self._gpu_view(state, gpu) for gpu in state.gpus.values()],
                    "jobs": [asdict(job) for job in state.jobs.values()]}

    def history(self, *, decisions: bool, after: int = 0, limit: int = 100) -> list[dict]:
        table = "decisions" if decisions else "audit_events"
        with self.store.transaction() as (connection, _):
            rows = connection.execute(
                f"SELECT id, payload FROM {table} WHERE id > ? ORDER BY id LIMIT ?", (after, limit)
            )
            return [{"id": key, **json.loads(payload)} for key, payload in rows]
