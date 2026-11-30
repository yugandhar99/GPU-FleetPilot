"""Bounded online admission, fair dispatch and conservative attempt handling."""

import asyncio
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass, field
from hashlib import sha256
from math import isfinite
from pathlib import Path
from time import monotonic, time
from uuid import uuid4

import httpx
from prometheus_client import CollectorRegistry, Counter as MetricCounter, Gauge, Histogram

from fleetpilot.scheduler import placement_score
from fleetpilot.reliability.health import initial, observe
from fleetpilot.observability.metrics import Online

from .backends import Backend, Discovery, MAX_OUTPUT_BYTES, ProviderError
from .history import History
from .schema import InferenceRequest


class AdmissionError(Exception):
    def __init__(self, status: int, code: str):
        super().__init__(code)
        self.status = status
        self.code = code


@dataclass
class Runtime:
    backend: Backend
    discovery: Discovery = field(default_factory=lambda: Discovery("unknown"))
    active: int = 0
    known: set[str] = field(default_factory=set)
    # Keep EWMA independent by provider model and response mode.
    estimates: dict[tuple[str, bool], float] = field(default_factory=dict)

    def models(self) -> dict[str, str]:
        configured = self.backend.config.models
        if configured:
            return {alias: model for alias, model in configured.items() if model in self.discovery.models}
        return {model: model for model in self.discovery.models}


@dataclass
class Pending:
    request: InferenceRequest
    row: dict
    admitted: float
    deadline: float
    eligible_at: float
    queued_at: float
    first_output: float | None = None
    started: float | None = None
    output_bytes: int = 0
    chunks: list[str] = field(default_factory=list)
    changed: asyncio.Event = field(default_factory=asyncio.Event)
    done: asyncio.Event = field(default_factory=asyncio.Event)
    tried: set[str] = field(default_factory=set)
    cancel: bool = False


def queue_rank(job: Pending, now: float, aging_s: float, last_served: dict[str, int]) -> tuple:
    effective = min(3, job.request.priority + int((now - job.admitted) / aging_s))
    return -effective, last_served.get(job.request.tenant, 0), job.admitted, job.row["id"]


class InferenceService:
    def __init__(
        self, path: Path, backends: Sequence[Backend], *, queue_limit: int = 128,
        concurrency: int = 32, tenant_outstanding: int = 128, tenant_running: int = 8,
        retries: int = 2, aging_s: float = 0.25, probe_interval: float = 0.5, breaker_policy=None, telemetry_policy=None,
    ):
        if (not backends or len(backends) > 16 or len({b.config.id for b in backends}) != len(backends)
                or not 1 <= queue_limit <= 1024 or not 1 <= concurrency <= 64
                or not 1 <= tenant_outstanding <= 1024 or not 1 <= tenant_running <= 64
                or not 0 <= retries <= 3 or not isfinite(aging_s) or aging_s <= 0
                or not isfinite(probe_interval) or probe_interval <= 0):
            raise ValueError("invalid inference service configuration")
        self.history = History(path)
        self.quarantined = self.history.quarantine()
        self.backends = {backend.config.id: Runtime(backend) for backend in backends}
        self.breaker_policy = breaker_policy
        self.breakers = self.history.breakers() if breaker_policy else {}
        self.jobs: dict[str, Pending] = {}
        self.active: dict[str, asyncio.Task] = {}
        self.queue_limit = queue_limit
        self.concurrency = concurrency
        self.tenant_outstanding = tenant_outstanding
        self.tenant_running = tenant_running
        self.retries = retries
        self.aging_s = aging_s
        self.probe_interval = probe_interval
        self.last_served: dict[str, int] = {}
        self.sequence = 0
        self.wake = asyncio.Event()
        self.workers: list[asyncio.Task] = []
        self.closing = False
        self.registry = CollectorRegistry()
        self.telemetry = Online(telemetry_policy, self.registry) if telemetry_policy else None
        self.queue_metric = Gauge("fleetpilot_inference_queue", "Queued live inference jobs", registry=self.registry)
        self.ready_metric = Gauge("fleetpilot_inference_backend_ready", "Backend accepts new inference",
                                  ["backend"], registry=self.registry)
        self.active_metric = Gauge("fleetpilot_inference_backend_active", "Reserved provider slots",
                                   ["backend"], registry=self.registry)
        self.tokens = MetricCounter("fleetpilot_inference_output_tokens", "Reported completion tokens",
                                    ["backend"], registry=self.registry)
        self.errors = MetricCounter("fleetpilot_inference_errors", "Terminal failed inference requests",
                                     ["status"], registry=self.registry)
        self.latency = Histogram("fleetpilot_inference_latency_seconds", "End-to-end inference latency",
                                 registry=self.registry)
        self.wait = Histogram("fleetpilot_inference_queue_wait_seconds", "Time queued before provider attempts",
                              registry=self.registry)
        self.ttft = Histogram("fleetpilot_inference_ttft_seconds", "Time from provider dispatch to first text",
                              registry=self.registry)

    async def start(self) -> None:
        await self.refresh()
        self.workers = [asyncio.create_task(self._dispatch_loop()), asyncio.create_task(self._probe_loop())]

    async def close(self) -> None:
        self.closing = True
        try:
            for task in self.workers:
                task.cancel()
            await asyncio.gather(*self.workers, return_exceptions=True)
            running = list(self.active.values())
            # Let bounded attempts drain before closing the local transport.
            for job in list(self.jobs.values()):
                if job.row["status"] == "queued":
                    self.finish(job, "interrupted", error="dispatcher_shutdown")
            await asyncio.gather(*running, return_exceptions=True)
        finally:
            try:
                await asyncio.gather(*(runtime.backend.close() for runtime in self.backends.values()))
            finally:
                self.history.close()

    async def refresh(self) -> None:
        async def probe(runtime: Runtime) -> None:
            try:
                async with asyncio.timeout(min(runtime.backend.config.timeout_s, 2)):
                    discovery = await runtime.backend.discover()
            except (TimeoutError, httpx.HTTPError, ProviderError, ValueError):
                discovery = Discovery("unreachable")
            runtime.discovery = discovery
            if discovery.state == "ready":
                runtime.known = set(runtime.models())
            identifier = runtime.backend.config.id
            health = self.breakers.get(identifier, initial())
            if discovery.state != "ready":
                self.backend_signal(identifier, discovery.state)
            elif health["state"] in {"unavailable", "recovering"}:
                self.backend_signal(identifier, None)
            self.ready_metric.labels(identifier).set(self._ready(runtime))
            self.active_metric.labels(identifier).set(runtime.active)
        await asyncio.gather(*(probe(runtime) for runtime in self.backends.values()))
        self.wake.set()

    async def _probe_loop(self) -> None:
        while True:
            await asyncio.sleep(self.probe_interval)
            await self.refresh()

    def _ready(self, runtime: Runtime) -> bool:
        return (runtime.discovery.state == "ready" and bool(runtime.models())
                and self.breakers.get(runtime.backend.config.id, {}).get("state") not in {"unavailable", "recovering"}
                and runtime.backend.config.id not in self.quarantined)

    def backend_signal(self, identifier, signal, *, success=False):
        if self.breaker_policy is None:
            return
        previous = self.breakers.get(identifier, initial())
        if success and previous["state"] == "degraded":
            current = initial()
        else:
            current = observe(previous, signal, time(), self.breaker_policy)
        if previous != current:
            self.history.save_breaker(identifier, current, signal)
            self.breakers[identifier] = current
            self.ready_metric.labels(identifier).set(self._ready(self.backends[identifier]))

    def backend_views(self) -> list[dict]:
        return [
            {"id": identifier, "kind": runtime.backend.config.kind,
             "state": "quarantined" if identifier in self.quarantined else runtime.discovery.state,
             "ready": self._ready(runtime), "capacity": runtime.backend.config.capacity,
             "active": runtime.active, "available_slots": (
                 runtime.backend.config.capacity - runtime.active if self._ready(runtime) else 0
             ), "models": sorted(runtime.models()), "known_models": sorted(runtime.known | runtime.backend.config.models.keys()),
             "hourly_usd": runtime.backend.config.hourly_usd,
             "latency_ms": runtime.backend.config.latency_ms,
             "quarantine_reason": self.quarantined.get(identifier),
             **({"breaker": self.breakers.get(identifier, initial())} if self.breaker_policy else {})}
            for identifier, runtime in self.backends.items()
        ]

    def clear_quarantine(self, identifier: str) -> None:
        runtime = self.backends.get(identifier)
        if runtime is None:
            raise AdmissionError(404, "unknown_backend")
        if runtime.active:
            raise AdmissionError(409, "backend_still_active")
        self.history.clear_quarantine(identifier)
        self.quarantined.pop(identifier, None)
        self.ready_metric.labels(identifier).set(self._ready(runtime))
        self.wake.set()

    def _queue_size(self) -> int:
        count = sum(job.row["status"] == "queued" for job in self.jobs.values())
        self.queue_metric.set(count)
        return count

    def submit(self, request: InferenceRequest, key: str | None) -> tuple[dict, Pending | None, bool]:
        try:
            result = self._submit(request, key)
        except AdmissionError:
            if self.telemetry:
                self.telemetry.requests.labels("rejected").inc()
            raise
        if self.telemetry:
            self.telemetry.requests.labels("accepted" if result[2] else "duplicate").inc()
        return result

    def _submit(self, request: InferenceRequest, key: str | None) -> tuple[dict, Pending | None, bool]:
        digest = sha256(request.model_dump_json().encode()).hexdigest() if key else None
        if key and (existing := self.history.match(request.tenant, key)):
            row, old_digest = existing
            if old_digest != digest:
                raise AdmissionError(409, "idempotency_key_conflict")
            return row, self.jobs.get(row["id"]), False
        if self.closing or (self.workers and self.workers[0].done()):
            raise AdmissionError(503, "dispatcher_closing")
        if not any(request.model in (runtime.known | runtime.backend.config.models.keys())
                   for runtime in self.backends.values()):
            raise AdmissionError(404, "unknown_model")
        if not any(request.model in runtime.models() and self._ready(runtime)
                   for runtime in self.backends.values()):
            raise AdmissionError(503, "model_not_ready")
        if self._queue_size() >= self.queue_limit or len(self.jobs) >= self.queue_limit + self.concurrency:
            raise AdmissionError(429, "queue_full")
        if sum(job.request.tenant == request.tenant for job in self.jobs.values()) >= self.tenant_outstanding:
            raise AdmissionError(429, "tenant_quota")
        now = monotonic()
        row = {
            "id": uuid4().hex, "tenant": request.tenant, "model": request.model,
            "strategy": request.strategy.value, "priority": request.priority, "status": "queued",
            "backend": None, "attempts": 0, "submitted_at": time(), "finished_at": None,
            "deadline_ms": request.deadline_ms, "queue_wait_ms": 0.0, "latency_ms": None,
            "ttft_ms": None, "tokens_per_second": None, "output_tokens": None,
            "estimated_cost_usd": 0.0, "error": None, "ambiguous": False,
            "cancel_requested": False, "output": None,
        }
        job = Pending(request, row, now, now + request.deadline_ms / 1000, now, now)
        self.history.insert(row, key, digest)
        self.jobs[row["id"]] = job
        self._queue_size()
        self.wake.set()
        return row, job, True

    def cancel(self, identifier: str) -> dict:
        job = self.jobs.get(identifier)
        if job is None:
            row = self.history.find(identifier)
            if row is None:
                raise AdmissionError(404, "unknown_job")
            return row
        if not job.cancel:
            job.cancel = True
            job.row["cancel_requested"] = True
            if job.row["status"] == "queued":
                self.finish(job, "cancelled")
            else:
                self.history.save(job.row, "cancel_requested", {})
        return job.row

    def finish(
        self, job: Pending, status: str, *, error: str | None = None, ambiguous: bool = False,
        output_tokens: int | None = None,
    ) -> None:
        now = monotonic()
        row = job.row
        if row["status"] == "queued":
            row["queue_wait_ms"] += (now - job.queued_at) * 1000
        row.update(status=status, error=error, ambiguous=ambiguous, finished_at=time(),
                   latency_ms=(now - job.admitted) * 1000, output_tokens=output_tokens,
                   output="".join(job.chunks) if status == "completed" else None)
        if job.first_output is not None and job.started is not None:
            row["ttft_ms"] = (job.first_output - job.started) * 1000 if job.request.stream else None
        if output_tokens is not None and job.started is not None and now > job.started:
            row["tokens_per_second"] = output_tokens / (now - job.started)
        quarantine = row["backend"] if ambiguous else None
        self.history.save(row, status, {"error": error, "ambiguous": ambiguous}, quarantine=quarantine)
        if quarantine:
            self.quarantined[quarantine] = error or "unknown_execution"
            self.ready_metric.labels(quarantine).set(0)
        if self.telemetry:
            self.telemetry.finish(row)
        self.latency.observe(row["latency_ms"] / 1000)
        self.wait.observe(row["queue_wait_ms"] / 1000)
        if row["ttft_ms"] is not None:
            self.ttft.observe(row["ttft_ms"] / 1000)
        if output_tokens is not None:
            self.tokens.labels(row["backend"]).inc(output_tokens)
        if status in {"failed", "expired", "interrupted"}:
            self.errors.labels(status).inc()
        self.jobs.pop(row["id"], None)
        if not any(item.request.tenant == job.request.tenant for item in self.jobs.values()):
            self.last_served.pop(job.request.tenant, None)
        self._queue_size()
        job.done.set()
        job.changed.set()
        self.wake.set()

    def _placement(self, job: Pending, now: float) -> tuple[list[dict], str | None]:
        candidates = []
        remaining_ms = (job.deadline - now) * 1000
        for identifier, runtime in self.backends.items():
            config = runtime.backend.config
            model = runtime.models().get(job.request.model)
            estimate = runtime.estimates.get((model, job.request.stream), config.latency_ms)
            cost = estimate * config.hourly_usd / 3_600_000
            slots = config.capacity - runtime.active
            reason = None
            if not self._ready(runtime):
                reason = "backend_not_ready"
            elif model is None:
                reason = "model_unavailable"
            elif not slots:
                reason = "capacity"
            elif estimate > remaining_ms:
                reason = "projected_deadline_miss"
            score = placement_score(job.request.strategy, identifier, load=runtime.active / config.capacity,
                                    slots=slots, runtime=estimate, cost=cost,
                                    remaining_ms=max(0.001, remaining_ms), pressure=runtime.active / config.capacity)
            candidates.append({"backend": identifier, "provider_model": model, "reason": reason,
                               "slots": slots, "latency_ms": estimate, "estimated_cost_usd": cost,
                               "score": score})
        eligible = [item for item in candidates if item["reason"] is None]
        untried = [item for item in eligible if item["backend"] not in job.tried]
        choice = min(untried or eligible, key=lambda candidate: candidate["score"], default=None)
        return candidates, choice["backend"] if choice else None

    async def _dispatch_loop(self) -> None:
        while True:
            self.wake.clear()
            now = monotonic()
            outstanding = [job for job in self.jobs.values() if job.row["status"] == "queued"]
            for job in outstanding:
                if now >= job.deadline:
                    self.finish(job, "expired", error="queue_deadline")
            running = Counter(self.jobs[job_id].request.tenant for job_id in self.active)
            while outstanding and len(self.active) < self.concurrency:
                now = monotonic()
                job = min(outstanding, key=lambda item: queue_rank(item, now, self.aging_s, self.last_served))
                outstanding.remove(job)
                if job.done.is_set():
                    continue
                if now >= job.deadline:
                    self.finish(job, "expired", error="queue_deadline")
                    continue
                if job.eligible_at > now or running[job.request.tenant] >= self.tenant_running:
                    continue
                candidates, choice = self._placement(job, now)
                if choice is None:
                    continue
                runtime = self.backends[choice]
                model = runtime.models()[job.request.model]
                job.row.update(status="running", backend=choice, attempts=job.row["attempts"] + 1)
                job.row["queue_wait_ms"] += (now - job.queued_at) * 1000
                self.history.save(job.row, "dispatched", {"selected": choice, "candidates": candidates})
                runtime.active += 1
                self.active_metric.labels(choice).set(runtime.active)
                running[job.request.tenant] += 1
                self.sequence += 1
                self.last_served[job.request.tenant] = self.sequence
                self.active[job.row["id"]] = asyncio.create_task(self._execute(job, runtime, model))
            self._queue_size()
            next_due = min((min(job.deadline, job.eligible_at if job.eligible_at > now else job.deadline)
                            for job in self.jobs.values() if job.row["status"] == "queued"), default=None)
            try:
                async with asyncio.timeout(max(0, next_due - monotonic()) if next_due is not None else None):
                    await self.wake.wait()
            except TimeoutError:
                pass

    async def _execute(self, job: Pending, runtime: Runtime, model: str) -> None:
        config = runtime.backend.config
        started = monotonic()
        job.started = started
        job.tried.add(config.id)

        def emit(text: str) -> None:
            job.output_bytes += len(text.encode())
            if job.output_bytes > MAX_OUTPUT_BYTES:
                raise ProviderError("output_too_large", ambiguous=True)
            if text:
                if job.first_output is None:
                    job.first_output = monotonic()
                if not job.cancel:
                    job.chunks.append(text)
                    job.changed.set()

        try:
            remaining = job.deadline - started
            if remaining <= 0:
                self.finish(job, "expired", error="queue_deadline")
                return
            async with asyncio.timeout(min(remaining, config.timeout_s)):
                output_tokens = await runtime.backend.execute(job.request, model, emit)
            elapsed_ms = (monotonic() - started) * 1000
            if self.breakers.get(config.id, {}).get("state") == "degraded":
                self.backend_signal(config.id, None, success=True)
            old = runtime.estimates.get((model, job.request.stream), config.latency_ms)
            runtime.estimates[(model, job.request.stream)] = old * 0.8 + elapsed_ms * 0.2
            job.row["estimated_cost_usd"] += elapsed_ms * config.hourly_usd / 3_600_000
            if monotonic() > job.deadline:
                self.finish(job, "expired", error="execution_deadline", output_tokens=output_tokens)
            else:
                self.finish(job, "cancelled" if job.cancel else "completed", output_tokens=output_tokens)
        except (TimeoutError, ProviderError) as exc:
            error = exc if isinstance(exc, ProviderError) else ProviderError(
                "execution_deadline" if monotonic() >= job.deadline else "provider_timeout", ambiguous=True
            )
            now = monotonic()
            self.backend_signal(config.id, error.code)
            ambiguous = error.ambiguous or bool(job.output_bytes)
            safe = error.safe_to_retry and not ambiguous
            if safe and not job.cancel and not self.closing:
                backoff = 0.025 * 2 ** (job.row["attempts"] - 1)
                if (job.row["attempts"] <= self.retries and now + backoff < job.deadline
                        and self._queue_size() < self.queue_limit):
                    job.row.update(status="queued", backend=None)
                    job.eligible_at = now + backoff
                    job.queued_at = now
                    self.history.save(job.row, "retry_scheduled", {"backend": config.id, "reason": error.code,
                                                                  "backoff_ms": backoff * 1000})
                    if self.telemetry:
                        self.telemetry.retries.inc()
                    return
            if not safe:
                job.row["estimated_cost_usd"] += (now - started) * config.hourly_usd / 3600
            status = "cancelled" if job.cancel else "expired" if now >= job.deadline else "failed"
            self.finish(job, status, error=error.code, ambiguous=ambiguous)
        except Exception:
            self.backend_signal(config.id, "backend_internal_error")
            self.finish(job, "failed", error="backend_internal_error", ambiguous=True)
        finally:
            runtime.active -= 1
            self.active_metric.labels(config.id).set(runtime.active)
            self.active.pop(job.row["id"], None)
            self._queue_size()
            self.wake.set()
