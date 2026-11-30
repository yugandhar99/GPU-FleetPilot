"""Durable synthetic inference queue, allocation and fenced worker checkpoints."""

from contextlib import contextmanager
from dataclasses import asdict
from hashlib import sha256
import json
from math import ceil
import sqlite3
from time import time

from pydantic import Field

from fleetpilot.advanced.memory import Block, Memory
from fleetpilot.advanced.schema import Name, RequestSpec, default_config
from .health import HealthPolicy, initial, observe


class Workload(RequestSpec):
    key: Name
    steps: int = Field(default=3, ge=1, le=100)


class Policy(HealthPolicy):
    lease: float = Field(default=3.0, ge=0.5, le=300)
    retry_delay: float = Field(default=0.25, ge=0.01, le=30)
    retries: int = Field(default=2, ge=0, le=5)
    poll: float = Field(default=0.2, ge=0.05, le=30)


class Conflict(ValueError):
    pass


class Recovery:
    def __init__(self, path, policy=None, config=None, *, clock=time):
        self.path = path
        self.policy = policy or Policy()
        self.config = config or default_config()
        self.clock = clock
        with self.transaction() as db:
            db.execute("CREATE TABLE IF NOT EXISTS recovery_state (id INTEGER PRIMARY KEY, data TEXT NOT NULL)")
            state = self.read(db)
            if state is None:
                self.save(db, {"config": self.config.model_dump(mode="json"), "jobs": {}, "sequence": 0,
                               "served": {}, "rejected": 0,
                               "gpus": {name: {"health": initial(), "blocks": []} for name in self.config.gpus}})
            elif state["config"] != self.config.model_dump(mode="json"):
                raise Conflict("recovery database uses a different accelerator configuration")
            db.execute("CREATE TABLE IF NOT EXISTS recovery_events (id INTEGER PRIMARY KEY, data TEXT NOT NULL)")

    @contextmanager
    def transaction(self, *, write=True):
        db = sqlite3.connect(self.path, timeout=10)
        try:
            with db:
                db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
                yield db
        finally:
            db.close()

    @staticmethod
    def read(db):
        row = db.execute("SELECT data FROM recovery_state WHERE id=1").fetchone()
        return json.loads(row[0]) if row else None

    @staticmethod
    def save(db, state):
        db.execute("INSERT OR REPLACE INTO recovery_state VALUES (1, ?)", (json.dumps(state),))

    @contextmanager
    def change(self):
        with self.transaction() as db:
            state = self.read(db)
            yield db, state, self.clock
            self.save(db, state)

    @staticmethod
    def event(db, now, kind, **evidence):
        db.execute("INSERT INTO recovery_events(data) VALUES (?)",
                   (json.dumps({"at": now, "kind": kind, "source": "synthetic", **evidence}),))

    def history(self, after=0, limit=100):
        with self.transaction(write=False) as db:
            return [{"id": identifier, **json.loads(payload)} for identifier, payload in db.execute(
                "SELECT id,data FROM recovery_events WHERE id>? ORDER BY id LIMIT ?", (after, limit))]

    def memory(self, name, gpu):
        spec = self.config.gpus[name]
        return Memory(spec.capacity_mib, spec.headroom_mib, [Block(**item) for item in gpu["blocks"]])

    def allocation(self, name, gpu, job):
        request = job["request"]
        model = request["model"]
        if model not in self.config.gpus[name].models:
            return None
        memory = self.memory(name, gpu)
        spec = self.config.models[model]
        owner = f"model:{model}"
        if not any(block.owner == owner for block in memory.blocks):
            if not (memory.allocate(owner, "weights", spec.weights_mib)
                    and memory.allocate(owner, "runtime", spec.runtime_mib)):
                return None
        pages = ceil((request["prompt_tokens"] + request["output_tokens"]) / spec.tokens_per_page)
        if not (memory.allocate(job["id"], "activation", spec.activation_mib)
                and memory.allocate_pages(job["id"], pages, self.config.page_mib)):
            return None
        return memory

    def submit(self, request):
        identifier = sha256(json.dumps([request.tenant, request.key]).encode()).hexdigest()
        body = request.model_dump()
        with self.change() as (db, state, clock):
            now = clock()
            if old := state["jobs"].get(identifier):
                if old["request"] != body:
                    raise Conflict("idempotency key already belongs to a different workload")
                return old
            job = {"id": identifier, "request": body, "status": "queued", "created": now,
                   "eligible": now, "deadline": now + request.deadline_ms / 1000, "attempt": 0,
                   "gpu": None, "last_gpu": None, "worker": None, "expires": None,
                   "progress": 0, "lost": 0, "queue_seconds": 0.0, "cost": 0.0, "failure_cost": 0.0,
                   "failures": 0, "incident_at": None, "recovery_seconds": None, "result": None}
            if not any(self.allocation(name, {"blocks": []}, job) for name in state["gpus"]):
                raise ValueError("model or token budget does not fit any compatible accelerator")
            active = [row for row in state["jobs"].values() if row["status"] in {"queued", "running"}]
            if (len(active) >= self.config.queue_limit
                    or sum(row["request"]["tenant"] == request.tenant for row in active)
                    >= self.config.tenant_outstanding):
                state["rejected"] += 1
                rejected = state.setdefault("rejected_by_tenant", {})
                rejected[request.tenant] = rejected.get(request.tenant, 0) + 1
                self.event(db, now, "queue_rejected", tenant=request.tenant)
            else:
                state["jobs"][identifier] = job
                self.event(db, now, "admitted", job=identifier)
                return job
        raise Conflict("recovery queue or tenant quota is full")

    def fault(self, name, signal, *, acknowledge=False, expected=None):
        with self.change() as (db, state, clock):
            now = clock()
            if expected is not None:
                job = state["jobs"].get(expected["id"])
                if not self.valid(job, expected, now) or job["gpu"] != name:
                    raise Conflict("worker lease is stale or targets a different accelerator")
            gpu = state["gpus"][name]
            before = gpu["health"]
            after = observe(before, signal, now, self.policy, acknowledge=acknowledge)
            gpu["health"] = after
            if signal or after["state"] == "healthy":
                gpu["thermal"] = signal == "thermal_throttling"
            if signal or before != after:
                self.event(db, now, "health", accelerator=name, signal=signal, before=before["state"],
                           after=after["state"], decision="quarantine acknowledged" if acknowledge else
                           "evaluate accelerator admission", residual_risk="synthetic signal only")
            if signal and signal != "thermal_throttling":
                for job in state["jobs"].values():
                    if job["status"] == "running" and job["gpu"] == name:
                        self.fail(db, state, job, now, signal)
                gpu["blocks"] = []
            return after

    def fail(self, db, state, job, now, reason):
        previous_cost = job["cost"]
        discarded_checkpoint = job["progress"]
        self.release(state, job, now)
        job["failure_cost"] = job.get("failure_cost", 0) + job["cost"] - previous_cost
        job.update(lost=job["lost"] + job["progress"], progress=0, failures=job["failures"] + 1,
                   incident_at=now if job["incident_at"] is None else job["incident_at"])
        eligible = now + self.policy.retry_delay * 2 ** (job["attempt"] - 1)
        retry = job["attempt"] <= self.policy.retries and eligible < job["deadline"]
        job.update(status="queued" if retry else "dead_letter", eligible=eligible, queued_at=now)
        if not retry:
            job["finished"] = now
        self.event(db, now, "attempt_failed", job=job["id"], attempt=job["attempt"], reason=reason,
                   decision="retry with compatible capacity" if retry else "dead letter",
                   retry_at=eligible if retry else None, checkpoint_discarded=discarded_checkpoint,
                   residual_risk="prior simulated KV state discarded")

    def release(self, state, job, now):
        name = job["gpu"]
        gpu = state["gpus"][name]
        memory = self.memory(name, gpu)
        memory.release(job["id"])
        model = job["request"]["model"]
        if not any(other["id"] != job["id"] and other["status"] == "running" and other["gpu"] == name
                   and other["request"]["model"] == model for other in state["jobs"].values()):
            memory.release(f"model:{model}")
        gpu["blocks"] = [asdict(block) for block in memory.blocks]
        job.update(last_gpu=name, gpu=None, worker=None, expires=None,
                   cost=job["cost"] + max(0, now - job["started"]) * self.config.gpus[name].hourly_usd / 3600)

    def reconcile(self, db, state, now):
        for job in state["jobs"].values():
            if job["status"] == "running" and now >= job["expires"]:
                self.fail(db, state, job, now, "worker_lease_expired")
            if job["status"] in {"queued", "running"} and now >= job["deadline"]:
                if job["status"] == "running":
                    self.fail(db, state, job, now, "workload_deadline")
                else:
                    job.update(status="dead_letter", finished=now)
                    self.event(db, now, "dead_letter", job=job["id"], reason="queue_deadline")

    def claim(self, worker):
        with self.change() as (db, state, clock):
            now = clock()
            self.reconcile(db, state, now)
            active = [job for job in state["jobs"].values() if job["status"] == "running"]
            def rank(job):
                request = job["request"]
                age = (now - job["created"]) * 1000
                priority = min(3, request["priority"] + int(max(0, age) / self.config.aging_ms))
                urgent = job["deadline"] - now <= (request["steps"] + 1) * self.policy.poll
                tenant = request["tenant"]
                weight = self.config.tenant_weights.get(tenant, 1)
                return (-int(urgent), -priority, state["served"].get(tenant, 0) / weight,
                        job["deadline"], job["created"], job["id"])

            queue = sorted((job for job in state["jobs"].values()
                            if job["status"] == "queued" and job["eligible"] <= now), key=rank)
            for job in queue:
                tenant = job["request"]["tenant"]
                if sum(row["request"]["tenant"] == tenant for row in active) >= self.config.tenant_running:
                    continue
                for name in sorted(state["gpus"], key=lambda name: (name == job["last_gpu"],
                                   state["gpus"][name]["health"]["state"] != "healthy", name)):
                    gpu = state["gpus"][name]
                    if (gpu["health"]["state"] not in {"healthy", "degraded"}
                            or sum(row["gpu"] == name for row in active) >= self.config.gpus[name].slots):
                        continue
                    memory = self.allocation(name, gpu, job)
                    if memory is None:
                        continue
                    gpu["blocks"] = [asdict(block) for block in memory.blocks]
                    if job["last_gpu"] and job["last_gpu"] != name:
                        state["failovers"] = state.get("failovers", 0) + 1
                    job.update(status="running", attempt=job["attempt"] + 1, gpu=name, worker=worker,
                               expires=now + self.policy.lease, started=now,
                               queue_seconds=job["queue_seconds"] + now - job.get("queued_at", job["created"]))
                    state["served"][tenant] = state["served"].get(tenant, 0) + 1
                    self.event(db, now, "leased", job=job["id"], accelerator=name, attempt=job["attempt"],
                               decision="compatible VRAM and available slot", prior_accelerator=job["last_gpu"])
                    return job
        return None

    @staticmethod
    def valid(job, lease, now):
        return (job and job["status"] == "running" and now < min(job["expires"], job["deadline"])
                and job["worker"] == lease["worker"] and job["attempt"] == lease["attempt"])

    def advance(self, lease, *, checkpoint=None, apply_throttling=False):
        with self.change() as (db, state, clock):
            now = clock()
            job = state["jobs"].get(lease["id"])
            if not self.valid(job, lease, now):
                raise Conflict("worker lease is stale")
            job["expires"] = now + self.policy.lease
            job["heartbeats"] = job.get("heartbeats", 0) + 1
            if checkpoint is not None:
                if checkpoint == job["progress"]:
                    return job
                if checkpoint != job["progress"] + 1:
                    raise Conflict("checkpoint is out of order")
                if apply_throttling and state["gpus"][job["gpu"]].get("thermal"):
                    job["thermal_wait"] = not job.get("thermal_wait", False)
                    if job["thermal_wait"]:
                        return job
                job["progress"] = checkpoint
                if job["progress"] == job["request"]["steps"]:
                    self.release(state, job, now)
                    job.update(status="completed", finished=now,
                               result={"kind": "synthetic", "attempt": job["attempt"]})
                    if job["incident_at"] is not None:
                        job["recovery_seconds"] = now - job["incident_at"]
                    self.event(db, now, "result_committed", job=job["id"], attempt=job["attempt"])
            return job

    def observations(self):
        from collections import Counter

        with self.transaction(write=False) as db:
            # Count discrete injected signals and lease/deadline triggers once; a
            # single GPU fault can invalidate multiple workload attempts.
            rows = db.execute("""SELECT CASE WHEN json_extract(data,'$.kind')='health'
                               THEN json_extract(data,'$.signal') ELSE json_extract(data,'$.reason') END
                               FROM recovery_events WHERE json_extract(data,'$.signal') IS NOT NULL
                               OR json_extract(data,'$.reason') IN ('worker_lease_expired','workload_deadline')""")
            return Counter(reason for (reason,) in rows)

    def snapshot(self):
        with self.transaction(write=False) as db:
            state = self.read(db)
        now = self.clock()
        running = [job for job in state["jobs"].values() if job["status"] == "running"]
        expired = sum(job["expires"] <= now for job in running)
        return {"source": "synthetic", "jobs": state["jobs"], "rejected": state["rejected"],
                "failovers": state.get("failovers", 0), "lease_counts": {"live": len(running) - expired, "expired": expired},
                "rejected_by_tenant": state.get("rejected_by_tenant", {}),
                "accelerators": {name: {**gpu["health"], **self.memory(name, gpu).stats(self.config.page_mib)}
                                 for name, gpu in state["gpus"].items()}}
