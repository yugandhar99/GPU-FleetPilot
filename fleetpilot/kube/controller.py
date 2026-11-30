"""Durable admission and reconciliation of CPU-only virtual accelerator Jobs."""

from contextlib import contextmanager
from dataclasses import asdict
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import time
from uuid import uuid4

from fleetpilot.reliability.kubernetes import classify

from .client import job_manifest
from .placement import compatible, inventory, live, recommend, scheduled_at
from .scaling import recommend as scale
from .schema import ATTEMPT, OWNER, Policy, Workload

TERMINAL = {"completed", "failed", "cancelled"}
ACTIVE = {"reserved", "pending", "running", "draining"}


class Conflict(ValueError):
    pass


class Controller:
    def __init__(self, path: str | Path, engine, client, policy: Policy | None = None, *, clock=time.time):
        self.path = str(path)
        self.engine = engine
        self.client = client
        self.policy = policy or Policy()
        self.clock = clock
        with self.transaction() as db:
            db.execute("""CREATE TABLE IF NOT EXISTS kube_jobs
                          (id TEXT PRIMARY KEY, status TEXT NOT NULL, cleanup INTEGER NOT NULL, data TEXT NOT NULL)""")
            db.execute("CREATE INDEX IF NOT EXISTS kube_jobs_status ON kube_jobs(status, cleanup)")
            db.execute("CREATE TABLE IF NOT EXISTS kube_state (key TEXT PRIMARY KEY, data TEXT NOT NULL)")
            db.execute("""CREATE TABLE IF NOT EXISTS kube_events
                          (id INTEGER PRIMARY KEY, kind TEXT NOT NULL, data TEXT NOT NULL)""")
            identity = self._get(db, "identity")
            if identity is None:
                identity = {"owner": uuid4().hex, "namespace": client.namespace_uid}
                self._put(db, "identity", identity)
            if identity["namespace"] != client.namespace_uid:
                raise ValueError("Kubernetes database belongs to a different lab namespace")
            self.owner = identity["owner"]

    @contextmanager
    def transaction(self, *, write=True):
        db = sqlite3.connect(self.path, timeout=30)
        try:
            with db:
                db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
                yield db
        finally:
            db.close()

    @staticmethod
    def _get(db, key):
        row = db.execute("SELECT data FROM kube_state WHERE key=?", (key,)).fetchone()
        return json.loads(row[0]) if row else None

    @staticmethod
    def _put(db, key, value):
        db.execute("INSERT OR REPLACE INTO kube_state VALUES (?, ?)", (key, json.dumps(value)))

    @staticmethod
    def _save(db, item):
        db.execute("INSERT OR REPLACE INTO kube_jobs VALUES (?, ?, ?, ?)",
                   (item["id"], item["status"], item["cleanup"], json.dumps(item)))

    def _event(self, db, kind, **data):
        db.execute("INSERT INTO kube_events(kind, data) VALUES (?, ?)",
                   (kind, json.dumps({"at": self.clock(), **data})))

    def submit(self, request: Workload) -> dict:
        identifier = sha256(json.dumps([request.tenant, request.key]).encode()).hexdigest()[:32]
        body = request.model_dump()
        with self.transaction() as db:
            old = self._job(db, identifier)
            if old:
                if old["request"] != body:
                    raise Conflict("idempotency key is already bound to a different request")
                return old
            if not compatible(self.engine, request):
                raise ValueError("model or context does not fit any configured simulation profile")
            count = db.execute("SELECT COUNT(*) FROM kube_jobs WHERE status NOT IN ('completed','failed','cancelled')"
                               ).fetchone()[0]
            if count >= self.engine.config.queue_limit:
                raise Conflict("Kubernetes workload queue is full")
            item = {"id": identifier, "request": body, "status": "queued", "attempt": 0, "cleanup": False,
                    "created_at": self.clock(), "name": None, "uid": None, "result": None, "reason": None}
            self._save(db, item)
            return item

    @staticmethod
    def _job(db, identifier):
        row = db.execute("SELECT data FROM kube_jobs WHERE id=?", (identifier,)).fetchone()
        return json.loads(row[0]) if row else None

    def cancel(self, identifier: str) -> dict:
        with self.transaction() as db:
            job = self._job(db, identifier)
            if job is None:
                raise KeyError(identifier)
            if job["status"] not in TERMINAL:
                job.update(status="draining" if job["name"] else "cancelled", reason="cancelled",
                           cancel_requested=True)
                if not job["name"]:
                    job["finished_at"] = self.clock()
                self._save(db, job)
            return job

    def _drain(self, db, job, remote, pods, now):
        if remote:
            metadata = remote["metadata"]
            if not metadata.get("deletionTimestamp"):
                self.client.delete(job["name"], metadata["uid"])
            return
        if pods:
            return
        if job["status"] in TERMINAL:
            job["cleanup"] = False
        elif job.get("cancel_requested"):
            job.update(status="cancelled", finished_at=now)
        elif job["attempt"] <= self.policy.retries:
            job.pop("success_observed_at", None)
            if self.policy.recovery:
                job["last_node"] = job.get("node")
            job.update(status="queued", name=None, uid=None, node=None, submitted_at=None, scheduled_at=None,
                       pending_reason=None, observation=None)
            if self.policy.recovery:
                job["eligible_at"] = now + self.policy.retry_delay * 2 ** (job["attempt"] - 1)
            self._event(db, "decisions", job=job["id"], outcome="requeued", reason=job["reason"])
        else:
            job.update(status="failed", finished_at=now)
            if self.policy.recovery:
                self._event(db, "failures", job=job["id"], attempt=job["attempt"],
                            source="kubernetes_virtual", category="retry_budget_exhausted",
                            evidence={"last_reason": job["reason"]}, decision="dead letter")

    def _observe(self, db, job, remote, pods, nodes, now):
        status = job["status"]
        if remote and job["uid"] and remote["metadata"]["uid"] != job["uid"]:
            raise Conflict("Kubernetes Job UID changed unexpectedly")
        if status in TERMINAL or status == "draining":
            self._drain(db, job, remote, pods, now)
            return
        if not remote:
            if status != "reserved" or pods or now - job["submitted_at"] >= self.policy.pending_timeout:
                job.update(status="draining", reason="job_missing")
            return
        job["uid"] = remote["metadata"]["uid"]
        conditions = {item["type"]: item for item in remote.get("status", {}).get("conditions", [])
                      if item["status"] == "True"}
        for pod in pods:
            node = pod["spec"].get("nodeName")
            if node:
                if node != job.get("node"):
                    self._event(db, "decisions", job=job["id"], outcome="placed", actual=node,
                                preferred=job["decision"]["preferred"],
                                mismatch=node != job["decision"]["preferred"],
                                outside_candidates=node not in job["decision"]["eligible"],
                                latency_seconds=max(0, timestamp - job["submitted_at"])
                                if (timestamp := scheduled_at(pod)) is not None else None)
                job["node"] = node
                job["scheduled_at"] = job.get("scheduled_at") or scheduled_at(pod)
                break
        node = nodes.get(job.get("node"))
        if self.policy.recovery and "Complete" not in conditions:
            observation = classify(remote, pods, node)
            if observation is not None:
                category, evidence = observation
                if job.get("observation") != category:
                    job["observation"] = category
                    self._event(db, "failures", job=job["id"], attempt=job["attempt"],
                                source="kubernetes_virtual", category=category, evidence=evidence,
                                decision="observe Pending or drain failed attempt",
                                residual_risk="virtual CPU-only workload; polling can miss transient states")
                if category in {"pod_failed", "crash_loop_backoff"}:
                    job.update(status="draining", reason=category)
                    job.setdefault("recovery_started_at", now)
                    return
        if "Complete" in conditions:
            job.update(status="completed", cleanup=True, finished_at=now,
                       result={"kind": "synthetic", "attempt": job["attempt"]}, reason=None)
            if "recovery_started_at" in job:
                job["recovery_seconds"] = now - job["recovery_started_at"]
                self._event(db, "failures", job=job["id"], attempt=job["attempt"],
                            source="kubernetes_virtual", category="recovered",
                            evidence={"node": job.get("node"), "seconds": job["recovery_seconds"]},
                            decision="committed one result for the current Job UID")
            return
        if "Failed" in conditions or "FailureTarget" in conditions:
            condition = conditions.get("Failed") or conditions["FailureTarget"]
            job.update(status="draining", reason=condition.get("reason", "job_failed"))
            return
        if remote["metadata"].get("deletionTimestamp"):
            job.update(status="draining", reason="job_deleting")
            return
        # Kubernetes can publish Pod success before its Job controller publishes
        # Complete. Give that handoff its own bounded observation window.
        if any(pod.get("status", {}).get("phase") == "Succeeded" for pod in pods):
            job.setdefault("success_observed_at", now)
        if "success_observed_at" in job:
            job.update(status="pending", pending_reason="awaiting_job_completion")
            if now - job["success_observed_at"] >= self.policy.pending_timeout:
                job.update(status="draining", reason="job_completion_timeout")
            return
        active_pods = [pod for pod in pods if live(pod)]
        running = any(pod["status"]["phase"] == "Running" for pod in active_pods if "phase" in pod.get("status", {}))
        job["status"] = "running" if running else "pending"
        job["pending_reason"] = next(
            (condition.get("message") or condition.get("reason") for pod in active_pods
             for condition in pod.get("status", {}).get("conditions", [])
             if condition["type"] == "PodScheduled" and condition["status"] == "False"), None)
        moment = job.get("scheduled_at") or job["submitted_at"]
        node = job.get("node")
        if node and (node not in nodes or not nodes[node].available or nodes[node].slots == 0):
            job.update(status="draining", reason="node_or_accelerator_unavailable")
        elif not running and now - moment >= self.policy.pending_timeout:
            job.update(status="draining", reason="pending_timeout")

    def reconcile(self):
        try:
            self._reconcile()
            self._dispatch()
        except Exception as error:
            with self.transaction() as db:
                self._put(db, "reconciliation", {"at": self.clock(), "ok": False, "error": type(error).__name__})
                failures = self._get(db, "reconciliation_failures") or 0
                self._put(db, "reconciliation_failures", failures + 1)
            raise
        with self.transaction() as db:
            self._put(db, "reconciliation", {"at": self.clock(), "ok": True})

    def _reconcile(self):
        with self.transaction() as db:
            now = self.clock()
            raw_nodes, remote, pods = self.client.snapshot(self.owner)
            nodes = inventory(raw_nodes, pods, set(self.engine.config.gpus))
            jobs = {item["metadata"]["name"]: item for item in remote}
            by_attempt = {}
            for pod in pods:
                labels = pod["metadata"].get("labels", {})
                if labels.get(OWNER) == self.owner and ATTEMPT in labels:
                    by_attempt.setdefault(labels[ATTEMPT], []).append(pod)
            rows = db.execute("SELECT data FROM kube_jobs WHERE status NOT IN ('completed','failed','cancelled') "
                              "OR cleanup=1").fetchall()
            queue, active = [], []
            for (payload,) in rows:
                job = json.loads(payload)
                if job["name"] and (job["status"] not in TERMINAL or job["cleanup"]):
                    current = jobs.pop(job["name"], None)
                    self._observe(db, job, current, by_attempt.get(job["name"], []), nodes, now)
                    if self.policy.recovery and job["status"] == "draining" and not job.get("cancel_requested"):
                        job.setdefault("recovery_started_at", now)
                    self._save(db, job)
                if job["status"] == "queued":
                    queue.append(job)
                elif job["status"] in ACTIVE:
                    active.append(job)

            # Clean up any late create from a retired, previously reserved attempt.
            for name, remote_job in jobs.items():
                metadata = remote_job["metadata"]
                if (metadata.get("labels", {}).get(ATTEMPT) == name
                        and name.startswith(f"fp-{self.owner[:8]}-")
                        and not metadata.get("deletionTimestamp")):
                    self.client.delete(name, metadata["uid"])
                    self._event(db, "decisions", outcome="retired_attempt_cleanup", name=name)

            free = {name: node.free for name, node in nodes.items()}
            occupied = sum(node.slots - node.free for node in nodes.values() if node.available)
            own_bound = sum(1 for job in active for pod in by_attempt.get(job["name"], [])
                            if live(pod) and pod["spec"].get("nodeName") in nodes
                            and nodes[pod["spec"]["nodeName"]].available)
            capacity = sum(free.values()) + min(occupied, own_bound)
            for job in active:
                # Reserve one real slot for each outstanding unbound Job. Prefer its
                # original node, then another eligible node, without double counting bound Pods.
                if not any(pod["spec"].get("nodeName") and live(pod) for pod in by_attempt.get(job["name"], [])):
                    self._reserve(free, job["decision"]["eligible"])

            previous = self._get(db, "autoscaling")
            scaling = scale(self.policy, previous, now=now, queued=len(queue), active=len(active), capacity=capacity)
            self._put(db, "autoscaling", scaling)
            if previous is None or previous["replicas"] != scaling["replicas"]:
                self._event(db, "autoscaling", **scaling)

            left = max(0, scaling["replicas"] - len(active))
            queue.sort(key=lambda job: (-min(3, job["request"]["priority"] + int((now-job["created_at"]) // 30)),
                                        job["created_at"], job["id"]))
            for job in queue:
                if now < job.get("eligible_at", 0):
                    continue
                if not left:
                    self._defer(db, job, "no_free_virtual_slots" if not any(free.values()) else "replica_limit")
                    continue
                decision = recommend(self.engine, job["id"], Workload.model_validate(job["request"]), nodes, free)
                if not decision["eligible"]:
                    self._defer(db, job, decision["reason"])
                    continue
                previous_node = job.get("last_node")
                if self.policy.recovery and previous_node in decision["eligible"] and len(decision["eligible"]) > 1:
                    decision["eligible"].remove(previous_node)
                    decision.update(preferred=decision["eligible"][0], avoided_failed_node=previous_node)
                attempt = job["attempt"] + 1
                name = f"fp-{self.owner[:8]}-{job['id'][:24]}-{attempt}"
                job.update(status="reserved", attempt=attempt, name=name, submitted_at=now,
                           decision=decision, reason=None)
                self._save(db, job)
                self._event(db, "decisions", job=job["id"], attempt=attempt, outcome="reserved", **decision)
                self._reserve(free, decision["eligible"])
                left -= 1
            self._put(db, "cluster", {"at": now, "nodes": [
                {**asdict(node), "available": node.available, "free": node.free} for node in nodes.values()],
                "pending_pods": sum(pod.get("status", {}).get("phase") == "Pending"
                                    for owned_pods in by_attempt.values() for pod in owned_pods)})

    def _defer(self, db, job, reason):
        if job["reason"] != reason:
            job["reason"] = reason
            self._save(db, job)
            self._event(db, "decisions", job=job["id"], outcome="deferred", reason=reason)

    @staticmethod
    def _reserve(free, candidates):
        node = next((name for name in candidates if free.get(name, 0) > 0), None)
        if node is not None:
            free[node] -= 1

    def _dispatch(self):
        with self.transaction() as db:
            rows = db.execute("SELECT data FROM kube_jobs WHERE status='reserved'").fetchall()
            for (payload,) in rows:
                job = json.loads(payload)
                # The deterministic name was committed before this call. An
                # ambiguous API response is recovered by listing or a 409 read.
                self.client.create(job_manifest(job, self.owner))

    def get(self, identifier: str) -> dict | None:
        with self.transaction(write=False) as db:
            return self._job(db, identifier)

    def workloads(self, pending=False, *, limit=100, offset=0):
        with self.transaction(write=False) as db:
            condition = "WHERE status IN ('queued','reserved','pending','draining')" if pending else ""
            rows = db.execute(f"SELECT data FROM kube_jobs {condition} ORDER BY rowid DESC LIMIT ? OFFSET ?",
                              (limit, offset))
            return [json.loads(row[0]) for row in rows]

    def state(self, key):
        with self.transaction(write=False) as db:
            return self._get(db, key)

    def history(self, kind, after=0, limit=100):
        with self.transaction(write=False) as db:
            rows = db.execute("SELECT id,data FROM kube_events WHERE kind=? AND id>? ORDER BY id LIMIT ?",
                              (kind, after, limit))
            return [{"id": row[0], **json.loads(row[1])} for row in rows]

    def observations(self, stalled_seconds):
        with self.transaction(write=False) as db:
            now = self.clock()
            cluster = self._get(db, "cluster") or {"nodes": []}
            nodes = cluster["nodes"]
            jobs = [json.loads(row[0]) for row in db.execute("SELECT data FROM kube_jobs")]
            failures = db.execute("""SELECT COUNT(*) FROM kube_events WHERE kind='failures'
                AND json_extract(data,'$.category') IN ('pod_failed','job_failed','crash_loop_backoff')""").fetchone()[0]
            failovers = db.execute("""SELECT COUNT(*) FROM kube_events WHERE kind='decisions'
                AND json_extract(data,'$.avoided_failed_node') IS NOT NULL""").fetchone()[0]
            return {"advertised": sum(node["slots"] for node in nodes),
                    "consumed": sum(node["used"] for node in nodes), "free": sum(node["free"] for node in nodes),
                    "stalled": sum(job["status"] in {"reserved", "pending"}
                                   and now - job.get("success_observed_at", job["submitted_at"]) >= stalled_seconds
                                   for job in jobs),
                    "job_failures": failures, "retries": sum(max(0, job["attempt"] - 1) for job in jobs),
                    "reconciliation_failures": self._get(db, "reconciliation_failures") or 0,
                    "failovers": failovers,
                    "recovery_seconds": [job["recovery_seconds"] for job in jobs if "recovery_seconds" in job]}

    def metrics(self):
        from prometheus_client import CollectorRegistry, Gauge, generate_latest

        registry = CollectorRegistry()
        with self.transaction(write=False) as db:
            counts = dict(db.execute("SELECT status, COUNT(*) FROM kube_jobs GROUP BY status"))
            cluster = self._get(db, "cluster") or {"nodes": []}
            state = self._get(db, "reconciliation")
            measurements = db.execute("""SELECT COUNT(latency), COALESCE(SUM(latency), 0) FROM
                (SELECT json_extract(data,'$.latency_seconds') AS latency FROM kube_events
                 WHERE kind='decisions' AND json_extract(data,'$.outcome')='placed')""").fetchone()
            placements = dict(db.execute("""SELECT COALESCE(json_extract(data,'$.mismatch'),0), COUNT(*)
                FROM kube_events WHERE kind='decisions' AND json_extract(data,'$.outcome')='placed' GROUP BY 1"""))
        for name, description, value in (
            ("queue_depth", "Local admission queue depth", counts.get("queued", 0)),
            ("pending_workloads", "Workloads observed Pending or awaiting a Pod", counts.get("pending", 0)),
            ("pending_pods", "FleetPilot Pods observed in the Pending phase", cluster.get("pending_pods", 0)),
            ("failed_workloads", "Persisted terminal failures", counts.get("failed", 0)),
            ("virtual_slots_allocated", "Observed namespace virtual slots allocated", sum(n["used"] for n in cluster["nodes"])),
            ("scheduling_latency_seconds_sum", "Sum of retained scheduling latency observations", measurements[1]),
            ("scheduling_latency_seconds_count", "Count of retained scheduling latency observations", measurements[0]),
            ("reconciliation_ok", "Whether the last reconciliation pass succeeded", int(bool(state and state["ok"]))),
        ):
            Gauge(f"fleetpilot_kube_{name}", description, registry=registry).set(value)
        metric = Gauge("fleetpilot_kube_placements", "Observed placements by recommendation match",
                       ["match"], registry=registry)
        metric.labels("true").set(placements.get(0, 0))
        metric.labels("false").set(placements.get(1, 0))
        return generate_latest(registry)
