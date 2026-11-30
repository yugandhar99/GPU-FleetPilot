"""Durable metadata, idempotency keys and restart recovery for inference."""

from collections.abc import Iterator
from contextlib import contextmanager
import fcntl
import json
from pathlib import Path
import sqlite3
import time


class History:
    def __init__(self, path: Path):
        self.path = path
        self.owner = path.with_name(path.name + ".inference.lock").open("a")
        try:
            fcntl.flock(self.owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            self.owner.close()
            raise RuntimeError("another inference dispatcher owns this database") from None
        try:
            self.db = sqlite3.connect(self.path)
            self.db.execute("PRAGMA journal_mode=WAL")
            self.db.execute("PRAGMA synchronous=FULL")
            with self.transaction() as db:
                db.execute("""CREATE TABLE IF NOT EXISTS inference_jobs (
                    id TEXT PRIMARY KEY, tenant TEXT NOT NULL, request_key TEXT, digest TEXT,
                    status TEXT NOT NULL, payload TEXT NOT NULL, UNIQUE(tenant, request_key))""")
                db.execute("""CREATE TABLE IF NOT EXISTS inference_events (
                    id INTEGER PRIMARY KEY, job_id TEXT NOT NULL, time REAL NOT NULL,
                    event TEXT NOT NULL, evidence TEXT NOT NULL)""")
                db.execute("CREATE INDEX IF NOT EXISTS inference_events_job ON inference_events(job_id, id)")
                db.execute("""CREATE TABLE IF NOT EXISTS inference_quarantine (
                    backend TEXT PRIMARY KEY, reason TEXT NOT NULL)""")
                db.execute("""CREATE TABLE IF NOT EXISTS inference_breakers (
                    backend TEXT PRIMARY KEY, payload TEXT NOT NULL)""")
                for (payload,) in db.execute(
                    "SELECT payload FROM inference_jobs WHERE status IN ('queued', 'running')"
                ).fetchall():
                    job = json.loads(payload)
                    ambiguous = job["status"] == "running"
                    job.update(status="interrupted", error="dispatcher_restart",
                               ambiguous=ambiguous, finished_at=time.time())
                    self.update(db, job, "interrupted", {"ambiguous": ambiguous},
                                quarantine=job["backend"] if ambiguous else None)
        except BaseException:
            self.close()
            raise

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            yield self.db

    def close(self) -> None:
        try:
            if hasattr(self, "db"):
                self.db.close()
        finally:
            self.owner.close()

    @staticmethod
    def event(db: sqlite3.Connection, job_id: str, event: str, evidence: dict) -> None:
        db.execute("INSERT INTO inference_events (job_id,time,event,evidence) VALUES (?,?,?,?)",
                   (job_id, time.time(), event, json.dumps(evidence)))

    def insert(self, job: dict, key: str | None, digest: str | None) -> None:
        with self.transaction() as db:
            db.execute("INSERT INTO inference_jobs VALUES (?,?,?,?,?,?)",
                       (job["id"], job["tenant"], key, digest, job["status"], json.dumps(job)))
            self.event(db, job["id"], "admitted", {"model": job["model"], "priority": job["priority"]})

    def update(self, db: sqlite3.Connection, job: dict, event: str, evidence: dict,
               *, quarantine: str | None = None) -> None:
        db.execute("UPDATE inference_jobs SET status=?, payload=? WHERE id=?",
                   (job["status"], json.dumps(job), job["id"]))
        self.event(db, job["id"], event, evidence)
        if quarantine:
            db.execute("REPLACE INTO inference_quarantine VALUES (?,?)", (quarantine, job["error"]))

    def save(self, job: dict, event: str, evidence: dict, *, quarantine: str | None = None) -> None:
        with self.transaction() as db:
            self.update(db, job, event, evidence, quarantine=quarantine)

    def quarantine(self) -> dict[str, str]:
        return dict(self.db.execute("SELECT backend, reason FROM inference_quarantine"))

    def breakers(self):
        return {backend: json.loads(payload) for backend, payload in
                self.db.execute("SELECT backend,payload FROM inference_breakers")}

    def save_breaker(self, backend, health, reason):
        with self.transaction() as db:
            db.execute("REPLACE INTO inference_breakers VALUES (?,?)", (backend, json.dumps(health)))
            self.event(db, "", "circuit_breaker", {"backend": backend, "state": health["state"],
                                                    "reason": reason})

    def breaker_history(self, after, limit):
        return [{"id": identifier, "at": timestamp, **json.loads(evidence)}
                for identifier, timestamp, evidence in self.db.execute(
                    """SELECT id,time,evidence FROM inference_events
                       WHERE event='circuit_breaker' AND id>? ORDER BY id LIMIT ?""", (after, limit))]

    def dead_letters(self, limit, offset):
        return [self.review_summary(json.loads(payload)) for (payload,) in self.db.execute(
            """SELECT payload FROM inference_jobs WHERE status IN ('failed','expired','interrupted','cancelled')
               AND (status != 'cancelled' OR json_extract(payload,'$.ambiguous')=1)
               ORDER BY rowid DESC LIMIT ? OFFSET ?""", (limit, offset))]

    @staticmethod
    def review_summary(job):
        return {field: job.get(field) for field in
                ("id", "status", "backend", "attempts", "error", "ambiguous", "manual_review")}

    def review(self, identifier, evidence):
        with self.transaction() as db:
            job = self.find(identifier)
            if job is None:
                raise KeyError(identifier)
            if not job["ambiguous"] or job.get("manual_review"):
                raise ValueError("workload has no outstanding uncertain outcome")
            job["manual_review"] = {"at": time.time(), "evidence": evidence,
                                    "disposition": "closed_without_replay"}
            self.update(db, job, "manual_review", job["manual_review"])
            return self.review_summary(job)

    def clear_quarantine(self, backend: str) -> None:
        with self.transaction() as db:
            db.execute("DELETE FROM inference_quarantine WHERE backend=?", (backend,))
            self.event(db, "", "quarantine_cleared", {"backend": backend})

    def find(self, job_id: str) -> dict | None:
        row = self.db.execute("SELECT payload FROM inference_jobs WHERE id=?", (job_id,)).fetchone()
        return json.loads(row[0]) if row else None

    def match(self, tenant: str, key: str) -> tuple[dict, str] | None:
        row = self.db.execute("SELECT payload, digest FROM inference_jobs WHERE tenant=? AND request_key=?",
                              (tenant, key)).fetchone()
        return (json.loads(row[0]), row[1]) if row else None

    def audit(self, job_id: str) -> list[dict]:
        rows = self.db.execute(
            "SELECT time,event,evidence FROM inference_events WHERE job_id=? ORDER BY id",
            (job_id,),
        ).fetchall()
        return [{"time": timestamp, "event": event, "evidence": json.loads(evidence)}
                for timestamp, event, evidence in rows]
