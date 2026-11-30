"""SQLite transactions for a durable advanced simulation and audit trail."""

from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
import json
from pathlib import Path
import sqlite3
from typing import Iterator

from .memory import Block, Memory
from .schema import Config


@dataclass
class Job:
    id: str
    tenant: str
    model: str
    prompt_tokens: int
    output_tokens: int
    deadline_ms: int
    priority: int
    prefix: str | None
    prefix_tokens: int
    submitted_ms: int
    queued_ms: int
    status: str = "queued"
    gpu: str | None = None
    started_ms: int | None = None
    eligible_ms: int = 0
    queue_wait_ms: int = 0
    finished_ms: int | None = None
    prefilled: int = 0
    decoded: int = 0
    pages: int = 0
    first_token_ms: int | None = None
    last_token_ms: int | None = None
    token_gap_ms: int = 0
    attempts: int = 0
    requeues: int = 0
    preemptions: int = 0
    cache_hit_tokens: int = 0
    deferral: str | None = None
    reason: str | None = None

    @property
    def deadline(self) -> int:
        return self.submitted_ms + self.deadline_ms


@dataclass
class Resident:
    ready_ms: int
    last_used_ms: int
    load_started_ms: int
    loaded: bool = False


@dataclass
class Prefix:
    owner: str
    tenant: str
    model: str
    label: str
    tokens: int
    pages: int
    touched_ms: int


@dataclass
class GPU:
    id: str
    memory: Memory
    residents: dict[str, Resident] = field(default_factory=dict)
    cache: dict[str, Prefix] = field(default_factory=dict)
    active: list[str] = field(default_factory=list)
    health: str = "healthy"
    busy_ticks: int = 0
    compute: float = 0
    preempt_after_ms: int = 0
    prefill_credit: int = 0
    decode_credit: int = 0
    batch_peak: int = 0
    batch_slots_ticks: int = 0
    batch_ticks: int = 0
    peak_allocated_mib: int = 0
    peak_fragmented_mib: int = 0
    placement_memory_denials: int = 0
    cache_hits: int = 0
    cache_lookups: int = 0
    cache_evictions: int = 0
    cache_allocation_failures: int = 0
    model_evictions: int = 0
    model_loads: int = 0
    model_load_ms: int = 0
    prefill_work_tokens: int = 0
    decode_work_tokens: int = 0

    def dump(self) -> dict:
        return {**{key: value for key, value in vars(self).items()
                   if key not in {"memory", "residents", "cache"}},
                "blocks": [asdict(block) for block in self.memory.blocks],
                "residents": {key: asdict(value) for key, value in self.residents.items()},
                "cache": {key: asdict(value) for key, value in self.cache.items()}}


@dataclass
class State:
    now_ms: int = 0
    next_tick: int = 0
    next_id: int = 1
    next_service: int = 1
    last_served: dict[str, int] = field(default_factory=dict)
    served: dict[str, float] = field(default_factory=dict)
    gpus: dict[str, GPU] = field(default_factory=dict)
    jobs: dict[str, Job] = field(default_factory=dict)
    events: list[dict] = field(default_factory=list)


class Store:
    def __init__(self, path: str | Path, config: Config):
        self.path = str(path)
        self.config = config
        self.fingerprint = config.model_dump(mode="json")
        with self.transaction(write=True):
            pass

    @contextmanager
    def transaction(self, *, write: bool = False) -> Iterator[tuple[sqlite3.Connection, State]]:
        db = sqlite3.connect(self.path, isolation_level=None, timeout=15)
        try:
            db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            if write:
                db.execute("CREATE TABLE IF NOT EXISTS advanced_state (id INTEGER PRIMARY KEY, payload TEXT NOT NULL)")
                db.execute("CREATE TABLE IF NOT EXISTS advanced_events (id INTEGER PRIMARY KEY, payload TEXT NOT NULL)")
            row = db.execute("SELECT payload FROM advanced_state WHERE id=1").fetchone()
            if row:
                payload = json.loads(row[0])
                if payload.pop("config") != self.fingerprint:
                    raise ValueError("advanced simulator configuration differs from persisted state")
                gpus = {}
                for name, data in payload.pop("gpus").items():
                    spec = self.config.gpus[name]
                    memory = Memory(spec.capacity_mib, spec.headroom_mib,
                                    [Block(**item) for item in data.pop("blocks")])
                    residents = {key: Resident(**item) for key, item in data.pop("residents").items()}
                    cache = {key: Prefix(**item) for key, item in data.pop("cache").items()}
                    gpus[name] = GPU(memory=memory, residents=residents, cache=cache, **data)
                jobs = {key: Job(**item) for key, item in payload.pop("jobs").items()}
                state = State(gpus=gpus, jobs=jobs, **payload)
            else:
                state = State(next_tick=self.config.tick_ms, gpus={
                    name: GPU(name, Memory(spec.capacity_mib, spec.headroom_mib))
                    for name, spec in self.config.gpus.items()
                })
            yield db, state
            if write:
                payload = {"config": self.fingerprint, "now_ms": state.now_ms, "next_tick": state.next_tick,
                           "next_id": state.next_id, "served": state.served,
                           "next_service": state.next_service, "last_served": state.last_served,
                           "gpus": {key: gpu.dump() for key, gpu in state.gpus.items()},
                           "jobs": {key: asdict(job) for key, job in state.jobs.items()}}
                db.execute("REPLACE INTO advanced_state VALUES (1, ?)", (json.dumps(payload),))
                db.executemany("INSERT INTO advanced_events (payload) VALUES (?)",
                               ((json.dumps(event),) for event in state.events))
            db.commit()
        except BaseException:
            db.rollback()
            raise
        finally:
            db.close()
