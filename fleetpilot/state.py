"""Runtime state and the transactional SQLite repository."""

from contextlib import contextmanager
from dataclasses import asdict, dataclass, field 
import json
from pathlib import Path
import sqlite3
from typing import Iterator


@dataclass
class GPU:
    id: str
    profile: str
    healthy: bool = True
    resident: dict[str, int] = field(default_factory=dict)
    active: list[str] = field(default_factory=list)
    started_ms: int = 0
    ready_ms: int = 0
    finish_ms: int = 0
    busy_ms: int = 0
    compute_slot_ms: int = 0


@dataclass
class Job:
    id: str
    tenant: str
    model: str
    priority: int
    slo_ms: int
    units: int
    submitted_ms: int
    status: str = "queued"
    gpu: str | None = None
    first_started_ms: int | None = None
    queued_since_ms: int = 0
    queue_wait_ms: int = 0
    finished_ms: int | None = None
    attempts: int = 0
    cost_usd: float = 0.0
    reason: str | None = None

    @property
    def deadline(self) -> int:
        return self.submitted_ms + self.slo_ms


@dataclass
class State:
    now_ms: int = 0
    next_id: int = 1
    service_order: int = 0
    configuration: dict = field(default_factory=dict)
    last_served: dict[str, int] = field(default_factory=dict)
    gpus: dict[str, GPU] = field(default_factory=dict)
    jobs: dict[str, Job] = field(default_factory=dict)
    decisions: list[dict] = field(default_factory=list)
    events: list[dict] = field(default_factory=list)


class Store:
    def __init__(self, path: str | Path, fleet: dict[str, str], configuration: dict) -> None:
        self.path = str(path)
        with self.transaction(write=True) as (connection, state):
            if not state.gpus:
                state.gpus = {key: GPU(key, profile) for key, profile in fleet.items()}
                state.configuration = configuration
            elif state.configuration != configuration:
                raise ValueError("simulator configuration differs from the persisted database")

    @contextmanager
    def transaction(self, *, write: bool = False) -> Iterator[tuple[sqlite3.Connection, State]]:
        connection = sqlite3.connect(self.path, isolation_level=None, timeout=15)
        try:
            connection.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            if write:
                connection.execute(
                    "CREATE TABLE IF NOT EXISTS clock (id INTEGER PRIMARY KEY, payload TEXT NOT NULL)"
                )
                for table in ("gpus", "jobs"):
                    connection.execute(
                        f"CREATE TABLE IF NOT EXISTS {table} (id TEXT PRIMARY KEY, payload TEXT NOT NULL)"
                    )
                for table in ("decisions", "audit_events"):
                    connection.execute(
                        f"CREATE TABLE IF NOT EXISTS {table} (id INTEGER PRIMARY KEY, payload TEXT NOT NULL)"
                    )
            row = connection.execute("SELECT payload FROM clock WHERE id = 1").fetchone()
            state = State(**json.loads(row[0])) if row else State()
            originals = {}
            for table, record_type in (("gpus", GPU), ("jobs", Job)):
                rows = dict(connection.execute(f"SELECT id, payload FROM {table} ORDER BY id"))
                originals[table] = rows
                setattr(state, table, {key: record_type(**json.loads(value)) for key, value in rows.items()})
            yield connection, state
            if write:
                clock = {
                    "now_ms": state.now_ms,
                    "next_id": state.next_id,
                    "service_order": state.service_order,
                    "last_served": state.last_served,
                    "configuration": state.configuration,
                }
                connection.execute("REPLACE INTO clock VALUES (1, ?)", (json.dumps(clock),))
                for table in ("gpus", "jobs"):
                    records = []
                    for key, record in getattr(state, table).items():
                        payload = json.dumps(asdict(record))
                        if originals[table].get(key) != payload:
                            records.append((key, payload))
                    connection.executemany(f"REPLACE INTO {table} VALUES (?, ?)", records)
                for table, values in (("decisions", state.decisions), ("audit_events", state.events)):
                    connection.executemany(
                        f"INSERT INTO {table} (payload) VALUES (?)",
                        ((json.dumps(value),) for value in values),
                    )
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
        finally:
            connection.close()
