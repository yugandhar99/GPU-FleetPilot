"""Generate and replay identical deterministic synthetic scenarios across policies."""

import argparse 
from dataclasses import asdict, dataclass
import hashlib
from itertools import groupby
import json
from math import ceil
from pathlib import Path
from random import Random
from statistics import mean
from tempfile import TemporaryDirectory

from .catalog import DEFAULT_FLEET, MODELS
from .scheduler import Strategy
from .simulator import Simulator


@dataclass(frozen=True)
class Arrival:
    time_ms: int
    tenant: str
    model: str
    priority: int
    slo_ms: int
    units: int


@dataclass(frozen=True)
class HealthChange:
    time_ms: int
    gpu: str
    healthy: bool


@dataclass(frozen=True)
class Scenario:
    name: str
    arrivals: tuple[Arrival, ...]
    health_changes: tuple[HealthChange, ...]

    @property
    def horizon_ms(self) -> int:
        return max(
            max(arrival.time_ms + arrival.slo_ms for arrival in self.arrivals),
            max((change.time_ms for change in self.health_changes), default=0),
        )


def scenarios(seed: int) -> tuple[Scenario, ...]:
    result = []
    for index, (name, size, window, faults) in enumerate((
        ("light", 48, 18_000, 0),
        ("burst", 180, 5_000, 0),
        ("failure", 132, 8_000, 2),
    )):
        rng = Random(seed + index)
        arrivals = [
            Arrival(rng.randrange(window // 100) * 100, f"tenant-{rng.randrange(6)}",
                    rng.choice(tuple(MODELS)), rng.choices((0, 1, 2, 3), (2, 5, 2, 1))[0],
                    rng.choice((550, 950, 1_600, 2_600, 4_000)), rng.choice((1, 1, 1, 2, 3)))
            for _ in range(size)
        ]
        changes = []
        for gpu in rng.sample(["gpu-01", "gpu-02", "gpu-03"], faults):
            start = rng.randrange(10, 35) * 100
            changes.extend((HealthChange(start, gpu, False),
                            HealthChange(start + rng.randrange(8, 20) * 100, gpu, True)))
        result.append(Scenario(name, tuple(sorted(arrivals, key=lambda item: item.time_ms)),
                               tuple(sorted(changes, key=lambda item: item.time_ms))))
    return tuple(result)


def replay(scenario: Scenario, strategy: Strategy, path: Path) -> dict:
    simulator = Simulator(path, DEFAULT_FLEET)
    timeline = sorted([*scenario.health_changes, *scenario.arrivals], key=lambda item: item.time_ms)
    now = 0
    for timestamp, events in groupby(timeline, key=lambda item: item.time_ms):
        if timestamp > now:
            simulator.schedule(strategy, timestamp - now)
        for event in events:
            if isinstance(event, HealthChange):
                simulator.set_health(event.gpu, event.healthy)
            else:
                simulator.submit(event.tenant, event.model, event.priority, event.slo_ms, event.units)
        simulator.schedule(strategy)
        now = timestamp
    simulator.schedule(strategy, scenario.horizon_ms - now)
    snapshot = simulator.snapshot()
    jobs = snapshot["jobs"]
    gpus = snapshot["gpus"]
    placed = [job for job in jobs if job["attempts"]]
    completed = [job for job in jobs if job["status"] == "completed"]
    waits = sorted(job["queue_wait_ms"] for job in completed)
    costs = sum(gpu["estimated_busy_cost_usd"] for gpu in gpus)
    if any(job["status"] in {"queued", "running"} for job in jobs):
        raise RuntimeError("benchmark horizon left unfinished work")
    return {
        "strategy": strategy.value, "submitted": len(jobs), "placed": len(placed),
        "placement_rate": len(placed) / len(jobs), "completed": len(completed),
        "rejected": sum(job["status"] == "rejected" for job in jobs),
        "expired": sum(job["status"] == "expired" for job in jobs),
        "retries": sum(max(job["attempts"] - 1, 0) for job in jobs),
        "interrupted_attempts": sum(job["attempts"] for job in jobs) - len(completed),
        "slo_attainment": sum(job["finished_ms"] - job["submitted_ms"] <= job["slo_ms"]
                             for job in completed) / len(jobs),
        "mean_queue_ms": mean(waits) if waits else None,
        "p95_queue_ms": waits[ceil(len(waits) * 0.95) - 1] if waits else None,
        "busy_fraction": sum(gpu["busy_ms"] for gpu in gpus) / (snapshot["now_ms"] * len(gpus)),
        "compute_slot_fraction": mean(gpu["compute_slot_ms"] /
                                      (snapshot["now_ms"] * gpu["profile"]["slots"]) for gpu in gpus),
        "simulated_cost_usd": costs,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--output", type=Path, default=Path("artifacts/benchmark.json"))
    args = parser.parse_args()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    report = {"mode": "simulator", "seed": args.seed, "scenarios": []}
    with TemporaryDirectory(dir=args.output.parent) as temp:
        for scenario in scenarios(args.seed):
            inputs = asdict(scenario)
            fingerprint = hashlib.sha256(json.dumps(inputs, sort_keys=True).encode()).hexdigest()
            rows = [replay(scenario, strategy, Path(temp) / f"{scenario.name}-{strategy.value}.sqlite")
                    for strategy in Strategy]
            report["scenarios"].append({
                "input_sha256": fingerprint, "input": inputs, "horizon_ms": scenario.horizon_ms,
                "results": rows,
            })
    args.output.write_text(json.dumps(report, indent=2) + "\n")
    for scenario_report in report["scenarios"]:
        print(scenario_report["input"]["name"])
        for row in scenario_report["results"]:
            print(json.dumps(row))
    print(f"Report saved to {args.output}")


if __name__ == "__main__":
    main()
