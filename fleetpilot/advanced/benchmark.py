"""Replay fixed synthetic traces across continuous, static and Stage 2-style scheduling."""

import argparse
from collections import Counter, defaultdict
from dataclasses import dataclass
from hashlib import sha256
import json
from math import ceil
from pathlib import Path
from random import Random
from statistics import mean
from tempfile import TemporaryDirectory

from fleetpilot.scheduler import Strategy

from .engine import Engine
from .schema import Config, Fault, Mode, RequestSpec, default_config


@dataclass(frozen=True)
class Scenario:
    name: str
    config: Config
    timeline: tuple[tuple[int, RequestSpec | tuple[str, Fault]], ...]
    horizon_ms: int

    def inputs(self) -> dict:
        return {"config": self.config.model_dump(mode="json"), "horizon_ms": self.horizon_ms,
                "timeline": [{"time_ms": timestamp, **({"request": item.model_dump()} if isinstance(item, RequestSpec)
                                                        else {"gpu": item[0], "fault": item[1]})}
                             for timestamp, item in self.timeline]}


def scenarios(seed: int) -> tuple[Scenario, ...]:
    result = []
    for index, (name, size, spread, models, context, output, slo) in enumerate((
        ("light", 32, 3800, ("text-small",), (64, 224), (8, 24), (600, 1300)),
        ("burst-100", 100, 0, ("text-small",), (80, 320), (10, 50), (1200, 3600)),
        ("long-context", 38, 1000, ("text-small",), (1250, 3200), (12, 32), (1000, 3100)),
        ("model-contention", 58, 1500, ("text-small", "code-medium", "vision-small"),
         (96, 800), (12, 32), (950, 2900)),
        ("memory-pressure", 44, 620, ("text-small", "code-medium"),
         (1150, 2500), (18, 45), (1400, 3700)),
        ("mixed-priority", 74, 1800, ("text-small", "vision-small"), (96, 480), (12, 40), (950, 2900)),
        ("failure-recovery", 56, 1250, ("text-small", "code-medium", "vision-small"),
         (96, 440), (12, 36), (1000, 3000)),
    )):
        rng = Random(seed + index)
        config = default_config()
        if name == "memory-pressure":
            data = config.model_dump()
            data["gpus"]["gpu-a"]["capacity_mib"] = 7232
            data["gpus"]["gpu-b"]["capacity_mib"] = 4608
            config = Config.model_validate(data)
        timeline: list[tuple[int, RequestSpec | tuple[str, Fault]]] = []
        deadline_times = []
        for offset in range(size):
            when = rng.randrange(spread // 10 + 1) * 10
            tenant = ("gold", "silver", "bronze", "guest")[offset % 4]
            model = rng.choice(models)
            prompt = rng.randint(*context)
            prefix = "shared-synthetic-label" if offset % 5 != 0 else None
            deadline = rng.randint(*slo)
            priority = (3 if tenant == "gold" else 0 if tenant == "bronze" else 1) if name == "mixed-priority" else rng.randrange(4)
            request = RequestSpec(tenant=tenant, model=model, prompt_tokens=prompt,
                                  output_tokens=rng.randint(*output), deadline_ms=deadline, priority=priority,
                                  prefix=prefix, prefix_tokens=(min(context[0], 384) // 96 * 96 or 32)
                                  if prefix else 0)
            timeline.append((when, request))
            deadline_times.append(when + deadline)
        if name == "failure-recovery":
            timeline.extend(((220, ("gpu-a", "oom")), (320, ("gpu-b", "slow")),
                             (440, ("gpu-a", "recover")), (600, ("gpu-b", "interrupt")),
                             (760, ("gpu-b", "recover")), (900, ("gpu-a", "down")),
                             (1060, ("gpu-a", "recover"))))
        horizon = ceil(max(deadline_times) / config.tick_ms) * config.tick_ms
        result.append(Scenario(name, config, tuple(sorted(timeline, key=lambda pair: pair[0])), horizon))
    return tuple(result)


def summarize(snapshot: dict) -> dict:
    jobs = snapshot["jobs"]
    completed = [job for job in jobs if job["status"] == "completed"]
    latencies = sorted(job["latency_ms"] for job in completed)
    tenant: dict[str, list[bool]] = defaultdict(list)
    for job in jobs:
        tenant[job["tenant"]].append(job["status"] == "completed" and job["latency_ms"] <= job["deadline_ms"])
    rates = {name: mean(successes) for name, successes in tenant.items()}
    squares = sum(value**2 for value in rates.values())
    gpus = snapshot["gpus"]
    hits = sum(gpu["cache"]["hits"] for gpu in gpus)
    lookups = sum(gpu["cache"]["lookups"] for gpu in gpus)
    tokens = sum(job["decoded"] for job in completed)
    if len(jobs) != sum(job["status"] in {"completed", "expired", "failed", "rejected"} for job in jobs):
        raise RuntimeError("benchmark horizon left unfinished work")
    safe = all(gpu["peak_allocated_mib"] <= gpu["memory"]["capacity_mib"] - gpu["memory"]["reserved_mib"]
               and gpu["memory"]["categories_mib"]["activation"] == 0 and gpu["cache"]["active_pages"] == 0
               for gpu in gpus)
    if not safe:
        raise RuntimeError("advanced memory safety checks failed")
    return {
        "mode": snapshot["mode"], "strategy": snapshot["strategy"], "submitted": len(jobs), "statuses": dict(Counter(job["status"] for job in jobs)),
        "completed": len(completed), "completed_output_tokens": tokens,
        "tokens_per_second": tokens * 1000 / snapshot["now_ms"],
        "latency_ms": {f"p{percent}": latencies[ceil(len(latencies) * percent / 100) - 1] if latencies else None
                       for percent in (50, 95, 99)},
        "mean_ttft_ms": mean(job["ttft_ms"] for job in completed) if completed else None,
        "mean_itl_ms": mean(job["mean_itl_ms"] for job in completed
                           if job["mean_itl_ms"] is not None) if any(job["decoded"] > 1 for job in completed) else None,
        "mean_queue_ms": mean(job["queue_wait_ms"] for job in completed) if completed else None,
        "slo_attainment": sum(map(sum, tenant.values())) / len(jobs),
        "jain_tenant_fairness": sum(rates.values())**2 / (len(rates) * squares) if squares else None,
        "tenant_slo_rates": rates,
        "compute_utilization": mean(gpu["compute_utilization"] for gpu in gpus),
        "busy_utilization": mean(gpu["busy_fraction"] for gpu in gpus),
        "kv_lookup_hit_rate": hits / lookups if lookups else None,
        "kv_hits": hits, "kv_lookups": lookups,
        "prefill_tokens_reused": sum(job["cache_hit_tokens"] for job in jobs),
        "kv_allocation_failures": sum(gpu["cache"]["allocation_failures"] for gpu in gpus),
        "model_evictions": sum(gpu["model_evictions"] for gpu in gpus),
        "preemptions": sum(job["preemptions"] for job in jobs),
        "requeues": sum(job["requeues"] for job in jobs),
        "peak_fragmented_mib": {gpu["id"]: gpu["peak_fragmented_mib"] for gpu in gpus},
        "peak_allocated_mib": {gpu["id"]: gpu["peak_allocated_mib"] for gpu in gpus},
        "estimated_cost_usd": sum(gpu["estimated_cost_usd"] for gpu in gpus),
        "memory_safety_passed": safe,
    }


def benchmark(seed: int, output: Path) -> dict:
    policies: tuple[tuple[Mode, Strategy], ...] = (
        ("static", Strategy.BALANCED), ("continuous", Strategy.BALANCED),
        ("stage2", Strategy.BALANCED), ("stage2", Strategy.FIRST_FIT),
    )
    report = {"synthetic": True, "seed": seed, "scenarios": []}
    with TemporaryDirectory(dir=output.parent) as directory:
        for scenario in scenarios(seed):
            inputs = scenario.inputs()
            checksum = sha256(json.dumps(inputs, sort_keys=True).encode()).hexdigest()
            measured = []
            for mode, strategy in policies:
                engine = Engine(Path(directory) / f"{scenario.name}-{mode}-{strategy.value}.sqlite",
                                scenario.config.model_copy(update={"mode": mode, "strategy": strategy}))
                measured.append(summarize(engine.replay(scenario.timeline, scenario.horizon_ms)))
            report["scenarios"].append({"name": scenario.name, "input_sha256": checksum,
                                       "input": inputs, "results": measured})
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--output", type=Path, default=Path("artifacts/advanced-benchmark.json"))
    args = parser.parse_args()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    report = benchmark(args.seed, args.output)
    args.output.write_text(json.dumps(report, indent=2) + "\n")
    for scenario in report["scenarios"]:
        for row in scenario["results"]:
            print(scenario["name"], json.dumps(row))
    print(f"Report saved to {args.output}")


if __name__ == "__main__":
    main()
