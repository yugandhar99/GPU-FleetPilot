"""Measure the local HTTP control plane and mock providers with seeded traffic."""

import argparse
import asyncio
from collections import Counter, defaultdict
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
import json
from math import ceil
from pathlib import Path
from random import Random
import socket
from statistics import mean
from tempfile import TemporaryDirectory
from time import perf_counter

from fastapi import FastAPI
import httpx
import uvicorn

from fleetpilot.api import create_app
from fleetpilot.scheduler import Strategy

from .mock import create_mock
from .schema import BackendConfig


@asynccontextmanager
async def local_server(app: FastAPI) -> AsyncIterator[str]:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
        server = uvicorn.Server(uvicorn.Config(app, log_level="warning", access_log=False,
                                               timeout_graceful_shutdown=5))
        task = asyncio.create_task(server.serve(sockets=[listener]))
        try:
            async with asyncio.timeout(5):
                while not server.started:
                    if task.done():
                        await task
                        raise RuntimeError("local server stopped before startup")
                    await asyncio.sleep(0.005)
            yield f"http://127.0.0.1:{port}"
        finally:
            server.should_exit = True
            await task


def workload(seed: int, size: int) -> list[dict]:
    rng = Random(seed + size)
    return [
        {"tenant": f"tenant-{index % 5}", "model": "mock-chat",
         "messages": [{"role": "user", "content": f"Synthetic request {rng.randrange(2**32)}"}],
         "priority": rng.choices([0, 1, 2, 3], [2, 4, 2, 1])[0],
         "max_tokens": rng.randrange(8, 25), "deadline_ms": rng.choice([1000, 1600, 2500, 4000])}
        for index in range(size)
    ]


def percentile(values: list[float], fraction: float) -> float:
    return sorted(values)[max(0, ceil(len(values) * fraction) - 1)]


def summarize(records: list[tuple[dict, dict, float]], wall_s: float) -> dict:
    ok = [response for _, response, _ in records if response["status"] == "completed"]
    latencies = [latency for _, _, latency in records]
    per_tenant: dict[str, list[bool]] = defaultdict(list)
    for req, response, _ in records:
        per_tenant[req["tenant"]].append(response["status"] == "completed"
                                         and response["latency_ms"] <= req["deadline_ms"])
    rates = {tenant: mean(outcomes) for tenant, outcomes in per_tenant.items()}
    total = sum(rates.values())
    fairness = total ** 2 / (len(rates) * sum(value ** 2 for value in rates.values())) if total else None
    return {
        "submitted": len(records), "completed": len(ok),
        "status_counts": dict(Counter(response["status"] for _, response, _ in records)),
        "p50_ms": percentile(latencies, 0.50), "p95_ms": percentile(latencies, 0.95),
        "p99_ms": percentile(latencies, 0.99), "wall_seconds": wall_s,
        "throughput_completed_per_s": len(ok) / wall_s,
        "slo_success": sum(map(sum, per_tenant.values())) / len(records),
        "jain_tenant_slo_fairness": fairness, "tenant_slo_success": rates,
        "mean_queue_ms": mean(row["queue_wait_ms"] for row in ok) if ok else None,
        "output_tokens": sum(row["output_tokens"] or 0 for row in ok),
        "estimated_cost_usd": sum(response.get("estimated_cost_usd", 0) for _, response, _ in records),
        "backend_completions": {backend: sum(row["backend"] == backend for row in ok)
                                for backend in sorted({row["backend"] for row in ok})},
    }


async def run_case(url: str, inputs: list[dict], strategy: Strategy) -> dict:
    async with httpx.AsyncClient(base_url=url, timeout=5, trust_env=False,
                                limits=httpx.Limits(max_connections=len(inputs))) as client:
        async def invoke(payload: dict) -> tuple[dict, dict, float]:
            started = perf_counter()
            response = await client.post("/inference/chat", json={**payload, "strategy": strategy.value})
            elapsed = (perf_counter() - started) * 1000
            row = response.json()
            if "status" not in row:
                row["status"] = "rejected"
            return payload, row, elapsed

        started = perf_counter()
        records = await asyncio.gather(*(invoke(payload) for payload in inputs))
        return {"strategy": strategy.value, **summarize(records, perf_counter() - started)}


async def benchmark(seed: int, output: Path) -> dict:
    results = []
    async with local_server(create_mock(base_ms=12, token_ms=2)) as eco:
        async with local_server(create_mock(base_ms=5, token_ms=1)) as fast:
            configs = [
                BackendConfig(id="eco", kind="mock", url=eco, capacity=8, latency_ms=45, hourly_usd=0.40),
                BackendConfig(id="fast", kind="mock", url=fast, capacity=8, latency_ms=25, hourly_usd=1.50),
            ]
            with TemporaryDirectory(dir=output.parent) as temp:
                for size in (20, 50, 100):
                    inputs = workload(seed, size)
                    cases = []
                    for strategy in Strategy:
                        db = Path(temp) / f"{size}-{strategy.value}.sqlite"
                        app = create_app(db, inference_configs=configs)
                        async with local_server(app) as url:
                            cases.append(await run_case(url, inputs, strategy))
                    results.append({"concurrent_clients": size, "input": inputs, "results": cases})
    return {"seed": seed, "mode": "measured_local_mock_http", "scenarios": results}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--output", type=Path, default=Path("artifacts/inference-load.json"))
    args = parser.parse_args()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    result = asyncio.run(benchmark(args.seed, args.output))
    args.output.write_text(json.dumps(result, indent=2) + "\n")
    for scenario in result["scenarios"]:
        for row in scenario["results"]:
            print(scenario["concurrent_clients"], json.dumps(row))
    print(f"Report saved to {args.output}")


if __name__ == "__main__":
    main()
