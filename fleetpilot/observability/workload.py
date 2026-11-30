"""Independent localhost workload driver and atomic metrics publisher."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import NamedTemporaryFile
from threading import Event, Lock
from time import monotonic, sleep
from uuid import uuid4

import httpx
from prometheus_client import CollectorRegistry, Counter as MetricCounter, Gauge, generate_latest

API = "http://127.0.0.1:19381"
SCENARIOS = ("mixed", "pressure", "failover", "congestion", "kubernetes")


def publish(path, data):
    with NamedTemporaryFile(dir=path.parent, prefix=".metrics-", delete=False) as stream:
        temporary = Path(stream.name)
        try:
            stream.write(data)
            stream.flush()
            temporary.chmod(0o644)
            temporary.replace(path)
        finally:
            temporary.unlink(missing_ok=True)


class Driver:
    def __init__(self, artifacts):
        self.artifacts = artifacts
        self.artifacts.mkdir(parents=True, exist_ok=True)
        self.stop = Event()
        self.lock = Lock()
        self.counts = Counter()
        self.scenario = "idle"
        self.prefix = uuid4().hex[:12]
        self.sequence = 0

    def key(self):
        with self.lock:
            self.sequence += 1
            return f"stage6-{self.prefix}-{self.sequence}"

    def request(self, api, path, body, kind, **kwargs):
        response = api.post(path, json=body, **kwargs)
        with self.lock:
            self.counts[kind, "accepted" if response.is_success else "rejected"] += 1
        if not response.is_success and kind != "online":
            print(f"{kind} HTTP {response.status_code}", flush=True)
        return response

    def exporter(self):
        registry = CollectorRegistry()
        samples = MetricCounter("fleetpilot_demo_actions", "Independent synthetic driver HTTP actions",
                                ["scenario", "outcome"], registry=registry)
        for kind in ("advanced", "online", "recovery", "kubernetes", "injection"):
            for outcome in ("accepted", "rejected"):
                samples.labels(kind, outcome)
        phase = Gauge("fleetpilot_demo_phase", "Independent synthetic driver experiment phase",
                      ["scenario"], registry=registry)
        for name in (*SCENARIOS, "idle"):
            phase.labels(name)
        last = Counter()
        with httpx.Client(base_url=API, trust_env=False, timeout=5) as api:
            while not self.stop.is_set():
                with self.lock:
                    counts = self.counts.copy()
                    name = self.scenario
                for label, count in counts.items():
                    samples.labels(*label).inc(count - last[label])
                last = counts
                for scenario in (*SCENARIOS, "idle"):
                    phase.labels(scenario).set(scenario == name)
                publish(self.artifacts / "workload.prom", generate_latest(registry))
                try:
                    result = api.get("/metrics")
                    result.raise_for_status()
                    publish(self.artifacts / "fleetpilot.prom", result.content)
                except httpx.HTTPError as error:
                    print(f"metrics collection failed: {type(error).__name__}", flush=True)
                self.stop.wait(2)

    def inference(self, api, tenant, tokens):
        key = self.key()
        return self.request(api, "/inference/jobs", {
            "tenant": tenant, "model": "mock-chat", "messages": [{"role": "user", "content": "synthetic probe"}],
            "stream": True, "max_tokens": tokens, "deadline_ms": 4000,
        }, "online", headers={"Idempotency-Key": key})

    def advanced(self, api, tenant, model, prompt, output, deadline):
        return self.request(api, "/advanced/jobs", {
            "tenant": tenant, "model": model, "prompt_tokens": prompt, "output_tokens": output,
            "deadline_ms": deadline,
        }, "advanced")

    def run(self, scenario, seconds):
        with self.lock:
            self.scenario = scenario
        tenants = ("gold", "silver", "bronze")
        deadline = monotonic() + seconds
        with httpx.Client(base_url=API, trust_env=False, timeout=15) as api:
            if scenario == "pressure":
                self.advanced(api, "gold", "code-medium", 3700, 256, 15000)
                api.post("/advanced/batches/advance", json={"advance_ms": 450}).raise_for_status()
                duration = max(18, seconds)
                sleep(duration)
                self.request(api, "/advanced/gpus/gpu-a/fault", {"action": "oom"}, "injection").raise_for_status()
                self.request(api, "/advanced/gpus/gpu-a/fault", {"action": "recover"}, "injection").raise_for_status()
            elif scenario == "failover":
                for tenant in tenants:
                    self.request(api, "/reliability/workloads", {"tenant": tenant, "key": self.key(),
                        "model": "text-small", "prompt_tokens": 64, "output_tokens": 20, "steps": 15,
                        "deadline_ms": 20000}, "recovery").raise_for_status()
                sleep(1.2)
                self.request(api, "/reliability/accelerators/gpu-a/fault",
                             {"confirm": True, "signal": "worker_crash"}, "injection").raise_for_status()
                sleep(max(12, seconds - 1))
            elif scenario == "kubernetes":
                identifiers = []
                for tenant in tenants[:2]:
                    result = self.request(api, "/kubernetes/workloads", {"tenant": tenant, "key": self.key(),
                        "model": "text-small", "prompt_tokens": 32, "output_tokens": 16, "seconds": 25},
                        "kubernetes").raise_for_status().json()
                    identifiers.append(result["id"])
                until = monotonic() + max(60, seconds)
                while monotonic() < until:
                    results = [api.get(f"/kubernetes/workloads/{identifier}").raise_for_status().json()
                               for identifier in identifiers]
                    if all(job["status"] == "completed" for job in results):
                        print(f"Kind completed {len(results)} Jobs in {sum(job['attempt'] for job in results)} attempts",
                              flush=True)
                        break
                    if any(job["status"] in {"failed", "cancelled"} for job in results):
                        raise RuntimeError("the isolated Kind workload reached a terminal failure")
                    sleep(1)
                else:
                    raise TimeoutError("isolated Kind workload exceeded observation deadline")
            else:
                step = 0
                while monotonic() < deadline:
                    if scenario == "mixed":
                        for tenant, model in zip(tenants, ("text-small", "vision-small", "code-medium")):
                            self.advanced(api, tenant, model, 200 + 64 * (step % 4), 36, 2500)
                        api.post("/advanced/batches/advance", json={"advance_ms": 450}).raise_for_status()
                    tokens = 48 if scenario == "congestion" else 10 + step % 6
                    for index in range(6 if scenario == "congestion" else 3):
                        self.inference(api, tenants[index % len(tenants)], tokens)
                    step += 1
                    sleep(1.5)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scenarios", nargs="*", choices=SCENARIOS, metavar="SCENARIO")
    parser.add_argument("--seconds", type=int, default=25, choices=range(1, 601), metavar="1..600")
    parser.add_argument("--exchange", type=Path, default=Path("artifacts/stage6/exchange"))
    args = parser.parse_args()
    driver = Driver(args.exchange)
    with ThreadPoolExecutor(max_workers=1) as workers:
        exporter = workers.submit(driver.exporter)
        try:
            for scenario in args.scenarios:
                print(f"running {scenario}", flush=True)
                driver.run(scenario, args.seconds)
            with driver.lock:
                driver.scenario = "idle"
            print("publishing telemetry snapshots", flush=True)
            exporter.result()
        except KeyboardInterrupt:
            pass
        finally:
            driver.stop.set()


if __name__ == "__main__":
    main()
