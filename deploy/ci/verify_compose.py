"""Validate the local Stage 7 Compose deployment and a supported API restart."""

import json
from pathlib import Path
import subprocess
from time import monotonic, sleep
from uuid import uuid4

import httpx


def wait(sample, timeout=45):
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        try:
            value = sample()
            if value:
                return value
        except httpx.HTTPError:
            pass
        sleep(0.5)
    raise TimeoutError("dedicated delivery Compose stack did not become ready")


def main():
    with (
        httpx.Client(base_url="http://127.0.0.1:19481", trust_env=False, timeout=10) as api,
        httpx.Client(base_url="http://127.0.0.1:19490", trust_env=False, timeout=5) as prom,
        httpx.Client(base_url="http://127.0.0.1:19400", trust_env=False, timeout=5) as grafana,
    ):
        assert api.get("/health").raise_for_status().json()["mode"] == "simulator"
        headers = {"Idempotency-Key": uuid4().hex}
        body = {"tenant": "delivery-smoke", "model": "text-7b", "max_tokens": 8,
                "messages": [{"role": "user", "content": "CPU-only validation"}]}
        first = api.post("/inference/chat", json=body, headers=headers).raise_for_status().json()
        advanced = api.post("/advanced/jobs", json={"tenant": "delivery-smoke", "model": "text-small",
            "prompt_tokens": 64, "output_tokens": 16}).raise_for_status().json()
        api.post("/advanced/batches/advance", json={"advance_ms": 1400}).raise_for_status()

        subprocess.run(["docker", "compose", "-p", "gpu-fleetpilot-delivery", "restart", "fleetpilot"], check=True)
        wait(lambda: api.get("/ready").is_success)
        assert api.post("/inference/chat", json=body, headers=headers).raise_for_status().json() == first
        assert api.get(f"/advanced/jobs/{advanced['id']}").raise_for_status().json()["status"] == "completed"

        def targets():
            result = prom.get("/api/v1/targets").raise_for_status().json()["data"]["activeTargets"]
            health = {item["labels"]["job"]: item["health"] for item in result}
            return health if len(health) == 3 and set(health.values()) == {"up"} else None

        health = wait(targets)
        dashboards = [uid for uid in ("gpu-fleet-health", "inference-performance", "gpu-reliability", "gpu-finops")
                      if grafana.get(f"/api/dashboards/uid/{uid}").is_success]
        assert len(dashboards) == 4
        datasource = grafana.get("/api/datasources/proxy/uid/fleetpilot-prometheus/api/v1/query",
                                 params={"query": 'up{job="fleetpilot"}'}).raise_for_status().json()
        assert [item["value"][1] for item in datasource["data"]["result"]] == ["1"]
        estimate = wait(lambda: prom.get("/api/v1/query", params={"query": "fleetpilot_finops_cost_per_request_usd"})
                        .raise_for_status().json()["data"]["result"])
        report = {"targets": health, "dashboards": dashboards, "inference_idempotency_persisted": True,
                  "grafana_prometheus_query": True, "advanced_result_persisted": True,
                  "illustrative_cost_per_request_usd": estimate[0]["value"][1]}
        output = Path("artifacts/stage7")
        output.mkdir(parents=True, exist_ok=True)
        (output / "compose-validation.json").write_text(json.dumps(report, indent=2) + "\n")
        print(json.dumps(report))


if __name__ == "__main__":
    main()
