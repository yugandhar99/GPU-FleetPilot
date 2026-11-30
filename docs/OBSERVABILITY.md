# Local GPU and inference observability

Stage 6 adds opt-in instrumentation to the existing FleetPilot API and an independent HTTP workload driver. The default simulator and earlier metrics remain available without the monitoring stack.

```mermaid
flowchart LR
    Driver["Independent workload driver"] --> API["Loopback FleetPilot API"]
    API --> Mock["Loopback mock inference backend"]
    API --> Kind["Restricted controller for gpu-fleetpilot-lab"]
    API --> Sim["Synthetic compute, VRAM and reliability"]
    Driver --> Exchange["Atomic metrics-only snapshots"]
    API --> Exchange
    Exchange --> Bridge["Read-only Compose scrape bridge"]
    Bridge --> Prom["Prometheus"]
    Prom --> Grafana["Grafana dashboards"]
    Prom --> AM["Alertmanager"]
    AM --> Receipt["Local firing and resolution receipts"]
```

The host publisher refreshes the snapshots every two seconds. The bridge returns HTTP 503 for a missing or older-than-20-second snapshot. Prometheus scrapes every four seconds. This arrangement keeps the FleetPilot API on loopback while Compose scrapes its metrics. The stack mounts the snapshots read-only. The API database, controller kubeconfig, Docker socket, and inference credentials stay outside the observability containers.

## Start the dedicated lab monitoring stack

From the repository root, install the local application and optional Kind dependencies, and create the exchange directory before Compose starts.

```sh
python -m pip install -e '.[test,kubernetes]'
mkdir -p artifacts/stage6/exchange
docker compose -f deploy/observability/compose.yaml up -d
```

Run the standalone mock in one terminal.

```sh
python -m fleetpilot.inference.mock --port 19382 --base-ms 25 --token-ms 15
```

Run the API in another terminal using a dedicated Stage 6 database. Use the restricted controller kubeconfig for the existing `gpu-fleetpilot-lab`. Omit the two Kubernetes environment variables and the Kubernetes drill if the lab is unavailable.

```sh
FLEETPILOT_KUBE_CONFIG=artifacts/kind-lab/controller.kubeconfig \
FLEETPILOT_KUBE_POLICY='{"recovery":true}' \
FLEETPILOT_RECOVERY_POLICY='{"poll":0.2,"cooldown":6.0}' \
FLEETPILOT_OBSERVABILITY='{"tenant_aliases":{"gold":"gold","silver":"silver","bronze":"bronze"},"budget_usd":0.045}' \
FLEETPILOT_BACKENDS='[{"id":"demo","kind":"mock","url":"http://127.0.0.1:19382","capacity":2}]' \
FLEETPILOT_DB=artifacts/stage6/telemetry.sqlite \
uvicorn fleetpilot.api:app --host 127.0.0.1 --port 19381 --no-access-log
```

Run the workload driver in a third terminal. The drills use the dedicated synthetic app database. The Kubernetes drill only creates isolated CPU-only Jobs in the dedicated namespace. The driver continues publishing after the drills and stops on Ctrl-C.

```sh
python -m fleetpilot.observability.workload pressure failover congestion kubernetes mixed --seconds 25
```

| Interface | Local address |
| --- | --- |
| Grafana, anonymously viewable | `http://127.0.0.1:19300` |
| Prometheus targets and queries | `http://127.0.0.1:19390` |
| Alertmanager | `http://127.0.0.1:19393` |
| Local webhook receipt history | `http://127.0.0.1:19394/notifications` |
| FleetPilot metrics and FinOps JSON | `http://127.0.0.1:19381/metrics` and `/observability/finops` |

The Compose project is `gpu-fleetpilot-observability`. Stop it with `docker compose -f deploy/observability/compose.yaml stop` to retain its volumes. The Stage 6 workflow leaves the Kind cluster and unrelated project volumes in place.

To reproduce captures, use `deploy/observability/capture.py` with Playwright and Chromium against the running Grafana instance. Pass populated UTC epoch-millisecond bounds via `--from-ms` and `--to-ms`, along with `--grafana http://127.0.0.1:19300 --output docs/screenshots` when running Chromium on the host. The capture script checks the live dashboard API, loads each page, and waits for rendered graph content.

## Dashboards and operational measurements

| Dashboard | Main measurements | Capture from the live Grafana instance |
| --- | --- | --- |
| GPU Fleet Health and VRAM | Occupancy, configured headroom, allocation classes, KV failures and fragmentation, residents and evictions, synthetic power and temperature | [GPU Fleet Health and VRAM](screenshots/gpu-fleet-health.png) |
| AI Inference and Model Performance | P50/P95/P99, TTFT, queue wait, throughput, tenant SLOs, batching and logical prefill/decode, load time | [AI Inference and Model Performance](screenshots/inference-performance.png) |
| GPU Reliability and Kubernetes Recovery | Observed slots, stalled work, failures and retry observations, simulated leases and fault recovery | [GPU Reliability and Kubernetes Recovery](screenshots/gpu-reliability.png) |
| GPU FinOps, Utilization and Cost Optimization | Capacity costs, output unit cost, reuse and batching potential, recovery attribution and SLO | [GPU FinOps, Utilization and Cost Optimization](screenshots/gpu-finops.png) |

Dashboards share the provisioned local Prometheus data source and alert annotations. These PromQL queries inspect pressure, virtual slot consumption, and latency.

```promql
max(max_over_time(fleetpilot_advanced_sim_memory_pressure_ratio[20m]))
max_over_time(fleetpilot_observe_kube_slots{kind="consumed"}[20m])
histogram_quantile(0.95, sum by (le) (rate(fleetpilot_inference_latency_seconds_bucket[1m])))
```

## Observed validation

The final full suite passed **329 tests**, including seven live Kind cases. Prometheus v3.7.3 reported **four healthy scrape targets** for FleetPilot, the independent workload generator, Prometheus, and Alertmanager. Grafana v12.3.0 provisioned all four dashboards, and range-query checks returned finite data for **32 of 32 panels** in the captured interval.

| Query or drill | Observed result |
| --- | --- |
| Logical VRAM pressure | Peak usable VRAM occupancy was 96.67% during the captured pressure run. |
| Online congestion | Peak queue depth was 14, and the one-minute bucket-estimated P95 reached 4.86 seconds. |
| Synthetic worker fault | Three workloads moved to another simulated accelerator. |
| Dedicated Kind scheduling | Kubernetes advertised four virtual slots. Both monitored 25-second Jobs completed on attempt one, in 29.66 and 30.70 wall-clock seconds, and together consumed two slots. |

The first monitored Kind run exposed a reconciliation race. A successful Pod could precede the Job's `Complete` condition after the original Pending deadline had elapsed. The controller now gives that handoff its own bounded window and still requires the Job condition to commit a result. The repeated drill and a dedicated live regression exercised the corrected path. Chromium captured the rerun over 02:00:41–02:02:55 UTC on November 30, 2026. The monitoring database records successful Kind binding and slot accounting. The regression suite uses separate databases for Kind recovery timings. [Firing and resolution evidence](SLO_ALERTING.md)

## Measurement boundaries

- `fleetpilot_advanced_sim_*` and `fleetpilot_observe_sim_*` describe logical simulation. Temperature is modeled as 35 °C plus 40 °C times cumulative compute utilization, with a 10 °C slow-state offset. Power is 35 W plus 165 W times utilization. These are illustrative formulas.
- Online latency, queue delay and TTFT measure real wall time in FleetPilot's dispatcher and HTTP path. The Stage 6 workload uses a separately running synthetic mock model.
- `fleetpilot_observe_kube_*` is observed through the existing restricted Kubernetes API. Job containers use CPU-only work and request `fleetpilot.dev/virtual-gpu`. The dashboard shows a Kind recovery quantile when the monitored database contains a completed recovery.
- Metrics use fixed enums and operator-configured profiles and aliases. At most 12 tenant mappings are accepted, and all unmapped tenants share `other`. Request IDs, idempotency keys, prompts, output text, backend URLs and authentication tokens stay out of the metric payload. Use public aliases in configuration.
- In-process counters restart with the app. Simulated token work, failures, and retained Kubernetes observations are read from the local databases. Historical Stage 3 data predating Stage 6 has no prefill/decode work counters.

## Optional NVIDIA DCGM

The `nvidia-dcgm` scrape job discovers targets from `deploy/observability/dcgm/targets.yml`, which is empty by default. If a qualified operator later deploys a compatible exporter on supported hardware, add its private endpoint to that file under a `targets` list. DCGM remains a separate job and metric namespace. An allowlist accepts device utilization, framebuffer used/free, temperature, power, XID errors and double-bit ECC counters if the exporter and hardware expose them. The four simulator dashboards use FleetPilot series. Stage 6 installed no NVIDIA software or physical GPU exporter. [NVIDIA DCGM exporter metrics](https://docs.nvidia.com/datacenter/dcgm/latest/reference/dcgm-exporter-metrics.html)
