# GPU FleetPilot 

**Intelligent GPU Inference, Scheduling & Cost Optimization Platform**

The publication branch presents a reconstructed feature-level history built from the original Stage 1–8 snapshots. The commit dates record the reconstruction. The original development chronology is preserved separately. [Publication notes](docs/PUBLICATION.md#source-and-history-review)

GPU FleetPilot explores how an inference platform can meet request deadlines when tenants share limited accelerator memory and capacity. It makes placement, queuing, recovery, and cost decisions observable so operators can compare policies before using physical hardware.

| Layer | What the project demonstrates |
| --- | --- |
| GPU scheduling | Deadline checks, tenant fairness, capacity-aware placement, model residency, and idle weight eviction |
| Memory and batching | Modeled VRAM allocations, tenant-scoped paged KV cache, prefix reuse, and static versus per-token continuous batching |
| Inference | FastAPI routing, streaming, idempotency, deadlines, and reproducible local mock HTTP load |
| Kubernetes | A dedicated Kind controller binds CPU Jobs to virtual accelerator slots and adjusts concurrency under queue pressure |
| Recovery | Expiring leases, fenced checkpoints, compatible-capacity retries, and durable results in SQLite |
| Operations | Prometheus metrics, Grafana dashboards, illustrative FinOps, and deployment via Docker, Compose, Helm, Terraform, and GitHub workflow definitions |

### Run the local demo

```sh
docker compose up -d --build --wait
curl -fsS http://127.0.0.1:19481/ready
```

Browse the [local API docs](http://127.0.0.1:19481/docs) and [local Grafana dashboards](http://127.0.0.1:19400/dashboards). The [DevSecOps guide](docs/DEVSECOPS.md) covers the dedicated Kubernetes lab. The [Python setup](#run-locally) uses a local SQLite database without Docker.

### Evidence and limits

- [Architecture](docs/ARCHITECTURE.md), [reproducible benchmarks](docs/PERFORMANCE.md), and [security findings](docs/SECURITY_REVIEW.md).
- [Fleet health](docs/screenshots/gpu-fleet-health.png), [inference](docs/screenshots/inference-performance.png), [reliability](docs/screenshots/gpu-reliability.png), and [FinOps](docs/screenshots/gpu-finops.png) are saved Grafana captures from the Stage 6 lab. [Screenshot capture procedure](docs/OBSERVABILITY.md).
- The CPU-based simulator models GPU execution, VRAM, KV cache, and costs. The mock HTTP benchmark measures local routing against synthetic responses. A real Kind cluster schedules CPU Jobs that request virtual accelerator slots. Physical NVIDIA GPU execution, real-model serving performance, and actual GPU costs are outside the validation scope.
- The proposed v1.0.0 GitHub source milestone is pending approval. The local demo uses loopback endpoints, and container publication remains blocked by 19 HIGH monitoring-image findings. [Draft release notes](docs/RELEASE_v1.0.0.md) · [Publication status](docs/PUBLICATION.md)

![Grafana Fleet Health dashboard captured in the local observability lab](docs/screenshots/gpu-fleet-health.png)

The original FleetPilot code is available under the [MIT license](LICENSE). Third-party software and assets retain their own terms. [Third-party notices](docs/THIRD_PARTY_NOTICES.md)

Stage 1 is a deterministic control-plane simulator for comparing inference placement policies under load and GPU failures. Its L4, A100, H100, and Edge-S profiles use illustrative values. All timings, utilization figures, and costs are synthetic. The simulator runs on a CPU and requires no model weights, device passthrough, or cloud account.

## Stage 7 DevSecOps and delivery

Stage 7 adds local container builds, a Compose observability stack, a Helm chart for the dedicated Kind lab, scoped Terraform resources, and CI verification. [Deployment commands, validation results, and open security findings](docs/DEVSECOPS.md)

## Stage 6 GPU observability, SLOs and FinOps

An opt-in localhost stack provisions Prometheus, Grafana and Alertmanager with four dashboards. An independent workload driver exercises modeled VRAM, real dispatcher timing and the dedicated Kind virtual slot scheduler. FinOps reports use illustrative rates and logical time.

- [Observability setup, dashboard captures and validation](docs/OBSERVABILITY.md)
- [GPU FinOps assumptions and estimates](docs/GPU_FINOPS.md)
- [SLO definitions, alert rules and notification evidence](docs/SLO_ALERTING.md)

## Stage 5 GPU reliability and chaos engineering

The opt-in reliability worker simulates accelerator faults, fences expired workers, and retries against compatible capacity with fresh VRAM and KV allocations. Online inference uses persistent breakers and retains uncertain backend executions for manual review. The dedicated Kind lab can classify live Job, Pod, and node evidence and reschedule failed virtual accelerator workloads.

- [GPU reliability setup, API and metrics](docs/GPU_RELIABILITY.md)
- [Chaos commands and measured results](docs/CHAOS_ENGINEERING.md)
- [Failure recovery protocol and limits](docs/FAILURE_RECOVERY.md)

## Stage 4 Kubernetes virtual accelerator lab

The optional `gpu-fleetpilot-lab` Kind cluster runs CPU-only synthetic inference Jobs with real Kubernetes scheduling and integer `fleetpilot.dev/virtual-gpu` requests. FleetPilot uses Stage 3 placement recommendations to admit Jobs, reconciles their lifecycle into SQLite, and scales concurrent workloads within the lab's virtual slot capacity. Simulator mode remains the default.

- [Kind setup, API, security, and validation](docs/KUBERNETES_GPU.md)
- [GPU-aware placement, priority, and recovery](docs/GPU_SCHEDULING.md)
- [Autoscaling policy and fixed-versus-autoscaled benchmark](docs/AUTOSCALING.md)

## Stage 3 advanced GPU simulation

The `/advanced` API adds a VRAM ledger, model residency, tenant-scoped paged KV caching, token-level batching, priority aging, checkpointing, and simulated failure recovery. It uses a separate logical clock and fleet so existing routes preserve their behavior. The simulator reports synthetic GPU measurements and requires no actual accelerator.

- [GPU memory and KV accounting](docs/GPU_MEMORY.md)
- [Continuous batching, API walkthrough, and measured comparisons](docs/CONTINUOUS_BATCHING.md)
- [Model placement, eviction, and recovery](docs/MODEL_PLACEMENT.md)

## Stage 2 local inference

FleetPilot can send chat requests to a localhost llama.cpp server through its OpenAI-compatible API. A standalone mock HTTP server provides synthetic responses for testing. vLLM uses the same local HTTP contract and is optional. The default configuration uses the deterministic Stage 1 simulator.

The inference API adds model discovery, streaming, queued jobs with cancellation, per-tenant scheduling with aging, durable idempotency keys, and Prometheus metrics. Stage 1 keeps its logical clock, GPU simulation endpoints, and benchmark. [Inference setup, API examples, and measured HTTP results](docs/INFERENCE.md)

## Run locally

Use Python 3.11 or later.

```sh
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m uvicorn fleetpilot.api:app --host 127.0.0.1 --port 8000
```

Open `http://127.0.0.1:8000/docs` for interactive API documentation. SQLite defaults to `fleetpilot.sqlite` in the current directory. Set `FLEETPILOT_DB` to use another local database file.

```sh
curl -s http://127.0.0.1:8000/gpus
curl -s http://127.0.0.1:8000/jobs -H 'Content-Type: application/json' \
  -d '{"tenant":"demo","model":"text-7b","priority":2,"units":1,"slo_ms":2000}'
curl -s http://127.0.0.1:8000/schedule -H 'Content-Type: application/json' \
  -d '{"strategy":"balanced","advance_ms":1000}'
curl -s http://127.0.0.1:8000/jobs
curl -s 'http://127.0.0.1:8000/decisions?limit=20'
```

| Method and path | Operation |
| --- | --- |
| `GET /health` | Report simulator time and healthy GPU count |
| `GET /gpus` | Inspect capacity, reservations, residency, phase, health, queue depth, and cost |
| `GET /models` | List synthetic text, code, embedding, and vision workloads |
| `GET /jobs` | Read persisted job statuses, attempts, queue waits, and costs |
| `POST /jobs` | Submit a job and persist its admission result |
| `POST /schedule` | Dispatch eligible jobs and optionally advance the logical clock |
| `POST /gpus/{gpu_id}/health` | Fail or recover a GPU with `{"healthy": false}` or `{"healthy": true}` |
| `GET /decisions`, `GET /events` | Inspect scheduling evidence and audit events with `after` and `limit` |
| `GET /metrics` | Scrape snapshot-based Prometheus metrics |

`POST /jobs` returns HTTP 201 for the persisted job record, including a policy rejection with its reason. Invalid bodies return HTTP 422. Submissions queue at the current logical time. Schedule with `advance_ms: 0` to dispatch immediately without moving the clock. GPU failure and recovery take effect at the current time. Call the scheduler again to place eligible queued or requeued work.

## Validate and benchmark

```sh
python -m pytest
python -m fleetpilot.benchmark --seed 42
```

The benchmark writes `artifacts/benchmark.json` with all arrivals and health changes, input hashes, and separately measured results for each strategy. Each strategy starts from a fresh database and uses the same workload, failures, and horizon for a given scenario.

See [Architecture](docs/ARCHITECTURE.md) for placement rules, persistence, and metric definitions.

## Stage 1 seed 42 simulation results

The light, burst, and failure scenarios submitted 48, 180, and 132 jobs respectively. The failure scenario injected two GPU outages with recovery and interrupted two job attempts under each policy. In this run, every job placed at least once ultimately completed within its SLO, so placement rate and SLO attainment matched.

| Scenario | Strategy | Placed and within SLO | Mean queue wait (ms) | Busy utilization | Simulated cost |
| --- | --- | ---: | ---: | ---: | ---: |
| light | first-fit | 46/48 (95.8%) | 0.0 | 14.7% | $0.00485 |
| light | least-loaded | 46/48 (95.8%) | 2.8 | 11.8% | $0.00550 |
| light | cost-aware | 46/48 (95.8%) | 0.0 | 18.1% | $0.00413 |
| light | latency-aware | 46/48 (95.8%) | 2.0 | 8.3% | $0.00542 |
| light | balanced | 46/48 (95.8%) | 1.9 | 9.0% | $0.00527 |
| burst | first-fit | 115/180 (63.9%) | 637.0 | 71.6% | $0.01109 |
| burst | least-loaded | 116/180 (64.4%) | 585.5 | 70.1% | $0.01084 |
| burst | cost-aware | 117/180 (65.0%) | 619.2 | 71.2% | $0.01096 |
| burst | latency-aware | 116/180 (64.4%) | 585.5 | 70.1% | $0.01084 |
| burst | balanced | 116/180 (64.4%) | 585.5 | 70.1% | $0.01084 |
| failure | first-fit | 115/132 (87.1%) | 163.7 | 59.9% | $0.01306 |
| failure | least-loaded | 113/132 (85.6%) | 152.7 | 59.1% | $0.01289 |
| failure | cost-aware | 115/132 (87.1%) | 156.8 | 60.4% | $0.01290 |
| failure | latency-aware | 113/132 (85.6%) | 152.2 | 58.6% | $0.01289 |
| failure | balanced | 113/132 (85.6%) | 152.2 | 58.5% | $0.01290 |

Cost-aware placement had the lowest light-scenario cost and met one more SLO than balanced placement during the burst. In the failure scenario, first-fit and cost-aware met two more SLOs than the other policies. These comparisons describe the seed 42 synthetic inputs and the chosen simulator parameters.
