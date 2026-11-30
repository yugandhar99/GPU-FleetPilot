# GPU FleetPilot v1.0.0 release notes draft

GPU FleetPilot is a CPU-runnable lab for studying GPU inference scheduling under memory, latency, reliability, and cost constraints. The proposed v1.0.0 GitHub release contains source only and is pending final approval. The Python package remains at `0.3.0`, the Helm `appVersion` at `0.3.0`, and the Helm chart at `0.7.0`. [Architecture](ARCHITECTURE.md) · [Publication checklist](PUBLICATION.md)

## Highlights

- **GPU scheduling and model placement.** Compare policies that account for accelerator compatibility, model residency, priority, deadlines, tenant quotas, and modeled VRAM.
- **KV cache and batching.** The advanced simulator tracks tenant-scoped paged KV cache, prefix reuse, and token-level continuous batching with memory-aware admission.
- **Inference routing.** FastAPI routes to local OpenAI-compatible HTTP backends and supports streaming, deadlines, cancellation, and durable idempotency keys. The documented HTTP benchmarks use a mock backend.
- **Kubernetes orchestration and recovery.** A dedicated Kind controller reconciles real Jobs and Pods, retries failed CPU workloads on compatible virtual accelerator slots, and scales concurrency within the existing slot pool. The simulator exercises worker fencing and retry. Persistent inference circuit breakers track backend failures, and uncertain outcomes are retained for operator review.
- **Observability and cost optimization.** Prometheus metrics, Alertmanager rules, and Grafana dashboards cover fleet health, inference latency, SLOs, and recovery. FinOps views use illustrative rates to compare model placement, capacity reuse, batching, and retry costs.

## Benchmarks and validation

| Workload | Documented local result |
| --- | --- |
| Synthetic GPU scheduling | In a 100-job burst, continuous batching completed 81 jobs at a logical P95 of 2,050 ms. Static batching completed 70 at 2,750 ms. Under memory pressure, both modes completed 20 of 44 jobs. |
| Mock HTTP inference | Balanced routing reached 40.85 completions per wall-clock second with 50 concurrent clients, completing 49 of 50 requests. At 100 clients it completed 20 of 100. |
| Live Kind orchestration | Both policies completed 12 of 12 CPU Jobs. Autoscaling within the existing virtual slot pool reduced makespan from 112.40 to 32.16 seconds. |

GPU scheduling, memory use, token execution, and costs are modeled. The HTTP benchmark uses synthetic backend responses with measured wall-clock timing. The Kind tests exercise a real Kubernetes control plane with CPU containers requesting virtual accelerator slots. Physical NVIDIA GPU execution, real-model serving performance, actual GPU costs, and production deployment are outside the validation scope. The local API assumes a trusted operator, runs on loopback in the demo, and uses a single SQLite writer. [Benchmark methods and reproduction](PERFORMANCE.md) · [Kind lab](KUBERNETES_GPU.md) · [Deployment assumptions](DEVSECOPS.md)

On main at `0f09bac`, all seven hosted verification jobs passed, including the Python suites, logical regression benchmark, Docker smoke, Helm and Terraform checks, and live Kind integration and Helm rollout. CodeQL completed with zero results, warnings, or errors. The local Alpine runtime validation separately recorded 351 passing tests, including seven live Kind tests. [Hosted verification](https://github.com/yugandhar99/GPU-FleetPilot/actions/runs/46479152852) · [CodeQL](https://github.com/yugandhar99/GPU-FleetPilot/actions/runs/46479152805) · [Local validation](SECURITY_REVIEW.md#alpine-runtime-candidate)

The saved Grafana captures show local lab telemetry. [Fleet health](screenshots/gpu-fleet-health.png) · [Inference performance](screenshots/inference-performance.png) · [Reliability](screenshots/gpu-reliability.png) · [FinOps](screenshots/gpu-finops.png)

## Security and distribution

The hosted security workflow on `0f09bac` passed source credential scanning and Python dependency audits. The full-stack gate failed on **19 HIGH monitoring-image occurrences across seven CVEs**. The FleetPilot API and notification bridge each had zero HIGH findings, and all five scanned images had zero CRITICAL findings.

| Monitoring image | HIGH occurrences | Scanner findings |
| --- | ---: | --- |
| Prometheus `3.16.0` | 2 | `CVE-2026-78661` ×2 in `golang.org/x/net` |
| Alertmanager `0.35.1` | 2 | `CVE-2026-78661` ×2 in `golang.org/x/net` |
| Grafana `13.3.2` | 15 | `CVE-2026-78661` ×8 in `golang.org/x/net`. `CVE-2026-78669` ×2, one in `golang.org/x/net` and one in the Go standard library. `CVE-2026-111943`, `CVE-2026-78667`, and `CVE-2026-97031` ×1 each in the Go standard library. `CVE-2026-21728` and `CVE-2026-28377` ×1 each in embedded Tempo. |

The security gate remains enabled and container publication is blocked. The proposed GitHub release uses GitHub-generated source ZIP and tar.gz archives with zero uploaded assets. The original project code is MIT-licensed. Third-party materials retain their applicable terms. [Hosted security reports](https://github.com/yugandhar99/GPU-FleetPilot/actions/runs/46479152880/artifacts/15406487750) · [Security review](SECURITY_REVIEW.md#monitoring-high-findings) · [MIT license](../LICENSE) · [Third-party notices](THIRD_PARTY_NOTICES.md)
