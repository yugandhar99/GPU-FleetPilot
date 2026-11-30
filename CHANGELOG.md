# Changelog

## v1.0.0 (proposed source-only milestone)

This GitHub source milestone is pending final approval. The Python package remains at `0.3.0`, Helm `appVersion` at `0.3.0`, and the Helm chart at `0.7.0`.

- Added CPU-based GPU scheduling simulation with compatibility-aware placement, modeled VRAM, model residency, tenant-scoped paged KV cache, and token-level continuous batching.
- Added local inference routing with streaming, deadlines, cancellation, durable idempotency, and a reproducible mock HTTP benchmark.
- Added a dedicated Kind lab for real Kubernetes scheduling of CPU Jobs against virtual accelerator slots, with reconciliation, bounded autoscaling, and recovery.
- Added Prometheus metrics, Alertmanager rules, Grafana dashboards, and illustrative FinOps for utilization, capacity reuse, and failure costs.
- Documented benchmarks, screenshots, licensing, third-party notices, and release limitations. Physical NVIDIA GPU execution and real-model serving performance are outside the validated scope.
- Verified hosted CI and CodeQL on main at `0f09bac`. The full security gate remains enabled and blocks container publication on 19 HIGH monitoring-image occurrences.

[Draft release notes](docs/RELEASE_v1.0.0.md) · [Publication checklist](docs/PUBLICATION.md)

## Prior local milestones

- Stage 8 added security remediation, reproducible performance evidence, and source publication documentation.
- Stage 7 added nonroot Docker runtime targets, delivery Compose, Helm, Terraform, and CI and security workflows.
- Stage 6 added local metrics, dashboards, alert tests, and illustrative FinOps.
- Stages 4–5 added Kind virtual accelerator workloads, autoscaling, Kubernetes reconciliation, and synthetic fault recovery.
- Stages 1–3 added the scheduler simulator, local HTTP inference routing, modeled VRAM and KV cache, and continuous batching.
