# GPU FleetPilot v1.0.0 release notes draft

GPU FleetPilot is a CPU-runnable portfolio project for studying GPU inference scheduling under memory, latency, and cost constraints. It includes compatible model placement, tenant-scoped paged KV caching, continuous batching, idempotent request handling, and recovery across worker or controller restarts. It also runs CPU Jobs against virtual accelerator slots in a dedicated Kind lab and monitors the control plane with Prometheus and Grafana. [Architecture](ARCHITECTURE.md)

## Local validation

- 348 tests passed, including seven live Kind tests.
- In a synthetic burst of 100 jobs, continuous batching completed 81 jobs with a 2,050 ms logical P95. Static batching completed 70 with a 2,750 ms logical P95.
- In the real Kind orchestration benchmark, both policies completed all 12 CPU Jobs. Autoscaling reduced the makespan from 112.40 to 32.16 seconds.
- The mock HTTP test reached 40.85 completions per second at 50 concurrent balanced requests. That policy saturated at 100 clients. [Results and reproduction commands](PERFORMANCE.md)

## Release status

The source demonstration is local. There is no v1.0.0 tag or published release. Container publication remains blocked by HIGH findings in the application, bridge, and monitoring images. Hosted Actions, CodeQL, and production delivery are unverified. Physical GPU and real-model benchmarks are outside the validation. [Security findings](SECURITY_REVIEW.md) · [Publication steps](PUBLICATION.md)
