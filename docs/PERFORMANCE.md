# Stage 8 performance and resilience

These runs used a local Linux x86-64 workspace, Python 3.12.16, Docker Desktop, and the existing `gpu-fleetpilot-lab`. Each table describes one run on this host. The workloads cover mock HTTP, logical simulation, and real Kubernetes orchestration of CPU Jobs. Results vary with host load. No physical accelerator, real-model tokens, or billed GPU service was used.

## Reproduce

From the repository root, with the [dedicated Kind lab configured](KUBERNETES_GPU.md) and checksum-verified tools on `PATH`:

```sh
python -m pip install --only-binary=:all: --require-hashes -r requirements-ci.lock
mkdir -p artifacts/stage8
python -m fleetpilot.inference.loadtest --seed 42 --output artifacts/stage8/http.json
python -m fleetpilot.advanced.benchmark --seed 42 --output artifacts/stage8/batching.json
python -m fleetpilot.reliability.benchmark --artifacts artifacts/stage8 > artifacts/stage8/reliability.log
python -c 'from fleetpilot.kube.lab import verify; verify()'
FLEETPILOT_RUN_KIND=gpu-fleetpilot-lab python -m pytest -q \
  --basetemp=artifacts/stage8/tests --junitxml=artifacts/stage8/full.xml
python -m fleetpilot.kube.benchmark --kind --count 12 > artifacts/stage8/kind-benchmark.json
```

Run the live tests, burst benchmark, and Helm lifecycle sequentially because they share the virtual slot pool. The seven live tests exercise exhaustion, model placement and priority, restart and idempotency, injected failure and cordon, and autoscaling. The commands use the existing project benchmark entry points. JSON reports, test databases, and JUnit XML remain under ignored `artifacts/`. [Stage 7 deployment verification commands](DEVSECOPS.md)

## Mock HTTP wall-clock results

Each strategy received the same seeded requests per concurrency level. The driver opens up to one connection per client and starts the requests together. Five tenants submit 8–24 requested tokens with 1–4 second server deadlines. Rates below count completed responses over elapsed wall time. Percentiles cover all client response times, including failures and expirations. SLO attainment uses server request deadlines and Jain fairness uses each tenant's SLO rate. Cost applies illustrative backend rates to measured attempt times.

| Concurrent clients | Policy | Completed | Completions/s | P50 / P95 / P99 (ms) | SLO | Fairness | Est. cost (USD) |
| ---: | --- | ---: | ---: | --- | ---: | ---: | ---: |
| 20 | Balanced | 20/20 | 31.26 | 573 / 614 / 632 | 100% | 1.000 | 0.000831 |
| 50 | Balanced | 49/50 | 40.85 | 923 / 1152 / 1194 | 98% | 0.998 | 0.002259 |
| 100 | Balanced | 20/100 | 3.56 | 3067 / 5396 / 5454 | 20% | 0.889 | 0.005352 |
| 100 | Cost-aware | 89/100 | 44.34 | 1483 / 1947 / 1968 | 89% | 0.998 | 0.004427 |

At 100 concurrent requests, 80 balanced requests expired. The cost-aware policy handled that burst better in this run. Policy trials run in a fixed order on the same host. Repeated and randomized trials would be needed for a stable ranking. The report contains all five strategies.

## Synthetic GPU logical-clock results

Static and continuous batching used the balanced policy, identical seeded input and the same logical horizon per scenario. Throughput is completed output tokens per logical second. Latencies cover completed jobs. SLO uses all submitted jobs. Costs are illustrative modeled GPU time.

| Scenario | Mode | Completed | Tokens/s | P50 / P95 / P99 (ms) | SLO | Fairness | Est. cost (USD) |
| --- | --- | ---: | ---: | --- | ---: | ---: | ---: |
| Burst 100 | Static | 70/100 | 533.24 | 1380 / 2750 / 2800 | 70% | 0.996 | 0.001322 |
| Burst 100 | Continuous | 81/100 | 625.14 | 1160 / 2050 / 2320 | 81% | 0.991 | 0.001205 |
| Long context | Static | 29/38 | 164.12 | 1160 / 1800 / 1860 | 76.3% | 0.986 | 0.001465 |
| Long context | Continuous | 36/38 | 212.15 | 670 / 1300 / 1340 | 94.7% | 0.992 | 0.001134 |
| Memory pressure | Static | 20/44 | 138.94 | 1890 / 2930 / 2970 | 45.5% | 0.980 | 0.001839 |
| Memory pressure | Continuous | 20/44 | 142.55 | 1760 / 2950 / 3160 | 45.5% | 0.943 | 0.001824 |

Under memory pressure, both modes expired 24 of 44 jobs with peak allocations of 6,720 and 4,216 MiB on the two modeled accelerators. Admission controls held KV allocation failures to zero in that scenario. The failure-recovery replay triggered one KV allocation failure in each mode and still passed memory invariants. Allocator tests also forced page exhaustion and checked atomic rejection. No memory-pressure trial exceeded configured headroom. [Allocator and batching design](GPU_MEMORY.md)

## Queue saturation, failover, and idempotency

The synthetic saturation run completed 12 of 18 offered jobs and rejected six, with 66.7% offered-load SLO attainment and Jain fairness of 1.000. Its estimated cost was $0.001625. The synthetic worker crash trial recovered three jobs with P95 recovery of 1.00 logical second and completed 15 of 18 offered jobs. Docker's forcibly restarted recovery process committed its synthetic job on attempt two after 7.50 measured seconds of recovery, using the same SQLite volume.

The live Kind failure test recreated the controller against the same SQLite file after submitting the first attempt. Kubernetes then reported the failed Pod and the controller rescheduled the workload to the second worker. The four-second CPU Job finished on attempt two in 13.48 wall seconds from submission, versus 9.80 seconds for its healthy control. The controller recorded 10.85 seconds from incident detection to recovered completion. Those values come from the `kube_jobs.data` fields `created_at`, `finished_at`, and `recovery_seconds` in the test's `stage5-restart.sqlite`. The restart replay returned the original workload ID and one committed result. Compose also replayed an identical inference response after restart using the same tenant and idempotency key.

## Real Kind orchestration with CPU Jobs

Twelve five-second CPU jobs were offered to one tenant under each policy, using the same four virtual slots. Latency is submission to completed state. P50 and P99 use nearest rank over the benchmark's kept `kube_jobs` SQLite records under `artifacts/kind-benchmark/`. With 12 samples, P95 and P99 both select the slowest job. All 24 Jobs reported binding. The benchmark's rounded and clipped reservation-to-binding timestamp was zero at P95 in both arms. It cannot resolve sub-second binding latency. The burst has no tenant fairness comparison, service-level deadline, or operating cost model.

| Policy | Completed / peak concurrency | Makespan (s) | Jobs/s | P50 / P95 / P99 completion (s) | P95 queue (s) |
| --- | --- | ---: | ---: | --- | ---: |
| Fixed | 12/12 · 1 | 112.40 | 0.107 | 56.94 / 112.27 / 112.27 | 102.76 |
| Autoscaled | 12/12 · 4 | 32.16 | 0.373 | 21.24 / 31.98 / 31.98 | 22.29 |

These results measure the controller, Kubernetes scheduling, and CPU Job lifecycle. Autoscaling changed concurrency within the existing pool. It did not provision new nodes.
