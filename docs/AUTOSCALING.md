# Queue-driven workload autoscaling

FleetPilot controls the number of concurrent one-Pod Jobs it admits to the Kind lab. The replica recommendation bounds new admissions as queued requests accumulate. The pool has four virtual slots across two workers. Scaling is limited to workload concurrency inside the existing lab.

The target is queued plus active demand, bounded by the configured minimum, maximum, and usable virtual capacity. The minimum is an admission floor when slots are available. At idle it launches zero Jobs. Consecutive high-demand samples and a cooldown are required to expand. The controller waits through the stabilization window before reducing concurrency due to low demand and keeps enough room for active Jobs when capacity permits. A capacity loss clamps the target immediately. The autoscaler itself does not interrupt running workloads. A separate recovery path handles workloads that become stranded.

Configure the policy with `FLEETPILOT_KUBE_POLICY` when starting the API in lab mode.

```sh
export FLEETPILOT_KUBE_POLICY='{"minimum":1,"maximum":4,"cooldown":3,"stabilization":10,"upscale_samples":2,"poll_seconds":1}'
```

Set `minimum` and `maximum` to the same value for a fixed policy. The SQLite store persists the last recommendation and its hysteresis across restarts. Use `GET /kubernetes/autoscaling` for desired and effective replicas, capacity, demand, reasons, and transition history. Replica counts refer to admission of Jobs. The policy does not provision nodes, GPUs or cloud capacity.

## Fixed versus autoscaled burst

```sh
python -m fleetpilot.kube.benchmark
python -m fleetpilot.kube.benchmark --kind
```

The observed **synthetic logical-clock** benchmark used 12 simultaneous arrivals, four slots, a five-second service duration per job, one-second policy samples, and assumed immediate binding. The fixed policy admitted one concurrent job. The autoscaled policy admitted between one and four.

| Measurement | Fixed | Autoscaled |
| --- | ---: | ---: |
| Jobs completed | 12 | 12 |
| Peak replicas | 1 | 4 |
| Burst makespan | 60 s | 18 s |
| p95 queue wait | 55 s | 13 s |
| p95 completion latency | 60 s | 18 s |
| Queue depth integrated over time | 330 job-seconds | 87 job-seconds |

The live benchmark uses the same request count and five-second CPU-only workload with Kubernetes Pods. It reports p95 reservation-to-binding time, queue wait, and time to observed completion, plus burst duration, observed binding count, queue area, and peak replicas. The logical-clock benchmark assumes zero binding delay.

In the six-Job live autoscaling test on November 29, 2026, the recommendation rose from one to four replicas and returned to one. Kubernetes bound four Jobs to `gpu-fleetpilot-lab-worker` and two to `gpu-fleetpilot-lab-worker2`. All six completed. This test used a zero-second cooldown and two consecutive high-demand samples. [Kind lab validation](KUBERNETES_GPU.md)
