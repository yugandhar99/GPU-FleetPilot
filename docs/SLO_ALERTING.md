# Local SLOs and alerting

The online request SLO is **99%** successful terminal requests within the smaller of the client deadline and the operator SLO time, which defaults to **250 ms**. Failed, expired and interrupted outcomes miss the SLO. Explicit cancellation and admission rejection are excluded from this denominator and have their own outcome series. Tenant-level SLOs use only configured public aliases. Stage 3 FinOps reports separate logical deadline attainment.

The alert rules use accelerated windows for a reproducible lab. A sustained breach uses an eight-second hold except the event-window alerts, which fire on the next evaluation. Percentiles are estimated from Prometheus histogram buckets.

| Alert | Lab condition |
| --- | --- |
| `InferenceFailures` | More than 5% terminal errors over one minute with at least five terminal samples |
| `InferenceHighP95` | Rolling P95 above 250 ms with at least five latency samples |
| `VirtualGPUMemoryPressure` | Allocated VRAM above 80% of usable capacity |
| `KVCacheAllocationFailure` | At least one new simulated allocation failure in one minute |
| `VirtualAcceleratorUnhealthy` | Any configured simulator slots on a nonhealthy accelerator |
| `KubernetesJobStalled` | The dedicated controller observed reserved or Pending work exceeding the configured age, 10 seconds by default |
| `RecoveryWorkerFailures` | A worker crash or lease expiry signal entered the one-minute window |
| `RepeatedFailover` | At least two synthetic cross-accelerator retries in one minute |
| `ExcessiveInferenceRetries` | More than 20 admitted retries per 100 terminal requests over one minute |
| `SimulatedCostBudgetExceeded` | The estimated cumulative logical capacity footprint exceeds the configured budget |

Use `online_slo_ms` to change the application SLO evaluator. To choose a corresponding alert threshold, update the Prometheus expression and dashboard threshold in the provisioned files as well. The eight-second hold and short windows target local validation and should be calibrated for sustained workloads.

Alertmanager groups notifications by alert name and severity, deduplicates stable fingerprints, waits four seconds before initial delivery, and uses an eight-second group interval and one-hour repeat interval. It sends both firing and resolution to the local webhook. The receiver retains up to 200 receipts in memory and exposes selected alert metadata at the localhost notifications endpoint. Receipt history lasts until the bridge restarts.

```sh
docker compose -f deploy/observability/compose.yaml exec -T prometheus \
  promtool check config /etc/prometheus/prometheus.yml
docker compose -f deploy/observability/compose.yaml exec -T alertmanager \
  amtool check-config /etc/alertmanager/alertmanager.yml
docker compose -f deploy/observability/compose.yaml run --rm --no-deps \
  -v "$PWD/deploy/observability:/rules:ro" --entrypoint /bin/promtool \
  prometheus test rules /rules/alerts.test.yml
curl -fsS http://127.0.0.1:19394/notifications
```

The rule fixtures cover pending and firing memory pressure, its resolution, idle request-volume guards, error and retry ratios, stalled Jobs, unhealthy capacity, worker failures, repeated failover, and budget comparisons with real scrape labels.

## Observed notification delivery

Prometheus validated 10 alerting rules and two recording rules. The rule fixtures and Alertmanager configuration check passed. The localhost webhook received both firing and resolved statuses for each fingerprint below during the controlled drill.

| Observed alert | Fingerprint in both notifications |
| --- | --- |
| `VirtualGPUMemoryPressure` | `8dc14522bba9925b` |
| `KVCacheAllocationFailure` | `ab71a3a8bc28425b` |
| `RecoveryWorkerFailures` | `5f21d33fdad42832` |
| `RepeatedFailover` | `6c5a20f20ebd951c` |
| `InferenceHighP95` | `b6f19e9da4b4da18` |
| `InferenceFailures` | `0af601d38e365e4f` |

The pressure alert began at 01:46:57 UTC and cleared at 01:47:13 UTC on November 30, 2026. Local delivery followed at approximately 01:47:02 and 01:47:18. The short-lived synthetic worker failure was reflected in the event-window alert. The stalled Job, retry-rate and budget thresholds were exercised with Prometheus fixtures. The drill used a local receiver, with no external notification integration.

[Local stack and drill commands](OBSERVABILITY.md) · [Illustrative accounting model](GPU_FINOPS.md)
