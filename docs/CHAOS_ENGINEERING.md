# Controlled chaos experiments

The synthetic benchmark repeats 18 arrivals across gold, silver, and bronze with a three-second deadline, 0.25-second logical ticks, and a 12-workload outstanding limit. Each experiment changes the fault while keeping the workload and policy fixed. Its online comparison submits six identical deterministic scripted requests through the real dispatcher. These measurements are synthetic.

```sh
python -m fleetpilot.reliability.benchmark > artifacts/stage5-benchmark.json
```

| Synthetic scenario | Completed / failed / rejected | Mean / P95 recovery (s) | Mean queue (s) | Offered SLO | Attempts per started job | Tenant fairness | Simulated operating / failed-attempt USD |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Healthy | 18 / 0 / 0 | — | 0.25 | 100.0% | 1.00 | 1.000 | 0.002438 / 0 |
| GPU memory exhaustion | 15 / 0 / 3 | 1.00 / 1.00 | 0.35 | 83.3% | 1.20 | 1.000 | 0.003292 / 0.000135 |
| Worker crash and lease expiry | 15 / 0 / 3 | 1.00 / 1.00 | 0.20 | 83.3% | 1.20 | 1.000 | 0.003073 / 0.000542 |
| Queue saturation | 12 / 0 / 6 | — | 1.25 | 66.7% | 1.00 | 1.000 | 0.001625 / 0 |
| Repeated model-loading failure | 14 / 1 / 3 | 1.42 / 2.25 | 0.40 | 77.8% | 1.40 | 0.990 | 0.003038 / 0.000267 |
| Controller restart during recovery | 15 / 0 / 3 | 1.00 / 1.00 | 0.35 | 83.3% | 1.20 | 1.000 | 0.003292 / 0.000135 |

Recovery duration runs from first observed failure to a successful result. P95 uses the nearest rank over successful recoveries. Queue wait accumulates over attempts and is averaged over terminal admitted workloads. Offered SLO includes rejected requests. Tenant fairness is Jain's index over per-tenant offered SLO ratios. High fairness can coexist with low attainment when tenants are equally affected. The costs sum occupied time at each simulated accelerator's configured hourly rate per workload. Concurrent workloads each accrue cost, and the estimate excludes idle time, power, and real billing. OOM, worker crash, model-load failure, and controller restart discarded 3, 3, 5, and 3 logical steps, respectively.

The scripted backend completed all six requests in the healthy run. Under timeout it completed one, held one uncertain outcome for review, and rejected four subsequent requests. Two provider calls were made and zero were replayed. The simulated timeout tests policy under response ambiguity. It does not measure provider execution duration.

## Inject a synthetic fault

Start the local opt-in API from [GPU reliability setup](GPU_RELIABILITY.md). Issue the command while an isolated synthetic workload is active on the selected profile.

```sh
curl -fsS -X POST http://127.0.0.1:8000/reliability/workloads \
  -H 'Content-Type: application/json' \
  -d '{"tenant":"gold","key":"chaos-oom-1","model":"text-small","prompt_tokens":32,"output_tokens":8,"steps":20,"deadline_ms":15000}'
curl -fsS -X POST http://127.0.0.1:8000/reliability/accelerators/gpu-a/fault \
  -H 'Content-Type: application/json' -d '{"confirm":true,"signal":"oom"}'
curl -fsS http://127.0.0.1:8000/reliability/failures
curl -fsS http://127.0.0.1:8000/reliability/incidents
```

Repeat with `device_reset`, `memory_corruption`, `thermal_throttling`, `hardware_unavailable`, `worker_crash`, or `model_load_failure` to exercise different health transitions. A corruption quarantine can be acknowledged with `POST /reliability/accelerators/gpu-a/recover?confirm=true`. Use the deterministic benchmark to reproduce queue saturation, a worker that stops heartbeating, repeated loading failures, and restart during recovery.

## Real Kubernetes validation

Use the existing `gpu-fleetpilot-lab` cluster and an idle dedicated namespace. The suite provisions test-owned Jobs, briefly cordons or changes a dedicated worker's simulated accelerator label for unavailability drills, and restores that worker in cleanup. The Stage 5 Pod-exit case only modifies the manifest for its own first attempt. Keep the lab cluster, separate clusters, and Docker volumes in place.

```sh
export PATH="$PWD/artifacts/bin:$PATH"
FLEETPILOT_RUN_KIND=gpu-fleetpilot-lab \
  python -m pytest -q tests/test_kind_integration.py --basetemp=artifacts/kind-stage5
FLEETPILOT_RUN_KIND=gpu-fleetpilot-lab \
  python -m pytest -q --basetemp=artifacts/full-stage5
```

The full suite passed all 278 tests, including six live cases on Kind Kubernetes v1.34.11. The default suite passed 272 tests with six live cases skipped. The live suite also verified priority and restart, label fault and recovery, cordon and uncordon, capacity exhaustion, and autoscaling.

| Paired live Job run | Submission to committed result | Attempts | Final binding |
| --- | ---: | ---: | --- |
| Healthy four-second workload | 7.92 s | 1 | `gpu-fleetpilot-lab-worker` |
| Same workload with first Pod exit 42 and controller restart | 13.83 s | 2 | `gpu-fleetpilot-lab-worker2` |

The controller measured 12.10 seconds from observing exit 42 to committing the replacement result, including polling, cleanup, scheduling, and the four-second workload. A separate run measured 10.69 seconds. The two observations give an 11.39-second mean and a 12.10-second nearest-rank P95 for this lab drill. Both workers returned to two free virtual slots. Two observations can describe these runs, with little evidence about tail latency under sustained load.
