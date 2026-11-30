# Continuous batching

Each accelerator has a configurable scheduling interval, prefill-token budget, decode-token budget, and maximum batch slots. A tick admits eligible work, then spends a separate budget for each phase. Decode selects at most one new token per request in that tick. Prefill shares remaining prefill compute across eligible requests. Long prompts may consume several ticks, and KV pages grow before their tokens are processed. Decode starts on the tick after context prefill completes.

```mermaid
stateDiagram-v2
    [*] --> Queued
    Queued --> Loading: cold placement
    Queued --> Prefill: warm placement
    Queued --> Decode: full cached context
    Loading --> Prefill: model ready
    Loading --> Decode: retained context ready
    Prefill --> Decode: context ready
    Decode --> Completed: output budget reached
    Prefill --> Queued: checkpoint or GPU failure
    Decode --> Queued: checkpoint or GPU failure
    Queued --> Terminal: cancellation or deadline
    Loading --> Terminal: cancellation, deadline, or retry exhaustion
    Prefill --> Terminal: cancellation, deadline, or retry exhaustion
    Decode --> Terminal: cancellation, deadline, or retry exhaustion
```

**Continuous mode** fills eligible slots on each tick while existing requests decode. **Static mode** starts a closed cohort on an idle GPU and waits for the whole cohort to drain before admitting another. Both use the same page allocator, growth guard, and prefix cache. The **Stage 2-style baselines** use whole-request slots, Stage 2's priority aging and tenant rotation, fixed per-slot prefill shares, and the shared balanced or first-fit ranking policy. They run on the same logical clock and physical allocation model with prefix reuse, projected KV admission, and preemption disabled. These baselines emulate Stage 2 scheduling. Stage 2's separate localhost HTTP benchmark measures a different system.

**Fairness.** Weighted fair queueing charges tenants for admissions and token service, divided by configured weight. Lower normalized accumulated service wins within effective priority. Priority increases with wait time. At four aging intervals, a request enters a FIFO age lane ahead of fresh traffic. In continuous mode, an aged or deadline-urgent request can checkpoint a lower-priority active job when releasing it creates a feasible placement. Preemption has a per-GPU cooldown and shares the job's bounded requeue budget. Compatibility, deadlines, and available accelerators still determine whether a job can be served. The fairness index reports equality of per-tenant SLO attainment and is independent of assigned weights.

## Run the API

Start the regular FleetPilot API on localhost and submit a token-count-only workload.

```sh
python -m uvicorn fleetpilot.api:app --host 127.0.0.1 --port 8000
curl -fsS http://127.0.0.1:8000/advanced/jobs -H 'Content-Type: application/json' \
  -d '{"tenant":"gold","model":"text-small","prompt_tokens":192,"output_tokens":20,"priority":1,"deadline_ms":900,"prefix":"demo","prefix_tokens":96}'
curl -fsS http://127.0.0.1:8000/advanced/batches/advance -H 'Content-Type: application/json' \
  -d '{"advance_ms":500}'
curl -fsS http://127.0.0.1:8000/advanced/batches
curl -fsS http://127.0.0.1:8000/advanced/jobs/adv-000000001
curl -fsS http://127.0.0.1:8000/metrics
```

Use the returned job ID when the database already contains work. Cancel a live job with `POST /advanced/jobs/{job_id}/cancel`. The `fleetpilot_advanced_sim_` metric prefix identifies simulated allocation pressure, fragments, cache behavior, model load time, batch size, queue wait, throughput, and terminal failures. Advanced ticks are independent of requests to Stage 1's scheduling endpoint.

## Reproduce the benchmark

```sh
python -m fleetpilot.advanced.benchmark --seed 42
```

The JSON report includes seven arrival and fault traces, input hashes, per-tenant results, and every measurement. Each configuration starts in a fresh SQLite database and sees the same inputs and horizon. At a timestamp shared by an external event and a tick, the tick runs first. The 100-client burst means 100 arrivals at logical time zero.

**Definitions.** Throughput counts completed output tokens per logical second over the shared horizon. P50/P95/P99 use nearest-rank latency for completed jobs. Read those percentiles alongside SLO attainment across all submitted jobs. TTFT and inter-token latency include queueing to first output and gaps between generated tokens respectively, including any interruption. Compute utilization averages prefill and decode fractions of configured capacity over all ticks and GPUs. Cost charges simulated busy GPU time, including model loading, at the configured hourly rate. Cache hit rate is successful transfers divided by admitted lookups for a named prefix. Jain's fairness index uses per-tenant SLO attainment.

## Seed 42 results

All 28 runs passed allocation safety checks. No peak crossed usable capacity, and every run drained its request-activation allocations and live KV pages. The memory-pressure trace reached all 6,720 usable MiB on GPU A. Idle model weights and cached prefix pages were allowed to remain resident at the common horizon.

| Scenario | Policy | Tokens/s | P50 / P95 / P99 (ms) | Compute | KV hits | SLO | Fairness | Estimated USD |
| --- | --- | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| light | static | 101.6 | 170 / 300 / 310 | 4.9% | 72.0% | 100.0% | 1.000 | 0.001263 |
| light | continuous | 101.6 | 160 / 250 / 280 | 5.0% | 64.0% | 100.0% | 1.000 | 0.000565 |
| light | Stage 2 balanced | 101.6 | 190 / 310 / 330 | 5.1% | — | 100.0% | 1.000 | 0.000616 |
| light | Stage 2 first-fit | 101.6 | 190 / 310 / 330 | 5.1% | — | 100.0% | 1.000 | 0.000616 |
| burst-100 | static | 533.2 | 1380 / 2750 / 2800 | 25.1% | 41.4% | 70.0% | 0.996 | 0.001322 |
| burst-100 | continuous | 625.1 | 1160 / 2050 / 2320 | 30.9% | 50.0% | 81.0% | 0.991 | 0.001205 |
| burst-100 | Stage 2 balanced | 620.7 | 1260 / 2170 / 2450 | 29.9% | — | 81.0% | 0.998 | 0.001262 |
| burst-100 | Stage 2 first-fit | 643.6 | 1290 / 2180 / 2460 | 30.4% | — | 82.0% | 0.997 | 0.001268 |
| long-context | static | 164.1 | 1160 / 1800 / 1860 | 23.2% | 34.6% | 76.3% | 0.986 | 0.001465 |
| long-context | continuous | 212.1 | 670 / 1300 / 1340 | 26.3% | 35.7% | 94.7% | 0.992 | 0.001134 |
| long-context | Stage 2 balanced | 104.0 | 1200 / 2100 / 2100 | 26.2% | — | 47.4% | 0.883 | 0.001371 |
| long-context | Stage 2 first-fit | 118.1 | 1230 / 1920 / 1960 | 26.6% | — | 55.3% | 0.949 | 0.001503 |
| model-contention | static | 312.2 | 810 / 1210 / 1270 | 17.7% | 11.6% | 94.8% | 0.990 | 0.001341 |
| model-contention | continuous | 318.3 | 330 / 1460 / 1720 | 18.9% | 24.4% | 96.6% | 0.999 | 0.001011 |
| model-contention | Stage 2 balanced | 272.6 | 480 / 1240 / 1490 | 18.3% | — | 82.8% | 0.983 | 0.001200 |
| model-contention | Stage 2 first-fit | 259.6 | 420 / 1130 / 1370 | 17.2% | — | 81.0% | 0.971 | 0.001198 |
| memory-pressure | static | 138.9 | 1890 / 2930 / 2970 | 12.7% | 22.2% | 45.5% | 0.980 | 0.001839 |
| memory-pressure | continuous | 142.5 | 1760 / 2950 / 3160 | 12.6% | 27.8% | 45.5% | 0.943 | 0.001824 |
| memory-pressure | Stage 2 balanced | 24.5 | 2340 / 3080 / 3080 | 14.3% | — | 6.8% | 0.450 | 0.001400 |
| memory-pressure | Stage 2 first-fit | 24.5 | 2340 / 3080 / 3080 | 14.3% | — | 6.8% | 0.450 | 0.001400 |
| mixed-priority | static | 411.6 | 820 / 1400 / 1550 | 20.3% | 33.3% | 91.9% | 0.996 | 0.001548 |
| mixed-priority | continuous | 442.5 | 330 / 690 / 920 | 21.9% | 40.7% | 100.0% | 1.000 | 0.001193 |
| mixed-priority | Stage 2 balanced | 442.5 | 450 / 790 / 900 | 22.6% | — | 100.0% | 1.000 | 0.001258 |
| mixed-priority | Stage 2 first-fit | 430.5 | 480 / 810 / 1000 | 21.9% | — | 97.3% | 0.999 | 0.001190 |
| failure-recovery | static | 260.8 | 1120 / 1530 / 1660 | 14.4% | 14.3% | 82.1% | 0.991 | 0.001228 |
| failure-recovery | continuous | 281.3 | 880 / 1330 / 1580 | 15.8% | 13.2% | 89.3% | 0.992 | 0.001081 |
| failure-recovery | Stage 2 balanced | 270.6 | 910 / 1370 / 1620 | 15.3% | — | 85.7% | 0.997 | 0.001047 |
| failure-recovery | Stage 2 first-fit | 239.7 | 780 / 1520 / 1620 | 14.8% | — | 78.6% | 0.996 | 0.000878 |

Continuous batching increased completed-token throughput relative to static by 17.2% on the burst and 29.3% on long context. Stage 2-style first-fit led the burst in throughput at 643.6 tokens/s and met one additional SLO compared with continuous. Continuous improved median latency under model contention from 810 to 330 ms while P95 rose from 1,210 to 1,460 ms. Under memory pressure, both advanced modes completed 20 of 44 jobs. The continuous policy's P99 rose from 2,970 to 3,160 ms and fairness fell from 0.980 to 0.943. Both Stage 2-style variants completed 3 of 44 under the same pressure and hit 118 failed KV growth attempts per replay. The advanced modes had no KV growth failures in that trace.

The fixed budgets approximate inference and omit tensor-level effects, physical allocator behavior, communication, and GPU kernels. Model loading can overlap within the simulator and costs are illustrative. Emulated Stage 2 policies use the same synthetic workloads and memory layout. No benchmark result estimates live model throughput or physical GPU memory savings. The API is single-host, assumes trusted localhost clients, stores an expanding audit history, and advances by explicit clock commands.
