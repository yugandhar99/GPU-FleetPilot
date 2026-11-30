# Model placement and recovery

The advanced simulator has its own fleet resources and logical clock. The Stage 1 simulator and Stage 2 provider router retain their existing endpoints. All three use the same placement strategy names and ranking function. The Stage 3 engine uses the function with simulated token budgets, warm model state, predicted context demand, and illustrative GPU hourly rates.

```mermaid
flowchart TD
    A[Admitted job] --> B[Priority aging and weighted tenant service]
    B --> C[Probe compatible healthy accelerators]
    C --> D[Try contiguous allocations and projected KV growth]
    D --> E[Rank feasible candidates by configured policy]
    E --> F[Commit residency and job reservation]
    D --> G[Record why placement was deferred]
    F --> H[Load or reuse a model]
    H --> I[Prefill and decode at logical ticks]
```

Request admission rejects unknown models, work that could never fit by itself, and jobs above tenant or outstanding limits. Placement subsequently checks GPU compatibility, readiness, slot availability, estimated deadline, and extents. A warm model avoids loading time. Cost-aware placement ranks by predicted busy-time cost, latency-aware placement by predicted service time, and least-loaded by the fraction of active slots. Balanced placement also accounts for predicted memory pressure. First-fit uses stable GPU ID order.

A probe works on a private copy of the allocator. It can plan eviction of idle prefixes followed by least recently used idle models to make room for weights, buffers, activations, and initial KV pages. It leaves all active model and request allocations intact. Only the winning plan modifies residency. An explicit unload also requires an idle model. When projected KV growth exceeds available capacity, the scheduler defers the request or selects another GPU and records the evidence. The deadline estimate is approximate. The simulator determines SLO success from actual logical completion times.

## Operator controls

| Method and path | Behavior |
| --- | --- |
| `GET /advanced/placements` | Show simulated GPU health and loading or ready model residency |
| `POST /advanced/placements/{gpu_id}/{model}/unload` | Release an idle model and its retained prefixes |
| `POST /advanced/gpus/{gpu_id}/fault` | Apply `oom`, `down`, `slow`, `interrupt`, or `recover` at the current simulation time |
| `GET /advanced/decisions` | Read placement evidence, rejections, evictions, preemptions, completed responses, and failure events with `after` and `limit` |
| `GET /advanced/recommendations` | Inspect advisory actions tied to observed contention, fragmentation, or health |

A slowdown halves each phase's token budget, with fractional budget carried to the next tick. Faults that invalidate memory release resources and keep the logical count of already decoded tokens. A resumed job rebuilds its context before decoding its remaining output. Requeue attempts have bounded exponential cooldown and preserve the original deadline. If a process stops between requests, committed jobs resume from their last logical checkpoint when time advances again.

These recovery rules apply to the simulated worker. Stage 2 upstream HTTP inference has different semantics. It can retry known pre-send failures only. Interruption after possible acceptance leaves the provider quarantined and can still incur upstream work. Exactly-once upstream execution or billing requires a provider-side deduplication guarantee. [Stage 2 retry behavior](INFERENCE.md)
