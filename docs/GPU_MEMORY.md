# Simulated GPU memory

Stage 3 models four allocation classes on each synthetic accelerator. All sizes are in MiB. The free space includes fragmented extents, while reserved safety headroom is outside the allocator.

| Class | Owner | Lifetime |
| --- | --- | --- |
| Weights | Resident model | From loading until eviction, explicit unload, or GPU failure |
| Runtime buffers | Resident model | Same as weights |
| Activations | Active request | Until completion, cancellation, checkpoint, or failure |
| KV pages | Active request or retained prefix | Grow with context. Release on terminal paths except for selected reusable prefix pages on successful completion |

```mermaid
flowchart LR
    A[Configured VRAM] --> B[Reserved safety headroom]
    A --> C[Allocatable extents]
    C --> W[Weights and runtime]
    C --> R[Request activations]
    C --> K[Active and retained KV pages]
    C --> F[Free extents]
    F --> P[Available fixed-size pages]
```

**Accounting.** Allocated + available + reserved equals capacity. Fragmented memory is the free capacity outside the largest contiguous gap. A 16 MiB extent request fails when no individual gap is large enough, even if aggregate free space is larger. KV growth can use multiple gaps. The allocator tracks the number of whole pages each gap can hold.

**Model and request layout.** Weights, runtime buffers, and each request's activation allocation use first-fit contiguous extents. KV allocation has an all-or-nothing page operation. Static and continuous admission first check that the projected remainder for active contexts can fit after reclaiming idle state. The guard uses page availability across gaps, including the effect of newly allocated fixed extents. It uses the declared maximum output length, so short actual runs would leave potential capacity unused in a production analogue. Actual pages allocate incrementally, and projected pages carry no exclusive physical addresses.

**Prefix reuse.** Each prefix key includes the tenant, model, synthetic prefix label, and declared prefix length. Only complete pages from the reusable prefix are kept. An admitted cache hit transfers those pages to one request, bypassing the corresponding prefill work. Concurrent jobs never share live pages. The cache evicts least recently used idle prefixes first, and unloading a model clears its prefixes. Tests compare matching prefixes against different tenants, model names, labels, and prefix lengths. The simulator carries no real prompts or cache tensors. Tenant IDs here model namespaces. The local API relies on trusted callers to supply them.

**Recovery.** A SQLite transaction owns each simulation command, including its allocations, job state, clock, and audit events. A failed write leaves the previous committed checkpoint available. On reopen, the engine validates all extents and reconciles the declared owners against the model catalog, prefix records, and active job reservations. Inconsistent state fails startup. Injected OOM, down, and interrupt events requeue unfinished jobs with a cooldown and clear affected GPU memory. Queued and terminal requests own no VRAM. Retained model weights and idle prefixes are intentional allocations.

## Inspect memory and cache state

```sh
curl -fsS http://127.0.0.1:8000/advanced/memory
curl -fsS http://127.0.0.1:8000/advanced/kv-cache
curl -fsS http://127.0.0.1:8000/advanced/recommendations
```

Use `FLEETPILOT_ADVANCED_CONFIG` to supply a complete JSON configuration. Generate a starting config with the following command inside the project.

```sh
python -c 'from fleetpilot.advanced.schema import default_config; print(default_config().model_dump_json(indent=2))'
```

Configuration includes VRAM, headroom, page size, tokens per model page, weights, runtime buffers, activation memory, model compatibility, scheduler budgets, queue quotas, and tenant weights. Use a fresh database for a different config. The persisted allocation ledger is tied to the config under which it was created. See the benchmark and measured memory-safety results in [Continuous batching](CONTINUOUS_BATCHING.md).
