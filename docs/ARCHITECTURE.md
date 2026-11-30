# FleetPilot architecture

```mermaid
flowchart LR
    Client[Local client] --> API[FastAPI control plane]
    API --> Routing[HTTP inference dispatcher]
    Routing --> Mock[Local mock providers]
    API --> Engine[Placement and batching engine]
    Engine --> Ledger[Modeled VRAM and paged KV cache]
    API --> Recovery[Recovery worker]
    API --> Controller[Kind controller]
    Controller --> Kube[Kubernetes API]
    Kube --> Jobs[CPU Jobs requesting virtual accelerator slots]
    Routing --> Data[(SQLite)]
    Engine --> Data
    Controller --> Data
    Recovery --> Data
    Prometheus -->|scrape| API
    Grafana -->|query| Prometheus
    Prometheus --> Alertmanager
    Alertmanager --> Bridge[Local notification receipts]
```

The simulator checks model compatibility, deadlines, and memory before reserving weights, activations, and KV pages. Continuous batches admit new work between token steps after capacity frees up. Prefix reuse follows tenant ownership. The HTTP routing path has its own deadlines and dispatch policy. It benchmarks network requests against mock providers with synthetic delays.

The lab controller uses model placement and virtual slot availability to admit Jobs, then reconciles Job, Pod, and node observations through the Kubernetes API. Scale recommendations adjust concurrent Jobs within the same four-slot pool. Recovery fences stale attempts and SQLite preserves accepted requests and committed results across process restarts. See [scheduling](GPU_SCHEDULING.md), [batching](CONTINUOUS_BATCHING.md), and [recovery](FAILURE_RECOVERY.md).

```mermaid
flowchart LR
    Source[Source and hash locks] --> Docker[Docker build targets]
    Docker --> Compose[Local Compose stack]
    Docker --> Helm[Helm release]
    Helm --> AppNS[Kind application namespace and PVC]
    Terraform --> TFNS[Separate Kind namespace and scoped identity]
    Source --> Checks[GitHub regression and security workflows]
    Checks --> Gate{Security gate}
    Gate -->|pass| Artifacts[Workflow release candidate artifacts]
```

The API deployment owns one SQLite volume and Helm uses a single replica with Recreate. Terraform manages lab namespace controls independently of the Helm application. See [DevSecOps](DEVSECOPS.md) and the [current security review](SECURITY_REVIEW.md) for verified deployment scope.

## Stage 1 simulator

## Control plane

FastAPI validates input and sends commands to the simulator. The simulator also has a Python interface used by the benchmark and tests. Each SQLite mutation begins with `BEGIN IMMEDIATE` before reading the clock or GPU and job state. It commits state changes, decision records, and audit events together. SQLite serializes competing writers, including separate simulator instances using the same file. A failure rolls back the entire command. Prometheus reads a consistent database snapshot.

The catalog defines capacities, supported workload types, batch slots, speed multipliers, and nominal hourly rates. All profiles expose `synthetic: true`. Configure the fleet and quotas with the `create_app` factory or pass a custom profile catalog to `Simulator`. A database records its initial configuration and requires matching settings when reopened so allocations retain their original meaning.

## Job lifecycle

1. Admission checks that a configured accelerator supports the workload and has room for its weights and scratch memory. It rejects an SLO below the fastest feasible warm runtime and enforces the outstanding-job quota.
2. Dispatch considers priorities 3 through 0. Within a priority, the least recently served tenant goes first, with FIFO order inside a tenant. The default per-tenant limits are 64 outstanding and four running jobs. Within a batch, selection favors tenants with fewer jobs already in that batch.
3. Each placement requires a healthy, idle accelerator and a projected finish by the job's deadline. The simulator can evict idle resident weights in least-recently-used order to fit the lead job. Compatible followers of the same model and priority are added only if the entire batch still fits VRAM, slot, quota, and deadline constraints.
4. The simulator reserves weights and scratch before loading. A cold batch loads its weights and then runs inference. Batch runtime is based on the largest request, with an incremental overhead per follower. Completion releases scratch and slots. Resident model weights remain cached until evicted or cleared by a failure.
5. A GPU failure charges elapsed work to the interrupted jobs, clears VRAM, and atomically requeues each unfinished job with its original deadline. A recovered GPU has a cold cache. A queued job expires at its deadline.

The logical clock moves only through scheduling calls. At each visited time the simulator processes completions, expires queued jobs, then dispatches. Calls visit the next scheduled completion, deadline, or requested target. Loading phases are derived from the stored readiness timestamp. For benchmark health changes and arrivals, the runner advances to the timestamp, applies health changes, submits arrivals, and dispatches again.

## Placement policies

| Policy | Selection among eligible GPUs |
| --- | --- |
| First-fit | First GPU in stable ID order |
| Least-loaded | Lowest resident fraction of VRAM, then the most batch slots |
| Cost-aware | Lowest estimated solo attempt cost, then shortest runtime |
| Latency-aware | Shortest estimated solo attempt runtime, then lowest cost |
| Balanced | Lowest weighted sum of runtime over remaining SLO (50%), solo cost over $0.001 (30%), and projected VRAM fraction (20%) |

GPU ID breaks remaining ties. Placement audits include candidate estimates and exclusion reasons for the lead job and batch timing, reservation, and estimated cost for each allocated job. A deferred job can be evaluated again at a later scheduling step. Per-GPU queue depth counts compatible pending work and can overlap across GPUs. Free batch slots represent unused capacity within the current reservation. Use `accepting_new_batch` to identify GPUs open for dispatch.

## Benchmark definitions

- **Placement rate** is the share of all submissions placed at least once.
- **SLO attainment** is the share of all submissions completed by their original deadline. Hard SLO gating makes expirations visible as unattained SLOs.
- **Queue wait** counts all queued intervals, including those after failure, for completed jobs. The 95th percentile uses nearest rank.
- **Busy utilization** is total accelerator milliseconds occupied by loading or inference divided by fleet size times the shared horizon. Downtime is included in the denominator.
- **Compute slot utilization** is the mean across GPUs of inference slot-milliseconds divided by each GPU's slot capacity times the shared horizon.
- **Simulated cost** multiplies each GPU's elapsed busy time by its illustrative hourly rate. Interrupted work is included and shared equally among the jobs in the interrupted batch.

Stage 1 uses one active batch per GPU, strict priority across classes, simplified timing and billing, and a local SQLite database. Long high-priority bursts can starve lower-priority work. Tenant quotas use submitted IDs and the local API has no authentication. State and audit history grow with usage. All reported times and utilization are simulation outcomes.
