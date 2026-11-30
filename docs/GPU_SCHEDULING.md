# GPU-aware placement in the Kind lab

```mermaid
flowchart TD
    request["Tenant request and idempotency key"] --> sqlite["Persist queued workload"]
    sqlite --> priority["Priority and aging order"]
    priority --> probes["Stage 3 probes against profiles with free slots"]
    probes -->|capacity or probe deferral| sqlite
    probes -->|eligible nodes| attempt["Persist deterministic attempt name"]
    attempt --> job["Create one Kubernetes Job"]
    job --> pod["Kubernetes binds Pod to an eligible node"]
    pod --> observe["Reconcile actual node, Pod conditions and Job outcome"]
    observe -->|complete| commit["Commit one synthetic result"]
    observe -->|failed or stranded| drain["Foreground deletion and wait for Pod removal"]
    drain -->|retry available| sqlite
```

The controller reuses the Stage 3 probe to check compatibility, health, residency, model eviction, projected KV growth, and the simulated request deadline. It ranks healthy, schedulable workers with observed free virtual slots. The probe reads simulator state without making VRAM reservations for Kind workloads. The API's `deadline_ms` is a Stage 3 feasibility input. Kubernetes Jobs have a separate 180-second active deadline and a configurable unbound/startup timeout.

Node labels select the virtual pool and healthy accelerators. Required node affinity restricts placement to eligible workers. Preferred affinity favors the highest-ranked worker. The actual placement is read from Pod spec and audited with the recommendation, mismatch, and out-of-candidate status. For example, the default `code-medium` model is restricted to the `gpu-a` profile, while `text-small` and `vision-small` can use either. Both compatible profile and live capacity must be present.

Each Job requests and limits one virtual slot, and requests CPU and memory. Four non-preempting PriorityClasses mirror workload priorities 0–3. The controller first admits higher-priority workloads, and each 30 seconds spent in the local queue adds one rank up to priority 3. Kubernetes schedules from real Node allocatable resources. A temporarily stale inventory, another Pod, or unrelated scheduler constraints can keep a submitted Pod Pending. FleetPilot records the scheduler's message and eventually retires the attempt when the timeout expires.

The controller counts bound Pods in the dedicated namespace and makes local reservations for its unbound attempts. This is advisory capacity accounting for the single lab namespace. Kubernetes also accounts for Pods outside that namespace and can refuse a binding. The lab uses independent one-Pod Jobs with no external side effects.

## Restart and recovery

An SQLite transaction records the intent before API submission. Every attempt uses a deterministic name under a persistent controller identity. A dropped create response can be reconciled through the Job list or a verified name conflict. Reconciliation tracks the Kubernetes UID and uses UID preconditions for deletion.

Job conditions drive completion and failure. A failed Job, a missing previously observed Job, a timed-out Pending workload, or a workload on a newly unavailable worker enters draining. FleetPilot waits for the old Job and its labelled dependents to disappear before requeueing. A truly stranded Pod can delay recovery until the kubelet or Kubernetes garbage collection resolves it. No force deletion is used. Cancellation follows the same foreground deletion path, with a terminal cancelled state. Each completed request commits one SQLite result. Kubernetes Jobs and retry attempts can execute a synthetic operation more than once, so an external inference backend with side effects would need its own idempotency contract. [Kubernetes Job lifecycle](https://kubernetes.io/docs/concepts/workloads/controllers/job/)
