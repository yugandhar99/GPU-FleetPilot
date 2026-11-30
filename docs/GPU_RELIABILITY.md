# GPU fault tolerance and self-healing inference

Stage 5 adds an opt-in synthetic recovery worker, backend circuit breakers, and enhanced Kubernetes failure observation. Simulation remains the default. Configure each local mode independently.

```mermaid
flowchart LR
    operator["Local operator"] --> api["FastAPI"]
    api --> workers["Synthetic recovery worker"]
    workers --> leases["SQLite leases, checkpoints, allocations, audit"]
    workers --> memory["Simulated accelerator VRAM and KV pages"]
    api --> inference["Existing inference dispatcher"]
    inference --> history["SQLite result history, breaker state, manual review"]
    inference --> providers["Compatible local inference backends"]
    api --> kube["Dedicated Kind controller"]
    kube --> ledger["SQLite Job reservations and reconciliation"]
    kube --> kind["Kubernetes virtual slot scheduler"]
```

## Enable locally

```sh
python -m pip install -e '.[test,kubernetes]'
FLEETPILOT_RECOVERY_POLICY='{"failures":2,"successes":2,"cooldown":2.0,"lease":3.0,"retry_delay":0.25,"retries":2,"poll":0.2}' \
FLEETPILOT_DB=artifacts/stage5-local.sqlite \
uvicorn fleetpilot.api:app --host 127.0.0.1 --port 8000
```

The recovery policy enables the synthetic worker and the online inference breaker. `poll` controls the synthetic check and checkpoint cadence, with an upper bound of half the lease period. The online dispatcher uses its existing backend discovery probe interval, 0.5 seconds by default. The breaker counts failed discovery or execution signals and persists transitions. An unavailable breaker admits traffic after its cooldown and enough successful discovery probes. An attempt whose outcome is unknown additionally invokes the existing persistent backend quarantine. Clearing that quarantine is a separate operator action.

Use `FLEETPILOT_KUBE_CONFIG=artifacts/kind-lab/controller.kubeconfig` and `FLEETPILOT_KUBE_POLICY='{"recovery":true,"retry_delay":0.5}'` to enable the restricted Stage 5 Kubernetes reconciliation policy on the existing dedicated lab. [Kind setup and RBAC](KUBERNETES_GPU.md)

## Accelerator health

| State | Synthetic admission and recovery behavior |
| --- | --- |
| Healthy | Accept compatible work with sufficient VRAM and slots. |
| Degraded | Allow work, prefer healthy compatible capacity, and slow progress for thermal signals. |
| Unavailable | Block placement. Device reset, hardware unavailable and worker crash signals enter this state immediately. Other eligible signals use the failure threshold. |
| Recovering | Wait for consecutive successful synthetic probes after cooldown. A renewed failure reopens the outage. |
| Quarantined | Memory corruption signals fence active work and require explicit operator acknowledgment before recovery checks resume. |

OOM, reset, corruption, thermal throttling, hardware unavailability, worker crash, and model-loading failures are **synthetic signals**. Health transitions represent simulated conditions. Kubernetes evidence comes from an actual Kubernetes API and scheduler running CPU-only Jobs that request `fleetpilot.dev/virtual-gpu`.

## HTTP and observability

| Operation | Endpoint |
| --- | --- |
| Accelerator states and simulated memory categories | `GET /reliability/accelerators` |
| Submit or inspect synthetic work | `POST /reliability/workloads`, `GET /reliability/workloads/{id}` |
| Inject a synthetic signal or acknowledge an accelerator quarantine | `POST /reliability/accelerators/{name}/fault`, `POST /reliability/accelerators/{name}/recover?confirm=true` |
| Read audit evidence | `GET /reliability/failures?after=0&limit=100` |
| Reconcile expired synthetic leases or the configured Kind controller | `POST /reliability/reconciliation?target=synthetic` or `target=kubernetes` |
| Inspect incident summaries and dead letters | `GET /reliability/incidents` |
| Close review of an uncertain inference | `POST /reliability/incidents/{id}/review` |
| Prometheus metrics | `GET /metrics`, series prefixed with `fleetpilot_recovery_` |

Incident summaries report recovery duration, completed and failed workloads, admitted and offered SLO attainment, queue waiting, retry attempts, discarded work, offered tenant fairness, and estimated synthetic costs. Audit rows retain timestamps, attempt generations, failure evidence, decisions, and known residual risks. The Kubernetes and synthetic event lists each have their own event IDs.

[Recovery protocol and limitations](FAILURE_RECOVERY.md) · [Fault injection and measured results](CHAOS_ENGINEERING.md)
