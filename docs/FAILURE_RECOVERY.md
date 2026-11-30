# Failure recovery protocol

```mermaid
stateDiagram-v2
    [*] --> Queued
    Queued --> Leased: compatible capacity and admission
    Leased --> Leased: fenced heartbeat or ordered checkpoint
    Leased --> Completed: current lease commits result
    Leased --> Backoff: retryable synthetic failure or expired lease
    Backoff --> Queued: retry delay expires
    Leased --> DeadLetter: attempt budget or deadline exhausted
    Queued --> DeadLetter: queue deadline elapsed
```

## Synthetic workloads

A tenant and key identify the request. Reusing a key with a changed request returns a conflict. SQLite serializes lease claims and increments the attempt generation. Heartbeats and checkpoint updates require the current worker, current generation, and an unexpired lease and workload deadline. A checkpoint can be repeated while the lease remains active. Skipping a checkpoint returns a conflict. Completion and resource release share one transaction.

The scheduler uses deadline urgency, aged priority, weighted tenant service, and deadline and arrival tie-breaks. It prefers alternative compatible capacity after failure. A claim reserves model weights and runtime memory, activation memory, and KV pages together. A failed allocation commits no partial reservations. Healthy attempts on a GPU may share weights. The last owner releases residency. A disruptive signal clears affected allocations. A new attempt allocates fresh extents and rebuilds state from the request. Durable checkpoints track completed logical steps and support fencing and lost-work accounting. A retry replays synthetic work from step zero once its prior KV state is discarded.

The worker can restart during backoff using the persisted queue. After an abrupt restart, previously active leases expire before replacement claims can commit. Failed attempts retry with exponential backoff within the deadline and maximum attempt count. Exhausted work enters the synthetic dead-letter list.

## External inference

A local upstream may have processed an inference even if its response never arrived. Only a backend error explicitly known safe to retry, with zero output and no ambiguity, is eligible for automatic retry. The dispatcher can then select another compatible backend. Timeout, partial output, and uncertain dispatcher restart outcomes are held with their original idempotency record and quarantined backend. A manual review records evidence and closes the review without replay or fabricated output.

```sh
curl -fsS -X POST http://127.0.0.1:8000/reliability/incidents/WORKLOAD_ID/review \
  -H 'Content-Type: application/json' \
  -d '{"confirm":true,"evidence":"Provider logs were inconclusive. Close without replay."}'
```

Inspect the original workload and its evidence through `GET /inference/jobs/{id}`. Acknowledging a workload review and clearing a backend quarantine are independent operations.

## Kubernetes

The controller recognizes Job failure, failed containers, CrashLoopBackOff, Pending and unschedulable Pods, node readiness, and unavailable virtual accelerator capacity. Failed attempts drain by their recorded Job UID. Reconciliation waits for old Pods to clear before admitting a replacement. Deterministic attempt names make create retries idempotent. The SQLite reservation and Kubernetes Job UID identify the sole result allowed to commit. When compatible capacity is available, the replacement excludes the previously failed node. The controller keeps Stage 4 admission, namespace identity, RBAC, UID preconditions, and virtual resource accounting.

The isolated failure test uses a one-shot CPU container exit. It restarts the controller after reserving and dispatching attempt one. The new controller reopens the same SQLite database, drains that attempt, and confirms that a replacement Job binds to the other worker. Temporary Pod states can disappear between polls. CrashLoopBackOff and actual node NotReady are covered with classifier fixtures, since the live Jobs use `restartPolicy: Never` and the live worker unavailability drill uses cordon.

## Operational limits

- The synthetic recovery queue stores a complete local snapshot in SQLite and retains audit rows. This design targets a small lab on local disk. It has no distributed lease service, retention policy, physical GPU telemetry, or persistent tensor/KV checkpoint format.
- Lease deadlines use host wall time. Clock jumps and database unavailability affect recovery timing. An expired lease fences a synthetic commit; upstream inference can continue independently after transport loss.
- Kind capacity is virtual, and its accounting covers the dedicated workload namespace. Scheduler polling and image startup contribute to the observed latency. The experiment provides no physical device recovery or production availability data.
- The HTTP API assumes a trusted local operator and should bind to loopback. Tenant fields identify workloads and influence scheduling. They do not provide authorization.
