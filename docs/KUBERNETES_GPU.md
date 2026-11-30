# Kubernetes virtual accelerators

Stage 4 adds an opt-in Kind lab alongside the existing simulator. The lab packages each inference request as a single Kubernetes Job running a synthetic CPU workload. Kubernetes schedules Pods and enforces integer slot requests. FleetPilot's Stage 3 simulator still owns VRAM, model residency, KV-cache, and continuous batching.

```mermaid
flowchart LR
    operator["Local operator"] --> api["FleetPilot API on 127.0.0.1"]
    api --> db["SQLite queue, results and decisions"]
    api --> controller["FleetPilot lab controller"]
    controller --> sim["Stage 3 simulation probes"]
    controller <--> db
    controller -->|restricted service account| server["Kind Kubernetes API"]
    subgraph lab["gpu-fleetpilot-lab"]
        server --> scheduler["Job controller and kube-scheduler"]
        scheduler --> worker1["Worker 1 · gpu-a · 2 virtual slots"]
        scheduler --> worker2["Worker 2 · gpu-b · 2 virtual slots"]
    end
```

| Capability | FleetPilot Kind lab | NVIDIA device plugin on equipped nodes |
| --- | --- | --- |
| Scheduler resource | `fleetpilot.dev/virtual-gpu` | Typically `nvidia.com/gpu` |
| Resource source | Lab admin patches Node status capacity. The kubelet reflects it in allocatable. | Plugin discovers supported hardware and reports device health to the kubelet. |
| Container access | CPU-only synthetic process with no device injection | Plugin allocation lets the container runtime expose compatible devices. |
| Memory behavior | Profile estimates, model placement, and KV-cache in the simulator | On-device memory and compute depend on the GPU, driver, runtime, and application. |

A slot is one Kubernetes scheduling unit. The profile name maps to a Stage 3 simulator GPU ID and its model compatibility. The default worker profiles have 8 GiB and 6 GiB of simulated VRAM, respectively. Both advertise two integer slots. A CUDA or GPU execution claim requires verified compatible hardware and a separate execution backend. [Kubernetes extended resources](https://kubernetes.io/docs/concepts/configuration/manage-resources-containers/#extended-resources) · [Kubernetes device plugins](https://kubernetes.io/docs/concepts/extend-kubernetes/compute-storage-net/device-plugins/)

## Deploy from the repository root

Use a local Docker engine with API 1.48 or newer, Kind v0.33.0, and a kubectl version compatible with Kubernetes 1.34. The lab uses one control plane and two workers to keep laptop resource usage down. The lab command pins the Kind node image and preloads BusyBox 1.37.0 from a single-platform image archive. This avoids missing image variants when Docker uses the containerd image store. Existing clusters and the default kubeconfig stay outside the workflow. [Kind quick start](https://kind.sigs.k8s.io/docs/user/quick-start/) · [Kind node image releases](https://github.com/kubernetes-sigs/kind/releases/tag/v0.33.0) · [Kind image loading guidance](https://kind.sigs.k8s.io/docs/user/known-issues/#unable-to-kind-load-docker-images)

```sh
python -m pip install -e '.[test,kubernetes]'
python -m fleetpilot.kube.lab create
FLEETPILOT_KUBE_CONFIG=artifacts/kind-lab/controller.kubeconfig \
FLEETPILOT_DB=artifacts/kind-stage4.sqlite \
uvicorn fleetpilot.api:app --host 127.0.0.1 --port 8000
```

Without `FLEETPILOT_KUBE_CONFIG`, FleetPilot runs its existing simulator and the Kubernetes routes return HTTP 503. The lab config directory is gitignored. If bootstrap reaches the point of recording cluster identity and a later step fails, `python -m fleetpilot.kube.lab configure` resumes configuration. `python -m fleetpilot.kube.lab token` renews the short-lived controller token. Restart the API after renewal. A recreated namespace has a new UID and needs a separate SQLite database.

```sh
curl -fsS http://127.0.0.1:8000/kubernetes/capacity
curl -fsS -X POST http://127.0.0.1:8000/kubernetes/workloads \
  -H 'Content-Type: application/json' \
  -d '{"key":"demo-1","tenant":"demo","model":"code-medium","priority":3,"prompt_tokens":64,"output_tokens":12,"seconds":5}'
kubectl --kubeconfig artifacts/kind-lab/admin.kubeconfig \
  --context kind-gpu-fleetpilot-lab -n fleetpilot-lab get jobs,pods -o wide
```

Repeat the same request body for the same workload ID. Changing the body for the same tenant and key returns HTTP 409. Read the status with `GET /kubernetes/workloads/{id}`. To cancel, use `DELETE /kubernetes/workloads/{id}?confirm=true`. Completed Jobs are cleaned up after their synthetic result has been recorded in SQLite, so use the API for historical results.

| Route under `/kubernetes` | Data |
| --- | --- |
| `GET /cluster` | Last observed node health, slot inventory, and Pending Pod count |
| `GET /capacity` | Allocatable, healthy, allocated, and free virtual slots, plus simulator profile definitions |
| `GET /workloads`, `GET /workloads/{id}` | Durable status, attempt, placement and result |
| `GET /decisions` | Placement, deferral, mismatch and retry events |
| `GET /pending` | Queued, reserved, Pending, and draining workloads |
| `GET /autoscaling` | Current replica recommendation and transition history |
| `GET /reconciliation` | Last reconciliation time and success or error status |

The existing `/metrics` endpoint exposes `fleetpilot_kube_*` metrics with lab mode enabled, including queue depth, actual Pending Pods, successful and mismatched placements, terminal failed workloads, observed virtual allocation, and scheduling latency count and sum. Scheduling latency is measured from FleetPilot reservation to Kubernetes' `PodScheduled` transition timestamp. That timestamp has API granularity and the measurement includes dispatch delay.

## Safety boundaries

The bootstrap command refuses to adopt an existing cluster of the same name. Operator commands require the saved Kind admin kubeconfig to match the named cluster and check namespace UIDs before modifying it. FleetPilot uses a restricted service-account token and embedded TLS trust. It requires loopback HTTPS, the dedicated context and namespace, and the expected namespace UID and lab label. The controller can list nodes, get the single namespace, list its Pods, and manage Jobs within that namespace. Node mutation, staging the workload image and fault injection use the separate admin kubeconfig. Neither kubeconfig is mounted into workloads.

The namespace enforces restricted Pod security and quotas for Jobs, Pods, CPU, memory, and virtual slots. Pods run with a dedicated service account and token automount disabled. Tenant fields scope idempotency and identify workloads. The local HTTP API assumes a trusted operator with access to localhost. Tenant labels do not enforce an authorization boundary.

```sh
python -m fleetpilot.kube.lab fault --worker gpu-fleetpilot-lab-worker \
  --fault fail --confirm gpu-fleetpilot-lab
python -m fleetpilot.kube.lab fault --worker gpu-fleetpilot-lab-worker \
  --fault recover --confirm gpu-fleetpilot-lab
python -m fleetpilot.kube.lab delete --confirm gpu-fleetpilot-lab
```

`cordon` and `uncordon` simulate unavailable node scheduling. `fail` and `recover` change the worker's virtual accelerator health label. Each action is scoped to the provisioned lab.

## Validation

```sh
python -m pytest -q --basetemp=artifacts/unit-tests
FLEETPILOT_RUN_KIND=gpu-fleetpilot-lab \
  python -m pytest -q tests/test_kind_integration.py --basetemp=artifacts/kind-tests
FLEETPILOT_RUN_KIND=gpu-fleetpilot-lab \
  python -m pytest -q --basetemp=artifacts/full-tests
python -m fleetpilot.kube.benchmark --kind
```

Run the live suite against an idle lab. Its opt-in allows it to create and clean up its test Jobs and briefly cordon or mark a lab worker failed. It checks actual scheduling and resource exhaustion, Pending-to-bound recovery, unauthorized Secret access, virtual resource names, multi-model placement, workload priority, controller restart, retry and replica bounds.

On November 29, 2026, all five live tests passed on `gpu-fleetpilot-lab` using Docker Desktop 4.99.0 (Engine 29.9.3), Kind v0.33.0, and Kubernetes and kubectl v1.34.11. The simulator-default suite passed 211 tests and skipped the five opt-in cases. The full suite with live tests enabled passed all 216 tests in 108 seconds.

| Live check | Observed result |
| --- | --- |
| Virtual scheduling and exhaustion | Both workers advertised two `fleetpilot.dev/virtual-gpu` slots each. Two one-slot Pods bound to the selected worker. The scheduler reported insufficient virtual slots for the third Pod, and that same Pending Pod bound after a slot was released. |
| Resource and permission boundaries | Workers advertised no `nvidia.com/gpu` capacity. The workload requested a virtual slot, and the controller service account received HTTP 403 when listing Secrets. |
| Priority and reconciliation | The higher-priority workload ran first under a one-Job limit. The restarted controller reused the same workload ID and committed result on attempt one. |
| Worker recovery | Both the accelerator health fault and the cordon caused the controller to drain and requeue the affected workload. After restoration, each workload completed on attempt two. |
| Workload autoscaling | The recommendation rose from one to four replicas in a four-slot pool. All six Jobs had recorded Kubernetes bindings and completed. |

The live workloads used CPU-only synthetic inference. [Autoscaling benchmark methodology](AUTOSCALING.md)
