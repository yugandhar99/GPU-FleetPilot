"""Opt-in live validation. The lab must be bootstrapped and idle."""

import os
from time import monotonic, sleep
from uuid import uuid4

import pytest

from fleetpilot.advanced.engine import Engine
from fleetpilot.kube.benchmark import live_trial
from fleetpilot.kube.client import Kubernetes, job_manifest
from fleetpilot.kube.controller import Controller, TERMINAL
from fleetpilot.kube.lab import CONTROLLER, WORKERS, fault
from fleetpilot.kube.schema import ATTEMPT, CLUSTER, NAMESPACE, OWNER, RESOURCE, Policy, Workload

pytestmark = pytest.mark.skipif(os.environ.get("FLEETPILOT_RUN_KIND") != CLUSTER,
                                reason="requires explicit opt-in to the dedicated local Kind lab")
WORKER = next(iter(WORKERS))


def wait_for(sample, timeout=80):
    until = monotonic() + timeout
    while monotonic() < until:
        result = sample()
        if result:
            return result
        sleep(0.5)
    pytest.fail("timed out waiting for dedicated Kind workload state")


@pytest.fixture
def client():
    connection = Kubernetes(CONTROLLER)
    try:
        yield connection
    finally:
        connection.close()


def workload(key, *, model="text-small", priority=1, seconds=2):
    return Workload(tenant="kind-validation", key=key, model=model, priority=priority,
                    prompt_tokens=16, output_tokens=4, seconds=seconds)


def cleanup(controller, client):
    for job in controller.workloads():
        if job["status"] not in TERMINAL:
            controller.cancel(job["id"])

    def clean():
        controller.reconcile()
        _, jobs, pods = client.snapshot(controller.owner)
        return not jobs and not any(pod["metadata"].get("labels", {}).get(OWNER) == controller.owner for pod in pods)

    wait_for(clean)


def test_virtual_resources_schedule_and_exhaust_for_real(client):
    from kubernetes.client.exceptions import ApiException

    owner = uuid4().hex
    names = [f"fp-{owner[:8]}-probe-{index}" for index in range(3)]
    try:
        nodes, _, _ = client.snapshot(owner)
        assert len(nodes) == 2
        assert all(node["status"]["allocatable"][RESOURCE] == "2" for node in nodes)
        assert all("nvidia.com/gpu" not in node["status"]["allocatable"] for node in nodes)
        with pytest.raises(ApiException) as denied:
            client.core.list_namespaced_secret(NAMESPACE, _request_timeout=client.timeout)
        assert denied.value.status == 403
        for index, name in enumerate(names):
            body = workload(name, priority=3 if index == 2 else 0, seconds=60).model_dump()
            client.create(job_manifest({"name": name, "request": body,
                                       "decision": {"eligible": [WORKER], "preferred": WORKER}}, owner))

        def exhausted():
            _, jobs, pods = client.snapshot(owner)
            owned = [pod for pod in pods if pod["metadata"].get("labels", {}).get(OWNER) == owner]
            bound = [pod for pod in owned if pod["spec"].get("nodeName") == WORKER]
            pending = [pod for pod in owned if any(
                condition.get("reason") == "Unschedulable" and RESOURCE in condition.get("message", "")
                for condition in pod.get("status", {}).get("conditions", []))]
            if len(bound) == 2 and len(pending) == 1:
                return jobs, bound[0], pending[0]

        jobs, bound, pending = wait_for(exhausted)
        to_delete = bound["metadata"]["labels"][ATTEMPT]
        uid = next(job["metadata"]["uid"] for job in jobs if job["metadata"]["name"] == to_delete)
        assert bound["spec"]["containers"][0]["resources"]["requests"][RESOURCE] == "1"
        assert "nvidia.com/gpu" not in bound["spec"]["containers"][0]["resources"]["limits"]
        client.delete(to_delete, uid)
        wait_for(lambda: any(pod["metadata"]["uid"] == pending["metadata"]["uid"]
                             and pod["spec"].get("nodeName") == WORKER
                             for pod in client.snapshot(owner)[2]))
    finally:
        for job in client.snapshot(owner)[1]:
            client.delete(job["metadata"]["name"], job["metadata"]["uid"])
        wait_for(lambda: not client.snapshot(owner)[1])


def test_priority_restart_and_unique_committed_result(client, tmp_path):
    path = tmp_path / "restart.sqlite"
    policy = Policy(minimum=1, maximum=1)
    service = Controller(path, Engine(path), client, policy)
    try:
        low = service.submit(workload("low", priority=0))
        high = service.submit(workload("high", model="code-medium", priority=3, seconds=4))
        service.reconcile()
        assert service.get(low["id"])["status"] == "queued"
        assert service.get(high["id"])["attempt"] == 1
        before = client.snapshot(service.owner)[1]
        assert len(before) == 1
        service = Controller(path, Engine(path), client, policy)
        assert service.submit(workload("high", model="code-medium", priority=3, seconds=4))["id"] == high["id"]

        def completed():
            service.reconcile()
            return all(service.get(job["id"])["status"] == "completed" for job in (high, low))

        wait_for(completed)
        result = service.get(high["id"])
        assert result["attempt"] == 1
        assert result["node"] == WORKER
        assert result["scheduled_at"] is not None
        assert result["finished_at"] <= service.get(low["id"])["finished_at"]
        service.reconcile()
        assert service.get(high["id"])["result"] == result["result"]
    finally:
        cleanup(service, client)


@pytest.mark.parametrize(("action", "restore"), [("fail", "recover"), ("cordon", "uncordon")])
def test_controlled_fault_retries_after_recovery(client, tmp_path, action, restore):
    path = tmp_path / "recovery.sqlite"
    service = Controller(path, Engine(path), client)
    try:
        job = service.submit(workload("fault", model="code-medium", seconds=12))

        def status(target):
            service.reconcile()
            observed = service.get(job["id"])
            return observed if observed["status"] == target else None

        assert wait_for(lambda: status("running"))["node"] == WORKER
        fault(WORKER, action)
        wait_for(lambda: status("draining"))
        recovered_slot = wait_for(lambda: status("queued"))
        assert recovered_slot["attempt"] == 1
        fault(WORKER, restore)
        complete = wait_for(lambda: status("completed"))
        assert complete["attempt"] == 2
        assert complete["node"] == WORKER
    finally:
        try:
            fault(WORKER, restore)
        finally:
            cleanup(service, client)


def test_autoscaler_expands_within_the_real_pool(client, tmp_path):
    path = tmp_path / "autoscale.sqlite"
    controller = Controller(path, Engine(path), client, Policy(cooldown=0, upscale_samples=2))
    result = live_trial(controller, 6)
    assert result["completed"] == 6
    assert result["observed_bindings"] == 6
    assert 2 <= result["peak_replicas"] <= 4


def test_failed_pod_reconciles_after_restart_and_fails_over(client, tmp_path, monkeypatch):
    path = tmp_path / "stage5-restart.sqlite"
    policy = Policy(minimum=1, maximum=1, recovery=True, retry_delay=0.25)
    service = Controller(path, Engine(path), client, policy)
    original = client.create
    failed_id = None

    def create(body):
        name = body["metadata"]["name"]
        if name.endswith("-1"):
            pod = body["spec"]["template"]["spec"]
            pod["affinity"]["nodeAffinity"]["requiredDuringSchedulingIgnoredDuringExecution"][
                "nodeSelectorTerms"][0]["matchExpressions"][0]["values"] = [WORKER]
            if failed_id and failed_id[:24] in name:
                pod["containers"][0]["command"] = ["/bin/sh", "-c", "exit 42"]
        return original(body)

    def complete(identifier):
        service.reconcile()
        current = service.get(identifier)
        return current if current["status"] == "completed" else None

    monkeypatch.setattr(client, "create", create)
    try:
        baseline = service.submit(workload("stage5-pod-baseline", seconds=4))
        healthy = wait_for(lambda: complete(baseline["id"]))
        assert healthy["node"] == WORKER and healthy["attempt"] == 1
        cleanup(service, client)

        request = workload("stage5-pod-failover", seconds=4)
        job = service.submit(request)
        failed_id = job["id"]
        service.reconcile()
        assert service.get(job["id"])["attempt"] == 1
        service = Controller(path, Engine(path), client, policy)
        assert service.submit(request)["id"] == job["id"]

        result = wait_for(lambda: complete(job["id"]))
        assert result["node"] == f"{CLUSTER}-worker2"
        assert result["recovery_seconds"] > 0
        assert result["result"] == {"kind": "synthetic", "attempt": 2}
        assert any(row["category"] == "pod_failed" and row["evidence"].get("exitCode") == 42
                   for row in service.history("failures"))
        service.reconcile()
        assert service.get(job["id"])["result"] == result["result"]
    finally:
        cleanup(service, client)
    assert all(node["free"] == 2 for node in service.state("cluster")["nodes"])


def test_successful_pod_after_pending_deadline_waits_for_job_completion(client, tmp_path, monkeypatch):
    path = tmp_path / "long-running.sqlite"
    service = Controller(path, Engine(path), client, Policy(pending_timeout=5))
    original = client.snapshot
    hidden = False

    def snapshot(owner):
        nonlocal hidden
        nodes, jobs, pods = original(owner)
        # Exercise one poll of the real API's successful Pod and delayed Job condition.
        if not hidden and any(pod.get("status", {}).get("phase") == "Succeeded"
                              and pod["metadata"].get("labels", {}).get(OWNER) == owner for pod in pods):
            for job in jobs:
                conditions = job.get("status", {}).get("conditions", [])
                job.setdefault("status", {})["conditions"] = [item for item in conditions if item["type"] != "Complete"]
            hidden = True
        return nodes, jobs, pods

    monkeypatch.setattr(client, "snapshot", snapshot)
    try:
        job = service.submit(workload("long-running", seconds=7))

        def complete():
            service.reconcile()
            observed = service.get(job["id"])
            return observed if observed["status"] == "completed" else None

        result = wait_for(complete)
        assert hidden
        assert result["result"] == {"kind": "synthetic", "attempt": 1}
    finally:
        cleanup(service, client)
