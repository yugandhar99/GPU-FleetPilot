from copy import deepcopy 
from datetime import datetime, timezone
from uuid import uuid4

from fastapi.testclient import TestClient
import pytest

from fleetpilot.advanced.engine import Engine
from fleetpilot.api import create_app
from fleetpilot.kube.client import Kubernetes, job_manifest, validate_config
from fleetpilot.kube.controller import Conflict, Controller
from fleetpilot.kube.placement import inventory, scheduled_at
from fleetpilot.kube.scaling import recommend
from fleetpilot.kube.schema import ATTEMPT, CLUSTER, HEALTH, NAMESPACE, OWNER, POOL, PROFILE, RESOURCE, Policy, Workload


def request(key="job", **kwargs):
    return Workload(tenant="tenant", key=key, model=kwargs.pop("model", "text-small"),
                    prompt_tokens=16, output_tokens=4, **kwargs)


def node(name, profile, *, slots=2, cordoned=False, ready=True, health="healthy"):
    return {"metadata": {"name": name, "labels": {POOL: "true", PROFILE: profile, HEALTH: health}},
            "spec": {"unschedulable": cordoned}, "status": {
                "allocatable": {RESOURCE: str(slots)}, "conditions": [
                    {"type": "Ready", "status": "True" if ready else "False"}]}}


class Fake:
    namespace_uid = "test-namespace"

    def __init__(self):
        self.time = 1_800_000_000
        self.nodes = [node("a", "gpu-a"), node("b", "gpu-b")]
        self.jobs = {}
        self.pods = {}
        self.creations = []
        self.deletions = []
        self.disconnect = False
        self.delay_delete = False

    def snapshot(self, owner):
        return deepcopy((self.nodes, [job for job in self.jobs.values()
                                     if job["metadata"]["labels"][OWNER] == owner], list(self.pods.values())))

    def create(self, manifest):
        item = deepcopy(manifest)
        name = item["metadata"]["name"]
        if name not in self.jobs:
            self.creations.append(name)
            item["metadata"]["uid"] = uuid4().hex
            self.jobs[name] = item
        if self.disconnect:
            self.disconnect = False
            raise OSError("connection dropped after API accepted the Job")

    def delete(self, name, uid):
        assert self.jobs[name]["metadata"]["uid"] == uid
        self.deletions.append(name)
        if self.delay_delete:
            self.jobs[name]["metadata"]["deletionTimestamp"] = "now"
            self.jobs.pop(name)
        else:
            self.jobs.pop(name)
            self.pods.pop(name, None)

    def pod(self, name, *, phase="Pending", actual=None):
        template = deepcopy(self.jobs[name]["spec"]["template"])
        template["metadata"]["name"] = name + "-pod"
        template["metadata"]["ownerReferences"] = [
            {"uid": self.jobs[name]["metadata"]["uid"], "kind": "Job", "controller": True}]
        condition = {"type": "PodScheduled"}
        if actual:
            template["spec"]["nodeName"] = actual
            condition.update(status="True", lastTransitionTime=datetime.fromtimestamp(self.time, timezone.utc).isoformat())
        else:
            condition.update(status="False", reason="Unschedulable", message="Insufficient " + RESOURCE)
        template["status"] = {"phase": phase, "conditions": [condition]}
        self.pods[name] = template
        return template

    def condition(self, name, outcome, reason="TestFailure"):
        self.jobs[name]["status"] = {"conditions": [{"type": outcome, "status": "True", "reason": reason}]}


@pytest.fixture
def setup(tmp_path):
    fake = Fake()
    path = tmp_path / "fleet.sqlite"

    def build(**policy):
        values = {"minimum": 4, "maximum": 4, "cooldown": 0, "retries": 1}
        return Controller(path, Engine(path), fake, Policy(**(values | policy)), clock=lambda: fake.time)

    return fake, build


def submit_and_reconcile(service, **kwargs):
    identifier = service.submit(request(**kwargs))["id"]
    service.reconcile()
    return service.get(identifier)


@pytest.mark.parametrize("options", [{"minimum": 4, "maximum": 1}, {"maximum": 9}, {"cooldown": -1},
                                     {"poll_seconds": 0}, {"retries": 6}, {"upscale_samples": 0}])
def test_policy_validation(options):
    with pytest.raises(ValueError):
        Policy(**options)


@pytest.mark.parametrize("options", [{"key": "a/b"}, {"seconds": 61}, {"seconds": 0}, {"priority": 4}])
def test_workload_validation(options):
    with pytest.raises(ValueError):
        request(**options)


def kubeconfig():
    context = f"kind-{CLUSTER}"
    return {"current-context": context, "contexts": [{"name": context, "context": {
        "cluster": context, "user": "fleetpilot-controller", "namespace": NAMESPACE}}],
        "clusters": [{"name": context, "cluster": {
            "server": "https://127.0.0.1:12345", "certificate-authority-data": "Y2E="}}],
        "users": [{"name": "fleetpilot-controller", "user": {"token": "restricted"}}],
        "fleetpilot-namespace-uid": "73470542-75c3-47d2-8a16-2f598506a249"}


@pytest.mark.parametrize("server", ["https://example.com:443", "http://127.0.0.1:80", "https://127.0.0.1",
                                    "https://127.0.0.1:443/other", "https://x@127.0.0.1:443",
                                    "https://127.0.0.1:443?foo=bar"])
def test_kubeconfig_rejects_endpoint(server):
    config = kubeconfig()
    config["clusters"][0]["cluster"]["server"] = server
    with pytest.raises(ValueError):
        validate_config(config)


@pytest.mark.parametrize("section,key,value", [
    ("users", "exec", {"command": "must-not-run"}),
    ("users", "client-certificate-data", "Y2E="),
    ("clusters", "insecure-skip-tls-verify", True),
    ("clusters", "proxy-url", "http://example.org"),
    ("contexts", "namespace", "default"),
])
def test_kubeconfig_rejects_unsafe_fields(section, key, value):
    config = kubeconfig()
    config[section][0][section[:-1]][key] = value
    with pytest.raises(ValueError):
        validate_config(config)


def test_kubeconfig_accepts_local_token():
    assert validate_config(kubeconfig())[:3] == ("https://127.0.0.1:12345", "Y2E=", "restricted")


def test_official_client_configuration_and_crud(tmp_path, monkeypatch):
    pytest.importorskip("kubernetes")
    import json
    from types import SimpleNamespace
    from kubernetes import client
    from kubernetes.client.exceptions import ApiException

    config = kubeconfig()
    file = tmp_path / "controller.json"
    file.write_text(json.dumps(config))
    seen = []

    def namespace(*args, **kwargs):
        return client.V1Namespace(metadata=client.V1ObjectMeta(uid=config["fleetpilot-namespace-uid"],
                                   labels={"fleetpilot.dev/lab": CLUSTER}), status=client.V1NamespaceStatus(phase="Active"))

    monkeypatch.setattr(client.CoreV1Api, "read_namespace", namespace)
    adapter = Kubernetes(file)
    try:
        assert adapter.api.configuration.host == "https://127.0.0.1:12345"
        assert adapter.api.configuration.api_key["authorization"] == "Bearer restricted"
        assert adapter.api.configuration.proxy is None
        assert adapter.api.configuration.verify_ssl
        assert adapter.api.configuration.retries == 0

        def collect(*args, **kwargs):
            seen.append(kwargs)
            more = "next" if kwargs["_continue"] is None else None
            return SimpleNamespace(items=[client.V1Node(metadata=client.V1ObjectMeta(name=str(more)))],
                                   metadata=SimpleNamespace(_continue=more))

        for api, name in ((adapter.core, "list_node"), (adapter.core, "list_namespaced_pod"),
                          (adapter.batch, "list_namespaced_job")):
            monkeypatch.setattr(api, name, collect)
        result = adapter.snapshot("abcd")
        assert [[item["metadata"]["name"] for item in part] for part in result] == [["next", "None"]] * 3
        assert seen[2]["label_selector"] == f"{OWNER}=abcd"

        def duplicate(*args, **kwargs):
            raise ApiException(status=409)

        labels = {OWNER: "test", ATTEMPT: "test", "fleetpilot.dev/tenant": "sample"}
        monkeypatch.setattr(adapter.batch, "create_namespaced_job", duplicate)
        monkeypatch.setattr(adapter.batch, "read_namespaced_job",
                            lambda *args, **kwargs: client.V1Job(metadata=client.V1ObjectMeta(labels=labels)))
        adapter.create({"metadata": {"name": "test", "labels": labels}})
        with pytest.raises(ValueError):
            adapter.create({"metadata": {"name": "test", "labels": {**labels, OWNER: "other"}}})

        monkeypatch.setattr(adapter.batch, "delete_namespaced_job", lambda *args, **kwargs: seen.append(kwargs))
        adapter.delete("test", "uid")
        assert seen[-1]["body"] == {"propagationPolicy": "Foreground", "preconditions": {"uid": "uid"}}
        config["fleetpilot-namespace-uid"] = str(uuid4())
        with pytest.raises(ValueError, match="namespace identity"):
            adapter.verify()
    finally:
        adapter.close()


def test_default_api_keeps_simulator(tmp_path):
    with TestClient(create_app(tmp_path / "sim.sqlite")) as api:
        assert api.get("/health").json()["mode"] == "simulator"
        for endpoint in ("cluster", "capacity", "workloads", "decisions", "pending", "autoscaling", "reconciliation"):
            assert api.get(f"/kubernetes/{endpoint}").status_code == 503
        assert "fleetpilot_kube_queue_depth" not in api.get("/metrics").text


def test_api_exposes_state_and_requires_cancel_confirmation(tmp_path, setup):
    _, build = setup
    controller = build(poll_seconds=30)
    controller.reconcile()
    with TestClient(create_app(tmp_path / "sim.sqlite", kube_controller=controller)) as api:
        payload = request().model_dump()
        response = api.post("/kubernetes/workloads", json=payload)
        assert response.status_code == 202
        identifier = response.json()["id"]
        assert api.post("/kubernetes/workloads", json=payload).json()["id"] == identifier
        assert api.post("/kubernetes/workloads", json={**payload, "priority": 3}).status_code == 409
        assert api.post("/kubernetes/workloads", json={**payload, "key": "unknown", "model": "nope"}).status_code == 422
        assert api.get("/kubernetes/cluster").json()["namespace"] == NAMESPACE
        assert api.get("/kubernetes/capacity").json()["resource"] == RESOURCE
        assert api.get("/kubernetes/reconciliation").json()["ok"]
        assert api.get("/kubernetes/autoscaling").json()["history"]
        assert api.get("/kubernetes/workloads").json()[0]["id"] == identifier
        assert api.get("/kubernetes/pending").json()[0]["id"] == identifier
        assert api.get("/kubernetes/workloads/unknown").status_code == 404
        assert api.delete(f"/kubernetes/workloads/{identifier}").status_code == 400
        assert api.delete(f"/kubernetes/workloads/{identifier}?confirm=true").status_code == 202
        assert api.delete("/kubernetes/workloads/unknown?confirm=true").status_code == 404
        assert "fleetpilot_kube_virtual_slots_allocated" in api.get("/metrics").text


def test_manifest_virtual_resource_and_security(setup):
    _, build = setup
    service = build()
    job = submit_and_reconcile(service, priority=3)
    template = job_manifest(job, service.owner)["spec"]["template"]
    spec = template["spec"]
    assert spec["priorityClassName"] == "fleetpilot-p3"
    assert spec["restartPolicy"] == "Never"
    assert not spec["automountServiceAccountToken"]
    assert "nodeName" not in spec
    assert "volumes" not in spec
    resources = spec["containers"][0]["resources"]
    assert resources["requests"][RESOURCE] == resources["limits"][RESOURCE] == "1"
    assert not any("nvidia" in key.lower() for key in resources["requests"] | resources["limits"])


def test_model_placement_selects_compatible_node(setup):
    fake, build = setup
    service = build()
    job = submit_and_reconcile(service, model="code-medium")
    assert job["decision"]["eligible"] == ["a"]
    assert set(fake.jobs) == {job["name"]}


def test_simulator_recommendation_can_defer_admission(setup):
    fake, build = setup
    service = build()
    service.engine.fault("gpu-a", "down")
    job = submit_and_reconcile(service, model="code-medium")
    assert job["reason"] == "simulation_declined"
    assert not fake.jobs
    service.engine.fault("gpu-a", "recover")
    service.reconcile()
    assert len(fake.jobs) == 1


def test_priority_and_capacity_queue(setup):
    fake, build = setup
    service = build(minimum=1, maximum=1)
    low = service.submit(request("low", priority=0))
    high = service.submit(request("high", priority=3))
    service.reconcile()
    admitted = service.get(high["id"])
    assert service.get(low["id"])["reason"] == "replica_limit"
    assert fake.creations == [admitted["name"]]


def test_aging_prevents_perpetual_priority_starvation(setup):
    fake, build = setup
    service = build(minimum=1, maximum=1)
    low = service.submit(request("low", priority=0))
    fake.time += 91
    service.submit(request("high", priority=3))
    service.reconcile()
    assert fake.creations == [service.get(low["id"])["name"]]


def test_multiple_unbound_jobs_reserve_slots(setup):
    fake, build = setup
    service = build()
    for index in range(5):
        service.submit(request(str(index)))
    service.reconcile()
    assert len(fake.jobs) == 4
    assert sum(job["status"] == "queued" for job in service.workloads()) == 1
    service.reconcile()
    assert len(fake.creations) == 4


def test_selected_profile_exhausted_while_other_profile_free(setup):
    fake, build = setup
    fake.pods["external"] = {"metadata": {}, "spec": {"nodeName": "a", "containers": [
        {"resources": {"requests": {RESOURCE: "2"}}}]}, "status": {"phase": "Running"}}
    service = build()
    job = submit_and_reconcile(service, model="code-medium")
    assert job["status"] == "queued"
    assert not fake.creations
    fake.pods.clear()
    service.reconcile()
    assert len(fake.creations) == 1


@pytest.mark.parametrize("node_opts", [{"cordoned": True}, {"ready": False}, {"health": "failed"}, {"slots": 0}])
def test_inventory_excludes_unavailable_capacity(node_opts):
    result = inventory([node("a", "gpu-a", **node_opts), node("b", "unknown")], [], {"gpu-a"})
    assert result["a"].free == 0
    assert "b" not in result


def test_restart_after_ambiguous_create(setup):
    fake, build = setup
    service = build()
    first = service.submit(request())
    assert service.submit(request()) == first
    with pytest.raises(Conflict):
        service.submit(request(priority=3))
    fake.disconnect = True
    with pytest.raises(OSError):
        service.reconcile()
    assert not service.state("reconciliation")["ok"]
    replacement = build()
    assert replacement.owner == service.owner
    replacement.reconcile()
    job = replacement.get(first["id"])
    assert job["status"] == "pending"
    assert len(fake.creations) == 1
    assert replacement.state("reconciliation")["ok"]


def test_namespace_uid_binds_database(setup):
    fake, build = setup
    build()
    fake.namespace_uid = "a different cluster"
    with pytest.raises(ValueError):
        build()


def test_tenants_have_independent_idempotency_keys(setup):
    _, build = setup
    service = build()
    first = service.submit(request())
    second = service.submit(request().model_copy(update={"tenant": "other"}))
    assert first["id"] != second["id"]


def test_pending_events_timeout_and_foreground_retry(setup):
    fake, build = setup
    service = build(pending_timeout=2)
    job = submit_and_reconcile(service)
    name = job["name"]
    fake.pod(name)
    service.reconcile()
    assert service.get(job["id"])["pending_reason"] == f"Insufficient {RESOURCE}"
    assert "fleetpilot_kube_pending_pods 1.0" in service.metrics().decode()
    fake.time += 3
    service.reconcile()
    assert service.get(job["id"])["reason"] == "pending_timeout"
    fake.delay_delete = True
    service.reconcile()
    service.reconcile()
    assert fake.creations == [name]
    fake.pods.clear()
    service.reconcile()
    retried = service.get(job["id"])
    assert retried["attempt"] == 2
    assert retried["name"] != name


def test_cancellation_is_durable_and_never_resubmits(setup):
    fake, build = setup
    service = build()
    job = submit_and_reconcile(service)
    fake.pod(job["name"], phase="Running", actual="a")
    service.cancel(job["id"])
    restarted = build()
    restarted.reconcile()
    restarted.reconcile()
    assert restarted.get(job["id"])["status"] == "cancelled"
    assert fake.deletions == fake.creations == [job["name"]]


def test_placement_mismatch_and_completion_commits_once(setup):
    fake, build = setup
    service = build()
    job = submit_and_reconcile(service)
    name = job["name"]
    alternate = next(candidate for candidate in job["decision"]["eligible"] if candidate != job["decision"]["preferred"])
    fake.time += 1
    fake.pod(name, phase="Running", actual=alternate)
    service.reconcile()
    assert any(event.get("mismatch") for event in service.history("decisions"))
    assert "fleetpilot_kube_scheduling_latency_seconds_sum 1.0" in service.metrics().decode()
    fake.condition(name, "Complete")
    service.reconcile()
    committed = service.get(job["id"])
    assert committed["status"] == "completed"
    assert committed["result"] == {"attempt": 1, "kind": "synthetic"}
    restarted = build()
    for _ in range(3):
        restarted.reconcile()
    assert restarted.get(job["id"])["finished_at"] == committed["finished_at"]
    assert not fake.jobs
    assert fake.creations == [name]


@pytest.mark.parametrize("failure", ["failed_label", "cordon", "not_ready", "missing_node"])
def test_bound_workload_recovery(setup, failure):
    fake, build = setup
    service = build()
    job = submit_and_reconcile(service)
    fake.pod(job["name"], phase="Running", actual="a")
    fake.nodes = [fake.nodes[1]] if failure == "missing_node" else [
        node("a", "gpu-a", health="failed" if failure == "failed_label" else "healthy",
             cordoned=failure == "cordon", ready=failure != "not_ready"), fake.nodes[1]]
    for _ in range(3):
        service.reconcile()
    retried = service.get(job["id"])
    assert retried["attempt"] == 2
    assert retried["decision"]["eligible"] == ["b"]


def test_retry_limit_reaches_terminal_failure(setup):
    fake, build = setup
    service = build(retries=0)
    job = submit_and_reconcile(service)
    fake.condition(job["name"], "Failed")
    for _ in range(3):
        service.reconcile()
    assert service.get(job["id"])["status"] == "failed"
    assert "fleetpilot_kube_failed_workloads 1.0" in service.metrics().decode()


def test_externally_removed_job_requeues(setup):
    fake, build = setup
    service = build()
    job = submit_and_reconcile(service)
    service.reconcile()
    fake.jobs.clear()
    service.reconcile()
    service.reconcile()
    assert service.get(job["id"])["attempt"] == 2


def test_scheduled_at_missing_condition():
    assert scheduled_at({"status": {"conditions": [{"type": "PodScheduled", "status": "True"}]}}) is None


def test_scaler_hysteresis_cooldown_and_downscale_protection():
    policy = Policy(minimum=1, maximum=4, cooldown=2, stabilization=4, upscale_samples=2)
    previous = recommend(policy, None, now=0, queued=6, active=0, capacity=4)
    assert previous["replicas"] == 1
    previous = recommend(policy, previous, now=1, queued=6, active=1, capacity=4)
    assert previous["replicas"] == 1
    previous = recommend(policy, previous, now=2, queued=6, active=1, capacity=4)
    assert previous["replicas"] == 4
    previous = recommend(policy, previous, now=3, queued=0, active=4, capacity=4)
    assert previous["replicas"] == 4
    previous = recommend(policy, previous, now=4, queued=0, active=2, capacity=4)
    previous = recommend(policy, previous, now=7, queued=0, active=2, capacity=4)
    assert previous["replicas"] == 4
    previous = recommend(policy, previous, now=8, queued=0, active=2, capacity=4)
    assert previous["replicas"] == 2
    previous = recommend(policy, previous, now=9, queued=0, active=2, capacity=0)
    assert previous["replicas"] == 0
    assert previous["reason"] == "capacity_lost"


def test_scaler_recommendation_persists_on_restart(setup):
    fake, build = setup
    service = build(minimum=1)
    for index in range(5):
        service.submit(request(str(index)))
    service.reconcile()
    restarted = build(minimum=1)
    assert restarted.state("autoscaling")["replicas"] == 1
    restarted.reconcile()
    assert restarted.state("autoscaling")["replicas"] == 4
    assert len(fake.jobs) == 4


def test_concurrent_idempotent_submission_and_polling(setup):
    from concurrent.futures import ThreadPoolExecutor

    fake, build = setup
    first, second = build(), build()
    with ThreadPoolExecutor(max_workers=4) as executor:
        outcomes = list(executor.map(lambda service: service.submit(request()), [first, second] * 4))
        assert len({item["id"] for item in outcomes}) == 1
        list(executor.map(lambda service: service.reconcile(), [first, second] * 2))
    assert len(fake.creations) == 1


def test_late_job_after_cancellation_is_cleaned_up_without_committing(setup):
    fake, build = setup
    service = build()
    job = submit_and_reconcile(service)
    name = job["name"]
    late_create = fake.jobs.pop(name)
    service.cancel(job["id"])
    service.reconcile()
    assert service.get(job["id"])["status"] == "cancelled"
    fake.jobs[name] = late_create
    fake.condition(name, "Complete")
    service.reconcile()
    assert fake.deletions == [name]
    assert service.get(job["id"])["result"] is None


@pytest.mark.parametrize("action", ["fault", "delete"])
def test_lab_requires_explicit_confirmation(monkeypatch, action):
    import sys

    from fleetpilot.kube import lab

    monkeypatch.setattr(sys, "argv", ["lab", action])
    monkeypatch.setattr(lab, "command", lambda *args: pytest.fail("unconfirmed command reached Docker"))
    monkeypatch.setattr(lab.os, "umask", lambda value: None)
    with pytest.raises(SystemExit) as error:
        lab.main()
    assert error.value.code == 2


def test_lab_refuses_to_adopt_an_existing_cluster(monkeypatch):
    from fleetpilot.kube import lab

    calls = []

    def command(*args):
        calls.append(args)
        return {"context": "unix:///var/run/docker.sock", "info": "27", "get": CLUSTER}[args[1]]

    monkeypatch.setattr(lab, "command", command)
    with pytest.raises(ValueError, match="refusing to adopt"):
        lab.create()
    assert calls[-1] == ("kind", "get", "clusters")


def test_synthetic_benchmark_compares_the_same_burst():
    from fleetpilot.kube.benchmark import synthetic

    fixed = synthetic(Policy(minimum=1, maximum=1), 12)
    scaled = synthetic(Policy(), 12)
    assert fixed["completed"] == scaled["completed"] == 12
    assert fixed["makespan_seconds"] == 60
    assert scaled["makespan_seconds"] == 18
    assert fixed["queue_job_seconds"] > scaled["queue_job_seconds"]
    assert scaled["assumed_binding_seconds"] == 0


@pytest.mark.parametrize("restart", [False, True])
def test_pod_success_waits_for_job_complete_after_pending_deadline(setup, restart):
    fake, build = setup
    controller = build(pending_timeout=2)
    job = submit_and_reconcile(controller)
    fake.pod(job["name"], phase="Running", actual="a")
    controller.reconcile()
    fake.time += 5
    fake.pods[job["name"]]["status"]["phase"] = "Succeeded"
    controller.reconcile()
    current = controller.get(job["id"])
    assert current["status"] == "pending"
    assert current["pending_reason"] == "awaiting_job_completion"
    assert current["result"] is None and not fake.deletions
    if restart:
        controller = build(pending_timeout=2)
    fake.time += 1
    fake.condition(job["name"], "Complete")
    controller.reconcile()
    assert controller.get(job["id"])["result"] == {"kind": "synthetic", "attempt": 1}
    assert len(fake.creations) == 1


def test_missing_job_complete_condition_expiry_still_drains(setup):
    fake, build = setup
    controller = build(pending_timeout=2)
    job = submit_and_reconcile(controller)
    fake.pod(job["name"], phase="Succeeded", actual="a")
    controller.reconcile()
    fake.time += 2
    controller.reconcile()
    assert controller.get(job["id"])["status"] == "draining"
    assert controller.get(job["id"])["reason"] == "job_completion_timeout"
