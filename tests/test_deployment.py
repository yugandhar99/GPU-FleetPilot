"""Deployment privilege, persistence, role isolation, and rollout contracts."""

import json 
from pathlib import Path
import shutil
import subprocess

from fastapi.testclient import TestClient
import pytest
import yaml

from deploy.ci.security_gate import findings
from fleetpilot.api import create_app
from fleetpilot.kube.client import Kubernetes
from fleetpilot.runtime import volume_owner

ROOT = Path(__file__).resolve().parents[1]
CHART = ROOT / "deploy" / "helm" / "fleetpilot"
HELM = shutil.which("helm") or ROOT / "artifacts" / "bin" / "helm"
UID = "12345678-1234-4321-9876-123456789012"


@pytest.mark.parametrize(("role", "present", "missing"), [
    ("scheduler", "/advanced/memory", "/inference/backends"),
    ("inference", "/inference/backends", "/advanced/memory"),
    ("recovery", "/reliability/accelerators", "/inference/backends"),
    ("api", "/inference/backends", "/not-a-route"),
])
def test_runtime_roles_have_isolated_routes_and_readiness(tmp_path, monkeypatch, role, present, missing):
    monkeypatch.setenv("FLEETPILOT_RECOVERY_POLICY", "{}")
    with TestClient(create_app(tmp_path / "role.sqlite", role=role)) as client:
        assert client.get("/ready").json() == {"status": "ready", "role": role}
        assert client.get(present).is_success
        assert client.get(missing).status_code == 404
        assert client.get("/metrics").is_success
        if role == "recovery":
            assert client.get("/reliability/incidents").json()["inference_dead_letters"] == []


def test_volume_lock_rejects_second_writer_but_allows_restart(tmp_path):
    database = tmp_path / "fleetpilot.sqlite"
    with volume_owner(database):
        with pytest.raises(RuntimeError, match="owns this database"):
            with volume_owner(database):
                pytest.fail("second writer acquired the volume")
    with volume_owner(database):
        pass


def test_simulator_result_survives_supported_restart(tmp_path):
    db = tmp_path / "persisted.sqlite"
    request = {"model": "text-7b", "messages": [{"role": "user", "content": "offline deployment test"}]}
    headers = {"Idempotency-Key": "one-stable-key"}
    with volume_owner(db), TestClient(create_app(db)) as client:
        first = client.post("/inference/chat", json=request, headers=headers)
        assert first.is_success
    with volume_owner(db), TestClient(create_app(db)) as client:
        second = client.post("/inference/chat", json=request, headers=headers)
        assert second.is_success and second.json() == first.json()


def test_in_cluster_configuration_validates_identity_and_disables_proxy(monkeypatch):
    from kubernetes import config

    def load(*, client_configuration):
        client_configuration.host = "https://10.96.0.1:443"

    monkeypatch.setattr(config, "load_incluster_config", load)
    monkeypatch.setattr(Kubernetes, "verify", lambda self: None)
    kube = Kubernetes.in_cluster(UID)
    try:
        assert kube.namespace_uid == UID
        assert kube.api.configuration.host == "https://10.96.0.1:443"
        assert kube.api.configuration.verify_ssl and kube.api.configuration.proxy is None
    finally:
        kube.close()
    with pytest.raises(ValueError):
        Kubernetes.in_cluster("wrong-identity")


def test_in_cluster_refuses_ambiguous_config_sources(tmp_path, monkeypatch):
    monkeypatch.setenv("FLEETPILOT_KUBE_NAMESPACE_UID", UID)
    monkeypatch.setenv("FLEETPILOT_KUBE_CONFIG", str(tmp_path / "unread.kubeconfig"))
    with pytest.raises(ValueError, match="choose either"):
        with TestClient(create_app(tmp_path / "db.sqlite")):
            pytest.fail("ambiguous deployment started")


def test_delivery_compose_is_separate_loopback_and_single_writer():
    compose = yaml.safe_load((ROOT / "compose.yaml").read_text())
    assert compose["name"] == "gpu-fleetpilot-delivery"
    assert all(port.startswith("127.0.0.1:194") for item in compose["services"].values()
               for port in item.get("ports", []))
    api = compose["services"]["fleetpilot"]
    assert api["read_only"] and "ALL" in api["cap_drop"] and api["init"]
    assert api["volumes"] == ["application-data:/var/lib/fleetpilot"]
    assert "FLEETPILOT_KUBE_CONFIG" not in api["environment"]
    assert "FLEETPILOT_KUBE_NAMESPACE_UID" not in api["environment"]


def chart(*args):
    if not Path(HELM).is_file():
        pytest.skip("Helm CLI unavailable for deployment render")
    return subprocess.run([str(HELM), "template", "stage7", str(CHART), *args],
                          capture_output=True, text=True)


def test_helm_install_and_rollback_configuration_keeps_claim_and_writer():
    previous = chart("--namespace", "fleetpilot-stage7")
    later = chart("--namespace", "fleetpilot-stage7", "--set", "settings.recovery=true")
    assert previous.returncode == later.returncode == 0
    first = {item["kind"]: item for item in yaml.safe_load_all(previous.stdout) if item}
    upgraded = {item["kind"]: item for item in yaml.safe_load_all(later.stdout) if item}
    spec = first["Deployment"]["spec"]
    assert spec["strategy"]["type"] == "Recreate" and spec["replicas"] == 1
    assert spec["template"]["spec"]["securityContext"]["runAsUser"] == 10001
    assert first["PersistentVolumeClaim"]["metadata"]["annotations"]["helm.sh/resource-policy"] == "keep"
    assert first["PersistentVolumeClaim"] == upgraded["PersistentVolumeClaim"]
    assert spec["template"]["metadata"]["annotations"] != upgraded["Deployment"]["spec"]["template"]["metadata"]["annotations"]
    assert chart("--namespace", "fleetpilot-stage7").stdout == previous.stdout


@pytest.mark.parametrize(("options", "diagnostic"), [
    (("--set", "replicaCount=2"), "replicaCount"),
    (("--set", "lab.enabled=true"), "namespace UID"),
    (("--set", "image.pullPolicy=IfNotPresent"), "sha256 digest"),
    (("--set", "image.digest=sha256:wrong"), "/image/digest"),
    (("--namespace", "fleetpilot-lab"), "separate namespace"),
])
def test_invalid_helm_configuration_fails_closed(options, diagnostic):
    rendered = chart(*options)
    assert rendered.returncode != 0
    assert diagnostic in rendered.stderr


def test_lab_helm_bindings_reuse_scoped_roles_and_secret_reference():
    rendered = chart("--namespace", "fleetpilot-stage7", "-f", str(CHART / "values-testing.yaml"),
                     "--set-string", f"lab.namespaceUID={UID}",
                     "--set-json", 'networkPolicy.kubeApiCidrs=["10.96.0.1/32"]',
                     "--set-string", "settings.backendSecret.name=local-config")
    assert rendered.returncode == 0, rendered.stderr
    manifests = {item["kind"]: item for item in yaml.safe_load_all(rendered.stdout) if item}
    assert manifests["RoleBinding"]["metadata"]["namespace"] == "fleetpilot-lab"
    assert manifests["RoleBinding"]["roleRef"]["name"] == "fleetpilot-controller"
    assert manifests["ClusterRoleBinding"]["roleRef"]["name"] == "fleetpilot-lab-inventory"
    assert manifests["RoleBinding"]["subjects"][0]["namespace"] == "fleetpilot-stage7"
    assert manifests["Deployment"]["spec"]["template"]["spec"]["containers"][0]["env"][0]["valueFrom"] == {
        "secretKeyRef": {"name": "local-config", "key": "config.json"}}
    assert "Secret" not in manifests


def test_infrastructure_ownership_is_separate_from_helm():
    root = (ROOT / "deploy/terraform/lab/main.tf").read_text()
    assert '"fleetpilot-stage7-tf"' in root and '"kind-gpu-fleetpilot-lab"' in root
    assert "hashicorp/kubernetes" in root and "hashicorp/aws" not in root
    assert "rolebinding" in (ROOT / "deploy/helm/fleetpilot/templates/access.yaml").read_text().lower()


def test_scan_gate_keeps_unfiltered_security_findings(tmp_path):
    report = tmp_path / "report.json"
    report.write_text(json.dumps({"Results": [{"Vulnerabilities": [{"Severity": "MEDIUM"}, {"Severity": "HIGH"}]}]}))
    assert [entry["Severity"] for entry in findings(json.loads(report.read_text()))] == ["MEDIUM", "HIGH"]
    run = subprocess.run(["python3", str(ROOT / "deploy/ci/security_gate.py"), str(report)],
                         capture_output=True, text=True)
    assert run.returncode == 1 and "2 total findings" in run.stdout


def test_workflow_actions_immutable_and_registry_publish_absent():
    files = list((ROOT / ".github/workflows").glob("*.yml"))
    assert len(files) == 4
    for path in files:
        source = path.read_text()
        assert "persist-credentials: false" in source and "docker push" not in source
        for line in source.splitlines():
            if "- uses:" in line:
                revision = line.rsplit("@", 1)[-1]
                assert len(revision) == 40 and all(char in "0123456789abcdef" for char in revision)
