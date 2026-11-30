"""Exercise Helm lifecycle and durable virtual Jobs on the dedicated lab only."""

from contextlib import contextmanager
from ipaddress import ip_address
import json
from pathlib import Path
import subprocess
from time import monotonic, sleep
from uuid import uuid4

import httpx

from fleetpilot.kube.lab import ADMIN, CONTEXT, ROOT, kubectl, verify

NAMESPACE = "fleetpilot-stage7"
RELEASE = "stage7"
NAME = f"{RELEASE}-fleetpilot"
CHART = ROOT / "deploy" / "helm" / "fleetpilot"
LABEL = "fleetpilot.dev/stage7"
PORT = 19482


def helm(*args, check=True):
    return subprocess.run(["helm", "--kubeconfig", str(ADMIN), "--kube-context", CONTEXT,
                           "--namespace", NAMESPACE, *args], check=check, text=True)


def wait(sample, limit=100):
    deadline = monotonic() + limit
    while monotonic() < deadline:
        try:
            value = sample()
            if value:
                return value
        except httpx.TransportError:
            pass
        sleep(0.5)
    raise TimeoutError("dedicated FleetPilot validation did not reach the expected state")


@contextmanager
def forwarded():
    command = ["kubectl", "--kubeconfig", str(ADMIN), "--context", CONTEXT, "-n", NAMESPACE,
               "port-forward", f"service/{NAME}", f"{PORT}:8000", "--address", "127.0.0.1"]
    process = subprocess.Popen(command, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        with httpx.Client(base_url=f"http://127.0.0.1:{PORT}", trust_env=False, timeout=8) as client:
            wait(lambda: client.get("/ready").is_success)
            yield client
    finally:
        if process.poll() is None:
            process.terminate()
        process.wait(timeout=15)


def create_workspace(namespace):
    existing = kubectl("get", "namespace", namespace, "--ignore-not-found", "-o", "json")
    if not existing:
        kubectl("create", "namespace", namespace)
        kubectl("label", "namespace", namespace, f"{LABEL}=helm-validation",
                "pod-security.kubernetes.io/enforce=restricted",
                "pod-security.kubernetes.io/enforce-version=v1.34")
        return
    labels = json.loads(existing)["metadata"]["labels"]
    if labels.get(LABEL) != "helm-validation" or labels.get("pod-security.kubernetes.io/enforce") != "restricted":
        raise ValueError("refusing to use an unrelated or unrestricted namespace")


def address_cidrs():
    service = json.loads(kubectl("-n", "default", "get", "service", "kubernetes", "-o", "json"))
    control = json.loads(kubectl("get", "node", "gpu-fleetpilot-lab-control-plane", "-o", "json"))
    addresses = service["spec"]["clusterIPs"] + [entry["address"] for entry in control["status"]["addresses"]
                                                       if entry["type"] == "InternalIP"]
    return [f"{ip}/{ip.max_prefixlen}" for address in addresses if (ip := ip_address(address))]


def workload(client, identifier, status):
    job = client.get(f"/kubernetes/workloads/{identifier}").raise_for_status().json()
    if job["status"] in {"failed", "cancelled"}:
        raise RuntimeError(f"validation workload became {job['status']} ({job.get('reason')})")
    return job if job["status"] == status else None


def main():
    _, identity = verify()
    if "lab" not in identity:
        raise ValueError("dedicated workload namespace must be configured first")
    create_workspace(NAMESPACE)
    if helm("status", RELEASE, check=False).returncode == 0:
        raise ValueError("an existing Helm release must be reviewed before running the local smoke test")
    values = ["-f", str(CHART / "values-testing.yaml"), "--set-string", f"lab.namespaceUID={identity['lab']}",
              "--set-json", f"networkPolicy.kubeApiCidrs={json.dumps(address_cidrs(), separators=(',', ':'))}"]
    if kubectl("-n", NAMESPACE, "get", "pvc", NAME, "--ignore-not-found", "-o", "name"):
        values += ["--set-string", f"persistence.existingClaim={NAME}"]
    rollout = ["--wait", "--timeout", "4m"]
    payload = {"tenant": "stage7-validation", "key": uuid4().hex, "model": "text-small",
               "prompt_tokens": 32, "output_tokens": 8, "seconds": 18}
    tried_install = False
    try:
        started = monotonic()
        tried_install = True
        helm("install", RELEASE, str(CHART), *values, *rollout, "--atomic")
        print(f"Helm install ready in {monotonic() - started:.2f} seconds", flush=True)
        subject = f"system:serviceaccount:{NAMESPACE}:{NAME}"
        denied = subprocess.run(["kubectl", "--kubeconfig", str(ADMIN), "--context", CONTEXT, "-n", "fleetpilot-lab",
                                 "auth", "can-i", "list", "secrets", "--as", subject],
                                check=False, text=True, capture_output=True)
        assert denied.returncode == 1 and denied.stdout.strip() == "no"
        with forwarded() as api:
            capacity = api.get("/kubernetes/capacity").raise_for_status().json()
            assert capacity["allocatable"] == 4 and capacity["free"] == 4
            inference = api.post("/inference/chat", json={"model": "text-7b", "max_tokens": 8,
                "messages": [{"role": "user", "content": "CPU-only deployment validation"}]})
            assert inference.is_success, inference.status_code
            job = api.post("/kubernetes/workloads", json=payload).raise_for_status().json()
            wait(lambda: workload(api, job["id"], "running"))
            assert api.get("/kubernetes/capacity").raise_for_status().json()["allocated"] == 1
            assert "fleetpilot_observe_kube_slots" in api.get("/metrics").raise_for_status().text

        started = monotonic()
        kubectl("-n", NAMESPACE, "rollout", "restart", f"deployment/{NAME}")
        kubectl("-n", NAMESPACE, "rollout", "status", f"deployment/{NAME}", "--timeout=100s")
        print(f"Controller restart ready in {monotonic() - started:.2f} seconds", flush=True)
        with forwarded() as api:
            result = wait(lambda: workload(api, job["id"], "completed"))
            assert result["attempt"] == 1 and result["result"]["kind"] == "synthetic"
            assert api.post("/kubernetes/workloads", json=payload).raise_for_status().json()["id"] == job["id"]
            wait(lambda: api.get("/kubernetes/capacity").raise_for_status().json()["free"] == 4)
            print(f"Virtual CPU Job completed in {result['finished_at'] - result['created_at']:.2f} seconds, attempt 1",
                  flush=True)

        started = monotonic()
        helm("upgrade", RELEASE, str(CHART), *values, "--set", "settings.recovery=false", *rollout, "--atomic")
        with forwarded() as api:
            assert api.get("/reliability/accelerators").status_code == 503
            assert workload(api, job["id"], "completed")
        print(f"Helm upgrade and persistent result checked in {monotonic() - started:.2f} seconds", flush=True)

        started = monotonic()
        helm("rollback", RELEASE, "1", *rollout)
        with forwarded() as api:
            assert api.get("/reliability/accelerators").is_success
            assert workload(api, job["id"], "completed")
        print(f"Helm rollback restored recovery configuration in {monotonic() - started:.2f} seconds", flush=True)
    finally:
        if tried_install and helm("status", RELEASE, check=False).returncode == 0:
            helm("uninstall", RELEASE, *rollout)
    assert not kubectl("-n", NAMESPACE, "get", "deployment", NAME, "--ignore-not-found", "-o", "name")
    assert kubectl("-n", NAMESPACE, "get", "pvc", NAME, "-o", "jsonpath={.status.phase}") == "Bound"
    assert not kubectl("-n", "fleetpilot-lab", "get", "rolebinding", f"{NAMESPACE}-{NAME}",
                       "--ignore-not-found", "-o", "name")
    print("Helm release removed. Dedicated PVC retained and lab RBAC binding removed.", flush=True)


if __name__ == "__main__":
    main()
