"""Provision and operate only the dedicated local Kind cluster."""

import argparse
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from uuid import UUID

from .client import validate_config
from .schema import CLUSTER, HEALTH, NAMESPACE, POOL, PROFILE, RESOURCE

ROOT = Path(__file__).resolve().parents[2]
DIRECTORY = ROOT / "artifacts" / "kind-lab"
ADMIN = DIRECTORY / "admin.kubeconfig"
CONTROLLER = DIRECTORY / "controller.kubeconfig"
MARKER = DIRECTORY / "identity.json"
CONTEXT = f"kind-{CLUSTER}"
WORKERS = {f"{CLUSTER}-worker": "gpu-a", f"{CLUSTER}-worker2": "gpu-b"}
NODE_IMAGE = "kindest/node:v1.34.11@sha256:44e222ee2132dab25ff87301682f89eb82c7880ea3a1bf543bfe9708fd08d67d"
WORKLOAD_IMAGE = "busybox:1.37.0"


def command(*args):
    env = {**os.environ, "KUBECONFIG": str(ADMIN), "KIND_EXPERIMENTAL_PROVIDER": "docker"}
    return subprocess.run(args, env=env, check=True, capture_output=True, text=True, timeout=360).stdout.strip()


def kubectl(*args):
    return command("kubectl", "--kubeconfig", str(ADMIN), "--context", CONTEXT, *args)


def local_docker():
    host = os.environ.get("DOCKER_HOST") if not os.environ.get("DOCKER_CONTEXT") else None
    if not host:
        host = command("docker", "context", "inspect", "--format", "{{.Endpoints.docker.Host}}")
    if not host.startswith(("unix://", "npipe://")):
        raise ValueError("the lab requires a local Docker socket")


def cluster_config():
    import yaml

    local_docker()
    if ADMIN.is_symlink():
        raise ValueError("lab admin kubeconfig must be a local file")
    saved = yaml.safe_load(ADMIN.read_text())
    local = yaml.safe_load(command("kind", "get", "kubeconfig", "--name", CLUSTER))
    # Compare credentials as well as TLS endpoint, before passing anything to kubectl.
    if saved != local or saved["current-context"] != CONTEXT:
        raise ValueError("admin kubeconfig does not match this dedicated Kind cluster")
    config = saved["clusters"][0]["cluster"]
    candidate = {
        "current-context": CONTEXT, "clusters": [{"name": CONTEXT, "cluster": config}],
        "contexts": [{"name": CONTEXT, "context": {"cluster": CONTEXT, "namespace": NAMESPACE,
                                                   "user": "fleetpilot-controller"}}],
        "users": [{"name": "fleetpilot-controller", "user": {"token": "bootstrap-validation"}}],
        "fleetpilot-namespace-uid": "00000000-0000-0000-0000-000000000000",
    }
    validate_config(candidate)
    return candidate


def namespace_uid(namespace):
    response = json.loads(kubectl("get", "namespace", namespace, "-o", "json"))
    return str(UUID(response["metadata"]["uid"]))


def verify():
    config = cluster_config()
    identity = json.loads(MARKER.read_text())
    if namespace_uid("kube-system") != identity["system"]:
        raise ValueError("local Kind identity changed")
    if "lab" in identity:
        if namespace_uid(NAMESPACE) != identity["lab"]:
            raise ValueError("FleetPilot lab namespace identity changed")
        config["fleetpilot-namespace-uid"] = identity["lab"]
    return config, identity


def write_private(path, data):
    temporary = path.with_suffix(".tmp")
    descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w") as stream:
        json.dump(data, stream, indent=2)
    temporary.replace(path)


def create():
    local_docker()
    command("docker", "info", "--format", "{{.ServerVersion}}")
    if CLUSTER in command("kind", "get", "clusters").splitlines():
        raise ValueError("the lab name already exists; refusing to adopt or replace it")
    if DIRECTORY.exists():
        raise ValueError(f"lab state already exists at {DIRECTORY}")
    DIRECTORY.mkdir(mode=0o700, parents=True)
    command("kind", "create", "cluster", "--name", CLUSTER, "--kubeconfig", str(ADMIN),
            "--image", NODE_IMAGE, "--config", str(ROOT / "deploy/kind/cluster.yaml"), "--wait", "120s",
            "--retain")
    ADMIN.chmod(0o600)
    cluster_config()
    write_private(MARKER, {"system": namespace_uid("kube-system")})
    configure()


def configure():
    _, identity = verify()
    nodes = json.loads(kubectl("get", "nodes", "-o", "json"))["items"]
    if {node["metadata"]["name"] for node in nodes} != {*WORKERS, f"{CLUSTER}-control-plane"}:
        raise ValueError("unexpected nodes in the dedicated Kind cluster")
    kubectl("apply", "-f", str(ROOT / "deploy/kind/rbac.yaml"))
    if "lab" not in identity:
        write_private(MARKER, {**identity, "lab": namespace_uid(NAMESPACE)})
    # Export a single platform so Docker's containerd store cannot leave
    # references to absent image variants in the archive.
    worker = next(node for node in nodes if node["metadata"]["name"] in WORKERS)
    architecture = worker["status"]["nodeInfo"]["architecture"]
    platform = f"linux/{architecture}"
    command("docker", "pull", "--platform", platform, WORKLOAD_IMAGE)
    with TemporaryDirectory(dir=DIRECTORY) as directory:
        archive = str(Path(directory) / "busybox.tar")
        command("docker", "image", "save", "--platform", platform, "--output", archive, WORKLOAD_IMAGE)
        command("kind", "load", "image-archive", archive, "--name", CLUSTER)
    for worker, profile in WORKERS.items():
        kubectl("taint", "node", worker, f"{POOL}=true:NoSchedule", "--overwrite")
        kubectl("label", "node", worker, f"{POOL}=true", f"{PROFILE}={profile}", f"{HEALTH}=healthy",
                "--overwrite")
        patch = json.dumps({"status": {"capacity": {RESOURCE: "2"}}})
        kubectl("patch", "node", worker, "--subresource=status", "--type=merge", "-p", patch)
    kubectl("wait", "nodes", *WORKERS, f"--for=jsonpath={{.status.allocatable.fleetpilot\\.dev/virtual-gpu}}=2",
            "--timeout=90s")
    token()


def token():
    config, identity = verify()
    if "lab" not in identity:
        raise ValueError("configure the lab before issuing a controller token")
    config.update(apiVersion="v1", kind="Config")
    config["users"][0]["user"]["token"] = kubectl("-n", NAMESPACE, "create", "token", "fleetpilot-controller",
                                                  "--duration=8h")
    write_private(CONTROLLER, config)


def fault(worker, action):
    _, identity = verify()
    if "lab" not in identity or worker not in WORKERS:
        raise ValueError("faults require a configured lab worker")
    if action in {"cordon", "uncordon"}:
        kubectl(action, worker)
    elif action in {"fail", "recover"}:
        health = "failed" if action == "fail" else "healthy"
        kubectl("label", "node", worker, f"{HEALTH}={health}", "--overwrite")
    else:
        raise ValueError("unknown lab fault action")


def delete():
    verify()
    command("kind", "delete", "cluster", "--name", CLUSTER, "--kubeconfig", str(ADMIN))
    CONTROLLER.unlink(missing_ok=True)
    MARKER.unlink()
    ADMIN.unlink(missing_ok=True)
    DIRECTORY.rmdir()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("create", "configure", "token", "delete", "fault"))
    parser.add_argument("--worker", choices=WORKERS)
    parser.add_argument("--fault", choices=("cordon", "uncordon", "fail", "recover"))
    parser.add_argument("--confirm", help=f"enter {CLUSTER} for fault injection or teardown")
    args = parser.parse_args()
    os.umask(0o077)
    if args.action in {"delete", "fault"} and args.confirm != CLUSTER:
        parser.error(f"--confirm {CLUSTER} is required")
    try:
        if args.action == "fault":
            if not args.worker or not args.fault:
                parser.error("fault requires --worker and --fault")
            fault(args.worker, args.fault)
        else:
            {"create": create, "configure": configure, "token": token, "delete": delete}[args.action]()
    except subprocess.CalledProcessError as error:
        parser.exit(1, f"{error.cmd[0]} {error.cmd[1]} failed: {error.stderr.strip()}\n")
    except (OSError, ValueError, subprocess.TimeoutExpired) as error:
        parser.exit(1, f"{error}\n")


if __name__ == "__main__":
    main()
