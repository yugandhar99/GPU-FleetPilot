"""Official Kubernetes client adapter restricted to the dedicated localhost lab."""

import base64
from hashlib import sha256
from pathlib import Path
from urllib.parse import urlsplit
from uuid import UUID

from .schema import ATTEMPT, CLUSTER, HEALTH, NAMESPACE, OWNER, POOL, PRIORITIES, RESOURCE, TENANT


def job_manifest(job: dict, owner: str) -> dict:
    request = job["request"]
    name = job["name"]
    decision = job["decision"]
    labels = {OWNER: owner, ATTEMPT: name, TENANT: sha256(request["tenant"].encode()).hexdigest()[:32],
              "app.kubernetes.io/name": "fleetpilot-inference"}
    hostname = "kubernetes.io/hostname"
    return {
        "apiVersion": "batch/v1", "kind": "Job",
        "metadata": {"name": name, "namespace": NAMESPACE, "labels": labels},
        "spec": {
            "parallelism": 1, "completions": 1, "backoffLimit": 0, "activeDeadlineSeconds": 180,
            "podReplacementPolicy": "Failed",
            "template": {
                "metadata": {"labels": labels, "annotations": {"fleetpilot.dev/model": request["model"],
                                                       TENANT: request["tenant"]}},
                "spec": {
                    "serviceAccountName": "fleetpilot-workload", "automountServiceAccountToken": False,
                    "restartPolicy": "Never", "priorityClassName": PRIORITIES[request["priority"]],
                    "terminationGracePeriodSeconds": 2,
                    "nodeSelector": {POOL: "true", HEALTH: "healthy"},
                    "tolerations": [{"key": POOL, "operator": "Equal", "value": "true", "effect": "NoSchedule"}],
                    "affinity": {"nodeAffinity": {
                        "requiredDuringSchedulingIgnoredDuringExecution": {"nodeSelectorTerms": [
                            {"matchExpressions": [{"key": hostname, "operator": "In",
                                                   "values": decision["eligible"]}]}]},
                        "preferredDuringSchedulingIgnoredDuringExecution": [
                            {"weight": 100, "preference": {"matchExpressions": [
                                {"key": hostname, "operator": "In", "values": [decision["preferred"]]}]}}],
                    }},
                    "securityContext": {"runAsNonRoot": True, "runAsUser": 65534,
                                        "seccompProfile": {"type": "RuntimeDefault"}},
                    "containers": [{
                        "name": "inference", "image": "busybox:1.37.0", "imagePullPolicy": "Never",
                        "command": ["/bin/sleep", str(request["seconds"])],
                        "securityContext": {"allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True,
                                            "capabilities": {"drop": ["ALL"]}},
                        "resources": {"requests": {RESOURCE: "1", "cpu": "25m", "memory": "16Mi"},
                                      "limits": {RESOURCE: "1", "cpu": "100m", "memory": "32Mi"}},
                    }],
                },
            },
        },
    }


def validate_config(data: dict) -> tuple[str, str, str, str]:
    context_name = f"kind-{CLUSTER}"
    credential_name = "fleetpilot-controller"
    if data.get("current-context") != context_name:
        raise ValueError("expected the dedicated FleetPilot Kind context")
    targets = [item["context"] for item in data["contexts"] if item["name"] == context_name]
    if targets != [{"cluster": context_name, "user": credential_name, "namespace": NAMESPACE}]:
        raise ValueError("expected the dedicated FleetPilot controller identity")
    clusters = [item["cluster"] for item in data["clusters"] if item["name"] == context_name]
    credentials = [item["user"] for item in data["users"] if item["name"] == credential_name]
    if len(clusters) != 1 or len(credentials) != 1:
        raise ValueError("ambiguous FleetPilot lab identity")
    cluster, user = clusters[0], credentials[0]
    if set(cluster) != {"server", "certificate-authority-data"} or set(user) != {"token"}:
        raise ValueError("lab requires embedded TLS trust and a restricted token")
    endpoint = urlsplit(cluster["server"])
    if (endpoint.scheme != "https" or endpoint.hostname != "127.0.0.1" or not endpoint.port
            or endpoint.netloc != f"127.0.0.1:{endpoint.port}" or endpoint.path not in {"", "/"}
            or endpoint.query or endpoint.fragment):
        raise ValueError("FleetPilot requires a localhost HTTPS API server")
    if not base64.b64decode(cluster["certificate-authority-data"], validate=True) or not user["token"]:
        raise ValueError("missing lab CA or token")
    uid = str(UUID(data["fleetpilot-namespace-uid"]))
    return cluster["server"], cluster["certificate-authority-data"], user["token"], uid


class Kubernetes:
    timeout = (3, 5)

    def __init__(self, kubeconfig: str | Path):
        from kubernetes import client
        from kubernetes.config.kube_config import FileOrData
        import yaml

        source = yaml.safe_load(Path(kubeconfig).read_text())
        endpoint, ca, token, self.namespace_uid = validate_config(source)
        configuration = client.Configuration()
        # Avoid inherited proxy settings and any environment-selected context.
        configuration.host = endpoint
        configuration.ssl_ca_cert = FileOrData({"ca-data": ca}, "ca").as_file()
        configuration.api_key["authorization"] = f"Bearer {token}"
        self.connect(configuration)

    @classmethod
    def in_cluster(cls, namespace_uid):
        from kubernetes import client, config

        instance = cls.__new__(cls)
        instance.namespace_uid = str(UUID(namespace_uid))
        configuration = client.Configuration()
        config.load_incluster_config(client_configuration=configuration)
        instance.connect(configuration)
        return instance

    def connect(self, configuration):
        from kubernetes import client
        from kubernetes.client.exceptions import ApiException

        configuration.proxy = None
        configuration.retries = 0
        self.api = client.ApiClient(configuration)
        self.error = ApiException
        self.core = client.CoreV1Api(self.api)
        self.batch = client.BatchV1Api(self.api)
        try:
            self.verify()
        except Exception:
            self.api.close()
            raise

    def verify(self) -> None:
        namespace = self.core.read_namespace(NAMESPACE, _request_timeout=self.timeout)
        if (namespace.metadata.uid != self.namespace_uid
                or (namespace.metadata.labels or {}).get("fleetpilot.dev/lab") != CLUSTER
                or namespace.status.phase != "Active" or namespace.metadata.deletion_timestamp):
            raise ValueError("FleetPilot lab namespace identity does not match kubeconfig")

    def _list(self, method, *args, **kwargs) -> list[dict]:
        result = []
        continuing = None
        while True:
            page = method(*args, **kwargs, limit=200, _continue=continuing, _request_timeout=self.timeout)
            result.extend(self.api.sanitize_for_serialization(item) for item in page.items)
            continuing = page.metadata._continue
            if not continuing:
                return result

    def snapshot(self, owner: str) -> tuple[list[dict], list[dict], list[dict]]:
        self.verify()
        nodes = self._list(self.core.list_node, label_selector=f"{POOL}=true")
        # List Jobs before Pods so foreground deletion observed in the Job list
        # can be checked against an equally recent or newer view of the Pods.
        jobs = self._list(self.batch.list_namespaced_job, NAMESPACE, label_selector=f"{OWNER}={owner}")
        pods = self._list(self.core.list_namespaced_pod, NAMESPACE)
        return nodes, jobs, pods

    def create(self, manifest: dict) -> None:
        try:
            self.batch.create_namespaced_job(NAMESPACE, manifest, _request_timeout=self.timeout)
        except self.error as error:
            if error.status != 409:
                raise
            existing = self.batch.read_namespaced_job(manifest["metadata"]["name"], NAMESPACE,
                                                      _request_timeout=self.timeout)
            if any((existing.metadata.labels or {}).get(key) != manifest["metadata"]["labels"][key]
                   for key in (OWNER, ATTEMPT, TENANT)):
                raise ValueError("Job name conflict with an unrelated workload") from error

    def delete(self, name: str, uid: str) -> None:
        try:
            self.batch.delete_namespaced_job(name, NAMESPACE, _request_timeout=self.timeout, body={
                "propagationPolicy": "Foreground", "preconditions": {"uid": uid},
            })
        except self.error as error:
            if error.status != 404:
                raise

    def close(self) -> None:
        self.api.close()
