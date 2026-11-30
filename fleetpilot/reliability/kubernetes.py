"""Classify workload observations made through the restricted Kind client."""

from fleetpilot.kube.schema import RESOURCE


def classify(job, pods, node):
    if node and not node.ready:
        return "node_not_ready", {"node": node.name}
    if node and not node.available:
        return "accelerator_unavailable", {"node": node.name}
    for pod in pods:
        status = pod.get("status", {})
        for container in status.get("containerStatuses", []):
            state = container.get("state", {})
            waiting = state.get("waiting", {}).get("reason")
            if waiting == "CrashLoopBackOff":
                return "crash_loop_backoff", {"reason": waiting}
            terminated = state.get("terminated", {})
            if terminated.get("exitCode", 0):
                return "pod_failed", {key: terminated[key] for key in ("exitCode", "reason") if key in terminated}
        if status.get("phase") == "Failed":
            return "pod_failed", {"reason": status.get("reason")}
    for condition in (job or {}).get("status", {}).get("conditions", []):
        if condition["type"] in {"Failed", "FailureTarget"} and condition["status"] == "True":
            return "job_failed", {"reason": condition.get("reason")}
    for pod in pods:
        status = pod.get("status", {})
        if status.get("phase") == "Pending":
            for condition in status.get("conditions", []):
                if condition.get("reason") == "Unschedulable":
                    message = condition.get("message") or ""
                    return ("virtual_accelerator_unschedulable" if RESOURCE in message else "pod_unschedulable",
                            {"message": message})
            return "pod_pending", {}
    return None
