"""Summaries derived from durable synthetic workload records."""

from collections import defaultdict
from math import ceil
from statistics import mean


def summarize(snapshot):
    jobs = list(snapshot["jobs"].values())
    completed = [job for job in jobs if job["status"] == "completed"]
    failed = [job for job in jobs if job["status"] == "dead_letter"]
    recovered = sorted(job["recovery_seconds"] for job in completed if job["recovery_seconds"] is not None)
    terminal = completed + failed
    tenants = defaultdict(lambda: [0, 0])
    for job in terminal:
        counts = tenants[job["request"]["tenant"]]
        counts[0] += 1
        counts[1] += int(job["status"] == "completed" and job["finished"] <= job["deadline"])
    rejected = snapshot.get("rejected_by_tenant", {})
    offered_ratios = {tenant: tenants[tenant][1] / (tenants[tenant][0] + rejected.get(tenant, 0))
                      for tenant in tenants.keys() | rejected.keys()}
    ratios = list(offered_ratios.values())
    offered = len(terminal) + snapshot["rejected"]
    return {
        "completed": len(completed), "failed": len(failed), "rejected": snapshot["rejected"],
        "recovered": len(recovered), "mean_recovery_seconds": mean(recovered) if recovered else None,
        "p95_recovery_seconds": recovered[ceil(0.95 * len(recovered)) - 1] if recovered else None,
        "availability": len(completed) / len(terminal) if terminal else None,
        "mean_queue_seconds": mean(job["queue_seconds"] for job in terminal) if terminal else None,
        "retry_attempts": sum(max(0, job["attempt"] - 1) for job in jobs),
        "attempts_per_started_job": (sum(job["attempt"] for job in jobs) /
                                     sum(job["attempt"] > 0 for job in jobs)) if any(
                                         job["attempt"] for job in jobs) else None,
        "lost_steps": sum(job["lost"] for job in jobs),
        "slo_attainment": sum(success for _, success in tenants.values()) / len(terminal) if terminal else None,
        "offered_slo_attainment": sum(success for _, success in tenants.values()) / offered if offered else None,
        "tenant_offered_slo_attainment": dict(sorted(offered_ratios.items())),
        "tenant_fairness": sum(ratios) ** 2 / (len(ratios) * sum(x*x for x in ratios)) if any(ratios) else None,
        "simulated_cost_usd": sum(job["cost"] for job in jobs),
        "simulated_failure_cost_usd": sum(job.get("failure_cost", 0) for job in jobs),
    }


def exposition(store):
    from prometheus_client import CollectorRegistry, Gauge, generate_latest

    registry = CollectorRegistry()
    for name, value in summarize(store.snapshot()).items():
        if isinstance(value, (int, float)):
            Gauge("fleetpilot_recovery_" + name, name.replace("_", " "), registry=registry).set(value)
    return generate_latest(registry)
