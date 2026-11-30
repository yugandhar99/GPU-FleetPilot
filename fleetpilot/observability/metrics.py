"""Low-cardinality online, synthetic, and Kubernetes metrics."""

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram, generate_latest
from prometheus_client.core import CounterMetricFamily, HistogramMetricFamily

from .finops import bucket, estimate

OUTCOMES = ("completed", "failed", "expired", "interrupted", "cancelled")
REASONS = ("oom", "device_reset", "memory_corruption", "thermal_throttling", "hardware_unavailable",
           "worker_crash", "model_load_failure", "worker_lease_expired", "workload_deadline", "other")
HEALTH = ("healthy", "degraded", "unavailable", "recovering", "quarantined")
RECOVERY_BUCKETS = (0.25, 0.5, 1, 2, 5, 10, 20, 60, 120)


class Online:
    def __init__(self, policy, registry):
        self.policy = policy
        prefix = "fleetpilot_observe_inference_"
        self.requests = Counter(prefix + "admission", "Online submissions by admission outcome",
                                ["outcome"], registry=registry)
        for outcome in ("accepted", "duplicate", "rejected"):
            self.requests.labels(outcome)
        self.terminal = Counter(prefix + "terminal", "Online terminal inference jobs",
                                ["outcome"], registry=registry)
        for outcome in OUTCOMES:
            self.terminal.labels(outcome)
        self.slo = Counter(prefix + "slo", "Online terminal SLO samples by configured tenant alias",
                           ["tenant", "outcome"], registry=registry)
        self.retries = Counter(prefix + "retries", "Safe retry attempts admitted", registry=registry)
        self.uncertain = Counter(prefix + "uncertain", "Terminal ambiguous online executions", registry=registry)
        self.output_rate = Histogram(prefix + "output_tokens_per_second", "Reported output tokens per execution second",
                                     buckets=(1, 5, 10, 25, 50, 100, 250, 1000, 5000), registry=registry)

    def finish(self, row):
        self.terminal.labels(row["status"]).inc()
        if row["ambiguous"]:
            self.uncertain.inc()
        if row["status"] != "cancelled":
            met = row["status"] == "completed" and row["latency_ms"] <= min(
                row["deadline_ms"], self.policy.online_slo_ms)
            self.slo.labels(bucket(self.policy, row["tenant"]), "met" if met else "missed").inc()
        if row["tokens_per_second"] is not None:
            self.output_rate.observe(row["tokens_per_second"])


class Persisted:
    def __init__(self):
        self.families = {}

    def counter(self, name, help_text, values, labels=()):
        family = CounterMetricFamily(name, help_text, labels=labels)
        for label, amount in values.items():
            family.add_metric(label, amount)
        self.families[name] = family

    def histogram(self, name, help_text, values):
        buckets = [(str(limit), sum(value <= limit for value in values)) for limit in RECOVERY_BUCKETS]
        family = HistogramMetricFamily(name, help_text, [*buckets, ("+Inf", len(values))], sum(values))
        self.families[name] = family

    def collect(self):
        yield from self.families.values()


def exposition(view, config, policy, recovery=None, recovery_events=None, kube=None):
    registry = CollectorRegistry()
    persisted = Persisted()
    stage = "fleetpilot_observe_"

    def gauge(name, description, values, labels=()):
        metric = Gauge(name, description, labels, registry=registry)
        for label, value in values.items():
            if value is not None:
                (metric.labels(*label) if labels else metric).set(value)

    gpus = view["gpus"]
    persisted.counter(stage + "sim_time_seconds", "Elapsed synthetic simulator clock",
                      {(): view["now_ms"] / 1000})
    for metric, category in (("reserved", "reserved_mib"), ("available", "available_mib"),
                             ("capacity", "capacity_mib")):
        gauge(stage + "sim_vram_" + metric + "_mib", "Simulated VRAM " + metric + " in MiB",
              {(gpu["id"],): gpu["memory"][category] for gpu in gpus}, ("gpu",))
    gauge(stage + "sim_vram_category_mib", "Simulated VRAM allocation in MiB by category",
          {(gpu["id"], category): amount for gpu in gpus
           for category, amount in gpu["memory"]["categories_mib"].items()}, ("gpu", "category"))
    gauge(stage + "sim_slots", "Simulated configured, occupied and available job slots",
          {(gpu["id"], kind): amount for gpu in gpus
           for kind, amount in (("capacity", gpu["slots"]), ("active", len(gpu["active"])),
                                ("free", gpu["slots"] - len(gpu["active"])
                                 if gpu["health"] in {"healthy", "slow"} else 0))}, ("gpu", "kind"))
    gauge(stage + "sim_resident_models", "Simulated resident model count by state",
          {(gpu["id"], state): sum(model["state"] == state for model in gpu["placements"].values())
           for gpu in gpus for state in ("ready", "loading")}, ("gpu", "state"))
    for name, read in (
        ("batch_efficiency_ratio", lambda gpu: gpu["mean_batch_size"] / gpu["slots"]),
        ("temperature_celsius", lambda gpu: 35 + 40 * gpu["compute_utilization"] + 10 * (gpu["health"] == "slow")),
        ("power_watts", lambda gpu: 35 + 165 * gpu["compute_utilization"]),
        ("mean_model_load_seconds", lambda gpu: gpu["model_load_ms"] / max(1, gpu["model_loads"]) / 1000),
    ):
        gauge(stage + "sim_" + name, "Synthetic profile indicator " + name,
              {(gpu["id"],): read(gpu) for gpu in gpus}, ("gpu",))
    for name, read in (
        ("kv_allocation_failures", lambda gpu: gpu["cache"]["allocation_failures"]),
        ("memory_placement_denials", lambda gpu: gpu["placement_memory_denials"]),
        ("model_evictions", lambda gpu: gpu["model_evictions"]),
        ("prefill_tokens", lambda gpu: gpu.get("prefill_work_tokens", 0)),
        ("decode_tokens", lambda gpu: gpu.get("decode_work_tokens", 0)),
    ):
        persisted.counter(stage + "sim_" + name, "Durable synthetic " + name,
                          {(gpu["id"],): read(gpu) for gpu in gpus}, ("gpu",))

    recovery = recovery or {"jobs": {}, "accelerators": {}}
    accelerators, jobs = recovery["accelerators"], list(recovery["jobs"].values())
    states = {}
    for gpu in gpus:
        reliability = accelerators.get(gpu["id"], {}).get("state", "healthy")
        advanced = {"healthy": "healthy", "slow": "degraded"}.get(gpu["health"], "unavailable")
        severity = ("healthy", "degraded", "recovering", "unavailable", "quarantined")
        states[gpu["id"]] = max(reliability, advanced, key=severity.index)
    gauge(stage + "sim_accelerator_health", "Synthetic one-hot accelerator state",
          {(gpu["id"], health): int(health == states[gpu["id"]])
           for gpu in gpus for health in HEALTH}, ("gpu", "state"))
    unhealthy = sum(gpu["slots"] for gpu in gpus if states[gpu["id"]] != "healthy")
    gauge(stage + "unhealthy_capacity_slots", "Slots on nonhealthy synthetic accelerators", {(): unhealthy})
    gauge(stage + "quarantined_capacity_slots", "Slots on quarantined synthetic accelerators",
          {(): sum(gpu["slots"] for gpu in gpus if accelerators.get(gpu["id"], {}).get("state") == "quarantined")})
    gauge(stage + "recovery_worker_leases", "Current synthetic worker leases by expiry state",
          {(key,): recovery.get("lease_counts", {}).get(key, 0) for key in ("live", "expired")}, ("state",))
    gauge(stage + "recovery_dead_letters", "Synthetic dead-letter queue size",
          {(): sum(job["status"] == "dead_letter" for job in jobs)})
    persisted.counter(stage + "recovery_heartbeats", "Accepted synthetic worker heartbeats",
                      {(): sum(job.get("heartbeats", 0) for job in jobs)})
    reason_counts = recovery_events or {}
    persisted.counter(stage + "recovery_incidents", "Synthetic fault and lease incident signals",
                      {(reason,): reason_counts.get(reason, 0) for reason in REASONS}, ("reason",))
    persisted.counter(stage + "recovery_failovers", "Synthetic leases moved to another accelerator",
                      {(): recovery.get("failovers", 0)})
    persisted.counter(stage + "recovery_outcomes", "Terminal synthetic workloads after a failed attempt",
                      {(status,): sum(job["status"] == status and job["failures"] > 0 for job in jobs)
                       for status in ("completed", "dead_letter")}, ("outcome",))
    persisted.histogram(stage + "recovery_duration_seconds", "Synthetic first failure to recovered result",
                        [job["recovery_seconds"] for job in jobs if job["recovery_seconds"] is not None])

    if kube is not None:
        gauge(stage + "kube_slots", "Observed dedicated Kind virtual slots",
              {(key,): kube[key] for key in ("advertised", "consumed", "free")}, ("kind",))
        gauge(stage + "kube_stalled_workloads", "Dedicated Kind workloads pending beyond observation threshold",
              {(): kube["stalled"]})
        for name in ("job_failures", "retries", "reconciliation_failures", "failovers"):
            persisted.counter(stage + "kube_" + name, "Durable dedicated Kind " + name, {(): kube[name]})
        persisted.histogram(stage + "kube_recovery_seconds", "Observed dedicated Kind failure to result",
                            kube["recovery_seconds"])

    report = estimate(view, config, policy, recovery)
    gauge("fleetpilot_finops_hourly_usd", "Illustrative simulator capacity rate per hour",
          {(gpu,): item["hourly_usd"] for gpu, item in report["gpus"].items()}, ("gpu",))
    gauge("fleetpilot_finops_estimated_usd", "Illustrative GPU logical cost and counterfactual estimates",
          {(key,): report[field] for key, field in (("idle", "idle_usd"), ("utilized", "utilized_usd"),
           ("batching_potential", "batching_potential_usd"), ("reuse_potential", "model_reuse_potential_usd"),
           ("failed_recovery", "failed_recovery_usd"))}, ("kind",))
    for name, field in (("cost_per_request_usd", "cost_per_request_usd"),
                        ("cost_per_million_tokens_usd", "cost_per_million_output_tokens_usd"),
                        ("budget_usd", "budget_usd"), ("advanced_deadline_attainment", "advanced_deadline_attainment")):
        gauge("fleetpilot_finops_" + name, "Illustrative logical " + name, {(): report[field]})
    for dimension in ("tenant", "model"):
        gauge("fleetpilot_finops_recovery_" + dimension + "_usd", "Illustrative recovery spending by " + dimension,
              {(key,): value for key, value in report["recovery_by_" + dimension + "_usd"].items()}, (dimension,))
    registry.register(persisted)
    return generate_latest(registry)
