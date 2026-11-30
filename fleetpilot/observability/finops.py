"""Illustrative logical accelerator economics and bounded attribution."""

from typing import Annotated

from pydantic import Field, model_validator

from fleetpilot.advanced.schema import Input, Name

Rate = Annotated[float, Field(ge=0, le=100_000, allow_inf_nan=False)]


class Policy(Input):
    rates: dict[Name, Rate] = Field(default_factory=dict, max_length=16)
    tenant_aliases: dict[str, Name] = Field(default_factory=dict, max_length=12)
    budget_usd: Rate = 0.03
    online_slo_ms: int = Field(default=250, ge=1, le=120_000)
    kube_stalled_seconds: float = Field(default=10.0, gt=0, le=600)

    @model_validator(mode="after")
    def aliases(self):
        if "other" in self.tenant_aliases.values():
            raise ValueError("other is reserved for aggregated tenants")
        return self


def ratio(numerator, denominator):
    return numerator / denominator if denominator else None


def bucket(policy, tenant):
    return policy.tenant_aliases.get(tenant, "other")


def estimate(view, config, policy, recovery=None):
    elapsed = view["now_ms"] / 1000
    gpus = {}
    for gpu in view["gpus"]:
        identity = gpu["id"]
        rate = policy.rates.get(identity, config.gpus[identity].hourly_usd)
        hourly = rate / 3600
        busy = gpu["busy_seconds"]
        gpus[identity] = {
            "hourly_usd": rate, "utilized_usd": busy * hourly, "idle_usd": max(0, elapsed - busy) * hourly,
            "batching_potential_usd": gpu.get("overlapped_slot_seconds", 0) * hourly,
        }
    completed = [job for job in view["jobs"] if job["status"] == "completed"]
    output = sum(job["decoded"] for job in completed)
    utilized = sum(item["utilized_usd"] for item in gpus.values())
    idle = sum(item["idle_usd"] for item in gpus.values())
    model_loads = sum(gpu["model_loads"] for gpu in view["gpus"])
    load_cost = sum(gpu["model_load_ms"] * gpus[gpu["id"]]["hourly_usd"] / 3_600_000 for gpu in view["gpus"])
    tenants, models = {}, {}
    for job in (recovery or {}).get("jobs", {}).values():
        # Recovery attempt costs are recorded with the recovery engine's profile rates.
        request = job["request"]
        alias = bucket(policy, request["tenant"])
        tenants[alias] = tenants.get(alias, 0) + job["cost"]
        model = request["model"] if request["model"] in config.models else "other"
        models[model] = models.get(model, 0) + job["cost"]

    return {"source": "synthetic", "logical_elapsed_seconds": elapsed, "gpus": gpus,
            "utilized_usd": utilized, "idle_usd": idle, "budget_usd": policy.budget_usd,
            "cost_per_request_usd": ratio(utilized + idle, len(completed)),
            "cost_per_million_output_tokens_usd": ratio((utilized + idle) * 1_000_000, output),
            "model_reuse_potential_usd": max(0, len(completed) - model_loads) * (ratio(load_cost, model_loads) or 0),
            "batching_potential_usd": sum(item["batching_potential_usd"] for item in gpus.values()),
            "recovery_by_tenant_usd": tenants, "recovery_by_model_usd": models,
            "failed_recovery_usd": sum(job.get("failure_cost", 0) for job in (recovery or {}).get("jobs", {}).values()),
            "advanced_failed_attempts": sum(job["requeues"] for job in view["jobs"]),
            "advanced_deadline_attainment": ratio(sum(job["status"] == "completed"
                and job["finished_ms"] - job["submitted_ms"] <= job["deadline_ms"]
                for job in view["jobs"] if job["finished_ms"] is not None),
                sum(job["finished_ms"] is not None and job["status"] != "cancelled" for job in view["jobs"])),
            }
