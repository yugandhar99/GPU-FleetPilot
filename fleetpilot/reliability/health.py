"""Health hysteresis shared by synthetic accelerators and inference breakers."""

from typing import Literal

from pydantic import Field

from fleetpilot.advanced.schema import Input

Signal = Literal["oom", "device_reset", "memory_corruption", "thermal_throttling",
                 "hardware_unavailable", "worker_crash", "model_load_failure"]
CRITICAL = {"device_reset", "hardware_unavailable", "worker_crash"}


class HealthPolicy(Input):
    failures: int = Field(default=2, ge=1, le=20)
    successes: int = Field(default=2, ge=1, le=20)
    cooldown: float = Field(default=2.0, ge=0, le=3600)


def initial():
    return {"state": "healthy", "failures": 0, "successes": 0, "until": 0.0}


def observe(previous, signal, now, policy, *, acknowledge=False):
    health = previous.copy()
    state = health["state"]
    if state == "quarantined":
        if acknowledge:
            health.update(state="recovering", failures=0, successes=0, until=now + policy.cooldown)
        return health
    if signal:
        failures = health["failures"] + 1
        if signal == "memory_corruption":
            state = "quarantined"
        elif signal in CRITICAL or failures >= policy.failures or state in {"recovering", "unavailable"}:
            state = "unavailable"
        else:
            state = "degraded"
        health.update(state=state, failures=failures, successes=0, until=now + policy.cooldown)
    elif state != "healthy" and now >= health["until"]:
        successes = health["successes"] + 1
        if successes >= policy.successes:
            return initial()
        health.update(state="recovering", successes=successes)
    return health
