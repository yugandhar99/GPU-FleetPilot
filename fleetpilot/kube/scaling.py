"""Persistent queue-driven concurrency policy for independent one-pod Jobs."""

from .schema import Policy


def recommend(policy: Policy, previous: dict | None, *, now: float, queued: int,
              active: int, capacity: int) -> dict:
    ceiling = min(policy.maximum, capacity)
    floor = min(policy.minimum, ceiling)
    demand = min(ceiling, max(floor, queued + active))
    old = previous or {"replicas": floor, "changed_at": now, "high_samples": 0, "low_since": None}
    target = old["replicas"]
    high = old["high_samples"] + 1 if demand > target else 0
    low = (old["low_since"] if old["low_since"] is not None else now) if demand < target else None
    cooled = now - old["changed_at"] >= policy.cooldown
    reason = "stable" if demand == target else "stabilizing"
    if target > ceiling:
        target, reason = ceiling, "capacity_lost"
    elif target < floor:
        target, reason = floor, "minimum"
    elif cooled and high >= policy.upscale_samples:
        target, reason = demand, "queue_pressure"
    elif cooled and low is not None and now - low >= policy.stabilization:
        target, reason = demand, "idle"
    changed = target != old["replicas"]
    return {"at": now, "replicas": target, "desired": demand, "capacity": capacity, "queued": queued,
            "active": active, "reason": reason, "changed_at": now if changed else old["changed_at"],
            "high_samples": 0 if changed else high, "low_since": None if changed else low}
