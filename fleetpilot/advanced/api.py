"""Advanced simulator API, diagnostics and synthetic metrics."""

from statistics import mean
from typing import Annotated

from fastapi import APIRouter, HTTPException, Query, Request
from prometheus_client import CollectorRegistry, Gauge, generate_latest
from pydantic import Field

from .engine import Engine
from .schema import Fault, Input, RequestSpec

router = APIRouter(prefix="/advanced", tags=["advanced simulation"])


class Advance(Input):
    advance_ms: int = Field(ge=0, le=120_000)


class FaultRequest(Input):
    action: Fault


def engine(request: Request) -> Engine:
    return request.app.state.advanced


@router.get("/memory")
def memory(request: Request) -> list[dict]:
    return [{"gpu": gpu["id"], "synthetic": True, **gpu["memory"],
             "peak_allocated_mib": gpu["peak_allocated_mib"], "peak_fragmented_mib": gpu["peak_fragmented_mib"]}
            for gpu in engine(request).snapshot()["gpus"]]


@router.get("/placements")
def placements(request: Request) -> list[dict]:
    return [{"gpu": gpu["id"], "health": gpu["health"], "models": gpu["placements"]}
            for gpu in engine(request).snapshot()["gpus"]]


@router.post("/placements/{gpu_id}/{model}/unload")
def unload(request: Request, gpu_id: str, model: str) -> dict:
    try:
        return engine(request).unload(gpu_id, model)
    except KeyError:
        raise HTTPException(404, "unknown GPU or resident model") from None
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from None


@router.get("/kv-cache")
def cache(request: Request) -> list[dict]:
    simulator = engine(request)
    return [{"gpu": gpu["id"], "synthetic": True, "page_mib": simulator.config.page_mib,
             "available_pages": gpu["memory"]["available_pages"], **gpu["cache"]}
            for gpu in simulator.snapshot()["gpus"]]


@router.get("/batches")
def batches(request: Request) -> dict:
    view = engine(request).snapshot()
    del view["jobs"]
    return view


@router.post("/batches/advance")
def advance(request: Request, body: Advance) -> dict:
    return engine(request).advance(body.advance_ms)


@router.post("/jobs", status_code=201)
def submit(request: Request, body: RequestSpec) -> dict:
    return engine(request).submit(body)


@router.get("/jobs/{job_id}")
def job(request: Request, job_id: str) -> dict:
    for item in engine(request).snapshot()["jobs"]:
        if item["id"] == job_id:
            return item
    raise HTTPException(404, "unknown advanced job")


@router.post("/jobs/{job_id}/cancel")
def cancel(request: Request, job_id: str) -> dict:
    try:
        return engine(request).cancel(job_id)
    except KeyError:
        raise HTTPException(404, "unknown advanced job") from None


@router.post("/gpus/{gpu_id}/fault")
def fault(request: Request, gpu_id: str, body: FaultRequest) -> dict:
    try:
        return engine(request).fault(gpu_id, body.action)
    except KeyError:
        raise HTTPException(404, "unknown simulated GPU") from None
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from None


@router.get("/decisions")
def decisions(request: Request, after: Annotated[int, Query(ge=0, le=2**63-1)] = 0,
              limit: Annotated[int, Query(ge=1, le=1000)] = 100) -> list[dict]:
    return engine(request).history(after, limit)


@router.get("/recommendations")
def recommendations(request: Request) -> list[dict]:
    result = []
    for gpu in engine(request).snapshot()["gpus"]:
        evidence = gpu["memory"]
        if gpu["health"] != "healthy":
            result.append({"gpu": gpu["id"], "action": "inspect_simulated_gpu", "health": gpu["health"]})
        if gpu["cache"]["allocation_failures"] or gpu["placement_memory_denials"]:
            result.append({"gpu": gpu["id"], "action": "reduce_slots_or_context_limit",
                           "allocation_failures": gpu["cache"]["allocation_failures"],
                           "placement_memory_denials": gpu["placement_memory_denials"]})
        if evidence["available_mib"] and evidence["fragmented_mib"] >= evidence["available_mib"] / 3:
            result.append({"gpu": gpu["id"], "action": "unload_idle_residents_if_contiguous_space_needed",
                           "fragmented_mib": evidence["fragmented_mib"],
                           "largest_free_mib": evidence["largest_free_mib"]})
    return result


def metrics(view: dict) -> bytes:
    registry = CollectorRegistry()
    for suffix, description, read in (
        ("allocated_mib", "Allocated VRAM in MiB", lambda gpu: gpu["memory"]["allocated_mib"]),
        ("memory_pressure_ratio", "Allocated fraction of usable VRAM",
         lambda gpu: gpu["memory"]["allocated_mib"] /
         (gpu["memory"]["capacity_mib"] - gpu["memory"]["reserved_mib"])),
        ("fragmented_mib", "Free VRAM outside the largest free extent", lambda gpu: gpu["memory"]["fragmented_mib"]),
        ("kv_pages", "Active and retained KV pages", lambda gpu: gpu["cache"]["active_pages"] + gpu["cache"]["idle_pages"]),
        ("kv_hit_ratio", "Admitted prefix lookup hit ratio", lambda gpu: gpu["cache"]["hit_rate"]),
        ("kv_allocation_failures", "KV growth failures and injected OOM faults",
         lambda gpu: gpu["cache"]["allocation_failures"]),
        ("batch_size", "Active simulated requests", lambda gpu: len(gpu["active"])),
        ("model_load_seconds", "Cumulative completed model load time", lambda gpu: gpu["model_load_ms"] / 1000),
        ("compute_ratio", "Fraction of configured token capacity used", lambda gpu: gpu["compute_utilization"]),
    ):
        gauge = Gauge(f"fleetpilot_advanced_sim_{suffix}", f"Simulated {description}", ["gpu"], registry=registry)
        for gpu in view["gpus"]:
            gauge.labels(gpu["id"]).set(read(gpu))
    terminal = [job for job in view["jobs"] if job["finished_ms"] is not None]
    Gauge("fleetpilot_advanced_sim_queue_seconds", "Mean accumulated simulated queue wait for terminal jobs",
          registry=registry).set(mean(job["queue_wait_ms"] for job in terminal) / 1000 if terminal else 0)
    Gauge("fleetpilot_advanced_sim_output_tokens_per_second", "Completed output tokens per logical second",
          registry=registry).set(sum(job["decoded"] for job in terminal if job["status"] == "completed")
                                 * 1000 / view["now_ms"] if view["now_ms"] else 0)
    failures = Gauge("fleetpilot_advanced_sim_scheduling_failures", "Simulated terminal scheduling failures",
                     ["status"], registry=registry)
    for status in ("rejected", "expired", "failed"):
        failures.labels(status).set(view["counts"].get(status, 0))
    return generate_latest(registry)
