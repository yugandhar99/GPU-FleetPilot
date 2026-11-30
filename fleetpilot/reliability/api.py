"""Opt-in reliability APIs for the trusted local operator."""

import asyncio
from contextlib import asynccontextmanager
import os
from uuid import uuid4

from fastapi import APIRouter, HTTPException, Query, Request
from pydantic import Field

from fleetpilot.advanced.schema import Input, Name
from .health import Signal
from .metrics import summarize
from .store import Conflict, Policy, Recovery, Workload

router = APIRouter(prefix="/reliability")


class Fault(Input):
    signal: Signal
    confirm: bool = Field(default=False)


class Review(Input):
    evidence: str = Field(min_length=1, max_length=1000)
    confirm: bool = Field(default=False)


@asynccontextmanager
async def runtime(app, path, config, policy):
    app.state.recovery = store = Recovery(path, policy, config) if policy else None
    if store is None:
        yield
        return
    worker = uuid4().hex
    active = {}
    stop = asyncio.Event()

    def tick():
        for name in store.config.gpus:
            store.fault(name, None)
        for identifier, lease in list(active.items()):
            try:
                current = store.advance(lease, checkpoint=lease["progress"] + 1, apply_throttling=True)
            except Conflict:
                del active[identifier]
            else:
                if current["status"] == "completed":
                    del active[identifier]
                else:
                    active[identifier] = current
        while lease := store.claim(worker):
            active[lease["id"]] = lease

    async def run():
        while not stop.is_set():
            await asyncio.to_thread(tick)
            try:
                await asyncio.wait_for(stop.wait(), timeout=min(policy.poll, policy.lease / 2))
            except TimeoutError:
                continue

    task = app.state.recovery_task = asyncio.create_task(run())
    try:
        yield
    finally:
        stop.set()
        await task


def policy_from_env():
    raw = os.environ.get("FLEETPILOT_RECOVERY_POLICY")
    return Policy.model_validate_json(raw) if raw is not None else None


def service(request):
    if (store := request.app.state.recovery) is None:
        raise HTTPException(503, "reliability mode is disabled")
    return store


@router.get("/accelerators")
def accelerators(request: Request):
    return {"source": "synthetic", "accelerators": service(request).snapshot()["accelerators"]}


@router.post("/accelerators/{name}/fault")
def fault(request: Request, name: Name, body: Fault):
    store = service(request)
    if not body.confirm:
        raise HTTPException(400, "explicit synthetic fault confirmation required")
    if name not in store.config.gpus:
        raise HTTPException(404, "unknown accelerator")
    return {"source": "synthetic", "health": store.fault(name, body.signal)}


@router.post("/accelerators/{name}/recover")
def recover(request: Request, name: Name, confirm: bool = False):
    store = service(request)
    if not confirm:
        raise HTTPException(400, "explicit recovery confirmation required")
    if name not in store.config.gpus:
        raise HTTPException(404, "unknown accelerator")
    return {"source": "synthetic", "health": store.fault(name, None, acknowledge=True)}


@router.post("/workloads", status_code=202)
def submit(request: Request, body: Workload):
    try:
        job = service(request).submit(body)
    except Conflict as error:
        raise HTTPException(409, str(error)) from error
    except ValueError as error:
        raise HTTPException(422, str(error)) from error
    return public(job)


def public(job):
    return {key: value for key, value in job.items() if key != "worker"}


@router.get("/workloads/{identifier}")
def workload(request: Request, identifier: str):
    job = service(request).snapshot()["jobs"].get(identifier)
    if job is None:
        raise HTTPException(404, "unknown workload")
    return public(job)


@router.post("/reconciliation")
def reconcile(request: Request, target: str = Query("synthetic", pattern="^(synthetic|kubernetes)$")):
    store = service(request)
    if target == "kubernetes":
        if (controller := request.app.state.kube) is None:
            raise HTTPException(503, "Kubernetes mode is disabled")
        controller.reconcile()
        return controller.state("reconciliation")
    with store.change() as (db, state, clock):
        store.reconcile(db, state, clock())
    return {"source": "synthetic", "ok": True}


@router.get("/failures")
async def failures(request: Request, after: int = Query(0, ge=0), limit: int = Query(100, ge=1, le=500)):
    store = service(request)
    kube = request.app.state.kube
    synthetic = await asyncio.to_thread(store.history, after, limit)
    kubernetes = await asyncio.to_thread(kube.history, "failures", after, limit) if kube else []
    inference = request.app.state.inference
    online = inference.history.breaker_history(after, limit) if inference else []
    return {"synthetic": synthetic, "kubernetes": kubernetes, "online_breakers": online}


@router.get("/incidents")
async def incidents(request: Request, limit: int = Query(100, ge=1, le=500), offset: int = Query(0, ge=0)):
    store = service(request)
    snap = await asyncio.to_thread(store.snapshot)
    dead = [public(job) for job in snap["jobs"].values() if job["status"] == "dead_letter"]
    inference = request.app.state.inference
    return {"synthetic_metrics": summarize(snap), "synthetic_dead_letters": dead[offset:offset + limit],
            "inference_dead_letters": inference.history.dead_letters(limit, offset) if inference else []}


@router.post("/incidents/{identifier}/review")
async def review(request: Request, identifier: str, body: Review):
    service(request)
    if not body.confirm:
        raise HTTPException(400, "explicit review confirmation required")
    inference = request.app.state.inference
    if inference is None:
        raise HTTPException(503, "inference history is owned by the inference process")
    try:
        return inference.history.review(identifier, body.evidence)
    except KeyError as error:
        raise HTTPException(404, "unknown inference workload") from error
    except ValueError as error:
        raise HTTPException(409, str(error)) from error
