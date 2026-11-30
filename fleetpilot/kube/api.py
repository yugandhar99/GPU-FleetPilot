"""HTTP endpoints for the opt-in local controller."""

import asyncio
import logging
from contextlib import asynccontextmanager
import os

from fastapi import APIRouter, HTTPException, Query, Request

from .client import Kubernetes
from .controller import Conflict, Controller
from .schema import CLUSTER, NAMESPACE, RESOURCE, Policy, Workload

router = APIRouter(prefix="/kubernetes", tags=["Kubernetes lab"])
logger = logging.getLogger(__name__)


@asynccontextmanager
async def runtime(app, path, engine, supplied):
    controller = supplied
    owned_client = None
    kubeconfig = os.environ.get("FLEETPILOT_KUBE_CONFIG")
    namespace_uid = os.environ.get("FLEETPILOT_KUBE_NAMESPACE_UID")
    if kubeconfig and namespace_uid:
        raise ValueError("choose either the dedicated lab kubeconfig or the in-cluster namespace identity")
    if controller is None and (kubeconfig or namespace_uid):
        raw = os.environ.get("FLEETPILOT_KUBE_POLICY")
        policy = Policy.model_validate_json(raw) if raw else Policy()
        owned_client = (await asyncio.to_thread(Kubernetes, kubeconfig) if kubeconfig else
                        await asyncio.to_thread(Kubernetes.in_cluster, namespace_uid))
    try:
        if owned_client is not None:
            controller = Controller(path, engine, owned_client, policy)
        app.state.kube = controller
        if controller is None:
            yield
            return

        stop = asyncio.Event()

        async def poll():
            while not stop.is_set():
                try:
                    await asyncio.to_thread(controller.reconcile)
                except Exception as error:
                    logger.warning("Kubernetes reconciliation failed (%s)", type(error).__name__)
                try:
                    await asyncio.wait_for(stop.wait(), timeout=controller.policy.poll_seconds)
                except TimeoutError:
                    continue

        task = asyncio.create_task(poll())
        try:
            yield
        finally:
            stop.set()
            await task
    finally:
        if owned_client is not None:
            owned_client.close()


def controller(request: Request) -> Controller:
    service = request.app.state.kube
    if service is None:
        raise HTTPException(503, "Kubernetes lab mode is disabled")
    return service


@router.get("/cluster")
def cluster(request: Request):
    return {"cluster": CLUSTER, "namespace": NAMESPACE, "mode": "virtual",
            "snapshot": controller(request).state("cluster")}


@router.get("/capacity")
def capacity(request: Request):
    service = controller(request)
    snapshot = service.state("cluster") or {"at": None, "nodes": []}
    nodes = snapshot["nodes"]
    return {"resource": RESOURCE, "virtual": True, "snapshot_at": snapshot["at"],
            "allocatable": sum(node["slots"] for node in nodes),
            "healthy_slots": sum(node["slots"] for node in nodes if node["available"]),
            "allocated": sum(node["used"] for node in nodes),
            "free": sum(node["free"] for node in nodes), "nodes": nodes,
            "profiles": {name: profile.model_dump() for name, profile in service.engine.config.gpus.items()}}


@router.post("/workloads", status_code=202)
def submit(request: Request, body: Workload):
    try:
        return controller(request).submit(body)
    except Conflict as error:
        raise HTTPException(409, str(error)) from error
    except ValueError as error:
        raise HTTPException(422, str(error)) from error


@router.get("/workloads")
def workloads(request: Request, limit: int = Query(100, ge=1, le=1000), offset: int = Query(0, ge=0)):
    return controller(request).workloads(limit=limit, offset=offset)


@router.get("/workloads/{identifier}")
def workload(request: Request, identifier: str):
    job = controller(request).get(identifier)
    if job is None:
        raise HTTPException(404, "unknown workload")
    return job


@router.delete("/workloads/{identifier}", status_code=202)
def cancel(request: Request, identifier: str, confirm: bool = Query(False)):
    service = controller(request)
    if not confirm:
        raise HTTPException(400, "confirm=true is required to cancel the workload")
    try:
        return service.cancel(identifier)
    except KeyError as error:
        raise HTTPException(404, "unknown workload") from error


@router.get("/pending")
def pending(request: Request, limit: int = Query(100, ge=1, le=1000), offset: int = Query(0, ge=0)):
    return controller(request).workloads(pending=True, limit=limit, offset=offset)


@router.get("/decisions")
def decisions(request: Request, after: int = Query(0, ge=0), limit: int = Query(100, ge=1, le=1000)):
    return controller(request).history("decisions", after, limit)


@router.get("/autoscaling")
def autoscaling(request: Request, after: int = Query(0, ge=0), limit: int = Query(100, ge=1, le=1000)):
    service = controller(request)
    return {"recommendation": service.state("autoscaling"), "history": service.history("autoscaling", after, limit)}


@router.get("/reconciliation")
def reconciliation(request: Request):
    return controller(request).state("reconciliation")
