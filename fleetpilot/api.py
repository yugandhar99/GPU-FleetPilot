"""FastAPI control surface for the synthetic fleet."""

import asyncio
from collections import Counter 
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import asdict
import json
import logging
import os
from pathlib import Path
from typing import Annotated

from fastapi import APIRouter, FastAPI, HTTPException, Query, Request, Response
from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, Gauge, generate_latest
from pydantic import BaseModel, ConfigDict, Field, StringConstraints, field_validator

from .advanced.api import metrics as advanced_metrics, router as advanced_router
from .advanced.engine import Engine
from .advanced.schema import Config as AdvancedConfig
from .catalog import MODELS
from .inference.api import InferenceBodyLimit, router as inference_router
from .inference.backends import Backend, OpenAIBackend, SimulatorBackend
from .inference.schema import BackendConfig
from .inference.service import InferenceService
from .kube.api import router as kube_router, runtime as kube_runtime
from .kube.controller import Controller
from .reliability.api import policy_from_env, router as recovery_router, runtime as recovery_runtime
from .reliability.metrics import exposition as recovery_metrics
from .observability.finops import Policy as ObservabilityPolicy, estimate
from .observability.metrics import exposition as observability_metrics
from .scheduler import Strategy
from .simulator import Simulator


class Payload(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class JobRequest(Payload):
    tenant: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=64)]
    model: str
    priority: int = Field(default=1, ge=0, le=3)
    slo_ms: int = Field(default=2_000, ge=1, le=3_600_000)
    units: int = Field(default=1, ge=1, le=16)

    @field_validator("model")
    @classmethod
    def known_model(cls, value: str) -> str:
        if value not in MODELS:
            raise ValueError("unknown model")
        return value


class ScheduleRequest(Payload):
    strategy: Strategy = Field(default=Strategy.BALANCED, strict=False)
    advance_ms: int = Field(default=0, ge=0, le=86_400_000)


class HealthRequest(Payload):
    healthy: bool


def create_app(
    path: str | Path = "fleetpilot.sqlite", *, fleet: dict[str, str] | None = None,
    outstanding_limit: int = 64, running_limit: int = 4,
    inference_configs: list[BackendConfig] | None = None,
    inference_queue: int = 128, inference_concurrency: int = 32,
    advanced_config: AdvancedConfig | None = None,
    kube_controller: Controller | None = None,
    role: str = "api",
) -> FastAPI:
    if role not in {"api", "scheduler", "inference", "recovery"}:
        raise ValueError("unknown FleetPilot process role")
    combined = role == "api"
    online = combined or role == "inference"
    reconcile = combined or role == "recovery"

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        logging.getLogger("fleetpilot.simulator").setLevel(logging.INFO)
        app.state.simulator = (Simulator(path, fleet, outstanding_limit=outstanding_limit,
                                         running_limit=running_limit) if combined else None)
        app.state.kube = app.state.recovery = app.state.inference = app.state.recovery_task = None
        configs = inference_configs
        if online and configs is None:
            raw = os.environ.get("FLEETPILOT_BACKENDS")
            configs = ([BackendConfig.model_validate(item) for item in json.loads(raw)]
                       if raw else [BackendConfig(id="sim", kind="simulator")])
        providers: list[Backend] = []
        db_path = Path(path).resolve()
        inference = None
        raw_advanced = os.environ.get("FLEETPILOT_ADVANCED_CONFIG")
        config = advanced_config or (AdvancedConfig.model_validate_json(raw_advanced) if raw_advanced else None)
        app.state.advanced = Engine(db_path, config) if role != "inference" else None
        recovery_policy = policy_from_env()
        raw_observability = os.environ.get("FLEETPILOT_OBSERVABILITY")
        app.state.observability = ObservabilityPolicy.model_validate_json(raw_observability) if raw_observability else None
        if (app.state.observability and app.state.advanced
                and app.state.observability.rates.keys() - app.state.advanced.config.gpus.keys()):
            raise ValueError("observability rates must reference configured profiles")
        try:
            for config in configs if online else ():
                provider_db = db_path.with_name(db_path.name + f".{config.id}.sqlite")
                providers.append(SimulatorBackend(config, provider_db) if config.kind == "simulator"
                                 else OpenAIBackend(config))
            if online:
                inference = InferenceService(db_path, providers, queue_limit=inference_queue,
                                             concurrency=inference_concurrency, breaker_policy=recovery_policy,
                                             telemetry_policy=app.state.observability)
                app.state.inference = inference
                await inference.start()
            async with AsyncExitStack() as stack:
                if reconcile:
                    engine = app.state.advanced
                    await stack.enter_async_context(kube_runtime(app, db_path, engine, kube_controller))
                    await stack.enter_async_context(recovery_runtime(app, db_path, engine.config, recovery_policy))
                yield
        finally:
            if inference is not None:
                await inference.close()
            else:
                for provider in providers:
                    await provider.close()

    app = FastAPI(title="GPU FleetPilot", version="0.3.0", lifespan=lifespan)
    app.add_middleware(InferenceBodyLimit, paths=("/inference/chat", "/inference/jobs", "/advanced/jobs",
                                                      "/kubernetes/workloads", "/reliability/workloads",
                                                      "/fault", "/review"))
    if online:
        app.include_router(inference_router)
    if combined or role == "scheduler":
        app.include_router(advanced_router)
    if reconcile:
        app.include_router(kube_router)
        app.include_router(recovery_router)

    @app.get("/health")
    def health(request: Request) -> dict:
        if not combined:
            return {"status": "ok", "role": role}
        snapshot = request.app.state.simulator.snapshot()
        return {"status": "ok", "mode": "simulator", "now_ms": snapshot["now_ms"],
                "healthy_gpus": sum(gpu["healthy"] for gpu in snapshot["gpus"])}

    legacy = APIRouter()

    @legacy.get("/gpus")
    def gpus(request: Request) -> list[dict]:
        return request.app.state.simulator.snapshot()["gpus"]

    @legacy.get("/models")
    def models() -> list[dict]:
        return [asdict(model) for model in MODELS.values()]

    @legacy.get("/jobs")
    def jobs(request: Request) -> list[dict]:
        return request.app.state.simulator.snapshot()["jobs"]

    @legacy.post("/jobs", status_code=201)
    def submit(request: Request, body: JobRequest) -> dict:
        return asdict(request.app.state.simulator.submit(**body.model_dump()))

    @legacy.post("/schedule")
    def schedule(request: Request, body: ScheduleRequest) -> dict:
        return request.app.state.simulator.schedule(body.strategy, body.advance_ms)

    @legacy.post("/gpus/{gpu_id}/health")
    def gpu_health(request: Request, gpu_id: str, body: HealthRequest) -> dict:
        try:
            return request.app.state.simulator.set_health(gpu_id, body.healthy)
        except KeyError:
            raise HTTPException(status_code=404, detail="unknown simulated GPU") from None

    @legacy.get("/decisions")
    @legacy.get("/events")
    def history(
        request: Request, after: Annotated[int, Query(ge=0)] = 0,
        limit: Annotated[int, Query(ge=1, le=1000)] = 100,
    ) -> list[dict]:
        return request.app.state.simulator.history(
            decisions=request.url.path.endswith("/decisions"), after=after, limit=limit
        )

    if combined:
        app.include_router(legacy)

    @app.get("/ready")
    def ready(request: Request) -> dict:
        state = request.app.state
        if state.inference and (state.inference.closing or any(task.done() for task in state.inference.workers)):
            raise HTTPException(503, "inference dispatcher is offline")
        if state.recovery_task and state.recovery_task.done():
            raise HTTPException(503, "recovery worker is offline")
        if state.kube:
            observation = state.kube.state("reconciliation")
            if not observation or not observation["ok"]:
                raise HTTPException(503, "lab reconciliation is not ready")
        return {"status": "ready", "role": role}

    def finops(request: Request) -> dict:
        policy = request.app.state.observability
        if policy is None:
            raise HTTPException(503, "observability mode is disabled")
        engine = request.app.state.advanced
        recovery = request.app.state.recovery
        return estimate(engine.snapshot(), engine.config, policy, recovery.snapshot() if recovery else None)

    if role != "inference":
        app.add_api_route("/observability/finops", finops, methods=["GET"])

    @app.get("/metrics")
    async def metrics(request: Request) -> Response:
        state = request.app.state
        simulation = _metrics(state.simulator.snapshot()) if state.simulator else b""
        inference = generate_latest(state.inference.registry) if state.inference else b""
        engine = state.advanced
        advanced_snapshot = await asyncio.to_thread(engine.snapshot) if engine else None
        advanced = advanced_metrics(advanced_snapshot) if engine else b""
        kube = request.app.state.kube
        lab_metrics = await asyncio.to_thread(kube.metrics) if kube else b""
        recovery = request.app.state.recovery
        reliability = await asyncio.to_thread(recovery_metrics, recovery) if recovery else b""
        policy = request.app.state.observability
        observed = b""
        if policy and engine:
            def render_observability():
                return observability_metrics(advanced_snapshot, engine.config, policy,
                    recovery.snapshot() if recovery else None, recovery.observations() if recovery else None,
                    kube.observations(policy.kube_stalled_seconds) if kube else None)
            observed = await asyncio.to_thread(render_observability)
        return Response(simulation + inference + advanced + lab_metrics + reliability + observed,
                        media_type=CONTENT_TYPE_LATEST)

    return app


def _metrics(snapshot: dict) -> bytes:
    registry = CollectorRegistry()
    Gauge("fleetpilot_simulation_time_seconds", "Logical simulation time", registry=registry).set(
        snapshot["now_ms"] / 1_000
    )
    jobs = Gauge("fleetpilot_jobs", "Persisted simulated jobs by current status", ["status"], registry=registry)
    counts = Counter(job["status"] for job in snapshot["jobs"])
    for status in ("queued", "running", "completed", "rejected", "expired"):
        jobs.labels(status).set(counts[status])
    for key, description in (
        ("used_vram_mib", "Reserved synthetic VRAM in MiB"),
        ("capacity_mib", "Synthetic VRAM capacity in MiB"),
        ("compute_utilization", "Synthetic compute utilization proxy from zero to one"),
        ("healthy", "Synthetic accelerator is healthy"),
        ("queue_depth", "Pending jobs compatible with this synthetic profile"),
        ("estimated_busy_cost_usd", "Simulated accelerator busy cost in USD"),
    ):
        metric = Gauge(f"fleetpilot_gpu_{key}", description, ["gpu", "profile"], registry=registry)
        for gpu in snapshot["gpus"]:
            metric.labels(gpu["id"], gpu["profile"]["name"]).set(gpu[key])
    return generate_latest(registry)


app = create_app(os.environ.get("FLEETPILOT_DB", "fleetpilot.sqlite"))
