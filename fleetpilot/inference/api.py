"""Public inference routes and bounded request body handling."""

from collections.abc import AsyncIterator
import json
from typing import Annotated

from fastapi import APIRouter, Header, HTTPException, Request
from fastapi.responses import JSONResponse, StreamingResponse
from starlette.types import ASGIApp, Receive, Scope, Send

from .schema import InferenceRequest
from .service import AdmissionError, InferenceService, Pending

router = APIRouter(prefix="/inference")
KeyHeader = Annotated[str | None, Header(alias="Idempotency-Key", pattern=r"^[!-~]{1,128}$")]
MAX_BODY_BYTES = 256 * 1024


class InferenceBodyLimit:
    def __init__(self, app: ASGIApp, paths: tuple[str, ...] = ("/inference/chat", "/inference/jobs")):
        self.app = app
        self.paths = paths

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if (scope["type"] != "http" or scope["method"] != "POST"
                or not scope["path"].rstrip("/").endswith(self.paths)):
            await self.app(scope, receive, send)
            return
        data = bytearray()
        while True:
            message = await receive()
            if message["type"] == "http.disconnect":
                return
            chunk = message.get("body", b"")
            if len(data) + len(chunk) > MAX_BODY_BYTES:
                await JSONResponse({"detail": "request_too_large"}, status_code=413)(scope, receive, send)
                return
            data.extend(chunk)
            if not message.get("more_body", False):
                break
        buffered = True

        async def replay():
            nonlocal buffered
            if buffered:
                buffered = False
                return {"type": "http.request", "body": bytes(data), "more_body": False}
            return await receive()

        await self.app(scope, replay, send)


def service(request: Request) -> InferenceService:
    return request.app.state.inference


def admit(request: Request, body: InferenceRequest, key: str | None) -> tuple[dict, Pending | None, bool]:
    try:
        return service(request).submit(body, key)
    except AdmissionError as exc:
        raise HTTPException(exc.status, exc.code) from None


@router.get("/backends")
async def backends(request: Request) -> list[dict]:
    return service(request).backend_views()


@router.get("/models")
async def models(request: Request) -> list[dict]:
    views = service(request).backend_views()
    aliases = sorted({model for backend in views for model in backend["known_models"]})
    return [{"id": alias, "backends": [backend["id"] for backend in views
                                       if backend["ready"] and alias in backend["models"]]}
            for alias in aliases]


@router.post("/jobs")
async def submit(request: Request, body: InferenceRequest, idempotency_key: KeyHeader = None) -> JSONResponse:
    row, _, created = admit(request, body, idempotency_key)
    return JSONResponse(row, status_code=202 if created else 200)


@router.get("/jobs/{job_id}")
async def job_detail(request: Request, job_id: str) -> dict:
    history = service(request).history
    row = history.find(job_id)
    if row is None:
        raise HTTPException(404, "unknown_job")
    return {**row, "events": history.audit(job_id)}


@router.post("/jobs/{job_id}/cancel")
async def cancel(request: Request, job_id: str) -> dict:
    try:
        return service(request).cancel(job_id)
    except AdmissionError as exc:
        raise HTTPException(exc.status, exc.code) from None


@router.post("/backends/{backend_id}/clear-quarantine", status_code=204)
async def clear_quarantine(request: Request, backend_id: str) -> None:
    try:
        service(request).clear_quarantine(backend_id)
    except AdmissionError as exc:
        raise HTTPException(exc.status, exc.code) from None


def event(name: str, data: dict) -> str:
    return f"event: {name}\ndata: {json.dumps(data)}\n\n"


async def stream_result(row: dict, job: Pending | None) -> AsyncIterator[str]:
    yield event("job", {"id": row["id"]})
    if job is None:
        if row["output"]:
            yield event("token", {"text": row["output"]})
    else:
        count = 0
        while True:
            job.changed.clear()
            end = len(job.chunks)
            for chunk in job.chunks[count:end]:
                yield event("token", {"text": chunk})
            count = end
            if job.done.is_set() and count == len(job.chunks):
                row = job.row
                break
            await job.changed.wait()
    yield event("done", {key: value for key, value in row.items() if key != "output"})


@router.post("/chat", response_model=None)
async def chat(request: Request, body: InferenceRequest, idempotency_key: KeyHeader = None):
    row, job, _ = admit(request, body, idempotency_key)
    if body.stream:
        return StreamingResponse(stream_result(row, job), media_type="text/event-stream",
                                 headers={"Cache-Control": "no-store", "X-Inference-Job": row["id"]})
    if job is not None:
        await job.done.wait()
        row = job.row
    status = {"completed": 200, "cancelled": 409, "expired": 504}.get(row["status"], 502)
    return JSONResponse(row, status_code=status, headers={"X-Inference-Job": row["id"]})
