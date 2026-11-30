"""Standalone localhost OpenAI-compatible mock with synthetic token timing."""

import argparse
import asyncio
from hashlib import sha256
import json

from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import Field

from .api import InferenceBodyLimit
from .schema import Input, Message

WORDS = ("local", "mock", "inference", "returns", "synthetic", "tokens", "for", "testing")


class MockRequest(Input):
    model: str = Field(max_length=128)
    messages: list[Message] = Field(min_length=1, max_length=8)
    max_tokens: int = Field(ge=1, le=512)
    stream: bool = False
    temperature: float = 0
    stream_options: dict[str, bool] | None = None


def create_mock(*, model: str = "mock-chat", base_ms: float = 12, token_ms: float = 2,
                loading: bool = False) -> FastAPI:
    app = FastAPI(title="FleetPilot localhost mock")
    app.add_middleware(InferenceBodyLimit, paths=("/v1/chat/completions",))

    @app.get("/health")
    async def health():
        return JSONResponse({"status": "loading" if loading else "ok"},
                            status_code=503 if loading else 200)

    @app.get("/v1/models")
    async def models() -> dict:
        return {"object": "list", "data": [{"id": model, "object": "model"}]}

    @app.post("/v1/chat/completions", response_model=None)
    async def chat(body: MockRequest):
        if loading or body.model != model:
            raise HTTPException(503 if loading else 404)
        entropy = sha256(body.messages[-1].content.encode()).digest()
        words = [(" " if index else "") + WORDS[(entropy[index % len(entropy)] + index) % len(WORDS)]
                 for index in range(body.max_tokens)]
        base_delay = (base_ms + entropy[0] % 7) / 1000
        usage = {"completion_tokens": len(words)}
        if body.stream:
            async def chunks():
                await asyncio.sleep(base_delay)
                for word in words:
                    await asyncio.sleep(token_ms / 1000)
                    value = {"choices": [{"delta": {"content": word}}]}
                    yield f"data: {json.dumps(value)}\n\n"
                yield f"data: {json.dumps({'choices': [], 'usage': usage})}\n\n"
                yield "data: [DONE]\n\n"
            return StreamingResponse(chunks(), media_type="text/event-stream")
        await asyncio.sleep(base_delay + token_ms * len(words) / 1000)
        return {"choices": [{"message": {"content": "".join(words)}}], "usage": usage}
    return app


def main() -> None:
    import uvicorn

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8091)
    parser.add_argument("--model", default="mock-chat")
    parser.add_argument("--base-ms", type=float, default=12)
    parser.add_argument("--token-ms", type=float, default=2)
    args = parser.parse_args()
    uvicorn.run(create_mock(model=args.model, base_ms=args.base_ms, token_ms=args.token_ms),
                host=args.host, port=args.port, access_log=False)


app = create_mock()


if __name__ == "__main__":
    main()
