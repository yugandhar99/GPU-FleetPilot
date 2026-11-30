"""Inference backend contract and bounded local OpenAI-compatible HTTP transport."""

from abc import ABC, abstractmethod
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass
import json
from pathlib import Path

import httpx

from fleetpilot.simulator import Simulator

from .schema import BackendConfig, InferenceRequest

MAX_RESPONSE_BYTES = 256 * 1024
MAX_OUTPUT_BYTES = 64 * 1024


@dataclass(frozen=True)
class Discovery:
    state: str
    models: tuple[str, ...] = ()


class ProviderError(Exception):
    def __init__(self, code: str, *, safe_to_retry: bool = False, ambiguous: bool = False):
        super().__init__(code)
        self.code = code
        self.safe_to_retry = safe_to_retry
        self.ambiguous = ambiguous


class Backend(ABC):
    def __init__(self, config: BackendConfig):
        self.config = config

    @abstractmethod
    async def discover(self) -> Discovery: ...

    @abstractmethod
    async def execute(
        self, request: InferenceRequest, model: str, emit: Callable[[str], None],
    ) -> int | None: ...

    async def close(self) -> None:
        pass


async def bounded_lines(response: httpx.Response) -> AsyncIterator[bytes]:
    pending = bytearray()
    received = 0
    if response.headers.get("content-encoding", "identity").lower() != "identity":
        raise ProviderError("unsupported_encoding", ambiguous=True)
    async for chunk in response.aiter_bytes():
        received += len(chunk)
        if received > MAX_RESPONSE_BYTES:
            raise ProviderError("response_too_large", ambiguous=True)
        pending.extend(chunk)
        while (index := pending.find(b"\n")) >= 0:
            yield bytes(pending[:index]).rstrip(b"\r")
            del pending[:index + 1]
    if pending:
        yield bytes(pending)


async def read_json(response: httpx.Response) -> dict:
    payload = b"\n".join([line async for line in bounded_lines(response)])
    value = json.loads(payload)
    if not isinstance(value, dict):
        raise ValueError("expected JSON object")
    return value


def usage_tokens(value: dict) -> int | None:
    usage = value.get("usage")
    count = usage.get("completion_tokens") if isinstance(usage, dict) else None
    return count if type(count) is int and 0 <= count <= 1_000_000 else None


class OpenAIBackend(Backend):
    """Used for standalone mock, llama.cpp and optionally vLLM."""

    def __init__(self, config: BackendConfig, *, transport: httpx.AsyncBaseTransport | None = None):
        super().__init__(config)
        if not config.url:
            raise ValueError("HTTP backends require a loopback URL")
        self.client = httpx.AsyncClient(
            base_url=config.url, trust_env=False, follow_redirects=False,
            timeout=httpx.Timeout(config.timeout_s, connect=min(1, config.timeout_s)),
            limits=httpx.Limits(max_connections=config.capacity + 1),
            headers={"Accept-Encoding": "identity"}, transport=transport,
        )

    async def discover(self) -> Discovery:
        async with self.client.stream("GET", "/health") as response:
            if response.status_code == 503:
                state = "loading" if self.config.kind in {"llama.cpp", "mock"} else "unavailable"
                return Discovery(state)
            if response.status_code != 200:
                return Discovery("unavailable")
        async with self.client.stream("GET", "/v1/models") as response:
            if response.status_code != 200:
                return Discovery("unavailable")
            data = (await read_json(response)).get("data")
        if not isinstance(data, list):
            return Discovery("unavailable")
        models = []
        for entry in data:
            if not isinstance(entry, dict):
                continue
            identifier = entry.get("id")
            status = entry.get("status")
            if isinstance(status, dict) and status.get("value") != "loaded":
                continue
            if isinstance(identifier, str) and 1 <= len(identifier) <= 128:
                models.append(identifier)
        return Discovery("ready" if models else "loading", tuple(dict.fromkeys(models[:64])))

    async def execute(self, request: InferenceRequest, model: str, emit: Callable[[str], None]) -> int | None:
        payload = {
            "model": model, "messages": [message.model_dump() for message in request.messages],
            "max_tokens": request.max_tokens, "stream": request.stream, "temperature": 0,
        }
        if request.stream:
            payload["stream_options"] = {"include_usage": True}
        try:
            async with self.client.stream("POST", "/v1/chat/completions", json=payload) as response:
                if response.status_code != 200:
                    raise ProviderError(f"http_{response.status_code}", ambiguous=True)
                if not request.stream:
                    value = await read_json(response)
                    content = value["choices"][0]["message"]["content"]
                    if not isinstance(content, str):
                        raise ValueError("invalid completion text")
                    emit(content)
                    return usage_tokens(value)
                return await self._stream(response, emit)
        except (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout) as error:
            raise ProviderError("connection_unavailable", safe_to_retry=True) from error
        except httpx.TimeoutException as error:
            raise ProviderError("provider_timeout", ambiguous=True) from error
        except httpx.HTTPError as error:
            raise ProviderError("transport_error", ambiguous=True) from error
        except (ValueError, TypeError, KeyError, IndexError, AttributeError) as error:
            raise ProviderError("invalid_provider_response", ambiguous=True) from error

    @staticmethod
    async def _stream(response: httpx.Response, emit: Callable[[str], None]) -> int | None:
        count = None
        async for line in bounded_lines(response):
            if not line.startswith(b"data:"):
                continue
            data = line[5:].strip()
            if data == b"[DONE]":
                return count
            value = json.loads(data)
            if not isinstance(value, dict) or "error" in value:
                raise ValueError("invalid stream event")
            reported = usage_tokens(value)
            if reported is not None:
                count = reported
            for choice in value.get("choices", []):
                content = choice.get("delta", {}).get("content")
                if isinstance(content, str) and content:
                    emit(content)
        raise ProviderError("incomplete_stream", ambiguous=True)

    async def close(self) -> None:
        await self.client.aclose()


class SimulatorBackend(Backend):
    def __init__(self, config: BackendConfig, path: Path):
        super().__init__(config)
        if config.capacity != 1 or config.url:
            raise ValueError("simulator backend requires one slot and no HTTP URL")
        self.simulator = Simulator(path)

    async def discover(self) -> Discovery:
        return Discovery("ready", ("text-7b", "code-13b"))

    async def execute(self, request: InferenceRequest, model: str, emit: Callable[[str], None]) -> int:
        job = self.simulator.submit(request.tenant, model, request.priority,
                                    request.deadline_ms, min(16, (request.max_tokens + 31) // 32))
        if job.status == "rejected":
            raise ProviderError("simulator_admission_rejected")
        self.simulator.schedule(request.strategy, request.deadline_ms)
        result = next(item for item in self.simulator.snapshot()["jobs"] if item["id"] == job.id)
        if result["status"] != "completed":
            raise ProviderError("simulator_slo_miss")
        emit("Synthetic completion" if request.max_tokens >= 2 else "Synthetic")
        return min(request.max_tokens, 2)
