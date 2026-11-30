import asyncio

import httpx
import pytest
from pydantic import ValidationError

from fleetpilot.inference.backends import OpenAIBackend, ProviderError, usage_tokens
from fleetpilot.inference.mock import create_mock
from fleetpilot.inference.schema import BackendConfig, InferenceRequest


def config(kind="mock", **kwargs):
    return BackendConfig(id="test", kind=kind, url="http://localhost:8091", **kwargs)


def request(*, stream=False):
    return InferenceRequest(model="mock-chat", stream=stream, max_tokens=4,
                            messages=[{"role": "user", "content": "Synthetic test"}])


@pytest.mark.parametrize("url", [
    "http://example.com", "http://192.168.0.1", "file:///etc/passwd", "http://127.0.0.1/private",
    "http://user@127.0.0.1", "http://127.0.0.1?x=1", "http://127.0.0.1:0",
])
def test_only_loopback_origins(url):
    with pytest.raises(ValidationError):
        BackendConfig(id="test", kind="mock", url=url)


@pytest.mark.parametrize(("source", "expected"), [
    ("http://localhost:8091/", "http://127.0.0.1:8091"),
    ("http://[::1]:8091", "http://[::1]:8091"),
])
def test_loopback_origin_is_canonicalized(source, expected):
    assert BackendConfig(id="test", kind="mock", url=source).url == expected


@pytest.mark.parametrize("kind", ["mock", "llama.cpp", "vllm"])
@pytest.mark.parametrize("stream", [False, True])
def test_openai_adapter_mock_contract(kind, stream):
    async def run():
        backend = OpenAIBackend(config(kind), transport=httpx.ASGITransport(
            app=create_mock(base_ms=0, token_ms=0)
        ))
        try:
            discovered = await backend.discover()
            assert discovered.state == "ready"
            assert discovered.models == ("mock-chat",)
            chunks = []
            assert await backend.execute(request(stream=stream), "mock-chat", chunks.append) == 4
            assert len(chunks) == (4 if stream else 1)
            assert len("".join(chunks).split()) == 4
        finally:
            await backend.close()
    asyncio.run(run())


def test_discovery_loading_and_no_redirect():
    async def run():
        backend = OpenAIBackend(config("llama.cpp"), transport=httpx.ASGITransport(app=create_mock(loading=True)))
        try:
            assert (await backend.discover()).state == "loading"
        finally:
            await backend.close()

        seen = []
        def redirect(req):
            seen.append(str(req.url))
            return httpx.Response(302, headers={"Location": "http://example.com/"})
        backend = OpenAIBackend(config(), transport=httpx.MockTransport(redirect))
        try:
            assert (await backend.discover()).state == "unavailable"
            with pytest.raises(ProviderError) as raised:
                await backend.execute(request(), "mock-chat", lambda text: None)
            assert raised.value.ambiguous
            assert all(url.startswith("http://127.0.0.1:8091/") for url in seen)
            assert len(seen) == 2
        finally:
            await backend.close()
    asyncio.run(run())


@pytest.mark.parametrize(("failure", "code", "safe"), [
    (httpx.ConnectError("offline"), "connection_unavailable", True),
    (httpx.ConnectTimeout("offline"), "connection_unavailable", True),
    (httpx.ReadTimeout("late"), "provider_timeout", False),
    (httpx.WriteError("partial"), "transport_error", False),
    (httpx.RemoteProtocolError("disconnect"), "transport_error", False),
])
def test_classify_transport_failures(failure, code, safe):
    async def run():
        def handler(_):
            raise failure
        backend = OpenAIBackend(config(), transport=httpx.MockTransport(handler))
        try:
            with pytest.raises(ProviderError) as raised:
                await backend.execute(request(), "mock-chat", lambda text: None)
            assert raised.value.code == code
            assert raised.value.safe_to_retry is safe
            assert raised.value.ambiguous is not safe
        finally:
            await backend.close()
    asyncio.run(run())


@pytest.mark.parametrize(("body", "stream", "code"), [
    (b"not JSON", False, "invalid_provider_response"),
    (b"data: {}\n\n", True, "incomplete_stream"),
    (b"data: {\"error\":{}}\n\n", True, "invalid_provider_response"),
    (b"x" * 262145, False, "response_too_large"),
])
def test_bad_provider_output_is_not_retried(body, stream, code):
    async def run():
        backend = OpenAIBackend(config(), transport=httpx.MockTransport(lambda _: httpx.Response(200, content=body)))
        try:
            with pytest.raises(ProviderError) as raised:
                await backend.execute(request(stream=stream), "mock-chat", lambda text: None)
            assert raised.value.code == code
            assert raised.value.ambiguous and not raised.value.safe_to_retry
        finally:
            await backend.close()
    asyncio.run(run())


def test_missing_or_invalid_token_counts_are_unknown():
    assert usage_tokens({}) is None
    assert usage_tokens({"usage": {"completion_tokens": True}}) is None
    assert usage_tokens({"usage": {"completion_tokens": 0}}) == 0
