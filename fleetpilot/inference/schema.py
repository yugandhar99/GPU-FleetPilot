"""Bounded public requests and operator configuration."""

from ipaddress import ip_address
from typing import Annotated, Literal
from urllib.parse import urlsplit, urlunsplit

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, field_validator

from fleetpilot.scheduler import Strategy

Name = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=128)]
Tenant = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=64)]


class Input(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class Message(Input):
    role: Literal["system", "user", "assistant"]
    content: str = Field(min_length=1, max_length=4096)


class InferenceRequest(Input):
    tenant: Tenant = "default"
    model: Name
    messages: list[Message] = Field(min_length=1, max_length=8)
    max_tokens: int = Field(default=32, ge=1, le=512)
    priority: int = Field(default=1, ge=0, le=3)
    deadline_ms: int = Field(default=10_000, ge=1, le=120_000)
    strategy: Strategy = Field(default=Strategy.BALANCED, strict=False)
    stream: bool = False


class BackendConfig(Input):
    id: Annotated[str, StringConstraints(pattern=r"^[a-zA-Z0-9_-]{1,40}$")]
    kind: Literal["simulator", "mock", "llama.cpp", "vllm"]
    url: str | None = None
    capacity: int = Field(default=1, ge=1, le=64)
    latency_ms: float = Field(default=100, gt=0, le=120_000)
    hourly_usd: float = Field(default=0, ge=0, le=100_000)
    timeout_s: float = Field(default=15, gt=0, le=120)
    models: dict[Name, Name] = Field(default_factory=dict, max_length=64)

    @field_validator("url")
    @classmethod
    def local_origin(cls, value: str | None) -> str | None:
        if value is None:
            return None
        parts = urlsplit(value)
        host = parts.hostname
        if host == "localhost":
            host = "127.0.0.1"
        if (parts.scheme not in {"http", "https"} or not host or parts.username is not None
                or parts.password is not None or parts.path not in {"", "/"}
                or parts.query or parts.fragment or not ip_address(host).is_loopback
                or parts.port == 0):
            raise ValueError("backend URL must be a loopback HTTP origin")
        authority = f"[{host}]" if ":" in host else host
        if parts.port:
            authority += f":{parts.port}"
        return urlunsplit((parts.scheme, authority, "", "", ""))
