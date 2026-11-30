"""Validated configuration and workload specifications."""

from typing import Annotated, Literal
from pydantic import BaseModel, ConfigDict, Field, StringConstraints, model_validator

from fleetpilot.scheduler import Strategy

Name = Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9_.-]{1,64}$")]
Mode = Literal["continuous", "static", "stage2"]
Fault = Literal["oom", "down", "slow", "interrupt", "recover"]


class Input(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class ModelSpec(Input):
    weights_mib: int = Field(ge=1, le=262_144)
    runtime_mib: int = Field(ge=1, le=65_536)
    activation_mib: int = Field(ge=1, le=16_384)
    tokens_per_page: int = Field(ge=1, le=1024)
    load_ms: int = Field(ge=1, le=120_000)


class GPUConfig(Input):
    capacity_mib: int = Field(ge=4, le=262_144)
    headroom_mib: int = Field(default=0, ge=0)
    slots: int = Field(default=8, ge=1, le=32)
    prefill_tokens: int = Field(default=256, ge=1, le=8192)
    decode_tokens: int = Field(default=8, ge=1, le=32)
    hourly_usd: float = Field(default=1, ge=0, le=100_000)
    models: list[Name] = Field(min_length=1, max_length=32)

    @model_validator(mode="after")
    def check_headroom(self):
        if self.headroom_mib >= self.capacity_mib or len(set(self.models)) != len(self.models):
            raise ValueError("headroom must leave allocatable VRAM and model names must be unique")
        return self


class Config(Input):
    models: dict[Name, ModelSpec] = Field(min_length=1, max_length=32)
    gpus: dict[Name, GPUConfig] = Field(min_length=1, max_length=16)
    tenant_weights: dict[Name, Annotated[int, Field(ge=1, le=16)]] = Field(default_factory=dict, max_length=128)
    tick_ms: int = Field(default=10, ge=1, le=1000)
    page_mib: int = Field(default=16, ge=1, le=1024)
    queue_limit: int = Field(default=256, ge=1, le=1024)
    tenant_outstanding: int = Field(default=128, ge=1, le=1024)
    tenant_running: int = Field(default=6, ge=1, le=32)
    aging_ms: int = Field(default=150, ge=1, le=120_000)
    max_cached_prefixes: int = Field(default=8, ge=0, le=64)
    max_requeues: int = Field(default=3, ge=0, le=10)
    strategy: Strategy = Field(default=Strategy.BALANCED, strict=False)
    mode: Mode = "continuous"

    @model_validator(mode="after")
    def check_compatibility(self):
        if any(set(gpu.models) - self.models.keys() for gpu in self.gpus.values()):
            raise ValueError("GPU compatibility contains an unknown model")
        if sum((gpu.capacity_mib - gpu.headroom_mib) // self.page_mib
               for gpu in self.gpus.values()) > 65_536:
            raise ValueError("fleet exceeds the simulator KV page tracking limit")
        return self


class RequestSpec(Input):
    tenant: Name
    model: Name
    prompt_tokens: int = Field(ge=1, le=8192)
    output_tokens: int = Field(ge=1, le=1024)
    deadline_ms: int = Field(default=2500, ge=1, le=120_000)
    priority: int = Field(default=1, ge=0, le=3)
    prefix: Name | None = None
    prefix_tokens: int = Field(default=0, ge=0, le=8192)

    @model_validator(mode="after")
    def check_prefix(self):
        if bool(self.prefix) != bool(self.prefix_tokens) or self.prefix_tokens > self.prompt_tokens:
            raise ValueError("a prefix label requires a valid prefix length")
        return self


def default_config() -> Config:
    return Config(
        models={
            "text-small": ModelSpec(weights_mib=2600, runtime_mib=192, activation_mib=96,
                                    tokens_per_page=32, load_ms=80),
            "code-medium": ModelSpec(weights_mib=4400, runtime_mib=256, activation_mib=144,
                                     tokens_per_page=24, load_ms=120),
            "vision-small": ModelSpec(weights_mib=1850, runtime_mib=128, activation_mib=80,
                                      tokens_per_page=32, load_ms=60),
        },
        gpus={
            "gpu-a": GPUConfig(capacity_mib=8192, headroom_mib=512, slots=8, prefill_tokens=256,
                               decode_tokens=6, hourly_usd=0.65,
                               models=["text-small", "code-medium", "vision-small"]),
            "gpu-b": GPUConfig(capacity_mib=6144, headroom_mib=384, slots=6, prefill_tokens=384,
                               decode_tokens=6, hourly_usd=1.25, models=["text-small", "vision-small"]),
        },
        tenant_weights={"gold": 3, "silver": 2, "bronze": 1},
    )
