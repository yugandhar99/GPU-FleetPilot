"""Configuration for the explicitly enabled Kind lab."""

from pydantic import Field, model_validator

from fleetpilot.advanced.schema import Input, Name, RequestSpec

CLUSTER = "gpu-fleetpilot-lab"
NAMESPACE = "fleetpilot-lab"
RESOURCE = "fleetpilot.dev/virtual-gpu"
PROFILE = "fleetpilot.dev/profile"
POOL = "fleetpilot.dev/virtual-pool"
HEALTH = "fleetpilot.dev/accelerator-health"
OWNER = "fleetpilot.dev/controller"
ATTEMPT = "fleetpilot.dev/attempt"
TENANT = "fleetpilot.dev/tenant"
PRIORITIES = tuple(f"fleetpilot-p{level}" for level in range(4))


class Workload(RequestSpec):
    key: Name
    seconds: int = Field(default=2, ge=1, le=60)


class Policy(Input):
    minimum: int = Field(default=1, ge=0, le=8)
    maximum: int = Field(default=4, ge=1, le=8)
    cooldown: float = Field(default=3, ge=0, le=300)
    stabilization: float = Field(default=10, ge=0, le=600)
    upscale_samples: int = Field(default=2, ge=1, le=20)
    pending_timeout: float = Field(default=25, ge=1, le=600)
    retries: int = Field(default=2, ge=0, le=5)
    poll_seconds: float = Field(default=1, ge=0.1, le=30)

    recovery: bool = False
    retry_delay: float = Field(default=0.5, ge=0.01, le=30)

    @model_validator(mode="after")
    def bounds(self):
        if self.minimum > self.maximum:
            raise ValueError("minimum replicas must be at most maximum replicas")
        return self
