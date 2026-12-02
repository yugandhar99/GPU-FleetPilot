"""Illustrative accelerator and workload parameters for the simulator."""

from dataclasses import dataclass 


@dataclass(frozen=True)
class Profile:
    name: str
    memory_mib: int
    slots: int
    speed: float
    hourly_usd: float
    capabilities: tuple[str, ...]
    synthetic: bool = True


@dataclass(frozen=True)
class Model:
    name: str
    workload: str
    weights_mib: int
    scratch_mib: int
    base_ms: int
    load_ms: int
    batch_limit: int


PROFILES = {
    profile.name: profile
    for profile in (
        Profile("L4", 24_576, 4, 1.0, 0.70, ("text", "code", "embedding", "vision")),
        Profile("A100", 40_960, 6, 1.7, 1.70, ("text", "code", "embedding", "vision")),
        Profile("H100", 81_920, 8, 2.8, 3.50, ("text", "code", "embedding", "vision")),
        Profile("Edge-S", 8_192, 2, 0.55, 0.30, ("embedding", "vision")),
    )
}
MODELS = {
    model.name: model
    for model in (
        Model("text-7b", "text", 14_000, 1_500, 300, 210, 4),
        Model("code-13b", "code", 27_000, 3_500, 520, 350, 4),
        Model("embed-small", "embedding", 1_500, 350, 55, 60, 8),
        Model("vision-base", "vision", 4_500, 1_200, 135, 110, 6),
    )
}
DEFAULT_FLEET = {"gpu-01": "L4", "gpu-02": "A100", "gpu-03": "H100", "gpu-04": "Edge-S"}
