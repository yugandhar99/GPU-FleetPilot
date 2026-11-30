"""Deterministic logical-clock regression gate for continuous batching."""

import json
from pathlib import Path
from tempfile import TemporaryDirectory

from fleetpilot.advanced.benchmark import scenarios, summarize
from fleetpilot.advanced.engine import Engine


def main():
    output = Path("artifacts/performance")
    output.mkdir(parents=True, exist_ok=True)
    scenario = next(item for item in scenarios(42) if item.name == "burst-100")
    with TemporaryDirectory(dir=output) as directory:
        engine = Engine(Path(directory) / "burst.sqlite", scenario.config)
        report = summarize(engine.replay(scenario.timeline, scenario.horizon_ms))
    (output / "burst-100.json").write_text(json.dumps(report, indent=2) + "\n")
    assert report["memory_safety_passed"]
    assert report["completed"] >= 80 and report["latency_ms"]["p95"] <= 2200
    print(f"Logical workload completed {report['completed']}/100, P95 {report['latency_ms']['p95']} ms")


if __name__ == "__main__":
    main()
