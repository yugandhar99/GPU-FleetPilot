"""Stage 6 metric semantics, accounting, and local monitoring boundaries."""

import json
from collections import Counter
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml
from prometheus_client import CollectorRegistry, generate_latest
from prometheus_client.parser import text_string_to_metric_families
from pydantic import ValidationError

from fleetpilot.advanced.engine import Engine
from fleetpilot.advanced.schema import RequestSpec, default_config
from fleetpilot.kube.controller import Controller
from fleetpilot.observability.finops import Policy, bucket, estimate, ratio
from fleetpilot.observability.metrics import Online, exposition
from fleetpilot.observability.workload import publish
from fleetpilot.reliability.store import Policy as RecoveryPolicy, Recovery, Workload

ROOT = Path(__file__).resolve().parents[1]
DEPLOY = ROOT / "deploy/observability"


def sample(data, metric, **labels):
    return next((item.value for family in text_string_to_metric_families(data.decode())
                 for item in family.samples if item.name == metric and item.labels == labels), None)


@pytest.fixture
def engine(tmp_path):
    return Engine(tmp_path / "simulation.sqlite")


@pytest.mark.parametrize(("numerator", "denominator", "expected"), [(1, 2, 0.5), (0, 1, 0), (4, 0, None)])
def test_safe_cost_denominators(numerator, denominator, expected):
    assert ratio(numerator, denominator) == expected


@pytest.mark.parametrize("body", [
    {"rates": {"gpu-a": -0.1}}, {"rates": {"gpu-a": float("inf")}}, {"budget_usd": -1},
    {"tenant_aliases": {"token": "other"}}, {"tenant_aliases": {"secret": "private alias"}},
    {"online_slo_ms": 0}, {"kube_stalled_seconds": 0},
])
def test_policy_is_bounded(body):
    with pytest.raises(ValidationError):
        Policy(**body)


def test_idle_footprint_uses_logical_clock_and_configurable_rates(engine):
    engine.advance(3600)
    report = estimate(engine.snapshot(), engine.config, Policy(rates={"gpu-a": 3.0, "gpu-b": 1.0}))
    assert report["source"] == "synthetic"
    assert report["idle_usd"] == pytest.approx(0.004)
    assert report["utilized_usd"] == 0
    assert report["cost_per_request_usd"] is None
    assert report["cost_per_million_output_tokens_usd"] is None


def test_cost_reconciles_and_outputs_unit_rates(engine):
    for index in range(3):
        engine.submit(RequestSpec(tenant="gold", model="text-small", prompt_tokens=64, output_tokens=12))
    engine.advance(1500)
    pol = Policy(rates={"gpu-a": 1.0, "gpu-b": 2.0})
    report = estimate(engine.snapshot(), engine.config, pol)
    assert report["idle_usd"] + report["utilized_usd"] == pytest.approx(1.5 * 3 / 3600)
    assert report["cost_per_request_usd"] == pytest.approx((1.5 * 3 / 3600) / 3)
    assert report["cost_per_million_output_tokens_usd"] == pytest.approx((1.5 * 3 / 3600) * 1_000_000 / 36)
    assert report["batching_potential_usd"] > 0
    assert report["model_reuse_potential_usd"] > 0
    assert report["advanced_deadline_attainment"] == 1


def test_recovery_spend_buckets_expose_only_operator_aliases(engine):
    policy = Policy(tenant_aliases={"very-private-tenant": "enterprise"})
    recovery = {"jobs": {"private-job-id": {"request": {"tenant": "very-private-tenant", "model": "text-small"},
        "cost": 0.2, "failure_cost": 0.04}, "other-private-job": {
        "request": {"tenant": "another-tenant-secret", "model": "unknown-model-secret"}, "cost": 0.1}}}
    report = estimate(engine.snapshot(), engine.config, policy, recovery)
    assert report["recovery_by_tenant_usd"] == {"enterprise": 0.2, "other": 0.1}
    assert report["recovery_by_model_usd"] == {"text-small": 0.2, "other": 0.1}
    assert report["failed_recovery_usd"] == 0.04
    assert "private" not in json.dumps(report)
    assert "secret" not in json.dumps(report)


@pytest.mark.parametrize(("status", "latency", "deadline", "outcome"), [
    ("completed", 50, 200, "met"), ("completed", 250, 300, "met"),
    ("completed", 251, 500, "missed"), ("completed", 180, 100, "missed"),
    ("failed", 20, 300, "missed"), ("expired", 20, 300, "missed"),
    ("interrupted", 20, 300, "missed"), ("cancelled", 20, 300, None),
])
def test_online_slo_uses_operator_and_request_deadline(status, latency, deadline, outcome):
    registry = CollectorRegistry()
    online = Online(Policy(tenant_aliases={"tenant-private": "gold"}), registry)
    online.finish({"status": status, "latency_ms": latency, "deadline_ms": deadline, "ambiguous": status == "failed",
                   "tenant": "tenant-private", "tokens_per_second": None})
    metric = "fleetpilot_observe_inference_"
    data = generate_latest(registry)
    assert sample(data, metric + "terminal_total", outcome=status) == 1
    if outcome:
        assert sample(data, metric + "slo_total", tenant="gold", outcome=outcome) == 1
    else:
        assert sample(data, metric + "slo_total", tenant="gold", outcome="met") is None
    assert sample(data, metric + "uncertain_total") == (status == "failed")
    assert b"tenant-private" not in data


@pytest.mark.parametrize("tenant", ["tenant-secrets", "prompt", "Bearer credentials", "another@example.org"])
def test_unconfigured_tenant_values_share_one_label(tenant):
    assert bucket(Policy(), tenant) == "other"


def test_online_token_rate_has_a_histogram():
    registry = CollectorRegistry()
    telemetry = Online(Policy(), registry)
    telemetry.finish({"status": "completed", "latency_ms": 50, "deadline_ms": 100, "ambiguous": False,
                      "tenant": "a", "tokens_per_second": 75})
    data = generate_latest(registry)
    prefix = "fleetpilot_observe_inference_output_tokens_per_second_"
    assert sample(data, prefix + "bucket", le="50.0") == 0
    assert sample(data, prefix + "bucket", le="100.0") == 1
    assert sample(data, prefix + "count") == 1


@pytest.mark.parametrize(("metric", "labels", "expected"), [
    ("sim_vram_capacity_mib", {"gpu": "gpu-a"}, 8192),
    ("sim_vram_reserved_mib", {"gpu": "gpu-a"}, 512),
    ("sim_vram_available_mib", {"gpu": "gpu-a"}, 7680),
    ("sim_vram_category_mib", {"gpu": "gpu-a", "category": "activation"}, 0),
    ("sim_slots", {"gpu": "gpu-b", "kind": "free"}, 6),
    ("sim_temperature_celsius", {"gpu": "gpu-a"}, 35),
    ("sim_power_watts", {"gpu": "gpu-a"}, 35),
])
def test_empty_simulator_metrics_are_explicit(engine, metric, labels, expected):
    assert sample(exposition(engine.snapshot(), engine.config, Policy()),
                  "fleetpilot_observe_" + metric, **labels) == expected


def test_prefill_and_decode_counters_persist_and_do_not_double_count(engine):
    engine.submit(RequestSpec(tenant="gold", model="text-small", prompt_tokens=64, output_tokens=12))
    engine.advance(1000)
    restarted = Engine(engine.store.path)
    data = exposition(restarted.snapshot(), engine.config, Policy())
    for name, expected in (("prefill", 64), ("decode", 12)):
        assert sum(sample(data, f"fleetpilot_observe_sim_{name}_tokens_total", gpu=gpu)
                   for gpu in engine.config.gpus) == expected


def test_advanced_health_and_kv_failure_survive_recovery(engine):
    engine.fault("gpu-a", "oom")
    data = exposition(engine.snapshot(), engine.config, Policy())
    assert sample(data, "fleetpilot_observe_sim_accelerator_health", gpu="gpu-a", state="unavailable") == 1
    assert sample(data, "fleetpilot_observe_sim_kv_allocation_failures_total", gpu="gpu-a") == 1
    engine.fault("gpu-a", "recover")
    data = exposition(engine.snapshot(), engine.config, Policy())
    assert sample(data, "fleetpilot_observe_sim_accelerator_health", gpu="gpu-a", state="healthy") == 1
    assert sample(data, "fleetpilot_observe_sim_kv_allocation_failures_total", gpu="gpu-a") == 1


def test_durable_recovery_health_failovers_and_histogram(engine, tmp_path):
    clock = SimpleNamespace(now=100.0)
    store = Recovery(tmp_path / "recovery.sqlite", RecoveryPolicy(), clock=lambda: clock.now)
    for key in ("a","b"):
        store.submit(Workload(tenant="gold", key=key, model="text-small", prompt_tokens=10, output_tokens=2,
                              steps=1, deadline_ms=15000))
    first, second = store.claim("worker"), store.claim("worker")
    assert first["gpu"] == second["gpu"]
    store.advance(first)
    store.fault(first["gpu"], "memory_corruption")
    clock.now += 1
    for _ in range(2):
        lease = store.claim("worker")
        assert lease["gpu"] != first["gpu"]
        store.advance(lease, checkpoint=1)
    data = exposition(engine.snapshot(), engine.config, Policy(), store.snapshot(), store.observations())
    assert sample(data, "fleetpilot_observe_recovery_failovers_total") == 2
    assert sample(data, "fleetpilot_observe_recovery_incidents_total", reason="memory_corruption") == 1
    assert sample(data, "fleetpilot_observe_recovery_heartbeats_total") == 3
    assert sample(data, "fleetpilot_observe_recovery_duration_seconds_count") == 2
    assert sample(data, "fleetpilot_observe_quarantined_capacity_slots") == engine.config.gpus[first["gpu"]].slots


def test_kube_slot_gauges_and_controller_failure_counter(engine, tmp_path):
    class Disconnected:
        namespace_uid = "fixed"

        def snapshot(self, _):
            raise OSError("sensitive path")

    control = Controller(tmp_path / "kube.sqlite", engine, Disconnected())
    with pytest.raises(OSError):
        control.reconcile()
    with control.transaction() as db:
        control._put(db, "cluster", {"nodes": [{"slots": 4, "used": 2, "free": 2}]})
    data = exposition(engine.snapshot(), engine.config, Policy(), kube=control.observations(10))
    assert sample(data, "fleetpilot_observe_kube_slots", kind="advertised") == 4
    assert sample(data, "fleetpilot_observe_kube_slots", kind="consumed") == 2
    assert sample(data, "fleetpilot_observe_kube_reconciliation_failures_total") == 1
    assert b"sensitive path" not in data


def test_app_metrics_and_finops_redact_online_data(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from fleetpilot.api import create_app

    monkeypatch.setenv("FLEETPILOT_OBSERVABILITY", '{"tenant_aliases":{"PRIVATE_TENANT_123":"gold"}}')
    body = {"tenant": "PRIVATE_TENANT_123", "model": "text-7b",
            "messages": [{"role": "user", "content": "PRIVATE_PROMPT_123"}], "max_tokens": 8}
    headers = {"Idempotency-Key": "PRIVATE_KEY_123", "Authorization": "Bearer PRIVATE_TOKEN_123"}
    with TestClient(create_app(tmp_path / "app.sqlite")) as client:
        assert client.post("/inference/chat", json=body, headers=headers).is_success
        assert client.post("/inference/jobs", json=body, headers=headers).is_success
        assert client.post("/inference/jobs", json={**body, "model": "PRIVATE_MODEL_123"}).status_code == 404
        metrics = client.get("/metrics").content
        assert sample(metrics, "fleetpilot_observe_inference_admission_total", outcome="accepted") == 1
        assert sample(metrics, "fleetpilot_observe_inference_admission_total", outcome="duplicate") == 1
        assert sample(metrics, "fleetpilot_observe_inference_admission_total", outcome="rejected") == 1
        assert b"PRIVATE_" not in metrics
        assert client.get("/observability/finops").json()["source"] == "synthetic"


def test_stage6_default_does_not_attach_observability(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from fleetpilot.api import create_app

    monkeypatch.delenv("FLEETPILOT_OBSERVABILITY", raising=False)
    with TestClient(create_app(tmp_path / "app.sqlite")) as client:
        assert b"fleetpilot_observe_" not in client.get("/metrics").content
        assert client.get("/observability/finops").status_code == 503


@pytest.mark.parametrize("uid", ["gpu-fleet-health", "inference-performance", "gpu-reliability", "gpu-finops"])
def test_provisioned_dashboards_use_bounded_local_data_source(uid):
    dashboard = json.loads((DEPLOY / f"grafana/dashboards/{uid}.json").read_text())
    assert dashboard["uid"] == uid
    assert dashboard["editable"] is False
    assert len({panel["id"] for panel in dashboard["panels"]}) == 8
    assert all(target["datasource"]["uid"] == "fleetpilot-prometheus"
               for panel in dashboard["panels"] for target in panel["targets"])
    assert dashboard["annotations"]["list"][0]["target"]["expr"].startswith("ALERTS")


def test_compose_publishes_only_dedicated_loopback_ports():
    config = yaml.safe_load((DEPLOY / "compose.yaml").read_text())
    assert config["name"] == "gpu-fleetpilot-observability"
    ports = [port for service in config["services"].values() for port in service.get("ports", ())]
    assert sorted(port.split(":")[1] for port in ports) == ["19300", "19390", "19393", "19394"]
    assert all(port.startswith("127.0.0.1:") for port in ports)
    assert all("docker.sock" not in volume and "kind-lab" not in volume
               for service in config["services"].values() for volume in service.get("volumes", ()))
    assert yaml.safe_load((DEPLOY / "dcgm/targets.yml").read_text()) == []


def test_alert_configuration_groups_and_resolves_without_remote_recipients():
    alertmanager = yaml.safe_load((DEPLOY / "alertmanager.yml").read_text())
    assert alertmanager["route"]["group_by"] == ["alertname", "severity"]
    assert len(alertmanager["receivers"]) == 1
    webhook, = alertmanager["receivers"][0]["webhook_configs"]
    assert webhook == {"url": "http://bridge:9094/notification", "send_resolved": True, "max_alerts": 64}
    rules = yaml.safe_load((DEPLOY / "alerts.yml").read_text())
    counts = Counter("alert" in rule for group in rules["groups"] for rule in group["rules"])
    assert counts == {False: 2, True: 10}


def test_snapshot_is_atomic_readable_and_leaves_no_partial_file(tmp_path):
    target = tmp_path / "metrics.prom"
    publish(target, b"first")
    publish(target, b"second")
    assert target.read_bytes() == b"second"
    assert target.stat().st_mode & 0o777 == 0o644
    assert list(tmp_path.iterdir()) == [target]


def test_partial_logical_tick_is_charged_as_idle(engine):
    engine.submit(RequestSpec(tenant="gold", model="text-small", prompt_tokens=64, output_tokens=128))
    engine.advance(105)
    view = engine.snapshot()
    report = estimate(view, engine.config, Policy())
    for gpu in view["gpus"]:
        costs = report["gpus"][gpu["id"]]
        assert costs["utilized_usd"] == pytest.approx(gpu["busy_seconds"] * costs["hourly_usd"] / 3600)
        assert costs["idle_usd"] == pytest.approx((0.105 - gpu["busy_seconds"]) * costs["hourly_usd"] / 3600)
