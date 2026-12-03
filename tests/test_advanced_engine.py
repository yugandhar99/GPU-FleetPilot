from concurrent.futures import ThreadPoolExecutor
import json 
import sqlite3

import pytest

from fleetpilot.advanced.engine import Engine
from fleetpilot.advanced.schema import Config, GPUConfig, ModelSpec, RequestSpec
from fleetpilot.scheduler import Strategy


def setup_config(*, capacity=96, slots=2, mode="continuous", **options):
    model = ModelSpec(weights_mib=30, runtime_mib=4, activation_mib=5, tokens_per_page=4, load_ms=10)
    return Config(
        models={"text": model, "code": model},
        gpus={"gpu": GPUConfig(capacity_mib=capacity, headroom_mib=4, prefill_tokens=8,
                               decode_tokens=2, slots=slots, models=["text", "code"])},
        tick_ms=10, page_mib=4, mode=mode, **options,
    )


def request(tenant="a", model="text", prompt=8, output=4, priority=1, prefix=None, prefix_tokens=0,
            deadline=1000):
    return RequestSpec(tenant=tenant, model=model, prompt_tokens=prompt, output_tokens=output,
                       priority=priority, prefix=prefix, prefix_tokens=prefix_tokens, deadline_ms=deadline)


def find(engine, identifier):
    return next(item for item in engine.snapshot()["jobs"] if item["id"] == identifier)


def submit(engine, *args, **kwargs):
    return engine.submit(request(*args, **kwargs))["id"]


@pytest.mark.parametrize("status", ["completed", "cancelled", "expired", "failed"])
def test_terminal_paths_reclaim_activations_and_active_pages(tmp_path, status):
    config = setup_config(max_requeues=0)
    if status == "expired":
        config.gpus["gpu"].decode_tokens = 1
    engine = Engine(tmp_path / "e.sqlite", config)
    job = submit(engine, output=10, deadline=135 if status == "expired" else 1000)
    engine.advance(35)
    assert engine.snapshot()["gpus"][0]["memory"]["categories_mib"]["activation"] == 5
    if status == "cancelled":
        engine.cancel(job)
    elif status == "failed":
        engine.fault("gpu", "oom")
    elif status == "expired":
        engine.fault("gpu", "slow")
        engine.advance(100)
    else:
        engine.advance(200)
    assert find(engine, job)["status"] == status
    gpu = engine.snapshot()["gpus"][0]
    assert gpu["memory"]["categories_mib"]["activation"] == 0
    assert gpu["cache"]["active_pages"] == 0
    assert gpu["memory"]["allocated_mib"] + gpu["memory"]["available_mib"] + 4 == 96


@pytest.mark.parametrize(("tenant", "model", "label", "prefix_length", "expected"), [
    ("a", "text", "key", 8, 8),
    ("b", "text", "key", 8, 0),
    ("a", "code", "key", 8, 0),
    ("a", "text", "different", 8, 0),
    ("a", "text", "key", 4, 0),
])
def test_kv_reuse_is_exclusive_to_tenant_model_label_and_declared_prefix(tmp_path, tenant, model, label,
                                                                        prefix_length, expected):
    engine = Engine(tmp_path / "e.sqlite", setup_config(capacity=140))
    submit(engine, prefix="key", prefix_tokens=8)
    engine.advance(100)
    assert engine.snapshot()["gpus"][0]["cache"]["idle_pages"] == 2
    second = submit(engine, tenant, model, prefix=label, prefix_tokens=prefix_length)
    engine.advance(10)
    view = find(engine, second)
    assert view["cache_hit_tokens"] == expected
    assert engine.snapshot()["gpus"][0]["cache"]["idle_pages"] == (0 if expected else 2)


def test_cache_keeps_only_full_prefix_pages_and_evicts_lru(tmp_path):
    engine = Engine(tmp_path / "e.sqlite", setup_config(max_cached_prefixes=1))
    submit(engine, prompt=9, prefix="one", prefix_tokens=5)
    engine.advance(100)
    assert engine.snapshot()["gpus"][0]["cache"]["idle_pages"] == 1
    submit(engine, prefix="two", prefix_tokens=8)
    engine.advance(100)
    gpu = engine.snapshot()["gpus"][0]
    assert gpu["cache"]["idle_pages"] == 2
    assert gpu["cache"]["evictions"] == 1
    third = submit(engine, prompt=9, prefix="one", prefix_tokens=5)
    engine.advance(10)
    assert find(engine, third)["cache_hit_tokens"] == 0


def test_model_loading_ready_warm_and_safe_unload(tmp_path):
    engine = Engine(tmp_path / "e.sqlite", setup_config())
    first = submit(engine, prefix="cache", prefix_tokens=8)
    engine.advance(10)
    assert engine.snapshot()["gpus"][0]["placements"]["text"]["state"] == "loading"
    with pytest.raises(ValueError, match="active requests"):
        engine.unload("gpu", "text")
    engine.advance(10)
    assert engine.snapshot()["gpus"][0]["placements"]["text"]["state"] == "ready"
    engine.advance(80)
    second = submit(engine, prefix="cache", prefix_tokens=8)
    engine.advance(100)
    assert find(engine, second)["ttft_ms"] < find(engine, first)["ttft_ms"]
    assert engine.snapshot()["gpus"][0]["model_load_ms"] == 10
    cleared = engine.unload("gpu", "text")
    assert cleared["placements"] == {}
    assert cleared["memory"]["allocated_mib"] == 0


def test_evicts_idle_model_only_when_required(tmp_path):
    engine = Engine(tmp_path / "e.sqlite", setup_config(capacity=60))
    first = submit(engine, output=8, prefix="key", prefix_tokens=8)
    engine.advance(30)
    second = submit(engine, model="code")
    engine.advance(10)
    assert find(engine, second)["status"] == "queued"
    assert engine.snapshot()["gpus"][0]["placements"].keys() == {"text"}
    engine.advance(170)
    assert find(engine, first)["status"] == find(engine, second)["status"] == "completed"
    gpu = engine.snapshot()["gpus"][0]
    assert gpu["placements"].keys() == {"code"}
    assert gpu["model_evictions"] == 1 and gpu["cache"]["evictions"] == 1


@pytest.mark.parametrize(("mode", "join"), [("continuous", True), ("static", False), ("stage2", True)])
def test_static_cohort_vs_dynamic_admission_during_decode(tmp_path, mode, join):
    engine = Engine(tmp_path / "e.sqlite", setup_config(mode=mode))
    first = submit(engine, output=12)
    engine.advance(50)
    assert find(engine, first)["decoded"] > 0
    second = submit(engine, "b")
    engine.advance(10)
    assert (find(engine, second)["status"] == "running") == join
    engine.advance(250)
    assert find(engine, second)["status"] == "completed"


def test_static_admits_multiple_requests_in_the_initial_cohort(tmp_path):
    engine = Engine(tmp_path / "e.sqlite", setup_config(mode="static"))
    identifiers = [submit(engine, tenant) for tenant in ("a", "b")]
    engine.advance(10)
    assert engine.snapshot()["gpus"][0]["active"] == identifiers


def test_token_budgets_and_dynamic_kv_growth(tmp_path):
    engine = Engine(tmp_path / "e.sqlite", setup_config())
    job = submit(engine, prompt=12, output=6)
    engine.advance(10)
    assert find(engine, job)["pages"] == 1
    engine.advance(10)
    item = find(engine, job)
    assert item["prefilled"] == 8 and item["pages"] == 2 and item["decoded"] == 0
    engine.advance(20)
    item = find(engine, job)
    assert item["prefilled"] == 13 and item["pages"] == 4 and item["decoded"] == 1
    engine.advance(100)
    item = find(engine, job)
    assert item["ttft_ms"] == 40 and item["mean_itl_ms"] == 10


def test_weighted_fair_decode_uses_more_service_for_larger_weight(tmp_path):
    config = setup_config(tenant_weights={"gold": 4, "bronze": 1})
    config.gpus["gpu"].decode_tokens = 1
    engine = Engine(tmp_path / "e.sqlite", config)
    gold = submit(engine, "gold", output=16)
    bronze = submit(engine, "bronze", output=16)
    engine.advance(120)
    assert find(engine, gold)["decoded"] > find(engine, bronze)["decoded"] > 0


def test_aged_queue_lane_defeats_new_urgent_arrivals(tmp_path):
    engine = Engine(tmp_path / "e.sqlite", setup_config(slots=1, mode="static", aging_ms=10))
    first = submit(engine, "active", output=6, priority=3)
    engine.advance(35)
    low = submit(engine, "low", priority=0)
    engine.advance(40)
    new = submit(engine, "new", priority=3)
    engine.advance(15)
    assert find(engine, first)["status"] == "completed"
    assert find(engine, low)["status"] == "running"
    assert find(engine, new)["status"] == "queued"


def test_preemption_releases_pages_resumes_without_regenerating_output(tmp_path):
    engine = Engine(tmp_path / "e.sqlite", setup_config(slots=1))
    victim = submit(engine, output=12, priority=0)
    engine.advance(60)
    decoded = find(engine, victim)["decoded"]
    high = submit(engine, "other", output=2, priority=3, deadline=60)
    engine.advance(10)
    parked = find(engine, victim)
    assert parked["status"] == "queued" and parked["preemptions"] == 1
    assert parked["decoded"] == decoded and parked["pages"] == 0
    assert find(engine, high)["status"] == "running"
    engine.advance(400)
    resumed = find(engine, victim)
    assert resumed["status"] == "completed" and resumed["decoded"] == 12 and resumed["attempts"] == 2
    assert resumed["mean_itl_ms"] > 10


@pytest.mark.parametrize("fault", ["oom", "down", "interrupt"])
def test_fault_releases_all_state_and_resumes_durable_checkpoint(tmp_path, fault):
    path = tmp_path / "e.sqlite"
    config = setup_config()
    engine = Engine(path, config)
    job = submit(engine, output=10)
    engine.advance(50)
    decoded = find(engine, job)["decoded"]
    gpu = engine.fault("gpu", fault)
    assert gpu["memory"]["allocated_mib"] == 0
    reopened = Engine(path, config)
    assert find(reopened, job)["decoded"] == decoded
    assert find(reopened, job)["status"] == "queued"
    reopened.fault("gpu", "recover")
    reopened.advance(300)
    assert find(reopened, job)["status"] == "completed"


def test_slowdown_uses_fractional_budget_and_recovery(tmp_path):
    cfg = setup_config(slots=1)
    cfg.gpus["gpu"].decode_tokens = 1
    fast = Engine(tmp_path / "fast.sqlite", cfg)
    slow = Engine(tmp_path / "slow.sqlite", cfg)
    slow.fault("gpu", "slow")
    first, second = submit(fast), submit(slow)
    fast.advance(200)
    slow.advance(200)
    assert find(slow, second)["latency_ms"] > find(fast, first)["latency_ms"]
    assert find(slow, second)["mean_itl_ms"] == 20
    assert slow.fault("gpu", "recover")["health"] == "healthy"


def test_pending_state_reopens_without_duplicate_reservations(tmp_path):
    path = tmp_path / "e.sqlite"
    cfg = setup_config()
    first = Engine(path, cfg)
    job = submit(first, output=12)
    first.advance(60)
    before = first.snapshot()
    second = Engine(path, cfg)
    assert second.snapshot() == before
    second.advance(200)
    assert find(second, job)["attempts"] == 1
    assert find(second, job)["status"] == "completed"


def test_audit_write_failure_rolls_back_simulated_step(tmp_path):
    path = tmp_path / "e.sqlite"
    engine = Engine(path, setup_config())
    submit(engine)
    before = engine.snapshot()
    with sqlite3.connect(path) as db:
        db.execute("""CREATE TRIGGER fail_advanced BEFORE INSERT ON advanced_events
                      BEGIN SELECT RAISE(ABORT, 'write interrupted'); END""")
    with pytest.raises(sqlite3.IntegrityError):
        engine.advance(100)
    assert engine.snapshot() == before


def test_reconciliation_rejects_orphaned_valid_extents(tmp_path):
    path = tmp_path / "e.sqlite"
    cfg = setup_config()
    Engine(path, cfg)
    with sqlite3.connect(path) as db:
        state = json.loads(db.execute("SELECT payload FROM advanced_state").fetchone()[0])
        state["gpus"]["gpu"]["blocks"] = [{"start": 0, "size": 4, "kind": "kv", "owner": "orphan"}]
        db.execute("UPDATE advanced_state SET payload=?", (json.dumps(state),))
    with pytest.raises(ValueError, match="ownership reconciliation"):
        Engine(path, cfg)


@pytest.mark.parametrize(("kind", "expected"), [
    ("unknown", "unknown_model"), ("oversize", "incompatible_or_oversize"),
    ("tenant", "tenant_quota"), ("queue", "queue_limit"),
])
def test_admission_reasons_are_durable(tmp_path, kind, expected):
    engine = Engine(tmp_path / "e.sqlite", setup_config(queue_limit=2, tenant_outstanding=1))
    if kind == "tenant":
        submit(engine)
    elif kind == "queue":
        submit(engine, "b")
        submit(engine, "c")
    result = engine.submit(request(model="missing" if kind == "unknown" else "text",
                                   prompt=2048 if kind == "oversize" else 8))
    assert result["reason"] == expected
    assert result["status"] == "rejected"
    assert engine.history()[-1]["reason"] == expected


def test_tenant_concurrency_limit_and_concurrent_unique_submissions(tmp_path):
    engine = Engine(tmp_path / "e.sqlite", setup_config(tenant_running=1))
    with ThreadPoolExecutor(max_workers=4) as pool:
        identifiers = list(pool.map(lambda _: submit(engine), range(8)))
    assert len(set(identifiers)) == 8
    engine.advance(10)
    assert engine.snapshot()["counts"] == {"queued": 7, "running": 1}
    assert any(event["reason"] == "tenant_slots" for event in engine.history() if event["event"] == "deferred")


@pytest.mark.parametrize(("strategy", "selected"), [(Strategy.COST_AWARE, "gpu"), (Strategy.LATENCY_AWARE, "faster")])
def test_cost_and_latency_placement_use_compatible_capacity_and_evidence(tmp_path, strategy, selected):
    config = setup_config(strategy=strategy)
    config.gpus["faster"] = GPUConfig(capacity_mib=96, prefill_tokens=64, decode_tokens=2,
                                     hourly_usd=10, models=["text"])
    engine = Engine(tmp_path / "e.sqlite", config)
    job = submit(engine, prompt=24)
    engine.advance(10)
    assert find(engine, job)["gpu"] == selected
    entry = next(event for event in engine.history() if event["event"] == "placed")
    assert len(entry["candidates"]) == 2
    assert all(candidate["estimated_cost_usd"] > 0 for candidate in entry["candidates"])


def test_config_changes_cannot_reinterpret_durable_allocations(tmp_path):
    path = tmp_path / "e.sqlite"
    Engine(path, setup_config())
    with pytest.raises(ValueError, match="configuration differs"):
        Engine(path, setup_config(capacity=100))


def test_projected_kv_pressure_limits_batch_before_reclaim_or_growth(tmp_path):
    engine = Engine(tmp_path / "e.sqlite", setup_config(capacity=76))
    first = submit(engine, "a", prompt=20, output=10)
    second = submit(engine, "b", prompt=20, output=10)
    engine.advance(10)
    assert find(engine, first)["status"] == "running"
    assert find(engine, second)["status"] == "queued"
    assert any(event.get("reason") == "projected_kv_pressure" for event in engine.history())
    engine.advance(400)
    gpu = engine.snapshot()["gpus"][0]
    assert engine.snapshot()["counts"] == {"completed": 2}
    assert gpu["batch_peak"] == 1
    assert gpu["peak_allocated_mib"] <= 72
    assert gpu["cache"]["allocation_failures"] == 0


def test_stage2_growth_failure_does_not_leak_extents(tmp_path):
    engine = Engine(tmp_path / "e.sqlite", setup_config(capacity=76, mode="stage2"))
    submit(engine, "a", prompt=20, output=10)
    submit(engine, "b", prompt=20, output=10)
    engine.advance(1000)
    gpu = engine.snapshot()["gpus"][0]
    assert gpu["cache"]["allocation_failures"] >= 1
    assert gpu["cache"]["active_pages"] == 0
    assert gpu["memory"]["categories_mib"]["activation"] == 0
    assert gpu["peak_allocated_mib"] <= 72


def test_ages_then_preempts_even_under_fresh_high_priority_traffic(tmp_path):
    engine = Engine(tmp_path / "e.sqlite", setup_config(slots=1, aging_ms=20))
    urgent = submit(engine, "urgent", output=19, priority=3)
    engine.advance(30)
    aged = submit(engine, "low", priority=0)
    engine.advance(70)
    assert find(engine, aged)["status"] == "queued"
    engine.advance(10)
    assert find(engine, aged)["status"] == "running"
    assert find(engine, urgent)["preemptions"] == 1


def test_tick_chunking_preserves_simulation_trajectory(tmp_path):
    first = Engine(tmp_path / "first.sqlite", setup_config())
    second = Engine(tmp_path / "second.sqlite", setup_config())
    submit(first, deadline=555)
    submit(second, deadline=555)
    first.advance(120)
    for increment in (1, 12, 3, 49, 55):
        second.advance(increment)
    assert first.snapshot() == second.snapshot()
    assert first.history() == second.history()


def test_running_out_of_retries_preserves_original_generated_count(tmp_path):
    engine = Engine(tmp_path / "e.sqlite", setup_config(max_requeues=1))
    job = submit(engine, output=12)
    engine.advance(50)
    engine.fault("gpu", "interrupt")
    engine.fault("gpu", "recover")
    engine.advance(50)
    progress = find(engine, job)["decoded"]
    engine.fault("gpu", "oom")
    item = find(engine, job)
    assert progress > 0 and item["decoded"] == progress
    assert item["status"] == "failed" and item["pages"] == 0


def test_non_tick_expiry_updates_audit_and_residency_at_exact_deadline(tmp_path):
    cfg = setup_config(max_requeues=0)
    cfg.gpus["gpu"].decode_tokens = 1
    a = Engine(tmp_path / "a.sqlite", cfg)
    b = Engine(tmp_path / "b.sqlite", cfg)
    for engine in (a, b):
        submit(engine, output=10, deadline=135)
        engine.advance(35)
        engine.fault("gpu", "slow")
    a.advance(165)
    b.advance(100)
    b.advance(65)
    assert a.snapshot() == b.snapshot()
    assert a.history() == b.history()
    assert a.history()[-1]["time_ms"] == 135


def test_per_gpu_preemption_cooldown_keeps_back_to_back_requests_from_churning(tmp_path):
    engine = Engine(tmp_path / "e.sqlite", setup_config(slots=2, aging_ms=40))
    first = submit(engine, "a", output=15, priority=0)
    second = submit(engine, "b", output=15, priority=0)
    engine.advance(60)
    submit(engine, "c", output=4, priority=3, deadline=85)
    submit(engine, "d", output=4, priority=3, deadline=85)
    engine.advance(30)
    assert sum(find(engine, identifier)["preemptions"] for identifier in (first, second)) == 1
