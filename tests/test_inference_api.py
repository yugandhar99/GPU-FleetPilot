from fastapi.testclient import TestClient
import pytest

from fleetpilot.api import create_app
from fleetpilot.inference.loadtest import percentile, summarize, workload

BODY = {"tenant": "test", "model": "text-7b", "messages": [{"role": "user", "content": "Secret marker"}]}


def test_default_simulator_chat_and_metrics(tmp_path):
    with TestClient(create_app(tmp_path / "test.sqlite")) as client:
        assert client.get("/inference/backends").json()[0]["kind"] == "simulator"
        assert {item["id"] for item in client.get("/inference/models").json()} == {"text-7b", "code-13b"}
        response = client.post("/inference/chat", json=BODY)
        assert response.status_code == 200
        row = response.json()
        assert row["status"] == "completed" and row["output"] == "Synthetic completion"
        assert row["ttft_ms"] is None and row["output_tokens"] == 2
        assert response.headers["X-Inference-Job"] == row["id"]
        detail = client.get(f'/inference/jobs/{row["id"]}').json()
        assert detail["events"][-1]["event"] == "completed"
        assert "Secret marker" not in str(detail)
        metrics = client.get("/metrics").text
        assert 'fleetpilot_inference_output_tokens_total{backend="sim"} 2.0' in metrics
        assert "fleetpilot_inference_latency_seconds_count 1.0" in metrics
        assert "fleetpilot_jobs" in metrics


def test_streaming_events_and_durable_idempotency(tmp_path):
    path = tmp_path / "test.sqlite"
    body = {**BODY, "stream": True}
    headers = {"Idempotency-Key": "test-request-1"}
    with TestClient(create_app(path)) as client:
        response = client.post("/inference/chat", headers=headers, json=body)
        assert response.status_code == 200
        assert "text/event-stream" in response.headers["content-type"]
        assert "event: job" in response.text and "event: token" in response.text and "event: done" in response.text
        identifier = response.headers["X-Inference-Job"]
    with TestClient(create_app(path)) as client:
        replay = client.post("/inference/chat", headers=headers, json=body)
        assert replay.headers["X-Inference-Job"] == identifier
        assert client.get(f"/inference/jobs/{identifier}").json()["attempts"] == 1
        conflict = client.post("/inference/chat", headers=headers, json={**body, "max_tokens": 7})
        assert conflict.status_code == 409


def test_async_job_idempotency_and_cancel_terminal_status(tmp_path):
    with TestClient(create_app(tmp_path / "test.sqlite")) as client:
        headers = {"Idempotency-Key": "queued"}
        first = client.post("/inference/jobs", headers=headers, json=BODY)
        second = client.post("/inference/jobs", headers=headers, json=BODY)
        assert first.status_code == 202 and second.status_code == 200
        assert first.json()["id"] == second.json()["id"]
        cancelled = client.post(f'/inference/jobs/{first.json()["id"]}/cancel')
        assert cancelled.status_code == 200
        assert cancelled.json()["status"] in {"completed", "cancelled"}


@pytest.mark.parametrize("overrides", [
    {"priority": True}, {"stream": "true"}, {"max_tokens": 513}, {"deadline_ms": 0},
    {"messages": [{"role": "tool", "content": "x"}]}, {"messages": []},
    {"messages": [{"role": "user", "content": "x" * 4097}]}, {"url": "https://example.com"},
])
def test_invalid_inference_payload(tmp_path, overrides):
    with TestClient(create_app(tmp_path / "test.sqlite")) as client:
        response = client.post("/inference/chat", json={**BODY, **overrides})
        assert response.status_code == 422


def test_oversized_body_and_unknown_model(tmp_path):
    with TestClient(create_app(tmp_path / "test.sqlite")) as client:
        assert client.post("/inference/chat", content=b" " * 262145).status_code == 413
        assert client.post("/inference/jobs", json={**BODY, "model": "unlisted"}).status_code == 404
        assert client.get("/inference/jobs/missing").status_code == 404
        assert client.post("/inference/jobs/missing/cancel").status_code == 404


@pytest.mark.parametrize("size", [20, 50, 100])
def test_seeded_load_workload_and_tenant_balance(size):
    inputs = workload(42, size)
    assert inputs == workload(42, size)
    assert inputs != workload(43, size)
    assert len(inputs) == size
    assert all(sum(row["tenant"] == f"tenant-{tenant}" for row in inputs) == size // 5
               for tenant in range(5))


def test_benchmark_includes_failures_in_slo_and_latency_percentiles():
    request = {"deadline_ms": 100, "tenant": "a"}
    ok = {"status": "completed", "latency_ms": 90, "backend": "a", "queue_wait_ms": 2, "output_tokens": 3}
    rows = [(request, ok, 110), ({**request, "tenant": "b"}, {"status": "expired"}, 120)]
    result = summarize(rows, 1)
    assert result["slo_success"] == 0.5 and result["jain_tenant_slo_fairness"] == 0.5
    assert result["p50_ms"] == 110 and result["p99_ms"] == 120
    assert result["throughput_completed_per_s"] == 1
    assert percentile(list(range(1, 101)), 0.95) == 95
