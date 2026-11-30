# Stage 2 local inference

## Run the mock HTTP demo

Start the standalone provider in one terminal after installing the project requirements.

```sh
python -m fleetpilot.inference.mock --port 8091
```

Start the control plane in a second terminal.

```sh
export FLEETPILOT_BACKENDS='[{"id":"local-mock","kind":"mock","url":"http://127.0.0.1:8091","capacity":4,"latency_ms":75}]'
FLEETPILOT_DB=demo.sqlite python -m uvicorn fleetpilot.api:app --host 127.0.0.1 --port 8000 --limit-concurrency 256
```

Omit `FLEETPILOT_BACKENDS` to use the default simulator and its `text-7b` and `code-13b` chat aliases. The default exercises the Stage 1 simulator in a dedicated SQLite file and returns synthetic text.

```sh
curl -fsS http://127.0.0.1:8000/inference/backends
curl -fsS http://127.0.0.1:8000/inference/models
curl -fsS http://127.0.0.1:8000/inference/chat \
  -H 'Content-Type: application/json' -H 'Idempotency-Key: demo-001' \
  -d '{"model":"mock-chat","messages":[{"role":"user","content":"Synthetic example"}],"max_tokens":8}'
curl -fsSN http://127.0.0.1:8000/inference/chat \
  -H 'Content-Type: application/json' \
  -d '{"model":"mock-chat","messages":[{"role":"user","content":"Synthetic stream"}],"max_tokens":8,"stream":true}'
curl -fsS http://127.0.0.1:8000/metrics
```

| Method and path | Behavior |
| --- | --- |
| `GET /inference/backends` | Provider type, ready/loading/unreachable/quarantined state, model aliases, slots, and configured estimates |
| `GET /inference/models` | Known model aliases and currently ready providers for each |
| `POST /inference/chat` | Wait for the result or return SSE `job`, `token`, and terminal `done` events |
| `POST /inference/jobs` | Return the queued job with HTTP 202 and a job ID |
| `GET /inference/jobs/{job_id}` | Read persisted status, output, measurements, and placement audit |
| `POST /inference/jobs/{job_id}/cancel` | Cancel queued work or request cancellation of a running job |
| `POST /inference/backends/{backend_id}/clear-quarantine` | Re-enable a provider after verifying the previous attempts have stopped |

An asynchronous submit takes the same body as chat. Use its returned `id` to poll or cancel. Streaming is available through chat. A queued job whose request sets `stream: true` uses streaming upstream and records the final output for polling. Disconnecting from chat leaves the admitted job available for polling and explicit cancellation.

Bodies accept a tenant, an advertised model, up to eight chat messages, a maximum of 512 output tokens, priority 0–3, a deadline up to 120 seconds, and a scheduling strategy. Admission returns HTTP 404 for unknown models, 503 for known models without a ready route, and 429 for a full queue or tenant quota. Non-streaming chat returns HTTP 504 for expired jobs and 502 for provider failures. For a stream that has started, read the terminal event for the outcome.

## Routing and persistence

The inference dispatcher uses the same five placement policies and ranking function as Stage 1. It ranks eligible real providers using discovered model aliases, configured slot capacity, service-time estimates, and nominal hourly cost. It updates service-time estimates per provider model and response mode with an exponential moving average of completed attempts. Real providers have their own capacity pool. Stage 1 GPU reservations continue to represent synthetic hardware.

The dispatcher probes `/health` and `/v1/models`. A backend can expose aliases with a mapping such as `"models":{"local-chat":"tiny-local"}`. Unmapped providers advertise their discovered model IDs directly. llama.cpp and mock health responses with HTTP 503 indicate loading. A model must be discovered and ready before placement. Provider processes manage model loading and unloading.

The default limits are 128 queued jobs, 32 running globally, four or fewer configured slots when using the mock example, eight running per tenant, and 128 outstanding per tenant. Jobs gain one priority level per 250 ms of waiting, up to priority 3. The least recently served eligible tenant wins within effective priority, followed by FIFO. Tight deadlines and provider compatibility can still prevent service.

The inference data uses separate tables in the control-plane SQLite file. A single dispatcher owns the file using a POSIX advisory lock. Run one API worker per database. Admission, attempt claims, and terminal updates write an audit event in the same transaction as the state update. Prompt bodies live in memory while work is pending. History stores metadata, bounded successful output, and a request fingerprint when an idempotency key is used. Treat SQLite and its backups as local application data.

### Retries and ambiguous execution

Supply a stable `Idempotency-Key` per tenant to recover the existing job on a client retry. Changing the payload under a used key returns HTTP 409. An attempt is recorded before sending the provider request. Only connect errors, connect timeouts, and local HTTP pool timeouts allow retry, with up to two retries after 25 ms and 50 ms. Fallback prefers an untried eligible backend.

After a write/read failure, provider HTTP error, incomplete stream, or request timeout that may have reached the backend, FleetPilot stops automatic retry and quarantines the provider. Verify the original work has stopped or restart the provider before clearing quarantine. Cancelling a running job discards further client output and retains the provider slot until the attempt drains or times out. A dispatcher crash leaves queued jobs interrupted and marks claimed attempts ambiguous on restart. These rules prevent automatic duplicate dispatch after uncertain acceptance. Providers still lack a common durable execution or billing receipt, so exactly-once execution across user resubmissions, independent databases, and upstream failures cannot be guaranteed. Estimated cost represents attempted provider busy time and is independent of billing.

### Metrics

Prometheus exposes queue size, provider readiness, active slots, reported output tokens, terminal errors, and latency, queue-wait, and TTFT histograms. Job history includes end-to-end latency, accumulated queue wait, output tokens, and output tokens divided by provider attempt duration where usage was reported. TTFT measures time from attempt start to the first nonempty streamed text. Non-streaming responses expose no TTFT. Token counts stay unknown when the provider omits usage.

## Optional CPU-only llama.cpp demo

The validation host exposed 22 logical x86-64 CPUs, approximately 14 GiB available RAM, and 947 GiB free in the project filesystem. Its cgroup reported no CPU or memory ceiling. `nvidia-smi` was unavailable, so NVIDIA compatibility could not be verified. No project-local GGUF file or `llama-server` executable was found. The test used the same HTTP adapter against the mock server, and real-model execution remains pending.

For an initial CPU smoke test, use an already available chat-tuned GGUF of at most about 1B parameters in a 4-bit quantization, with a 1,024-token context and one serving slot. Actual memory and latency depend on the model, context, and llama.cpp build. Run the following with a local CPU-capable llama.cpp binary and an existing model file. [llama.cpp server documentation](https://github.com/ggml-org/llama.cpp/blob/master/tools/server/README.md)

```sh
llama-server --host 127.0.0.1 --port 8092 \
  --model ./models/tiny-chat.gguf --alias tiny-local \
  --n-gpu-layers 0 --ctx-size 1024 --parallel 1
```

```sh
export FLEETPILOT_BACKENDS='[{"id":"llama","kind":"llama.cpp","url":"http://127.0.0.1:8092","capacity":1,"latency_ms":2000,"timeout_s":30,"models":{"local-chat":"tiny-local"}}]'
FLEETPILOT_DB=llama-demo.sqlite python -m uvicorn fleetpilot.api:app --host 127.0.0.1 --port 8000
curl -fsS http://127.0.0.1:8000/inference/chat -H 'Content-Type: application/json' \
  -d '{"model":"local-chat","messages":[{"role":"user","content":"Say hello in one sentence."}],"max_tokens":16,"deadline_ms":30000}'
```

For an existing local vLLM server use `"kind":"vllm"` and its loopback origin. FleetPilot needs only the HTTP API. A running vLLM instance requires a build supported by its host, and the served model needs a chat template. The adapter contract was exercised against the mock. [vLLM OpenAI-compatible server documentation](https://docs.vllm.ai/en/latest/serving/openai_compatible_server/)

Provider origins are loopback only. The HTTP client disables redirects and environment proxies. Run the API on localhost. The API has no authentication or tenant isolation, one dispatcher per database, bounded requests and live work, and history without automatic retention. Provider capacity is configured and does not account for traffic sent directly to a provider.

## Measured mock HTTP benchmark

```sh
python -m fleetpilot.inference.loadtest --seed 42
```

This starts two localhost mock providers and the API on ephemeral ports. Each policy gets the same seeded batch per concurrency level and a fresh SQLite database. The providers share a model and offer eight slots each, with different synthetic token delays and hourly rates. The workload mixes five tenants, four priorities, 8–24 output tokens, and 1–4 second deadlines. P50/P95/P99 are nearest-rank client round-trip measurements across all submissions. Throughput counts completed responses over the burst's wall time. Fairness is Jain's index across tenant SLO success rates. Cost is estimated from measured attempt duration and configured mock rates. The report includes the inputs, response counts, queue waits, token totals, and per-tenant rates. Repeating the seed reproduces inputs. Wall-clock outcomes vary with host timing.

| Concurrent | Policy | P50 ms | P95 ms | P99 ms | Completed/s | SLO success | Fairness | Estimated USD |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 20 | first-fit | 447 | 494 | 507 | 39.1 | 100% | 1.000 | 0.000687 |
| 20 | least-loaded | 418 | 472 | 489 | 40.7 | 100% | 1.000 | 0.000605 |
| 20 | cost-aware | 428 | 601 | 603 | 33.1 | 100% | 1.000 | 0.000620 |
| 20 | latency-aware | 491 | 638 | 644 | 31.0 | 100% | 1.000 | 0.000721 |
| 20 | balanced | 487 | 679 | 684 | 29.1 | 100% | 1.000 | 0.000718 |
| 50 | first-fit | 878 | 1069 | 1088 | 45.6 | 100% | 1.000 | 0.001784 |
| 50 | least-loaded | 1047 | 1247 | 1363 | 35.7 | 98% | 0.998 | 0.002440 |
| 50 | cost-aware | 908 | 1162 | 1166 | 42.4 | 100% | 1.000 | 0.002105 |
| 50 | latency-aware | 966 | 1181 | 1188 | 41.7 | 100% | 1.000 | 0.002414 |
| 50 | balanced | 889 | 1109 | 1132 | 43.7 | 100% | 1.000 | 0.002027 |
| 100 | first-fit | 1657 | 1988 | 2034 | 41.3 | 87% | 0.997 | 0.004168 |
| 100 | least-loaded | 1786 | 2121 | 2142 | 36.5 | 83% | 0.993 | 0.003533 |
| 100 | cost-aware | 1938 | 2233 | 2275 | 31.3 | 74% | 0.987 | 0.002727 |
| 100 | latency-aware | 1668 | 2552 | 2568 | 26.6 | 74% | 0.983 | 0.002322 |
| 100 | balanced | 1989 | 2463 | 2506 | 30.6 | 78% | 0.984 | 0.004775 |

At 100 clients, first-fit completed 87 jobs and had the lowest P95 in this run. Least-loaded completed 83, balanced 78, and the other two policies 74 each. These are wall-clock results for the local HTTP mock and SQLite control plane. Stage 1's GPU measurements use a separate deterministic simulation clock.
