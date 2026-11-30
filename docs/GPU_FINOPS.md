# GPU FinOps estimates

FleetPilot assigns illustrative USD per hour to virtual accelerator capacity. The Stage 3 default rates are **$0.65/hour for gpu-a** and **$1.25/hour for gpu-b**. These estimates describe simulated usage and capacity. They have no connection to cloud billing, procurement, or physical hardware measurements.

Set `FLEETPILOT_OBSERVABILITY` to enable Stage 6. Use `rates` for an alternative Stage 3 rate card, `budget_usd` for its logical run budget, and `tenant_aliases` for public reporting labels.

```json
{
  "rates": {"gpu-a": 0.8, "gpu-b": 1.1},
  "budget_usd": 0.045,
  "tenant_aliases": {"team-a": "gold"}
}
```

## Accounting and denominators

| Measure | Calculation |
| --- | --- |
| Utilized capacity cost | Sum per accelerator of logical busy seconds × illustrative hourly rate ÷ 3,600 |
| Idle capacity cost | Sum per accelerator of remaining logical elapsed seconds × hourly rate ÷ 3,600 |
| Estimated cost per request | Total idle plus utilized cost ÷ completed Stage 3 requests |
| Estimated USD per million output tokens | Total idle plus utilized cost × 1,000,000 ÷ completed logical output tokens |
| Recovery spending by tenant or model | Group Stage 5 recorded attempt cost by an allowlisted tenant alias or configured model |
| Failure cost | Stage 5 synthetic occupied attempt cost ending in failure. Subsequent successful retry time appears in total recovery spending. |
| Model reuse potential | Positive gap between completed requests and finished loads × observed mean priced load |
| Continuous batching potential | Logical extra occupied request-slot seconds beyond one concurrent request, priced at the corresponding profile rate |

A missing denominator yields an absent rate series and a JSON `null`. Idle and utilized split the same modeled capacity budget. Tenant and model totals are two views of the same separate Stage 5 estimate. Stage 5 records cost at attempt time using its configured accelerator rates. Overriding the Stage 6 rate card changes Stage 3 valuation.

The reuse and batching potentials are independent counterfactuals. They compare aggregate reuse to one load per completed request and observed overlapping slot time to serialized slot time. Shared work, differing GPU speeds, queueing, and failed attempts can change the outcome of a real strategy comparison. Treat them as opportunities to test. Summing the two can double count work.

## Cost, queueing and SLO

Compare allocated and idle cost against completions, logical deadline attainment, and the online latency and queue panels before reducing capacity. Batching can reduce required capacity while adding queue delay. Model reuse can reduce load overhead while holding VRAM needed by another model. Recovery cost includes work lost before a synthetic failure and depends on how soon the next attempt can claim compatible capacity.

The same seed-42 burst of 100 requests was replayed with the same two profiles, rates, deadlines and logical horizon. Only the batching mode changed.

| Synthetic batching mode | Completed | P95 among completed | SLO attainment | Utilized capacity cost | Cost per completed request | Cost per million output tokens |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Static | 70 | 2.75 s | 70% | $0.001322 | $0.0000270 | $0.990 |
| Continuous | 81 | 2.05 s | 81% | $0.001205 | $0.0000233 | $0.844 |

Total modeled capacity cost was $0.001889 for both policies over the fixed horizon. Completion and throughput differences change the unit costs. The result measures one trace with illustrative rates. The dashboard's online wall-clock latency comes from a separate mock workload.

[Observability setup and dashboard captures](OBSERVABILITY.md)
