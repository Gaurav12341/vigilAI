# shopflow (demo target app)

The system Vigil watches. A small .NET 10 orders service with seedable bugs. It is **not**
a Vigil platform service (CLAUDE.md §4).

- **API** (`:8090` in the lite stack): `POST /orders`, `GET /orders/{id}`, `GET /customers/{id}/orders`
- **Kafka**: publishes `OrderPlaced` to `shopflow.orders.v1`; the in-process fulfillment
  consumer (group `shopflow-fulfillment`) marks orders `FULFILLED`. Invalid messages go to
  `shopflow.orders.dlq`. Schema: [`schemas/order-placed.v1.schema.json`](schemas/order-placed.v1.schema.json).
- **Postgres**: database `shopflow`, created and seeded on startup (500 customers, 50k orders, 150k items).
- **Telemetry**: OTLP traces, metrics and logs → Grafana LGTM. Trace context flows through Kafka
  headers (`traceparent`), so producer → consumer is one trace.

## Faults

Toggle at runtime: `make fault-on FAULT=<name>`, `make fault-off`, `make faults`. Or call
`PUT /admin/faults/{name}` with `{"enabled": true, "params": {...}}` directly. Pre-enable at startup
with `SHOPFLOW_FAULTS=slow_query,n_plus_one`.

| Fault | Params (default) | Effect | Expected symptom / alert | RCA category |
|---|---|---|---|---|
| `slow_query` | `delayMs` (800) | order lookup statement sleeps server-side | `ShopflowHighLatency` on `/orders/{id}` | `latency_db_slow_query` |
| `n_plus_one` | | customer order listing runs 1 + N queries | latency on `/customers/{id}/orders` | (latency, app) |
| `bad_pool_size` | `size` (1) | DB pool capped; requests queue for connections | latency / 5xx under load | (perf: `db_pool_size`) |
| `memory_leak` | `bytesPerRequest` (32768) | every API request retains memory | `ShopflowMemoryHigh`, then OOM kill + restart | `oom` |
| `poison_message` | `variant` (`schema_drift` \| `invalid_payload`), `rate` (1.0) | producer emits malformed events | `ShopflowDeadLetters` | `consumer_lag_poison_message` / DLQ triage |
| `slow_downstream` | `delayMs` (2000), `timeoutMs` (0 = none), `attempts` (3) | consumer's downstream call is slow; with `timeoutMs` < `delayMs` the call times out and after `attempts` the message is dead-lettered (`downstream_timeout`) | `ShopflowConsumerLagHigh` / `ShopflowDeadLetters` | `consumer_lag_slow_downstream` / DLQ triage |
| `consumer_bug` | `everyNth` (1) | fulfillment throws `NullReferenceException` for customers whose id is a multiple of `everyNth`; after 3 attempts the message is dead-lettered (`processing`) | `ShopflowDeadLetters` | DLQ triage (`code_bug`) |

**Eval integrity.** Fault state is never observable through telemetry. There are no fault
metrics, toggles aren't logged, `/admin` and `/health` are excluded from traces and HTTP
metrics, and framework request logging is at Warning. Alerts describe symptoms only. Vigil's
agents have to infer the cause the way an on-call engineer would.

## DLQ message format

The original key, value bytes and headers (including `traceparent`), plus:

| Header | Example |
|---|---|
| `x-error-type` | `deserialization` \| `validation` |
| `x-error-message` | `JSON deserialization for type 'OrderPlaced' was missing required properties ...` |
| `x-original-topic` / `x-original-partition` / `x-original-offset` | `shopflow.orders.v1` / `2` / `1834` |
| `x-consumer-group` | `shopflow-fulfillment` |
| `x-failed-at` | ISO-8601 timestamp |

## Knobs (for perf tuning, Phase 6)

`DB_POOL_SIZE` (default 20) sets the connection pool size.
