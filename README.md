# kafka-fnb-streaming

[![CI](https://github.com/burkayilmaz/kafka-fnb-streaming/actions/workflows/ci.yml/badge.svg)](https://github.com/burkayilmaz/kafka-fnb-streaming/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-3.9-231F20?logo=apachekafka&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-green)

Event-driven F&B POS streaming pipeline built with **Apache Kafka**, **Python** and
**PostgreSQL**: a deterministic POS event producer, a validating consumer with a
**dead-letter queue (DLQ)**, an **idempotent PostgreSQL sink** and a **DLQ replay CLI** to
inspect, fix and re-produce rejected messages.

## Why this project

A multi-venue F&B group emits a continuous stream of point-of-sale order events. Finance
and analytics need every completed order in a reliable database — without double-counting
redeliveries and without losing malformed messages.

This repo demonstrates a production-style streaming backbone that answers those needs:

- **Producer** emits synthetic POS `order.completed` events, including realistic
  duplicates, malformed JSON and invalid payloads.
- **Consumer** validates every message, routes bad messages to a Kafka DLQ with diagnostic
  headers + a PostgreSQL audit table, and writes valid orders/items transactionally.
- **Idempotent sink** relies on primary/business keys, `ON CONFLICT DO NOTHING` and manual
  offset commits *after* success → at-least-once delivery with exactly-once **effect**.
- **Replay CLI** lists dead letters, applies explicit payload fixes (`--fix`, `--payload-file`),
  re-validates them with the same validator and re-produces valid ones to the main topic
  with replay lineage headers and an audit row in `ops.dead_letter_replays`.

## Architecture

```mermaid
flowchart LR
    P["Deterministic POS generator<br/>+ Kafka producer"] -->|"order.completed<br/>3 partitions"| T[("Kafka topic<br/>pos.order-events")]
    T --> C["Consumer group<br/>fnb-pos-streaming"]
    C -->|"invalid / malformed"| DLQ[("Kafka DLQ topic<br/>pos.order-events.dlq<br/>+ error headers")]
    C -->|"valid event"| DB[("PostgreSQL<br/>core.orders + core.order_items<br/>ops.event_log + ops.dead_letters")]
    DLQ -. "audit row" .-> DB
    C -. "manual offset commit<br/>after success" .-> T
```

Detailed design, validation rules, schemas and failure matrix:
[`docs/architecture.md`](docs/architecture.md).

## Stack

| Layer | Tool / approach |
|---|---|
| Broker | Apache Kafka 3.9 in KRaft mode (no ZooKeeper), Docker Compose |
| Producer / Consumer | Python 3.12 + `confluent-kafka` (librdkafka) |
| Sink | PostgreSQL 16 + `psycopg` 3 |
| Reliability | DLQ topic with error headers, manual offset commits, idempotent upserts, audit tables, replay CLI |
| Packaging | Non-root `python:3.12-slim` image, `fnb-stream` CLI, Docker Compose stack |
| Testing | 47 unit tests + 2 Kafka/Postgres integration tests (DLQ + replay + full redelivery), Ruff, GitHub Actions |

## Event contract

Each message on `pos.order-events` is a JSON `order.completed` event:

```json
{
  "event_id": "evt-00000042",
  "event_type": "order.completed",
  "event_time": "2026-09-12T20:14:05Z",
  "venue_id": "V02",
  "order_id": "ORD-0000042",
  "customer_id": "CUST-0731",
  "channel": "Dine-in",
  "table_size": 3,
  "payment_method": "Card",
  "items": [
    {"item_id": "M25", "quantity": 2, "unit_price": 16.0, "discount_pct": 0.0},
    {"item_id": "M01", "quantity": 1, "unit_price": 14.0, "discount_pct": 0.2}
  ]
}
```

- Kafka message key is the `order_id` bytes (per-order ordering).
- Money is validated and recomputed with `Decimal` (half-up to cents) — producer totals are
  never trusted.
- Known venues: `V01` Harbour Bar, `V02` Anatolia Kitchen, `V03` Rooftop 33 (same F&B domain
  as my `pyspark-fnb-analytics` lakehouse project).

### Validation & DLQ

The pure validator collects **all** errors for a message (not fail-fast) and uses stable
error codes: `invalid_json`, `invalid_payload`, `missing_event_id`, `invalid_event_type`,
`invalid_event_time`, `unknown_venue`, `missing_order_id`, `invalid_customer_id`,
`invalid_channel`, `invalid_payment_method`, `invalid_table_size`, `invalid_items`,
`empty_items`, `too_many_items`, `items[i].invalid_item_id`, `items[i].invalid_quantity`,
`items[i].invalid_unit_price`, `items[i].invalid_discount_pct`, `items[i].invalid_item`.

Invalid messages are **not dropped**:

1. Published to `pos.order-events.dlq` with the original key/value and headers:
   `x-error-reason`, `x-source-topic`, `x-source-partition`, `x-source-offset`.
2. Recorded in `ops.dead_letters` (unique per source `topic + partition + offset`, so
   redelivery of the same bad message does not duplicate audit rows).

## Quick start (Docker Compose)

Requirements: Docker Desktop / Docker Engine with Compose v2.

```bash
docker compose up -d --build
```

This starts Kafka (KRaft), PostgreSQL, a one-shot `app-init` (schema + topics), the
`consumer`, and a one-shot `producer` that emits a demo batch of 200 POS events
(`179 valid`, `11 duplicates`, `17 invalid payloads`, `4 malformed JSON`).

Inspect the result:

```bash
docker compose logs -f consumer
docker compose run --rm --no-deps consumer summary
```

`summary` prints sink counts, revenue and the `core.venue_revenue_summary` view:

| Metric | Demo batch (seed 42, 200 events) |
|---|---:|
| Delivered messages | 211 (includes 11 duplicate deliveries) |
| Orders inserted | 179 |
| Order items inserted | 436 |
| Duplicate events detected | 11 |
| Dead-lettered messages | 21 (17 invalid + 4 malformed) |
| Net revenue | 6,056.38 |
| Discount amount | 185.12 |

| Venue | Orders | Net revenue | Avg ticket |
|---|---:|---:|---:|
| V01 Harbour Bar | 82 | 2,646.78 | 32.28 |
| V02 Anatolia Kitchen | 68 | 2,388.79 | 35.13 |
| V03 Rooftop 33 | 29 | 1,020.81 | 35.20 |

Produce more events:

```bash
make produce                                      # re-sends seed-42 batch 1..200 -> 0 new orders, all duplicates!
make produce SEED=43 EVENTS=200 START_INDEX=201   # fresh batch with new event/order IDs
docker compose run --rm --no-deps consumer summary
```

> Re-sending seed 42 with `START_INDEX=1` is a deliberate idempotency demo: the sink keeps
> 179 orders while the duplicate counters in `ops.event_log` grow. Use a `START_INDEX`
> above the highest index already produced so the new batch gets fresh `evt-*` / `ORD-*`
> IDs.

## Local development (without app containers)

Start only Kafka and Postgres, then run the CLI on your host:

```bash
docker compose up -d --wait kafka postgres
python3.12 -m venv .venv && .venv/bin/pip install -e ".[dev]"
.venv/bin/fnb-stream init                              # schema + topics (idempotent)
.venv/bin/fnb-stream produce --events 50               # defaults to localhost:9092
.venv/bin/fnb-stream consume --idle-timeout 10 --max-messages 55
.venv/bin/fnb-stream summary
```

Environment variables (defaults match the Compose host ports):

| Variable | Default |
|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` |
| `KAFKA_TOPIC` | `pos.order-events` |
| `KAFKA_DLQ_TOPIC` | `pos.order-events.dlq` |
| `KAFKA_GROUP_ID` | `fnb-pos-streaming` |
| `POSTGRES_DSN` | `postgresql://fnb:fnb@localhost:5432/fnb_streaming` |

## Inspect the sink

```bash
docker compose exec -T postgres psql -U fnb -d fnb_streaming -c \
  "select venue_id, orders_count, net_revenue, avg_ticket from core.venue_revenue_summary order by venue_id;"

docker compose exec -T postgres psql -U fnb -d fnb_streaming -c \
  "select outcome, count(*) from ops.event_log group by 1 order by 1;"

docker compose exec -T postgres psql -U fnb -d fnb_streaming -c \
  "select errors, count(*) from ops.dead_letters group by 1 order by 2 desc;"
```

PostgreSQL objects:

| Schema | Object | Purpose |
|---|---|---|
| `core` | `orders` | Validated orders; `event_id` PK, `order_id` unique business key |
| `core` | `order_items` | Line items with quantities, prices, discounts, gross/net amounts |
| `core` | `venue_revenue_summary` (view) | Orders, net revenue, discounts, avg ticket per venue |
| `ops` | `event_log` | Append-only audit of every handled valid delivery (`inserted` / `duplicate`) |
| `ops` | `dead_letters` | Audit of rejected messages with error codes per source offset |
| `ops` | `dead_letter_replays` | Audit of delivered replays: dead letter id, event/order id, fixed payload, timestamp |

## Dead-letter replay

Rejected messages stay inspectable and replayable — fix a payload, send it back to
`pos.order-events`, and the consumer validates and sinks it like any new event.

```bash
# 1. Inspect unreplayed dead letters (payload previews, error codes, replay counters)
docker compose run --rm --no-deps consumer dlq list --unreplayed --error unknown_venue
docker compose run --rm --no-deps consumer dlq show 3

# 2. Dry-run a fix: validate without producing anything
docker compose run --rm --no-deps consumer dlq replay --id 3 --fix venue_id=V01 --dry-run

# 3. Replay for real: validate, produce to pos.order-events and record the replay
docker compose run --rm --no-deps consumer dlq replay --id 3 --fix venue_id=V01

# Fix a whole error class at once
docker compose run --rm --no-deps consumer dlq replay --error unknown_venue --fix venue_id=V01

# Malformed JSON can be replaced from a corrected payload file (single dead letter only)
docker compose run --rm --no-deps consumer dlq replay --id 4 --payload-file fixed.json
```

Equivalent Make targets: `make dlq-list ARGS="--unreplayed"` and
`make dlq-replay ARGS="--id 3 --fix venue_id=V01 --dry-run"`. Without Docker, use
`.venv/bin/fnb-stream dlq ...` with the same arguments.

How replay behaves:

- **Selection:** `--id ID` (repeatable), `--all` or `--error CODE`; exactly one selector is
  required. `--error` matches dead letters whose `errors` array contains that code.
- **Fixes:** `--fix PATH=VALUE` is repeatable and supports dotted paths and list indexes
  (`venue_id=V01`, `items[0].quantity=2`, `customer_id=null`). Values are parsed as JSON
  when possible, otherwise kept as strings. `--payload-file` replaces the payload for a
  single dead letter (needed for malformed JSON).
- **Validation gate:** every candidate is re-validated with `validate_event` *after* fixes.
  Still-invalid records are reported with their error codes, are **not** produced, and make
  the command exit non-zero; valid records in the same run are still replayed.
- **Audit & idempotency:** the original DLQ message and `ops.dead_letters` row are never
  modified or deleted. Each successful delivery is recorded in `ops.dead_letter_replays`;
  dead letters with an existing replay are skipped unless `--include-replayed` is passed.
  Replayed messages carry `x-replay-dead-letter-id`, `x-replay-source-topic`,
  `x-replay-source-partition` and `x-replay-source-offset` headers, and reuse the original
  key (falling back to `order_id`). Replays into the idempotent sink are safe to repeat.
- **`--dry-run`:** prints the per-record plan (`would_replay` / `invalid` / skipped) without
  producing anything or writing to the replay ledger.

## Testing

```bash
make test                 # 47 fast unit tests (no Kafka/Postgres needed)
make test-integration     # starts kafka+postgres, runs the integration tests
make lint                 # Ruff
```

- **Unit tests:** 12 validator tests (envelope/item errors, rounding, timezones, malformed
  JSON), 7 generator tests (determinism, ID offsets via `start_index`, injected mutations,
  duplicates), 2 producer tests (dry-run summary, delivery failure), 8 consumer tests
  (insert/duplicate, DLQ headers + audit, DLQ failure, committed offsets, no commit on
  processing failure, idle timeout, empty message), and 18 replay tests (fix path parsing,
  JSON value coercion, validation before/after fixes, payload-file overrides, key fallback,
  dry-run, skip/include already-replayed, delivery failure handling, DLQ CLI parsing).
- **Integration tests (`tests/test_integration.py`):** start from a clean sink, produce a
  mixed batch to a real Kafka topic, consume it with `max_messages`, verify PostgreSQL
  rows/revenue reconciliation, validate DLQ headers, then replay **all** messages with a
  new consumer group and assert **0 new orders** and no duplicated line items. A second test
  produces only invalid events, inspects `ops.dead_letters`, fixes and replays one record
  (dry-run first), checks the replay ledger + skip behaviour, and verifies that the same
  consumer group picks up the replayed message and inserts exactly one order. The fixture
  resets the `core`/`ops` tables, so use it on a test/local database.

CI (GitHub Actions) runs Ruff, the unit suite, starts Kafka + PostgreSQL via Compose, runs
the integration test, and builds the application image on every push and pull request.

## Project structure

```text
.
├── src/fnb_streaming/
│   ├── config.py          # env-driven StreamConfig with localhost defaults
│   ├── models.py          # OrderEvent / OrderItem domain models (Decimal money)
│   ├── validation.py      # pure validator with stable error codes + totals
│   ├── generator.py       # deterministic POS generator + invalid/duplicate injection
│   ├── producer.py        # idempotent Kafka producer wrapper + delivery tracking
│   ├── kafka_admin.py     # idempotent topic creation / cleanup helpers
│   ├── schema.py          # PostgreSQL DDL (core + ops schemas)
│   ├── sink.py            # PostgresSink: idempotent upserts, DLQ audit, replay ledger, summary
│   ├── consumer.py        # validate -> DLQ/sink -> manual offset commit loop
│   ├── replay.py          # dead-letter fixes, replay validation and re-produce
│   └── cli.py             # `fnb-stream` init / produce / consume / summary / dlq
├── tests/                 # unit tests + integration test
├── docs/architecture.md   # event flow, schemas, validation, failure matrix
├── Dockerfile             # non-root python:3.12-slim image
├── docker-compose.yml     # Kafka KRaft, Postgres, app-init, consumer, producer
├── Makefile               # up / produce / summary / test / test-integration
└── .github/workflows/ci.yml
```

## Design decisions

- **At-least-once + idempotent sink = exactly-once effect:** offsets are committed manually
  after handling; orders are unique by `event_id` and `order_id`, so crash/redelivery or
  producer duplicates cannot create double orders.
- **Quarantine with diagnostics:** bad messages never block a partition; they get a DLQ
  message with error headers plus a database audit row for easy replay/analysis.
- **Commit only after DLQ delivery:** the DLQ producer is flushed synchronously before the
  offset is committed (invalid messages are rare, so the latency cost is acceptable).
- **Transactional sink writes:** order, items and `ops.event_log` are written in one
  PostgreSQL transaction; a failure rolls back and leaves the offset uncommitted.
- **Strict, pure validation:** no Kafka/DB imports in `validation.py`, all errors collected
  per message, `Decimal` money math with half-up rounding, NaN/Infinity JSON rejected.
- **KRaft single-node for local dev:** Kafka 3.9 without ZooKeeper, dual listeners
  (`kafka:29092` inside Compose, `localhost:9092` for host CLI/tests), no auto topic creation.
- **Deterministic demo:** seeded producer makes demos and tests reproducible; re-running the
  same seed is a built-in duplicate-delivery test.
- **Safe, auditable replay:** dead letters are never mutated or deleted; fixes are explicit,
  the consumer's validator gates every replay, replayed messages carry `x-replay-*` lineage
  headers, and the replay ledger makes already-replayed records skippable by default.

## Next steps

- Add Prometheus metrics / health endpoint and a retry topic with backoff for transient
  downstream failures.
- Add Schema Registry + Avro/Protobuf contract enforcement.
- Stream live aggregates with Kafka Streams / Flink or push curated orders to the
  `pyspark-fnb-analytics` lakehouse.

## License

[MIT](LICENSE)
