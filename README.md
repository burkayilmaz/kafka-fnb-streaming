# kafka-fnb-streaming

Event-driven F&B POS streaming pipeline built with Apache Kafka, Python and PostgreSQL:
a deterministic POS event producer, a validating consumer with dead-letter queue (DLQ),
and an idempotent PostgreSQL sink.

> 🚧 Project is under active development. Components are being added incrementally.

## Problem

A multi-venue F&B group emits a continuous stream of point-of-sale order events. The
analytics and finance teams need every completed order in a reliable database without
double-counting retries or losing malformed messages.

This project demonstrates a production-style streaming backbone:

- **Producer** emits synthetic POS `order.completed` events, including realistic
  duplicates, malformed JSON and invalid payloads.
- **Consumer** validates every message, sends bad messages to a DLQ with error headers,
  and writes valid orders/items to PostgreSQL inside a transaction.
- **Idempotent sink** uses primary keys / `ON CONFLICT` and manual offset commits after
  success → at-least-once delivery with exactly-once *effect*.

## Planned stack

| Layer | Tool |
|---|---|
| Broker | Apache Kafka (KRaft mode, Docker, 3 partitions for POS events) |
| Producer / Consumer | Python 3.12 + `confluent-kafka` |
| Sink | PostgreSQL 16 + `psycopg` 3 |
| Reliability | DLQ topic (`pos.order-events.dlq`), manual offset commit, idempotent upserts |
| Testing | pytest (unit + Kafka/Postgres integration), Ruff, GitHub Actions |

## Planned architecture

```
POS event generator ──▶ Kafka topic: pos.order-events (3 partitions)
                                  │
                                  ▼
                      Consumer group: fnb-pos-streaming
                        ├─ invalid / malformed ──▶ pos.order-events.dlq (+ error headers)
                        └─ valid ──▶ Postgres transaction:
                                       core.orders + core.order_items + ops.event_log
                                     then commit Kafka offset
```

## Roadmap

- [ ] Project scaffold, tooling and docs
- [ ] Event validation + domain models with money-safe calculations
- [ ] Deterministic POS event generator + producer with issue injection
- [ ] PostgreSQL sink with idempotent upserts and schema/views
- [ ] Consumer with DLQ routing, manual commits and graceful shutdown
- [ ] CLI + Dockerfile + Docker Compose (Kafka KRaft, Postgres, consumer, producer)
- [ ] Unit tests + Kafka/Postgres integration tests
- [ ] GitHub Actions CI + architecture docs

## License

[MIT](LICENSE)
