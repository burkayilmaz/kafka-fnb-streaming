# Architecture & Design Notes

## End-to-end flow

```text
producer.py
  └─ generate_batch(n, seed, duplicate_rate, invalid_rate, malformed_rate)
        │  raw POS order.completed JSON, invalid payloads, malformed JSON, duplicates
        ▼
Kafka topic: pos.order-events (3 partitions, key = order_id)
        │
        ▼
consumer.py (group: fnb-pos-streaming)
  ├─ validate_event(value)  ── pure, Decimal money, all errors collected
  │     ├─ errors → DLQ topic pos.order-events.dlq
  │     │            headers: x-error-reason, x-source-topic,
  │     │                     x-source-partition, x-source-offset
  │     │            + ops.dead_letters audit row
  │     └─ valid  → PostgresSink.insert_order(event) in one transaction:
  │                    core.orders (ON CONFLICT DO NOTHING)
  │                    core.order_items (only when order was inserted)
  │                    ops.event_log (inserted | duplicate)
  └─ commit offset only after the message was handled successfully
```

## Dead-letter replay flow

```text
ops.dead_letters (PostgreSQL audit: id, source offsets, key, payload, errors)
        │  fnb-stream dlq list / show
        ▼
replay.py (fnb-stream dlq replay)
  ├─ selection: --id (repeatable) | --all | --error CODE
  ├─ skip records with an existing replay unless --include-replayed
  ├─ fixes: --fix PATH=VALUE (JSON-parsed values, nested keys, list indexes)
  │         or --payload-file FILE (single record, e.g. malformed JSON)
  ├─ validate_event(fixed payload) ── still invalid → reported, not produced, exit 1
  └─ valid → produce pos.order-events with the original key (or order_id fallback)
             + headers: x-replay-dead-letter-id, x-replay-source-topic,
                        x-replay-source-partition, x-replay-source-offset
             + insert ops.dead_letter_replays audit row after broker ack
        │
        ▼
consumer group picks up the replay on its next poll → normal validate → sink path
```

- Replays are validated with the same pure validator as the consumer; nothing that would
  immediately dead-letter again is produced.
- `--dry-run` runs selection, fixes and validation and returns per-record statuses
  (`would_replay`, `invalid`, `skipped_already_replayed`) without touching Kafka or
  `ops.dead_letter_replays`.
- The original DLQ message and `ops.dead_letters` row are immutable; replay history lives in
  `ops.dead_letter_replays` (`dead_letter_id`, `event_id`, `order_id`, `replayed_payload`,
  `replayed_at`).
- Delivery is acknowledged per record before its replay ledger row is written. If a delivery
  fails, the command returns non-zero and that record is not recorded; replaying again is
  safe because the sink is idempotent by `event_id` / `order_id`.

## Topics and Kafka settings

| Topic | Partitions | Retention | Purpose |
|---|---:|---:|---|
| `pos.order-events` | 3 | 30 days | Incoming POS order events |
| `pos.order-events.dlq` | 1 | 7 days | Invalid / malformed messages with error headers |

- `app-init` creates topics idempotently with `AdminClient`; broker auto-create is disabled.
- Producer: `enable.idempotence=true`, `acks=all`, `linger.ms=5`, `message.timeout.ms=15000`.
- Consumer: `auto.offset.reset=earliest`, `enable.auto.commit=false`,
  `enable.auto.offset.store=false`, manual `commit(message=..., asynchronous=False)`.
- Local Compose uses KRaft single-node (broker + controller in one container):
  - internal listener `kafka:29092`, host listener `localhost:9092`
  - replication factor 1 for internal topics, single-node quorum voter
- DLQ producer uses idempotence and is flushed after each invalid message before offset
  commit; if DLQ delivery fails, the offset is not committed and the message is retried.

## Validation rules

`validate_event(raw)` accepts `bytes`, `str` or `dict` and returns
`(OrderEvent, [])` or `(None, errors)`.

| Area | Rule | Error code |
|---|---|---|
| JSON | valid UTF-8 JSON object, no NaN/Infinity | `invalid_json` / `invalid_payload` |
| Envelope | `event_id` non-empty, ≤ 64 chars, no whitespace | `missing_event_id` / `invalid_event_id` |
| Type | `event_type == "order.completed"` | `invalid_event_type` |
| Time | ISO-8601 with timezone (Z or offset), converted to UTC | `invalid_event_time` |
| Venue | one of `V01`, `V02`, `V03` | `unknown_venue` |
| Order | `order_id` non-empty, ≤ 64 chars, no whitespace | `missing_order_id` / `invalid_order_id` |
| Customer | `null`, empty or `CUST-####` | `invalid_customer_id` |
| Channel | `Dine-in`, `Takeaway`, `Delivery` (trimmed) | `invalid_channel` |
| Payment | `Card`, `Cash`, `Online` (trimmed) | `invalid_payment_method` |
| Table | integer 1..20 (booleans rejected) | `invalid_table_size` |
| Items | list, 1..50 entries | `invalid_items` / `empty_items` / `too_many_items` |
| Item fields | `M##`, integer qty 1..100, price 0..10000, discount 0..1 | `items[i].invalid_*` |

Money calculations:

```text
unit_price  = round_half_up(input, 2)
discount    = round_half_up(input, 4)
line_gross  = unit_price * quantity
line_net    = line_gross * (1 - discount) rounded half-up to cents
order.gross_revenue     = sum(line_gross)
order.net_revenue       = sum(line_net)
order.discount_amount   = gross_revenue - net_revenue
```

Producer-supplied totals are ignored; totals are recomputed by the consumer.

## PostgreSQL schema

DDL lives in `src/fnb_streaming/schema.py` and is applied idempotently by
`fnb-stream init` / `fnb-stream init-db` / `PostgresSink.ensure_schema()`.

### `core.orders`

| Column | Type | Notes |
|---|---|---|
| `event_id` | TEXT PK | Idempotency key from the event envelope |
| `order_id` | TEXT UNIQUE NOT NULL | Business key of the POS order |
| `venue_id` | TEXT NOT NULL | `V01` / `V02` / `V03` |
| `customer_id` | TEXT NULL | Loyalty customer or guest |
| `channel` | TEXT NOT NULL | Dine-in / Takeaway / Delivery |
| `table_size` | INTEGER CHECK > 0 | Party size |
| `payment_method` | TEXT NOT NULL | Card / Cash / Online |
| `order_ts` | TIMESTAMPTZ NOT NULL | Event time in UTC |
| `gross_revenue` | NUMERIC(12,2) | Before discounts |
| `discount_amount` | NUMERIC(12,2) | Discount value |
| `net_revenue` | NUMERIC(12,2) | After discounts |
| `ingested_at` | TIMESTAMPTZ DEFAULT now() | Sink insert timestamp |

### `core.order_items`

Primary key `(order_id, line_no)`, FK to `core.orders(order_id) ON DELETE CASCADE`.
Stores `item_id`, `quantity`, `unit_price`, `discount_pct`, `line_gross`, `line_net`.

### `ops.event_log`

Append-only audit of handled valid deliveries: `event_id`, `order_id`,
`outcome ∈ {inserted, duplicate}`, `received_at`. On a duplicate `event_id` **or**
`order_id`, the order insert returns no row (`ON CONFLICT DO NOTHING`), items are skipped,
and a `duplicate` audit row is written in the same transaction.

### `ops.dead_letters`

Audit of DLQ messages: source `topic`, `partition`, `offset`, key, raw payload, `errors
TEXT[]`, created timestamp. `UNIQUE (topic, partition, "offset")` with
`ON CONFLICT DO NOTHING` makes audit writes idempotent when a message is redelivered
(e.g., after a consumer group replay or crash before commit). Rows are never updated or
deleted by replay.

### `ops.dead_letter_replays`

Audit ledger of delivered replays: `dead_letter_id` (FK to `ops.dead_letters(id) ON DELETE
CASCADE`), `event_id`, `order_id`, `replayed_payload` (the fixed JSON sent back to the main
topic) and `replayed_at`. A dead letter is treated as already replayed when it has at least
one ledger row; `dlq replay` skips such records unless `--include-replayed` is passed.

### `core.venue_revenue_summary` (view)

`venue_id`, `orders_count`, `net_revenue`, `discount_amount`, `avg_ticket` aggregated from
`core.orders`.

## Delivery semantics & failure matrix

Delivery is **at-least-once** at the Kafka level; the sink makes processing **effectively
once** via idempotency keys.

| Scenario | Behaviour |
|---|---|
| Producer sends duplicate event | First delivery inserts order + items; later deliveries record `duplicate` in `ops.event_log`, no new order |
| Same `order_id` with different `event_id` | `orders.order_id` UNIQUE conflict → treated as duplicate (no items inserted) |
| Invalid payload / malformed JSON | DLQ message with error headers + `ops.dead_letters` audit row; offset committed after success |
| DLQ publish fails | `DlqPublishError`; no audit row; offset **not** committed → redelivery later |
| PostgreSQL failure during insert | Transaction rolls back; offset **not** committed; consumer loop exits with error; container restarts and re-reads from last committed offset |
| Crash after DB commit before offset commit | Message redelivered after restart; sink detects duplicate → no double-count |
| Consumer SIGTERM/SIGINT | Signal handler sets stop event; finishes current message, commits, closes consumer/producer/sink |
| Old consumer group replays whole topic | All valid deliveries become duplicates; DLQ audit rows unchanged thanks to source-offset uniqueness |
| Replay after fixes is still invalid | Record reported as `invalid` with validator error codes; nothing produced; CLI exits non-zero |
| Replay delivery fails | `ReplayError`; no `ops.dead_letter_replays` row for that record; re-running the replay is safe (idempotent sink) |
| Same dead letter replayed again | Skipped by default (`replay_count > 0`); `--include-replayed` re-produces it and the sink records a duplicate |
| Malformed JSON dead letter | Cannot be patched with `--fix`; supply corrected JSON via `--payload-file` for a single record |

## Graceful shutdown

The CLI registers `SIGINT`/`SIGTERM` handlers that stop the poll loop after the current
message. Commits happen per message, so shutdown never leaves a processed-but-uncommitted
message silently skipped (it will be reprocessed and deduplicated if necessary).

## Local configuration notes

- Compose maps Kafka `9092` and Postgres `5432` to the host so host CLI/tests use default
  env values. Inside Compose, apps use `kafka:29092` and `postgres:5432`.
- `app-init` waits for both services to be healthy (`depends_on` healthchecks), applies the
  schema and creates topics before `consumer`/`producer` start.
- The integration test truncates `core.order_items`, `core.orders`, `ops.event_log`,
  `ops.dead_letter_replays` and `ops.dead_letters` and uses unique topic/group names per
  test, then deletes the topics.
- The integration test is skipped unless `RUN_INTEGRATION=1` (prevents accidental DB
  truncation when running plain `pytest`).

## Testing strategy

| Test file | Focus |
|---|---|
| `test_validation.py` | valid normalization, Decimal rounding, timezone conversion, malformed JSON, envelope & item error collection |
| `test_generator.py` | seed determinism, duplicate payload equality, all invalid mutations fail validation, argument validation |
| `test_producer.py` | dry-run counts, delivery failure → `ProducerError` |
| `test_consumer.py` | insert/duplicate, DLQ headers + source metadata + audit, DLQ failure, commit ordering, no commit on failed insert, idle timeout, empty value |
| `test_replay.py` | fix path parsing, JSON coercion, nested fixes, validation before/after fixes, payload-file override, key fallback, dry-run, skip/include replayed, delivery failure handling, DLQ CLI parsing |
| `test_integration.py` | real Kafka + Postgres: produce → consume → DB reconciliation → DLQ headers → full replay idempotency; DLQ inspect → fix → replay → consumer pickup + replay ledger |
