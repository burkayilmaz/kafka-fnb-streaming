from __future__ import annotations

import os
import time
import uuid
from dataclasses import replace
from decimal import Decimal

import psycopg
import pytest
from confluent_kafka import Consumer

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        os.getenv("RUN_INTEGRATION") != "1",
        reason="Set RUN_INTEGRATION=1 with Kafka + Postgres running (see Makefile)",
    ),
]

from fnb_streaming.config import StreamConfig  # noqa: E402
from fnb_streaming.consumer import PosConsumer  # noqa: E402
from fnb_streaming.generator import generate_batch, summarize_batch  # noqa: E402
from fnb_streaming.kafka_admin import delete_topics, ensure_topics  # noqa: E402
from fnb_streaming.producer import PosProducer  # noqa: E402
from fnb_streaming.replay import DlqReplayer, parse_fix  # noqa: E402
from fnb_streaming.sink import PostgresSink  # noqa: E402
from fnb_streaming.validation import validate_event  # noqa: E402


@pytest.fixture
def integration_config():
    suffix = uuid.uuid4().hex[:8]
    config = StreamConfig(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        topic=f"it-pos-orders-{suffix}",
        dlq_topic=f"it-pos-orders-{suffix}.dlq",
        group_id=f"it-pos-group-{suffix}",
        postgres_dsn=os.getenv(
            "POSTGRES_DSN", "postgresql://fnb:fnb@localhost:5432/fnb_streaming"
        ),
        poll_timeout_seconds=0.5,
        batch_size=50,
    )
    sink = PostgresSink(config.postgres_dsn)
    sink.ensure_schema()
    sink.close()
    with psycopg.connect(config.postgres_dsn, autocommit=True) as conn:
        conn.execute(
            "TRUNCATE TABLE core.order_items, core.orders, ops.event_log, "
            "ops.dead_letter_replays, ops.dead_letters RESTART IDENTITY"
        )
    ensure_topics(
        config.bootstrap_servers, {config.topic: 3, config.dlq_topic: 1}
    )
    try:
        yield config
    finally:
        delete_topics(config.bootstrap_servers, [config.topic, config.dlq_topic])


def _collect_dlq(
    config: StreamConfig, expected_count: int, timeout_seconds: float = 20.0
) -> list[tuple[bytes | None, bytes | None, dict[str, bytes]]]:
    consumer = Consumer(
        {
            "bootstrap.servers": config.bootstrap_servers,
            "group.id": f"{config.group_id}-dlq-reader-{uuid.uuid4().hex[:6]}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([config.dlq_topic])
    collected: list[tuple[bytes | None, bytes | None, dict[str, bytes]]] = []
    deadline = time.monotonic() + timeout_seconds
    try:
        while len(collected) < expected_count and time.monotonic() < deadline:
            message = consumer.poll(1.0)
            if message is None:
                continue
            assert message.error() is None
            headers = dict(message.headers() or [])
            collected.append((message.key(), message.value(), headers))
    finally:
        consumer.close()
    return collected


def test_end_to_end_streaming_with_dlq_and_idempotent_redelivery(
    integration_config: StreamConfig,
) -> None:
    config = integration_config
    messages = generate_batch(
        80,
        seed=21,
        duplicate_rate=0.10,
        invalid_rate=0.10,
        malformed_rate=0.03,
    )
    counts = summarize_batch(messages)
    expected_dead_letters = counts["invalid"] + counts["malformed"]
    assert counts["valid"] > 0
    assert counts["duplicate"] > 0
    assert expected_dead_letters > 0

    producer = PosProducer(config.bootstrap_servers, config.topic)
    try:
        produce_summary = producer.send_batch(messages)
    finally:
        producer.close()
    assert produce_summary["delivered"] == len(messages)
    assert produce_summary["total"] == len(messages)

    # --- first consumer run -----------------------------------------------------------
    with PosConsumer(config) as consumer:
        stats = consumer.run(max_messages=len(messages), idle_timeout_seconds=30.0)

    assert stats.consumed == len(messages)
    assert stats.inserted == counts["valid"]
    assert stats.duplicates == counts["duplicate"]
    assert stats.dead_lettered == expected_dead_letters

    sink = PostgresSink(config.postgres_dsn)
    try:
        summary = sink.summary()
    finally:
        sink.close()

    assert summary["orders_count"] == counts["valid"]
    assert summary["event_log_inserted"] == counts["valid"]
    assert summary["event_log_duplicate"] == counts["duplicate"]
    assert summary["dead_letters_count"] == expected_dead_letters

    # validate events independently for revenue/item reconciliation
    events = {}
    expected_items = 0
    expected_net = Decimal("0.00")
    for message in messages:
        if message.kind != "valid":
            continue
        event, errors = validate_event(message.value)
        assert errors == [] and event is not None
        events[event.order_id] = event
        expected_items += len(event.items)
        expected_net += event.net_revenue

    assert summary["order_items_count"] == expected_items
    assert abs(Decimal(str(summary["net_revenue"])) - expected_net) < Decimal("0.01")

    with psycopg.connect(config.postgres_dsn) as conn:
        order_rows = conn.execute(
            """
            SELECT order_id, event_id, venue_id, customer_id, channel, table_size,
                   payment_method, order_ts, gross_revenue, discount_amount, net_revenue
            FROM core.orders
            """
        ).fetchall()
        item_rows = conn.execute(
            """
            SELECT order_id, line_no, item_id, quantity, unit_price, discount_pct,
                   line_gross, line_net
            FROM core.order_items
            ORDER BY order_id, line_no
            """
        ).fetchall()
        outcome_counts = dict(
            conn.execute(
                "SELECT outcome, count(*) FROM ops.event_log GROUP BY outcome"
            ).fetchall()
        )
        dead_letter_rows = conn.execute(
            "SELECT errors FROM ops.dead_letters"
        ).fetchall()

    assert len(order_rows) == counts["valid"]
    assert outcome_counts == {"inserted": counts["valid"], "duplicate": counts["duplicate"]}
    assert len(dead_letter_rows) == expected_dead_letters
    assert all(row[0] for row in dead_letter_rows)

    items_by_order: dict[str, list] = {}
    for row in item_rows:
        items_by_order.setdefault(row[0], []).append(row)
    assert len(item_rows) == expected_items

    for row in order_rows:
        (
            order_id,
            event_id,
            venue_id,
            customer_id,
            channel,
            table_size,
            payment,
            ts,
            gross,
            discount,
            net,
        ) = row
        event = events[order_id]
        assert event_id == event.event_id
        assert venue_id == event.venue_id
        assert customer_id == event.customer_id
        assert channel == event.channel
        assert table_size == event.table_size
        assert payment == event.payment_method
        assert ts == event.event_time
        assert gross == event.gross_revenue
        assert discount == event.discount_amount
        assert net == event.net_revenue
        assert len(items_by_order[order_id]) == len(event.items)
        for db_item, event_item in zip(items_by_order[order_id], event.items, strict=True):
            assert db_item[1:] == (
                event_item.line_no,
                event_item.item_id,
                event_item.quantity,
                event_item.unit_price,
                event_item.discount_pct,
                event_item.line_gross,
                event_item.line_net,
            )

    # --- DLQ topic assertions ---------------------------------------------------------
    dlq_messages = _collect_dlq(config, expected_dead_letters)
    assert len(dlq_messages) == expected_dead_letters
    reasons = set()
    for _key, _value, headers in dlq_messages:
        assert headers["x-source-topic"].decode() == config.topic
        assert headers["x-source-partition"].decode().isdigit()
        assert headers["x-source-offset"].decode().isdigit()
        reason = headers["x-error-reason"].decode()
        assert reason
        reasons.add(reason)
    assert "invalid_json" in reasons
    assert "unknown_venue" in reasons

    # --- full redelivery with a new consumer group must not duplicate data ------------
    redelivery_config = replace(
        config, group_id=f"it-pos-group-redelivery-{uuid.uuid4().hex[:6]}"
    )
    with PosConsumer(redelivery_config) as consumer:
        redelivery_stats = consumer.run(
            max_messages=len(messages), idle_timeout_seconds=30.0
        )

    assert redelivery_stats.consumed == len(messages)
    assert redelivery_stats.inserted == 0
    # Every valid delivery (original + injected duplicate) is now already in the sink.
    assert redelivery_stats.duplicates == counts["valid"] + counts["duplicate"]
    assert redelivery_stats.dead_lettered == expected_dead_letters

    sink = PostgresSink(config.postgres_dsn)
    try:
        summary_after = sink.summary()
    finally:
        sink.close()

    assert summary_after["orders_count"] == counts["valid"]
    assert summary_after["order_items_count"] == expected_items
    assert summary_after["event_log_inserted"] == counts["valid"]
    assert (
        summary_after["event_log_duplicate"]
        == counts["valid"] + 2 * counts["duplicate"]
    )
    # Same source topic/partition/offset -> dead-letter audit rows are idempotent too.
    assert summary_after["dead_letters_count"] == expected_dead_letters


def test_dlq_inspect_fix_and_replay_to_main_topic(integration_config: StreamConfig) -> None:
    config = integration_config
    messages = generate_batch(
        9, seed=7, duplicate_rate=0, invalid_rate=1.0, malformed_rate=0
    )
    counts = summarize_batch(messages)
    assert counts["invalid"] == 9

    producer = PosProducer(config.bootstrap_servers, config.topic)
    try:
        producer.send_batch(messages)
    finally:
        producer.close()

    with PosConsumer(config) as consumer:
        stats = consumer.run(max_messages=9, idle_timeout_seconds=30.0)
    assert stats.dead_lettered == 9
    assert stats.inserted == 0

    sink = PostgresSink(config.postgres_dsn)
    try:
        dead_letters = sink.list_dead_letters(limit=None)
        assert len(dead_letters) == 9
        assert all(record["replay_count"] == 0 for record in dead_letters)
        venue_letter = next(
            record for record in dead_letters if record["errors"] == ["unknown_venue"]
        )
        assert sink.list_dead_letters(limit=None, error="unknown_venue") == [venue_letter]

        fixes = [parse_fix("venue_id=V01")]
        with DlqReplayer(config) as replayer:
            dry_summary = replayer.replay_dead_letters(
                [venue_letter], fixes=fixes, dry_run=True
            )
        assert dry_summary["planned"] == 1
        assert dry_summary["replayed"] == 0
        assert dry_summary["results"][0]["status"] == "would_replay"

        with DlqReplayer(config) as replayer:
            replay_summary = replayer.replay_dead_letters([venue_letter], fixes=fixes)
        assert replay_summary["replayed"] == 1
        assert replay_summary["invalid"] == 0
        result = replay_summary["results"][0]
        assert result["status"] == "replayed"
        assert result["order_id"] == venue_letter["key"]

        updated = sink.get_dead_letter(venue_letter["id"])
        assert updated is not None
        assert updated["replay_count"] == 1
        assert updated["last_replayed_at"] is not None
        unreplayed = sink.list_dead_letters(limit=None, include_replayed=False)
        assert len(unreplayed) == 8
        assert venue_letter["id"] not in {record["id"] for record in unreplayed}

        with DlqReplayer(config) as replayer:
            duplicate_summary = replayer.replay_dead_letters([updated], fixes=fixes)
        assert duplicate_summary["skipped"] == 1
        assert duplicate_summary["replayed"] == 0
    finally:
        sink.close()

    # The running consumer group resumes from its committed offsets and handles the replay.
    with PosConsumer(config) as consumer:
        replay_stats = consumer.run(max_messages=1, idle_timeout_seconds=30.0)
    assert replay_stats.consumed == 1
    assert replay_stats.inserted == 1
    assert replay_stats.dead_lettered == 0

    sink = PostgresSink(config.postgres_dsn)
    try:
        summary_after = sink.summary()
    finally:
        sink.close()

    assert summary_after["orders_count"] == 1
    assert summary_after["dead_letters_count"] == 9
    with psycopg.connect(config.postgres_dsn) as conn:
        order_row = conn.execute(
            "SELECT event_id, order_id, venue_id FROM core.orders"
        ).fetchone()
        replay_rows = conn.execute(
            "SELECT dead_letter_id, event_id, order_id FROM ops.dead_letter_replays"
        ).fetchall()
    assert order_row == (result["event_id"], result["order_id"], "V01")
    assert replay_rows == [
        (venue_letter["id"], result["event_id"], result["order_id"])
    ]
