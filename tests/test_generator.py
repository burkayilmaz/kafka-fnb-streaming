from __future__ import annotations

import json
import random
from datetime import UTC, datetime

import pytest

from fnb_streaming.generator import (
    INVALID_MUTATIONS,
    generate_batch,
    generate_valid_event,
    summarize_batch,
)
from fnb_streaming.validation import validate_event


def test_generate_batch_is_deterministic() -> None:
    kwargs = {
        "seed": 42,
        "duplicate_rate": 0.1,
        "invalid_rate": 0.1,
        "malformed_rate": 0.05,
    }
    first = generate_batch(120, **kwargs)
    second = generate_batch(120, **kwargs)
    third = generate_batch(
        120, seed=43, duplicate_rate=0.1, invalid_rate=0.1, malformed_rate=0.05
    )

    def signature(messages):  # noqa: ANN001, ANN202
        return [(m.key, m.value, m.kind, m.event_id, m.detail) for m in messages]

    assert signature(first) == signature(second)
    assert signature(first) != signature(third)


def test_start_index_offsets_event_and_order_ids() -> None:
    first = generate_batch(
        20, seed=42, duplicate_rate=0.0, invalid_rate=0.0, malformed_rate=0.0
    )
    second = generate_batch(
        20,
        seed=43,
        start_index=21,
        duplicate_rate=0.0,
        invalid_rate=0.0,
        malformed_rate=0.0,
    )

    first_ids = {message.event_id for message in first}
    second_ids = {message.event_id for message in second}
    assert first_ids == {f"evt-{index:08d}" for index in range(1, 21)}
    assert second_ids == {f"evt-{index:08d}" for index in range(21, 41)}
    assert first_ids.isdisjoint(second_ids)

    first_orders = {json.loads(message.value)["order_id"] for message in first}
    second_orders = {json.loads(message.value)["order_id"] for message in second}
    assert first_orders.isdisjoint(second_orders)
    assert "ORD-0000021" in second_orders


def test_valid_messages_pass_validation_and_duplicates_match_originals() -> None:
    messages = generate_batch(
        200, seed=7, duplicate_rate=0.1, invalid_rate=0.08, malformed_rate=0.02
    )
    counts = summarize_batch(messages)

    assert counts["valid"] + counts["invalid"] + counts["malformed"] == 200
    assert counts["total"] == len(messages)
    assert counts["duplicate"] == round(counts["valid"] * 0.1)

    valid = [m for m in messages if m.kind == "valid"]
    duplicates = [m for m in messages if m.kind == "duplicate"]
    valid_by_event = {m.event_id: m for m in valid}

    for message in valid:
        event, errors = validate_event(message.value)
        assert errors == []
        assert event is not None
        assert event.event_id == message.event_id
        assert message.key == event.order_id.encode()

    assert len(duplicates) == counts["duplicate"]
    for duplicate in duplicates:
        original = valid_by_event[duplicate.event_id]
        assert duplicate.key == original.key
        assert duplicate.value == original.value
        assert duplicate.detail == "duplicate_delivery"
        event, errors = validate_event(duplicate.value)
        assert errors == [] and event is not None and event.event_id == original.event_id


def test_invalid_and_malformed_messages_fail_validation() -> None:
    messages = generate_batch(
        400, seed=11, duplicate_rate=0.0, invalid_rate=0.12, malformed_rate=0.03
    )
    invalid = [m for m in messages if m.kind == "invalid"]
    malformed = [m for m in messages if m.kind == "malformed"]

    assert {m.detail for m in invalid} == set(INVALID_MUTATIONS)
    assert len(malformed) > 0

    for message in invalid:
        event, errors = validate_event(message.value)
        assert event is None
        assert errors

    for message in malformed:
        event, errors = validate_event(message.value)
        assert event is None
        assert errors == ["invalid_json"]

    by_detail = {m.detail: m for m in invalid}
    assert validate_event(by_detail["missing_order_id"].value)[1] == ["missing_order_id"]
    assert validate_event(by_detail["invalid_event_type"].value)[1] == ["invalid_event_type"]
    assert validate_event(by_detail["invalid_event_time"].value)[1] == ["invalid_event_time"]
    assert validate_event(by_detail["unknown_venue"].value)[1] == ["unknown_venue"]
    assert validate_event(by_detail["invalid_channel"].value)[1] == ["invalid_channel"]
    assert validate_event(by_detail["empty_items"].value)[1] == ["empty_items"]
    assert validate_event(by_detail["negative_quantity"].value)[1] == [
        "items[0].invalid_quantity"
    ]
    assert validate_event(by_detail["invalid_discount"].value)[1] == [
        "items[0].invalid_discount_pct"
    ]
    assert validate_event(by_detail["unknown_item"].value)[1] == ["items[0].invalid_item_id"]


def test_zero_rates_produce_only_valid_messages() -> None:
    messages = generate_batch(
        25, seed=1, duplicate_rate=0.0, invalid_rate=0.0, malformed_rate=0.0
    )
    assert len(messages) == 25
    assert {m.kind for m in messages} == {"valid"}


def test_generate_valid_event_shape() -> None:
    rng = random.Random(3)
    payload = generate_valid_event(42, rng, datetime(2026, 9, 1, tzinfo=UTC))

    assert payload["event_id"] == "evt-00000042"
    assert payload["order_id"] == "ORD-0000042"
    assert payload["event_type"] == "order.completed"
    assert payload["event_time"].startswith("2026-")
    assert payload["event_time"].endswith("Z")
    assert payload["venue_id"] in {"V01", "V02", "V03"}
    assert payload["channel"] in {"Dine-in", "Takeaway", "Delivery"}
    assert payload["items"]

    event, errors = validate_event(payload)
    assert errors == []
    assert event is not None
    assert event.order_id == "ORD-0000042"
    assert event.gross_revenue >= event.net_revenue >= 0


def test_generator_validates_arguments() -> None:
    with pytest.raises(ValueError, match="n_events"):
        generate_batch(0)
    with pytest.raises(ValueError, match="start_index"):
        generate_batch(10, start_index=0)
    with pytest.raises(ValueError, match="duplicate_rate"):
        generate_batch(10, duplicate_rate=-0.1)
    with pytest.raises(ValueError, match="invalid_rate"):
        generate_batch(10, invalid_rate=1.2)
    with pytest.raises(ValueError, match="invalid_rate \\+ malformed_rate"):
        generate_batch(10, invalid_rate=0.7, malformed_rate=0.5)
    with pytest.raises(ValueError, match="order_index"):
        generate_valid_event(0, random.Random(1))
    with pytest.raises(ValueError, match="timezone-aware"):
        generate_valid_event(1, random.Random(1), datetime(2026, 9, 1))
