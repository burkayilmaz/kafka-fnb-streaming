from __future__ import annotations

import json
from datetime import UTC, datetime
from decimal import Decimal

import pytest

from fnb_streaming.validation import validate_event


def valid_payload() -> dict:
    return {
        "event_id": "evt-00000001",
        "event_type": "order.completed",
        "event_time": "2026-09-01T12:30:00Z",
        "venue_id": "V01",
        "order_id": "ORD-0000001",
        "customer_id": "CUST-0001",
        "channel": "Dine-in",
        "table_size": 2,
        "payment_method": "Card",
        "items": [
            {"item_id": "M01", "quantity": 2, "unit_price": 14.0, "discount_pct": 0.2},
            {"item_id": "M06", "quantity": 1, "unit_price": 6.5, "discount_pct": 0.0},
        ],
    }


@pytest.mark.parametrize("as_bytes", [False, True])
def test_valid_event_is_normalized_with_money_totals(as_bytes: bool) -> None:
    payload = valid_payload()
    raw = json.dumps(payload).encode() if as_bytes else payload

    event, errors = validate_event(raw)

    assert errors == []
    assert event is not None
    assert event.event_id == "evt-00000001"
    assert event.event_type == "order.completed"
    assert event.event_time == datetime(2026, 9, 1, 12, 30, tzinfo=UTC)
    assert event.venue_id == "V01"
    assert event.order_id == "ORD-0000001"
    assert event.customer_id == "CUST-0001"
    assert event.channel == "Dine-in"
    assert event.table_size == 2
    assert event.payment_method == "Card"

    first, second = event.items
    assert (first.line_no, first.item_id, first.quantity) == (1, "M01", 2)
    assert first.unit_price == Decimal("14.00")
    assert first.discount_pct == Decimal("0.2000")
    assert first.line_gross == Decimal("28.00")
    assert first.line_net == Decimal("22.40")
    assert (second.line_no, second.line_net) == (2, Decimal("6.50"))

    assert event.gross_revenue == Decimal("34.50")
    assert event.net_revenue == Decimal("28.90")
    assert event.discount_amount == Decimal("5.60")


def test_rounding_is_money_safe() -> None:
    payload = valid_payload()
    payload["items"] = [
        {"item_id": "M05", "quantity": 3, "unit_price": 9.99, "discount_pct": 0.15}
    ]

    event, errors = validate_event(payload)

    assert errors == []
    assert event is not None
    assert event.gross_revenue == Decimal("29.97")
    # 29.97 * 0.85 = 25.4745 -> half-up to 25.47
    assert event.net_revenue == Decimal("25.47")
    assert event.discount_amount == Decimal("4.50")


def test_timezone_offset_is_converted_to_utc() -> None:
    payload = valid_payload()
    payload["event_time"] = "2026-09-01T15:30:00+03:00"

    event, errors = validate_event(payload)

    assert errors == []
    assert event is not None
    assert event.event_time == datetime(2026, 9, 1, 12, 30, tzinfo=UTC)


def test_guest_order_without_customer_is_valid() -> None:
    payload = valid_payload()
    payload["customer_id"] = None
    event, errors = validate_event(payload)
    assert errors == [] and event is not None and event.customer_id is None

    payload["customer_id"] = ""
    event, errors = validate_event(payload)
    assert errors == [] and event is not None and event.customer_id is None


def test_malformed_json_and_non_object_payloads() -> None:
    assert validate_event(b'{"event_id": "broken"') == (None, ["invalid_json"])
    assert validate_event(b"\xff\xfe") == (None, ["invalid_json"])
    assert validate_event('{"event_id": "x", "bad": NaN}') == (None, ["invalid_json"])
    assert validate_event("null") == (None, ["invalid_payload"])
    assert validate_event("[]") == (None, ["invalid_payload"])
    assert validate_event(123) == (None, ["invalid_payload"])


def test_envelope_errors_are_collected_together() -> None:
    payload = {
        "event_type": "order.refunded",
        "event_time": "not-a-timestamp",
        "venue_id": "V99",
        "customer_id": "BAD-ID",
        "channel": "Carrier Pigeon",
        "table_size": 0,
        "payment_method": "Crypto",
        "items": [],
    }

    event, errors = validate_event(payload)

    assert event is None
    assert set(errors) == {
        "missing_event_id",
        "invalid_event_type",
        "invalid_event_time",
        "unknown_venue",
        "missing_order_id",
        "invalid_customer_id",
        "invalid_channel",
        "invalid_payment_method",
        "invalid_table_size",
        "empty_items",
    }


def test_naive_timestamp_is_rejected() -> None:
    payload = valid_payload()
    payload["event_time"] = "2026-09-01T12:30:00"
    event, errors = validate_event(payload)
    assert event is None
    assert errors == ["invalid_event_time"]


def test_missing_order_and_blank_event_id() -> None:
    payload = valid_payload()
    payload["event_id"] = "   "
    payload["order_id"] = ""
    event, errors = validate_event(payload)
    assert event is None
    assert errors == ["missing_event_id", "missing_order_id"]


def test_item_level_errors_are_reported_with_indexes() -> None:
    payload = valid_payload()
    payload["items"] = [
        {"item_id": "ITEM-999", "quantity": 1, "unit_price": 10.0, "discount_pct": 0.0},
        {"item_id": "M01", "quantity": 0, "unit_price": 10.0, "discount_pct": 0.0},
        {"item_id": "M01", "quantity": True, "unit_price": 10.0, "discount_pct": 0.0},
        {"item_id": "M01", "quantity": 1, "unit_price": -1.0, "discount_pct": 0.0},
        {"item_id": "M01", "quantity": 1, "unit_price": 10.0, "discount_pct": 1.5},
        "not-an-object",
    ]

    event, errors = validate_event(payload)

    assert event is None
    assert errors == [
        "items[0].invalid_item_id",
        "items[1].invalid_quantity",
        "items[2].invalid_quantity",
        "items[3].invalid_unit_price",
        "items[4].invalid_discount_pct",
        "items[5].invalid_item",
    ]


def test_too_many_items_is_rejected() -> None:
    payload = valid_payload()
    payload["items"] = [
        {"item_id": "M01", "quantity": 1, "unit_price": 10.0, "discount_pct": 0.0}
    ] * 51
    event, errors = validate_event(payload)
    assert event is None
    assert "too_many_items" in errors


def test_items_must_be_a_list() -> None:
    payload = valid_payload()
    payload["items"] = "M01"
    event, errors = validate_event(payload)
    assert event is None
    assert errors == ["invalid_items"]
