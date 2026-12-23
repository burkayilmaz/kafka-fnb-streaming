"""Validation and normalization of raw POS order event messages.

The validator is pure (no Kafka/DB dependencies) so it can be unit-tested and reused by
any consumer. It collects all errors for a message instead of failing fast, which makes
dead-letter diagnostics much more useful.
"""

from __future__ import annotations

import json
import math
import re
from datetime import UTC, datetime
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from typing import Any

from fnb_streaming.models import OrderEvent, OrderItem

VALID_EVENT_TYPE = "order.completed"
KNOWN_VENUES = frozenset({"V01", "V02", "V03"})
VALID_CHANNELS = frozenset({"Dine-in", "Takeaway", "Delivery"})
VALID_PAYMENT_METHODS = frozenset({"Card", "Cash", "Online"})
ITEM_ID_PATTERN = re.compile(r"^M\d{2}$")
CUSTOMER_ID_PATTERN = re.compile(r"^CUST-\d{4}$")

MAX_ITEMS = 50
MAX_TABLE_SIZE = 20
MAX_QUANTITY = 100
MAX_UNIT_PRICE = Decimal("10000")
CENT = Decimal("0.01")
DISCOUNT_QUANT = Decimal("0.0001")


class _JsonConstantError(ValueError):
    pass


_PARSE_ERROR = object()


def _reject_json_constant(value: str) -> None:
    raise _JsonConstantError(f"Invalid JSON constant: {value}")


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_number(value: Any) -> bool:
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(float(value))
    )


def _to_decimal(value: Any) -> Decimal | None:
    if not _is_number(value):
        return None
    try:
        number = Decimal(str(value))
    except InvalidOperation:  # pragma: no cover - defensive
        return None
    if not number.is_finite():
        return None
    return number


def _non_empty_str(value: Any) -> str | None:
    if not isinstance(value, str):
        return None
    stripped = value.strip()
    return stripped or None


def _parse_event_time(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return None
    return parsed.astimezone(UTC)


def validate_event(raw: bytes | str | dict[str, Any]) -> tuple[OrderEvent | None, list[str]]:
    """Validate and normalize one raw message.

    Returns ``(OrderEvent, [])`` on success or ``(None, errors)`` on failure.
    """
    if isinstance(raw, (bytes, bytearray)):
        try:
            text = raw.decode("utf-8")
        except UnicodeDecodeError:
            return None, ["invalid_json"]
        payload = _loads(text)
    elif isinstance(raw, str):
        payload = _loads(raw)
    elif isinstance(raw, dict):
        payload = raw
    else:
        return None, ["invalid_payload"]

    if payload is _PARSE_ERROR:
        return None, ["invalid_json"]
    if not isinstance(payload, dict):
        return None, ["invalid_payload"]

    errors: list[str] = []

    event_id = _non_empty_str(payload.get("event_id"))
    if event_id is None:
        errors.append("missing_event_id")
    elif len(event_id) > 64 or any(ch.isspace() for ch in event_id):
        errors.append("invalid_event_id")

    event_type = payload.get("event_type")
    if event_type != VALID_EVENT_TYPE:
        errors.append("invalid_event_type")

    event_time = _parse_event_time(payload.get("event_time"))
    if event_time is None:
        errors.append("invalid_event_time")

    venue_id = _non_empty_str(payload.get("venue_id"))
    if venue_id not in KNOWN_VENUES:
        errors.append("unknown_venue")

    order_id = _non_empty_str(payload.get("order_id"))
    if order_id is None:
        errors.append("missing_order_id")
    elif len(order_id) > 64 or any(ch.isspace() for ch in order_id):
        errors.append("invalid_order_id")

    customer_raw = payload.get("customer_id")
    customer_id: str | None = None
    if customer_raw not in (None, ""):
        customer = _non_empty_str(customer_raw)
        if customer is None or not CUSTOMER_ID_PATTERN.match(customer):
            errors.append("invalid_customer_id")
        else:
            customer_id = customer

    channel_raw = payload.get("channel")
    channel = channel_raw.strip() if isinstance(channel_raw, str) else None
    if channel not in VALID_CHANNELS:
        errors.append("invalid_channel")

    payment_raw = payload.get("payment_method")
    payment_method = payment_raw.strip() if isinstance(payment_raw, str) else None
    if payment_method not in VALID_PAYMENT_METHODS:
        errors.append("invalid_payment_method")

    table_size = payload.get("table_size")
    if not _is_int(table_size) or not (1 <= table_size <= MAX_TABLE_SIZE):
        errors.append("invalid_table_size")

    raw_items = payload.get("items")
    parsed_items: list[OrderItem] = []
    if not isinstance(raw_items, list):
        errors.append("invalid_items")
    elif len(raw_items) == 0:
        errors.append("empty_items")
    else:
        if len(raw_items) > MAX_ITEMS:
            errors.append("too_many_items")

        for index, raw_item in enumerate(raw_items[:MAX_ITEMS]):
            prefix = f"items[{index}]"
            if not isinstance(raw_item, dict):
                errors.append(f"{prefix}.invalid_item")
                continue

            item_id = _non_empty_str(raw_item.get("item_id"))
            item_ok = True
            if item_id is None or not ITEM_ID_PATTERN.match(item_id):
                errors.append(f"{prefix}.invalid_item_id")
                item_ok = False

            quantity = raw_item.get("quantity")
            if not _is_int(quantity) or not (1 <= quantity <= MAX_QUANTITY):
                errors.append(f"{prefix}.invalid_quantity")
                item_ok = False

            unit_price = _to_decimal(raw_item.get("unit_price"))
            if unit_price is None or unit_price < 0 or unit_price > MAX_UNIT_PRICE:
                errors.append(f"{prefix}.invalid_unit_price")
                item_ok = False

            discount = _to_decimal(raw_item.get("discount_pct"))
            if discount is None or discount < 0 or discount > 1:
                errors.append(f"{prefix}.invalid_discount_pct")
                item_ok = False

            if not item_ok:
                continue

            assert item_id is not None and unit_price is not None and discount is not None
            unit_price_money = unit_price.quantize(CENT, rounding=ROUND_HALF_UP)
            discount_rate = discount.quantize(DISCOUNT_QUANT, rounding=ROUND_HALF_UP)
            line_gross = (unit_price_money * quantity).quantize(CENT, rounding=ROUND_HALF_UP)
            line_net = (line_gross * (Decimal("1") - discount_rate)).quantize(
                CENT, rounding=ROUND_HALF_UP
            )
            parsed_items.append(
                OrderItem(
                    line_no=index + 1,
                    item_id=item_id,
                    quantity=quantity,
                    unit_price=unit_price_money,
                    discount_pct=discount_rate,
                    line_gross=line_gross,
                    line_net=line_net,
                )
            )

    if errors:
        return None, errors

    assert event_id is not None
    assert event_time is not None
    assert venue_id is not None
    assert order_id is not None
    assert channel is not None
    assert payment_method is not None
    assert isinstance(table_size, int)

    gross_revenue = sum((item.line_gross for item in parsed_items), Decimal("0.00")).quantize(CENT)
    net_revenue = sum((item.line_net for item in parsed_items), Decimal("0.00")).quantize(CENT)
    discount_amount = (gross_revenue - net_revenue).quantize(CENT)

    event = OrderEvent(
        event_id=event_id,
        event_type=VALID_EVENT_TYPE,
        event_time=event_time,
        venue_id=venue_id,
        order_id=order_id,
        customer_id=customer_id,
        channel=channel,
        table_size=table_size,
        payment_method=payment_method,
        items=tuple(parsed_items),
        gross_revenue=gross_revenue,
        discount_amount=discount_amount,
        net_revenue=net_revenue,
    )
    return event, []


def _loads(text: str) -> object:
    try:
        return json.loads(text, parse_constant=_reject_json_constant)
    except ValueError:
        return _PARSE_ERROR
