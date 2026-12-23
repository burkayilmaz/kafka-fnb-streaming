"""Deterministic synthetic POS event generation for the streaming producer.

The generator emits JSON ``order.completed`` events, then deterministically mixes in
realistic stream hazards: duplicate deliveries, invalid payloads and malformed JSON.
"""

from __future__ import annotations

import json
import random
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

VENUES = ["V01", "V02", "V03"]
VENUE_WEIGHTS = [0.38, 0.40, 0.22]
CHANNELS = ["Dine-in", "Takeaway", "Delivery"]
CHANNEL_WEIGHTS = [0.78, 0.13, 0.09]
PAYMENT_METHODS = ["Card", "Cash", "Online"]
PAYMENT_WEIGHTS = [0.55, 0.25, 0.20]
TABLE_SIZES = [1, 2, 3, 4, 5, 6]
TABLE_SIZE_WEIGHTS = [0.12, 0.38, 0.22, 0.16, 0.07, 0.05]
LINE_COUNTS = [1, 2, 3, 4, 5]
LINE_COUNT_WEIGHTS = [0.28, 0.32, 0.22, 0.12, 0.06]
QUANTITIES = [1, 2, 3]
QUANTITY_WEIGHTS = [0.72, 0.22, 0.06]
DISCOUNTS = [0.0, 0.05, 0.10, 0.15]
DISCOUNT_WEIGHTS = [0.86, 0.06, 0.05, 0.03]
LOYALTY_RATE = 0.35
CUSTOMER_COUNT = 2000
EVENT_WINDOW_DAYS = 90

MENU_ITEMS: dict[str, tuple[str, float, str]] = {
    "M01": ("Signature Negroni", 14.0, "Cocktails"),
    "M02": ("Espresso Martini", 13.0, "Cocktails"),
    "M03": ("Passionfruit Spritz", 12.0, "Cocktails"),
    "M04": ("Old Fashioned", 15.0, "Cocktails"),
    "M05": ("Truffle Honey Sour", 17.0, "Cocktails"),
    "M06": ("Draft Lager", 6.5, "Beer"),
    "M07": ("IPA Pint", 8.0, "Beer"),
    "M08": ("Stout Pint", 7.5, "Beer"),
    "M10": ("House Red Glass", 8.5, "Wine"),
    "M12": ("Prosecco Glass", 9.5, "Wine"),
    "M17": ("Sparkling Water", 4.0, "Soft Drinks"),
    "M21": ("Crispy Calamari", 11.0, "Starters"),
    "M23": ("Truffle Fries", 8.5, "Starters"),
    "M25": ("Smash Burger", 16.0, "Mains"),
    "M26": ("Grilled Sea Bass", 24.0, "Mains"),
    "M28": ("Mushroom Risotto", 18.0, "Mains"),
    "M31": ("Chocolate Fondant", 9.5, "Desserts"),
    "M32": ("Cheesecake", 8.5, "Desserts"),
}
ITEM_IDS = list(MENU_ITEMS)
ITEM_WEIGHTS = [
    2.0, 1.6, 1.2, 0.9, 0.2, 3.0, 1.4, 1.4, 1.3,
    0.8, 1.1, 1.0, 1.1, 1.4, 0.8, 0.9, 0.7, 0.6,
]
BEVERAGE_CATEGORIES = {"Cocktails", "Beer", "Wine", "Soft Drinks"}

# Mutations applied to valid payloads to produce deterministic invalid events.
INVALID_MUTATIONS: list[str] = [
    "missing_order_id",
    "invalid_event_type",
    "invalid_event_time",
    "unknown_venue",
    "invalid_channel",
    "empty_items",
    "negative_quantity",
    "invalid_discount",
    "unknown_item",
]


@dataclass(frozen=True)
class OutboundMessage:
    """A message ready to be produced to Kafka."""

    key: bytes | None
    value: bytes
    kind: str  # "valid" | "duplicate" | "invalid" | "malformed"
    event_id: str | None = None
    detail: str | None = None


def generate_valid_event(
    order_index: int,
    rng: random.Random,
    start_time: datetime | None = None,
) -> dict[str, Any]:
    """Build one valid ``order.completed`` event payload for the given index."""
    if order_index < 1:
        raise ValueError("order_index must be >= 1")
    base = start_time or datetime(2026, 9, 1, tzinfo=UTC)
    if base.tzinfo is None:
        raise ValueError("start_time must be timezone-aware")

    day_offset = rng.randrange(EVENT_WINDOW_DAYS)
    hour = rng.randrange(11, 24)
    order_time = base + timedelta(
        days=day_offset,
        hours=hour,
        minutes=rng.randrange(60),
        seconds=rng.randrange(60),
    )

    venue_id = rng.choices(VENUES, weights=VENUE_WEIGHTS, k=1)[0]
    channel = rng.choices(CHANNELS, weights=CHANNEL_WEIGHTS, k=1)[0]
    payment_method = rng.choices(PAYMENT_METHODS, weights=PAYMENT_WEIGHTS, k=1)[0]
    table_size = rng.choices(TABLE_SIZES, weights=TABLE_SIZE_WEIGHTS, k=1)[0]
    if channel != "Dine-in":
        table_size = 1
    customer_id = (
        f"CUST-{rng.randint(1, CUSTOMER_COUNT):04d}" if rng.random() < LOYALTY_RATE else None
    )

    line_count = rng.choices(LINE_COUNTS, weights=LINE_COUNT_WEIGHTS, k=1)[0]
    chosen_ids = rng.choices(ITEM_IDS, weights=ITEM_WEIGHTS, k=line_count)
    happy_hour = order_time.weekday() < 5 and 17 <= hour <= 19
    items = []
    for item_id in chosen_ids:
        _, list_price, category = MENU_ITEMS[item_id]
        if happy_hour and category in BEVERAGE_CATEGORIES:
            discount = 0.20
        else:
            discount = rng.choices(DISCOUNTS, weights=DISCOUNT_WEIGHTS, k=1)[0]
        items.append(
            {
                "item_id": item_id,
                "quantity": rng.choices(QUANTITIES, weights=QUANTITY_WEIGHTS, k=1)[0],
                "unit_price": list_price,
                "discount_pct": discount,
            }
        )

    return {
        "event_id": f"evt-{order_index:08d}",
        "event_type": "order.completed",
        "event_time": order_time.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "venue_id": venue_id,
        "order_id": f"ORD-{order_index:07d}",
        "customer_id": customer_id,
        "channel": channel,
        "table_size": table_size,
        "payment_method": payment_method,
        "items": items,
    }


def _apply_invalid_mutation(
    payload: dict[str, Any], mutation: str
) -> dict[str, Any]:
    mutated = json.loads(json.dumps(payload))
    if mutation == "missing_order_id":
        mutated["order_id"] = ""
    elif mutation == "invalid_event_type":
        mutated["event_type"] = "order.refunded"
    elif mutation == "invalid_event_time":
        mutated["event_time"] = "not-a-timestamp"
    elif mutation == "unknown_venue":
        mutated["venue_id"] = "V99"
    elif mutation == "invalid_channel":
        mutated["channel"] = "Carrier Pigeon"
    elif mutation == "empty_items":
        mutated["items"] = []
    elif mutation == "negative_quantity":
        mutated["items"][0]["quantity"] = -2
    elif mutation == "invalid_discount":
        mutated["items"][0]["discount_pct"] = 1.5
    elif mutation == "unknown_item":
        mutated["items"][0]["item_id"] = "ITEM-999"
    else:  # pragma: no cover - internal guard
        raise ValueError(f"Unknown mutation: {mutation}")
    return mutated


def generate_batch(
    n_events: int = 200,
    *,
    seed: int = 42,
    start_index: int = 1,
    start_time: datetime | None = None,
    duplicate_rate: float = 0.06,
    invalid_rate: float = 0.08,
    malformed_rate: float = 0.02,
) -> list[OutboundMessage]:
    """Generate a deterministic mixed batch of valid, invalid, malformed and duplicate messages.

    ``n_events`` is the number of primary messages before duplicate re-deliveries are appended.
    ``start_index`` offsets generated event/order IDs so a new batch does not collide with
    earlier batches (``evt-{index}`` / ``ORD-{index}``).
    """
    if n_events < 1:
        raise ValueError("n_events must be >= 1")
    if start_index < 1:
        raise ValueError("start_index must be >= 1")
    for name, rate in (
        ("duplicate_rate", duplicate_rate),
        ("invalid_rate", invalid_rate),
        ("malformed_rate", malformed_rate),
    ):
        if not 0 <= rate <= 1:
            raise ValueError(f"{name} must be between 0 and 1")
    if invalid_rate + malformed_rate > 1:
        raise ValueError("invalid_rate + malformed_rate must be <= 1")

    base_time = start_time or datetime(2026, 9, 1, tzinfo=UTC)
    rng = random.Random(seed)
    messages: list[OutboundMessage] = []
    valid_messages: list[OutboundMessage] = []
    invalid_counter = 0

    for offset in range(n_events):
        index = start_index + offset
        payload = generate_valid_event(index, rng, base_time)
        roll = rng.random()
        if roll < invalid_rate:
            mutation = INVALID_MUTATIONS[invalid_counter % len(INVALID_MUTATIONS)]
            invalid_counter += 1
            bad_payload = _apply_invalid_mutation(payload, mutation)
            key = str(bad_payload.get("order_id") or "bad-order").encode()
            value = json.dumps(bad_payload, separators=(",", ":")).encode()
            messages.append(
                OutboundMessage(
                    key=key,
                    value=value,
                    kind="invalid",
                    event_id=payload["event_id"],
                    detail=mutation,
                )
            )
        elif roll < invalid_rate + malformed_rate:
            event_id = payload["event_id"]
            broken = f'{{"event_id": "{event_id}", "event_type": "order.completed"'.encode()
            messages.append(
                OutboundMessage(
                    key=payload["order_id"].encode(),
                    value=broken,
                    kind="malformed",
                    event_id=event_id,
                    detail="malformed_json",
                )
            )
        else:
            value = json.dumps(payload, separators=(",", ":")).encode()
            message = OutboundMessage(
                key=payload["order_id"].encode(),
                value=value,
                kind="valid",
                event_id=payload["event_id"],
            )
            messages.append(message)
            valid_messages.append(message)

    n_duplicates = round(len(valid_messages) * duplicate_rate)
    if n_duplicates > 0 and valid_messages:
        for original in rng.sample(valid_messages, k=min(n_duplicates, len(valid_messages))):
            messages.append(
                OutboundMessage(
                    key=original.key,
                    value=original.value,
                    kind="duplicate",
                    event_id=original.event_id,
                    detail="duplicate_delivery",
                )
            )

    return messages


def summarize_batch(messages: list[OutboundMessage]) -> dict[str, int]:
    counts = {"total": len(messages), "valid": 0, "duplicate": 0, "invalid": 0, "malformed": 0}
    for message in messages:
        counts[message.kind] += 1
    return counts
