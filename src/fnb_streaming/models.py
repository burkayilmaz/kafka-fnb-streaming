"""Domain models for validated POS order events."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal


@dataclass(frozen=True)
class OrderItem:
    """A single validated line item with money-safe computed totals."""

    line_no: int
    item_id: str
    quantity: int
    unit_price: Decimal
    discount_pct: Decimal
    line_gross: Decimal
    line_net: Decimal


@dataclass(frozen=True)
class OrderEvent:
    """A validated ``order.completed`` event ready to be persisted."""

    event_id: str
    event_type: str
    event_time: datetime
    venue_id: str
    order_id: str
    customer_id: str | None
    channel: str
    table_size: int
    payment_method: str
    items: tuple[OrderItem, ...]
    gross_revenue: Decimal
    discount_amount: Decimal
    net_revenue: Decimal
