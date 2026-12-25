"""PostgreSQL sink: idempotent order/item persistence, DLQ audit and summary queries."""

from __future__ import annotations

import logging
from typing import Any

import psycopg

from fnb_streaming.models import OrderEvent
from fnb_streaming.schema import SCHEMA_STATEMENTS

logger = logging.getLogger(__name__)

INSERT_ORDER_SQL = """
INSERT INTO core.orders (
    event_id, order_id, venue_id, customer_id, channel, table_size,
    payment_method, order_ts, gross_revenue, discount_amount, net_revenue
) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT DO NOTHING
RETURNING order_id
"""

INSERT_ITEM_SQL = """
INSERT INTO core.order_items (
    order_id, line_no, item_id, quantity, unit_price, discount_pct, line_gross, line_net
) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
"""

INSERT_EVENT_LOG_SQL = """
INSERT INTO ops.event_log (event_id, order_id, outcome)
VALUES (%s, %s, %s)
"""

INSERT_DEAD_LETTER_SQL = """
INSERT INTO ops.dead_letters (topic, partition, "offset", key, payload, errors)
VALUES (%s, %s, %s, %s, %s, %s)
ON CONFLICT (topic, partition, "offset") DO NOTHING
"""

INSERT_REPLAY_SQL = """
INSERT INTO ops.dead_letter_replays (dead_letter_id, event_id, order_id, replayed_payload)
VALUES (%s, %s, %s, %s)
"""

SELECT_DEAD_LETTERS_SQL = """
SELECT dl.id, dl.topic, dl.partition, dl."offset", dl.key, dl.payload, dl.errors,
       dl.created_at,
       count(r.id) AS replay_count,
       max(r.replayed_at) AS last_replayed_at
FROM ops.dead_letters dl
LEFT JOIN ops.dead_letter_replays r ON r.dead_letter_id = dl.id
"""


def _dead_letter_to_dict(row: tuple[Any, ...]) -> dict[str, Any]:
    return {
        "id": int(row[0]),
        "source_topic": row[1],
        "source_partition": int(row[2]),
        "source_offset": int(row[3]),
        "key": row[4],
        "payload": row[5],
        "errors": list(row[6] or []),
        "created_at": row[7].isoformat() if row[7] is not None else None,
        "replay_count": int(row[8]),
        "last_replayed_at": row[9].isoformat() if row[9] is not None else None,
    }


class PostgresSink:
    """Stateful sink around a psycopg connection.

    Orders are idempotent by ``event_id`` and business key ``order_id``: inserting an order
    and its items plus the audit row happens in one transaction. Duplicate deliveries
    insert nothing into ``core.orders`` and are recorded as ``duplicate`` in ``ops.event_log``.
    """

    def __init__(self, dsn: str) -> None:
        self.dsn = dsn
        self._conn: psycopg.Connection | None = None

    def connect(self) -> psycopg.Connection:
        if self._conn is None or self._conn.closed:
            self._conn = psycopg.connect(self.dsn, autocommit=False)
            logger.info("Connected to PostgreSQL sink")
        return self._conn

    def close(self) -> None:
        if self._conn is not None and not self._conn.closed:
            self._conn.close()
        self._conn = None

    def ensure_schema(self) -> None:
        conn = self.connect()
        with conn.transaction():
            for statement in SCHEMA_STATEMENTS:
                conn.execute(statement)
        logger.info("PostgreSQL schema is ready")

    def insert_order(self, event: OrderEvent) -> bool:
        """Persist one validated order atomically.

        Returns ``True`` when this delivery inserted the order, ``False`` when it was an
        idempotent duplicate (same ``event_id`` or ``order_id`` already present).
        """
        conn = self.connect()
        with conn.transaction():
            cursor = conn.execute(
                INSERT_ORDER_SQL,
                (
                    event.event_id,
                    event.order_id,
                    event.venue_id,
                    event.customer_id,
                    event.channel,
                    event.table_size,
                    event.payment_method,
                    event.event_time,
                    event.gross_revenue,
                    event.discount_amount,
                    event.net_revenue,
                ),
            )
            inserted = cursor.fetchone() is not None
            if inserted:
                with conn.cursor() as item_cursor:
                    item_cursor.executemany(
                        INSERT_ITEM_SQL,
                        [
                            (
                                event.order_id,
                                item.line_no,
                                item.item_id,
                                item.quantity,
                                item.unit_price,
                                item.discount_pct,
                                item.line_gross,
                                item.line_net,
                            )
                            for item in event.items
                        ],
                    )
            conn.execute(
                INSERT_EVENT_LOG_SQL,
                (event.event_id, event.order_id, "inserted" if inserted else "duplicate"),
            )
        return inserted

    def record_dead_letter(
        self,
        *,
        topic: str,
        partition: int,
        offset: int,
        key: str | None,
        payload: str,
        errors: list[str],
    ) -> None:
        conn = self.connect()
        with conn.transaction():
            conn.execute(
                INSERT_DEAD_LETTER_SQL,
                (topic, partition, offset, key, payload, errors),
            )

    def list_dead_letters(
        self,
        *,
        limit: int | None = 50,
        error: str | None = None,
        include_replayed: bool = True,
    ) -> list[dict[str, Any]]:
        """Return dead letters ordered by id with their replay counters."""
        where = ""
        params: list[Any] = []
        if error is not None:
            where = "WHERE %s = ANY(dl.errors)"
            params.append(error)
        having = "" if include_replayed else "HAVING count(r.id) = 0"
        limit_sql = ""
        if limit is not None:
            limit_sql = "LIMIT %s"
            params.append(limit)

        query = f"""
            {SELECT_DEAD_LETTERS_SQL}
            {where}
            GROUP BY dl.id
            {having}
            ORDER BY dl.id
            {limit_sql}
        """
        conn = self.connect()
        with conn.transaction():
            rows = conn.execute(query, params or None).fetchall()
        return [_dead_letter_to_dict(row) for row in rows]

    def get_dead_letter(self, dead_letter_id: int) -> dict[str, Any] | None:
        """Return one dead letter by id, or ``None`` when it does not exist."""
        query = f"""
            {SELECT_DEAD_LETTERS_SQL}
            WHERE dl.id = %s
            GROUP BY dl.id
        """
        conn = self.connect()
        with conn.transaction():
            row = conn.execute(query, (dead_letter_id,)).fetchone()
        return _dead_letter_to_dict(row) if row is not None else None

    def record_replay(
        self,
        *,
        dead_letter_id: int,
        event_id: str,
        order_id: str,
        replayed_payload: str,
    ) -> None:
        """Record one successfully delivered replay in the audit ledger."""
        conn = self.connect()
        with conn.transaction():
            conn.execute(
                INSERT_REPLAY_SQL,
                (dead_letter_id, event_id, order_id, replayed_payload),
            )

    def summary(self) -> dict[str, Any]:
        """Return sink visibility counters used by the CLI and smoke tests."""
        conn = self.connect()
        with conn.transaction():
            orders_count = conn.execute("SELECT count(*) FROM core.orders").fetchone()[0]
            items_count = conn.execute("SELECT count(*) FROM core.order_items").fetchone()[0]
            orders = conn.execute(
                """
                SELECT
                    coalesce(sum(net_revenue), 0)::numeric(14, 2),
                    coalesce(sum(discount_amount), 0)::numeric(14, 2)
                FROM core.orders
                """
            ).fetchone()
            insertions, duplicates = conn.execute(
                """
                SELECT
                    count(*) FILTER (WHERE outcome = 'inserted'),
                    count(*) FILTER (WHERE outcome = 'duplicate')
                FROM ops.event_log
                """
            ).fetchone()
            dead_letters = conn.execute("SELECT count(*) FROM ops.dead_letters").fetchone()[0]
            venues = conn.execute(
                """
                SELECT venue_id, orders_count, net_revenue, discount_amount, avg_ticket
                FROM core.venue_revenue_summary
                ORDER BY venue_id
                """
            ).fetchall()

        return {
            "orders_count": orders_count,
            "order_items_count": items_count,
            "net_revenue": float(orders[0]),
            "discount_amount": float(orders[1]),
            "event_log_inserted": insertions,
            "event_log_duplicate": duplicates,
            "dead_letters_count": dead_letters,
            "venues": [
                {
                    "venue_id": row[0],
                    "orders_count": row[1],
                    "net_revenue": float(row[2]),
                    "discount_amount": float(row[3]),
                    "avg_ticket": float(row[4]),
                }
                for row in venues
            ],
        }
