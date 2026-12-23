"""Kafka consumer: validate -> DLQ or idempotent PostgreSQL sink -> manual offset commit."""

from __future__ import annotations

import logging
import threading
import time
from dataclasses import asdict, dataclass
from typing import Any

from confluent_kafka import Consumer, Producer

from fnb_streaming.config import StreamConfig
from fnb_streaming.sink import PostgresSink
from fnb_streaming.validation import validate_event

logger = logging.getLogger(__name__)


class DlqPublishError(RuntimeError):
    """Raised when an invalid message cannot be delivered to the DLQ topic."""


@dataclass
class ConsumerStats:
    consumed: int = 0
    inserted: int = 0
    duplicates: int = 0
    dead_lettered: int = 0

    def as_dict(self) -> dict[str, int]:
        return asdict(self)


class PosConsumer:
    """Streaming consumer with at-least-once delivery and idempotent sink writes.

    Offset commit happens only after the message has been handled (inserted, detected as
    duplicate, or published to DLQ and recorded in the audit table).
    """

    def __init__(
        self,
        config: StreamConfig,
        *,
        consumer: Any | None = None,
        dlq_producer: Any | None = None,
        sink: Any | None = None,
    ) -> None:
        self.config = config
        self.stats = ConsumerStats()
        self._dlq_errors: list[str] = []
        if consumer is None:
            self._consumer = Consumer(
                {
                    "bootstrap.servers": config.bootstrap_servers,
                    "group.id": config.group_id,
                    "client.id": f"{config.group_id}-consumer",
                    "auto.offset.reset": "earliest",
                    "enable.auto.commit": False,
                    "enable.auto.offset.store": False,
                    "allow.auto.create.topics": False,
                    "max.poll.interval.ms": 300000,
                    "session.timeout.ms": 30000,
                }
            )
            self._consumer.subscribe([config.topic])
        else:
            self._consumer = consumer
        self._dlq_producer = dlq_producer if dlq_producer is not None else Producer(
            {
                "bootstrap.servers": config.bootstrap_servers,
                "client.id": f"{config.group_id}-dlq-producer",
                "enable.idempotence": True,
                "acks": "all",
                "message.timeout.ms": 15000,
            }
        )
        self._sink = sink if sink is not None else PostgresSink(config.postgres_dsn)

    def _on_dlq_delivery(self, err, msg) -> None:  # noqa: ANN001 - confluent callback
        if err is not None:
            self._dlq_errors.append(str(err))
            logger.error("DLQ delivery failed for key=%s: %s", msg.key(), err)

    def _publish_dlq(self, message: Any, errors: list[str]) -> None:
        value = message.value()
        headers = [
            ("x-error-reason", "; ".join(errors).encode("utf-8")),
            ("x-source-topic", str(message.topic()).encode("utf-8")),
            ("x-source-partition", str(message.partition()).encode("utf-8")),
            ("x-source-offset", str(message.offset()).encode("utf-8")),
        ]
        try:
            self._dlq_producer.produce(
                self.config.dlq_topic,
                key=message.key(),
                value=value if value is not None else b"",
                headers=headers,
                callback=self._on_dlq_delivery,
            )
        except Exception as exc:
            raise DlqPublishError(f"Could not enqueue dead letter: {exc}") from exc

        remaining = self._dlq_producer.flush(10)
        if remaining > 0 or self._dlq_errors:
            raise DlqPublishError(
                f"DLQ delivery failed: remaining={remaining}, errors={self._dlq_errors}"
            )

    def ensure_ready(self) -> None:
        """Make sure the sink schema exists before consuming."""
        self._sink.ensure_schema()

    def process_message(self, message: Any) -> str:
        """Handle one Kafka message and return ``inserted``, ``duplicate`` or ``dead_letter``."""
        value = message.value()
        raw = value if value is not None else b""
        event, errors = validate_event(raw)

        if errors or event is None:
            self._publish_dlq(message, errors or ["validation_failed"])
            key = message.key()
            key_text = (
                key.decode("utf-8", errors="replace")
                if isinstance(key, (bytes, bytearray))
                else None
            )
            payload_text = raw.decode("utf-8", errors="replace")
            self._sink.record_dead_letter(
                topic=str(message.topic()),
                partition=int(message.partition()),
                offset=int(message.offset()),
                key=key_text,
                payload=payload_text,
                errors=errors or ["validation_failed"],
            )
            self.stats.dead_lettered += 1
            logger.warning(
                "Dead-lettered message topic=%s partition=%s offset=%s errors=%s",
                message.topic(),
                message.partition(),
                message.offset(),
                errors,
            )
            return "dead_letter"

        inserted = self._sink.insert_order(event)
        if inserted:
            self.stats.inserted += 1
            logger.debug(
                "Inserted order %s (event %s) offset=%s",
                event.order_id,
                event.event_id,
                message.offset(),
            )
            return "inserted"

        self.stats.duplicates += 1
        logger.debug(
            "Duplicate event %s / order %s at offset=%s",
            event.event_id,
            event.order_id,
            message.offset(),
        )
        return "duplicate"

    def run(
        self,
        *,
        max_messages: int | None = None,
        idle_timeout_seconds: float | None = None,
        stop_event: threading.Event | None = None,
    ) -> ConsumerStats:
        """Consume messages until max_messages, idle timeout or stop signal."""
        stop_event = stop_event or threading.Event()
        started = time.monotonic()
        last_activity = started

        while not stop_event.is_set():
            if max_messages is not None and self.stats.consumed >= max_messages:
                break

            batch_limit = self.config.batch_size
            if max_messages is not None:
                batch_limit = min(batch_limit, max_messages - self.stats.consumed)
            batch_limit = max(1, batch_limit)

            messages = self._consumer.consume(
                num_messages=batch_limit, timeout=self.config.poll_timeout_seconds
            )
            if not messages:
                if stop_event.is_set():
                    break
                if (
                    idle_timeout_seconds is not None
                    and (time.monotonic() - last_activity) >= idle_timeout_seconds
                ):
                    logger.info("Idle timeout reached after %.1fs", idle_timeout_seconds)
                    break
                continue

            for message in messages:
                if stop_event.is_set():
                    break
                error = message.error()
                if error is not None:
                    logger.warning("Consumer error: %s", error)
                    continue

                self.process_message(message)
                self.stats.consumed += 1
                last_activity = time.monotonic()
                self._consumer.commit(message=message, asynchronous=False)

                if max_messages is not None and self.stats.consumed >= max_messages:
                    break

        logger.info("Consumer finished: %s", self.stats.as_dict())
        return self.stats

    def close(self) -> None:
        try:
            self._dlq_producer.flush(10)
        finally:
            self._consumer.close()
            self._sink.close()

    def __enter__(self) -> PosConsumer:
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()
