"""Kafka producer wrapper for the synthetic POS event stream."""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass
from datetime import datetime

from confluent_kafka import Producer

from fnb_streaming.config import StreamConfig
from fnb_streaming.generator import OutboundMessage, generate_batch, summarize_batch

logger = logging.getLogger(__name__)


class ProducerError(RuntimeError):
    """Raised when the broker does not acknowledge one or more messages."""


@dataclass
class DeliveryStats:
    delivered: int = 0
    failed: int = 0
    last_error: str | None = None


class PosProducer:
    """Thin wrapper around ``confluent_kafka.Producer`` with delivery tracking."""

    def __init__(self, bootstrap_servers: str, topic: str, client_id: str = "fnb-pos-producer"):
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self._stats = DeliveryStats()
        self._producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "client.id": client_id,
                "enable.idempotence": True,
                "acks": "all",
                "linger.ms": 5,
                "message.timeout.ms": 15000,
            }
        )

    def _on_delivery(self, err, msg) -> None:  # noqa: ANN001 - confluent callback signature
        if err is not None:
            self._stats.failed += 1
            self._stats.last_error = str(err)
            logger.error("Delivery failed for key=%s: %s", msg.key(), err)
        else:
            self._stats.delivered += 1

    def produce_message(self, message: OutboundMessage) -> None:
        """Enqueue one message, applying backpressure if the local queue is full."""
        try:
            self._producer.produce(
                self.topic,
                key=message.key,
                value=message.value,
                callback=self._on_delivery,
            )
        except BufferError:
            self._producer.poll(0.5)
            self._producer.produce(
                self.topic,
                key=message.key,
                value=message.value,
                callback=self._on_delivery,
            )
        self._producer.poll(0)

    def send_batch(
        self,
        messages: list[OutboundMessage],
        *,
        interval_seconds: float = 0.0,
        dry_run: bool = False,
    ) -> dict[str, object]:
        """Send messages and block until delivery is acknowledged or fails."""
        counts = summarize_batch(messages)
        if dry_run:
            return {
                "topic": self.topic,
                "dry_run": True,
                "delivered": 0,
                **counts,
            }

        for message in messages:
            self.produce_message(message)
            if interval_seconds > 0:
                time.sleep(interval_seconds)

        remaining = self._producer.flush(30)
        if remaining > 0 or self._stats.failed > 0:
            raise ProducerError(
                f"{self._stats.failed} delivery failure(s); {remaining} message(s) still queued; "
                f"last_error={self._stats.last_error}"
            )

        return {
            "topic": self.topic,
            "dry_run": False,
            "delivered": self._stats.delivered,
            **counts,
        }

    def close(self) -> None:
        self._producer.flush(10)


def produce_demo_batch(
    config: StreamConfig,
    *,
    n_events: int = 200,
    seed: int = 42,
    start_index: int = 1,
    start_time: datetime | None = None,
    duplicate_rate: float = 0.06,
    invalid_rate: float = 0.08,
    malformed_rate: float = 0.02,
    interval_ms: int = 0,
    dry_run: bool = False,
) -> dict[str, object]:
    """Generate a synthetic batch and produce it to the configured topic."""
    messages = generate_batch(
        n_events,
        seed=seed,
        start_index=start_index,
        start_time=start_time,
        duplicate_rate=duplicate_rate,
        invalid_rate=invalid_rate,
        malformed_rate=malformed_rate,
    )
    producer = PosProducer(config.bootstrap_servers, config.topic)
    try:
        return producer.send_batch(
            messages, interval_seconds=interval_ms / 1000.0, dry_run=dry_run
        )
    finally:
        producer.close()
