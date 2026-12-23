"""Streaming configuration with localhost-friendly defaults."""

from __future__ import annotations

import os
from dataclasses import dataclass, replace
from typing import Any


@dataclass(frozen=True)
class StreamConfig:
    bootstrap_servers: str = "localhost:9092"
    topic: str = "pos.order-events"
    dlq_topic: str = "pos.order-events.dlq"
    group_id: str = "fnb-pos-streaming"
    postgres_dsn: str = "postgresql://fnb:fnb@localhost:5432/fnb_streaming"
    topic_partitions: int = 3
    dlq_partitions: int = 1
    poll_timeout_seconds: float = 1.0
    batch_size: int = 100

    @classmethod
    def from_env(cls) -> StreamConfig:
        return cls(
            bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            topic=os.getenv("KAFKA_TOPIC", "pos.order-events"),
            dlq_topic=os.getenv("KAFKA_DLQ_TOPIC", "pos.order-events.dlq"),
            group_id=os.getenv("KAFKA_GROUP_ID", "fnb-pos-streaming"),
            postgres_dsn=os.getenv(
                "POSTGRES_DSN", "postgresql://fnb:fnb@localhost:5432/fnb_streaming"
            ),
            poll_timeout_seconds=float(os.getenv("KAFKA_POLL_TIMEOUT_SECONDS", "1.0")),
            batch_size=int(os.getenv("KAFKA_BATCH_SIZE", "100")),
        )

    def with_overrides(self, **overrides: Any) -> StreamConfig:
        filtered = {key: value for key, value in overrides.items() if value is not None}
        return replace(self, **filtered)
