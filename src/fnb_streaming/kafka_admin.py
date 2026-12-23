"""Kafka topic administration helpers."""

from __future__ import annotations

import logging
import time

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

logger = logging.getLogger(__name__)

MAIN_TOPIC_CONFIG = {"retention.ms": "2592000000"}  # 30 days
DLQ_TOPIC_CONFIG = {"retention.ms": "604800000"}  # 7 days


def ensure_topics(
    bootstrap_servers: str,
    topics: dict[str, int],
    *,
    timeout: float = 20.0,
    client_id: str = "fnb-stream-admin",
) -> dict[str, str]:
    """Create missing topics with replication factor 1 (local dev) and return actions taken.

    ``topics`` maps topic name -> partition count. Returns topic -> ``created`` or ``exists``.
    """
    admin = AdminClient({"bootstrap.servers": bootstrap_servers, "client.id": client_id})
    deadline = time.monotonic() + timeout
    last_error: Exception | None = None
    existing: set[str] = set()

    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise RuntimeError(
                f"Kafka broker not reachable at {bootstrap_servers}: {last_error}"
            ) from last_error
        try:
            metadata = admin.list_topics(timeout=min(5.0, max(0.2, remaining)))
            existing = set(metadata.topics.keys())
            break
        except KafkaException as exc:
            last_error = exc
            time.sleep(min(1.0, max(0.1, deadline - time.monotonic())))

    new_topics: list[NewTopic] = []
    result: dict[str, str] = {}
    for name, partitions in topics.items():
        if name in existing:
            result[name] = "exists"
            continue
        config = DLQ_TOPIC_CONFIG if name.endswith(".dlq") else MAIN_TOPIC_CONFIG
        new_topics.append(
            NewTopic(name, num_partitions=partitions, replication_factor=1, config=config)
        )

    if new_topics:
        futures = admin.create_topics(new_topics, request_timeout=timeout)
        for name, future in futures.items():
            try:
                future.result(timeout=timeout)
                result[name] = "created"
                logger.info("Created topic %s", name)
            except KafkaException as exc:
                error = exc.args[0] if exc.args else None
                if error is not None and error.code() == KafkaError.TOPIC_ALREADY_EXISTS:
                    result[name] = "exists"
                else:
                    raise

    return result


def delete_topics(
    bootstrap_servers: str,
    topics: list[str],
    *,
    timeout: float = 15.0,
    client_id: str = "fnb-stream-admin-cleanup",
) -> None:
    """Best-effort topic deletion used by integration test cleanup."""
    admin = AdminClient({"bootstrap.servers": bootstrap_servers, "client.id": client_id})
    futures = admin.delete_topics(topics, request_timeout=timeout)
    for future in futures.values():
        try:
            future.result(timeout=timeout)
        except KafkaException as exc:
            error = exc.args[0] if exc.args else None
            if error is None or error.code() != KafkaError.UNKNOWN_TOPIC_OR_PART:
                logger.warning("Topic cleanup failed: %s", exc)
