from __future__ import annotations

import pytest

from fnb_streaming.generator import generate_batch, summarize_batch
from fnb_streaming.producer import PosProducer, ProducerError


def test_send_batch_dry_run_reports_counts() -> None:
    messages = generate_batch(
        60, seed=42, duplicate_rate=0.1, invalid_rate=0.1, malformed_rate=0.02
    )
    producer = PosProducer("localhost:9092", "pos.order-events")
    try:
        summary = producer.send_batch(messages, dry_run=True)
    finally:
        producer.close()

    assert summary["dry_run"] is True
    assert summary["topic"] == "pos.order-events"
    assert summary["delivered"] == 0
    assert summary["total"] == len(messages)
    for key, value in summarize_batch(messages).items():
        assert summary[key] == value


def test_send_batch_raises_when_delivery_fails() -> None:
    messages = generate_batch(5, seed=1, duplicate_rate=0.0, invalid_rate=0.0, malformed_rate=0.0)
    producer = PosProducer("localhost:9092", "pos.order-events")

    class _FakeMessage:
        def __init__(self, key: bytes | None) -> None:
            self._key = key

        def key(self) -> bytes | None:
            return self._key

    class _FailingProducer:
        def produce(self, topic, key=None, value=None, callback=None):  # noqa: ANN001
            callback("broker down", _FakeMessage(key))

        def poll(self, timeout):  # noqa: ANN001
            return 0

        def flush(self, timeout):  # noqa: ANN001
            return 0

    producer._producer = _FailingProducer()  # type: ignore[assignment]

    with pytest.raises(ProducerError, match="delivery failure"):
        producer.send_batch(messages)
