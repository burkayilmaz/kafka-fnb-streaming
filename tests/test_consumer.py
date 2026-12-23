from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from fnb_streaming.config import StreamConfig
from fnb_streaming.consumer import DlqPublishError, PosConsumer
from fnb_streaming.generator import generate_batch


class FakeMessage:
    def __init__(
        self,
        topic: str,
        partition: int,
        offset: int,
        key: bytes | None,
        value: bytes | None,
    ) -> None:
        self._topic = topic
        self._partition = partition
        self._offset = offset
        self._key = key
        self._value = value

    def topic(self) -> str:
        return self._topic

    def partition(self) -> int:
        return self._partition

    def offset(self) -> int:
        return self._offset

    def key(self) -> bytes | None:
        return self._key

    def value(self) -> bytes | None:
        return self._value

    def error(self):  # noqa: ANN201
        return None


class FakeKafkaConsumer:
    def __init__(self, batches: list[list[FakeMessage]]) -> None:
        self._batches = list(batches)
        self.committed: list[tuple[int, int]] = []
        self.closed = False

    def consume(self, num_messages: int, timeout: float) -> list[FakeMessage]:
        if not self._batches:
            return []
        batch = self._batches.pop(0)
        return batch[:num_messages]

    def commit(self, message, asynchronous: bool = True) -> None:
        assert asynchronous is False
        self.committed.append((message.partition(), message.offset()))

    def close(self) -> None:
        self.closed = True


class FakeDlqProducer:
    def __init__(self, *, fail: bool = False) -> None:
        self.fail = fail
        self.produced: list[dict] = []

    def produce(self, topic, key=None, value=None, headers=None, callback=None):  # noqa: ANN001
        if self.fail:
            raise RuntimeError("dlq broker down")
        self.produced.append(
            {"topic": topic, "key": key, "value": value, "headers": dict(headers or [])}
        )
        if callback is not None:
            callback(None, SimpleNamespace(key=lambda: key))

    def flush(self, timeout: float) -> int:
        return 0

    def close(self) -> None:
        pass


class FakeSink:
    def __init__(self) -> None:
        self.orders: list = []
        self.dead_letters: list[dict] = []
        self.fail_on_insert = False
        self.closed = False

    def insert_order(self, event) -> bool:  # noqa: ANN001
        if self.fail_on_insert:
            raise RuntimeError("database down")
        existing_events = {order.event_id for order in self.orders}
        existing_orders = {order.order_id for order in self.orders}
        if event.event_id in existing_events or event.order_id in existing_orders:
            return False
        self.orders.append(event)
        return True

    def record_dead_letter(self, **kwargs) -> None:  # noqa: ANN003
        self.dead_letters.append(kwargs)

    def close(self) -> None:
        self.closed = True


def make_config() -> StreamConfig:
    return StreamConfig(
        bootstrap_servers="test:9092",
        topic="test.events",
        dlq_topic="test.events.dlq",
        group_id="test-group",
        postgres_dsn="postgresql://unused",
        poll_timeout_seconds=0.01,
        batch_size=10,
    )


def make_consumer(
    batches: list[list[FakeMessage]] | None = None,
    *,
    dlq_fail: bool = False,
):
    fake_consumer = FakeKafkaConsumer(batches or [])
    fake_dlq = FakeDlqProducer(fail=dlq_fail)
    fake_sink = FakeSink()
    consumer = PosConsumer(
        make_config(), consumer=fake_consumer, dlq_producer=fake_dlq, sink=fake_sink
    )
    return consumer, fake_consumer, fake_dlq, fake_sink


def valid_message(offset: int = 0) -> FakeMessage:
    message = generate_batch(1, seed=1, duplicate_rate=0, invalid_rate=0, malformed_rate=0)[0]
    return FakeMessage("test.events", 0, offset, message.key, message.value)


def test_valid_message_inserted_and_duplicate_detected() -> None:
    consumer, _, dlq, sink = make_consumer()
    message = valid_message(offset=5)

    assert consumer.process_message(message) == "inserted"
    assert consumer.process_message(message) == "duplicate"

    assert consumer.stats.inserted == 1
    assert consumer.stats.duplicates == 1
    assert consumer.stats.dead_lettered == 0
    assert len(sink.orders) == 1
    assert dlq.produced == []


def test_invalid_json_routed_to_dlq_with_headers_and_audit() -> None:
    consumer, _, dlq, sink = make_consumer()
    raw = b'{"event_id": "broken"'
    message = FakeMessage("test.events", 2, 17, b"ORD-BAD", raw)

    assert consumer.process_message(message) == "dead_letter"

    assert consumer.stats.dead_lettered == 1
    assert consumer.stats.inserted == 0
    assert len(dlq.produced) == 1
    produced = dlq.produced[0]
    assert produced["topic"] == "test.events.dlq"
    assert produced["key"] == b"ORD-BAD"
    assert produced["value"] == raw
    headers = produced["headers"]
    assert headers["x-error-reason"] == b"invalid_json"
    assert headers["x-source-topic"] == b"test.events"
    assert headers["x-source-partition"] == b"2"
    assert headers["x-source-offset"] == b"17"

    assert len(sink.dead_letters) == 1
    audit = sink.dead_letters[0]
    assert audit["topic"] == "test.events"
    assert audit["partition"] == 2
    assert audit["offset"] == 17
    assert audit["key"] == "ORD-BAD"
    assert audit["errors"] == ["invalid_json"]
    assert audit["payload"] == raw.decode()


def test_invalid_payload_reports_validation_reason_in_dlq_header() -> None:
    consumer, _, dlq, sink = make_consumer()
    payload = json.loads(
        generate_batch(1, seed=1, duplicate_rate=0, invalid_rate=0, malformed_rate=0)[0].value
    )
    payload["venue_id"] = "V99"
    payload["items"][0]["quantity"] = -2
    raw = json.dumps(payload).encode()
    message = FakeMessage("test.events", 1, 9, payload["order_id"].encode(), raw)

    assert consumer.process_message(message) == "dead_letter"

    reason = dlq.produced[0]["headers"]["x-error-reason"].decode()
    assert "unknown_venue" in reason
    assert "items[0].invalid_quantity" in reason
    assert sink.dead_letters[0]["errors"] == ["unknown_venue", "items[0].invalid_quantity"]
    assert consumer.stats.dead_lettered == 1


def test_dlq_publish_failure_raises_and_does_not_audit() -> None:
    consumer, _, _, sink = make_consumer(dlq_fail=True)
    message = FakeMessage("test.events", 0, 1, b"bad", b"not-json")

    with pytest.raises(DlqPublishError, match="Could not enqueue dead letter"):
        consumer.process_message(message)

    assert consumer.stats.dead_lettered == 0
    assert sink.dead_letters == []


def test_run_commits_offsets_and_stops_at_max_messages() -> None:
    valid = valid_message(offset=10)
    duplicate = valid_message(offset=11)
    invalid = FakeMessage("test.events", 0, 12, b"bad", b"not-json")
    consumer, fake_consumer, dlq, sink = make_consumer([[valid, duplicate, invalid]])

    stats = consumer.run(max_messages=3, idle_timeout_seconds=1.0)

    assert stats.consumed == 3
    assert stats.inserted == 1
    assert stats.duplicates == 1
    assert stats.dead_lettered == 1
    assert fake_consumer.committed == [(0, 10), (0, 11), (0, 12)]
    assert len(sink.orders) == 1
    assert len(dlq.produced) == 1

    consumer.close()
    assert fake_consumer.closed is True
    assert sink.closed is True


def test_failed_processing_does_not_commit_offset() -> None:
    consumer, fake_consumer, _, sink = make_consumer([[valid_message(offset=3)]])
    sink.fail_on_insert = True

    with pytest.raises(RuntimeError, match="database down"):
        consumer.run(max_messages=1, idle_timeout_seconds=1.0)

    assert fake_consumer.committed == []
    assert consumer.stats.consumed == 0


def test_idle_timeout_exits_when_no_messages_arrive() -> None:
    consumer, fake_consumer, _, _ = make_consumer([])

    stats = consumer.run(idle_timeout_seconds=0.05)

    assert stats.consumed == 0
    assert fake_consumer.committed == []


def test_empty_message_value_is_dead_lettered() -> None:
    consumer, _, dlq, sink = make_consumer()
    message = FakeMessage("test.events", 0, 4, None, None)

    assert consumer.process_message(message) == "dead_letter"
    assert dlq.produced[0]["value"] == b""
    assert sink.dead_letters[0]["payload"] == ""
    assert sink.dead_letters[0]["errors"] == ["invalid_json"]
