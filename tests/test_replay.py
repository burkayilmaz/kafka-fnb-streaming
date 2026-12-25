from __future__ import annotations

import json
from types import SimpleNamespace
from typing import Any

import pytest

from fnb_streaming.cli import build_parser
from fnb_streaming.config import StreamConfig
from fnb_streaming.generator import generate_batch
from fnb_streaming.replay import (
    DlqReplayer,
    ReplayError,
    apply_fixes,
    parse_fix,
    plan_replay,
)


def valid_payload() -> dict[str, Any]:
    message = generate_batch(
        1, seed=1, duplicate_rate=0, invalid_rate=0, malformed_rate=0
    )[0]
    return json.loads(message.value)


def payload_with(**changes: Any) -> dict[str, Any]:
    payload = valid_payload()
    payload.update(changes)
    return payload


def dead_letter_record(
    payload: str | dict[str, Any],
    *,
    dead_letter_id: int = 1,
    key: str | None = "ORD-0000001",
    errors: list[str] | None = None,
    replay_count: int = 0,
) -> dict[str, Any]:
    text = payload if isinstance(payload, str) else json.dumps(payload, separators=(",", ":"))
    return {
        "id": dead_letter_id,
        "source_topic": "pos.order-events",
        "source_partition": 2,
        "source_offset": 17,
        "key": key,
        "payload": text,
        "errors": errors if errors is not None else ["unknown_venue"],
        "created_at": "2026-12-25T00:00:00+00:00",
        "replay_count": replay_count,
        "last_replayed_at": None,
    }


class FakeReplayProducer:
    def __init__(
        self,
        *,
        fail_produce: bool = False,
        delivery_error: str | None = None,
        flush_remaining: int = 0,
    ) -> None:
        self.fail_produce = fail_produce
        self.delivery_error = delivery_error
        self.flush_remaining = flush_remaining
        self.produced: list[dict[str, Any]] = []

    def produce(
        self,
        topic: str,
        key: bytes | None = None,
        value: bytes | None = None,
        headers: list[tuple[str, bytes]] | None = None,
        callback=None,  # noqa: ANN001
    ) -> None:
        if self.fail_produce:
            raise RuntimeError("broker down")
        self.produced.append(
            {
                "topic": topic,
                "key": key,
                "value": value,
                "headers": dict(headers or []),
            }
        )
        if callback is not None:
            error = self.delivery_error
            callback(error, SimpleNamespace(key=lambda: key))

    def flush(self, timeout: float) -> int:
        return self.flush_remaining


class FakeReplaySink:
    def __init__(self) -> None:
        self.replays: list[dict[str, Any]] = []
        self.closed = False

    def record_replay(self, **kwargs: Any) -> None:
        self.replays.append(kwargs)

    def close(self) -> None:
        self.closed = True


def make_config() -> StreamConfig:
    return StreamConfig(
        bootstrap_servers="test:9092",
        topic="test.events",
        dlq_topic="test.events.dlq",
        group_id="test-group",
        postgres_dsn="postgresql://unused",
    )


def make_replayer(**producer_kwargs: Any):
    producer = FakeReplayProducer(**producer_kwargs)
    sink = FakeReplaySink()
    replayer = DlqReplayer(make_config(), sink=sink, producer=producer)
    return replayer, producer, sink


def test_parse_fix_parses_paths_and_json_values() -> None:
    assert parse_fix("venue_id=V01").value == "V01"
    assert parse_fix("venue_id=V01").tokens == ("venue_id",)
    assert parse_fix("table_size=4").value == 4
    assert parse_fix('channel="Takeaway"').value == "Takeaway"
    assert parse_fix("customer_id=null").value is None
    assert parse_fix("discount_pct=0.2").value == 0.2

    nested = parse_fix("items[0].quantity=2")
    assert nested.tokens == ("items", 0, "quantity")
    assert nested.value == 2


@pytest.mark.parametrize(
    ("spec", "message"),
    [
        ("venue_id", "expected PATH=VALUE"),
        ("=V01", "path is empty"),
        ("1venue=V01", "path must start with a field name"),
        ("items[abc].quantity=1", "expected \\[index\\]"),
        ("items[0].=1", "expected field name"),
        ("items[0]quantity=1", "unexpected character"),
    ],
)
def test_parse_fix_rejects_invalid_specs(spec: str, message: str) -> None:
    with pytest.raises(ReplayError, match=message):
        parse_fix(spec)


def test_apply_fixes_patches_nested_fields_without_mutating_input() -> None:
    payload = payload_with(venue_id="V99")
    text = json.dumps(payload)

    fixed_text, applied = apply_fixes(
        text,
        [parse_fix("venue_id=V01"), parse_fix("items[0].quantity=7")],
    )

    fixed = json.loads(fixed_text)
    assert fixed["venue_id"] == "V01"
    assert fixed["items"][0]["quantity"] == 7
    assert payload["venue_id"] == "V99"
    assert applied == ("venue_id=V01", "items[0].quantity=7")


def test_apply_fixes_errors_are_explicit() -> None:
    with pytest.raises(ReplayError, match="not valid JSON"):
        apply_fixes('{"event_id": "broken"', [parse_fix("venue_id=V01")])

    with pytest.raises(ReplayError, match="not a JSON object"):
        apply_fixes("[1, 2, 3]", [parse_fix("venue_id=V01")])

    with pytest.raises(ReplayError, match="out of range"):
        apply_fixes(json.dumps(valid_payload()), [parse_fix("items[99].quantity=1")])

    with pytest.raises(ReplayError, match="not found"):
        apply_fixes(json.dumps(valid_payload()), [parse_fix("items[0].nope.value=1")])


def test_plan_replay_validates_before_and_after_fix() -> None:
    payload = payload_with(venue_id="V99")
    record = dead_letter_record(payload)

    invalid_plan = plan_replay(record)
    assert invalid_plan.valid is False
    assert invalid_plan.errors == ("unknown_venue",)
    assert invalid_plan.fixes == ()

    fixed_plan = plan_replay(record, fixes=[parse_fix("venue_id=V01")])
    assert fixed_plan.valid is True
    assert fixed_plan.errors == ()
    assert fixed_plan.event is not None
    assert fixed_plan.event.venue_id == "V01"
    assert fixed_plan.event.order_id == payload["order_id"]
    assert fixed_plan.key == b"ORD-0000001"
    assert fixed_plan.fixes == ("venue_id=V01",)
    assert json.loads(fixed_plan.payload)["venue_id"] == "V01"


def test_plan_replay_accepts_payload_override_and_key_fallback() -> None:
    payload = valid_payload()
    record = dead_letter_record(
        '{"event_id": "evt-broken"', key=None, errors=["invalid_json"]
    )

    broken_plan = plan_replay(record)
    assert broken_plan.valid is False
    assert broken_plan.errors == ("invalid_json",)
    assert broken_plan.key == b""

    fixed_plan = plan_replay(record, payload_text=json.dumps(payload))
    assert fixed_plan.valid is True
    assert fixed_plan.event is not None
    assert fixed_plan.key == payload["order_id"].encode()
    assert json.loads(fixed_plan.payload)["event_id"] == payload["event_id"]


def test_replayer_fixes_and_produces_to_main_topic_with_headers() -> None:
    replayer, producer, sink = make_replayer()
    payload = payload_with(venue_id="V99")
    record = dead_letter_record(payload)

    summary = replayer.replay_dead_letters([record], fixes=[parse_fix("venue_id=V01")])

    assert summary == {
        "topic": "test.events",
        "dry_run": False,
        "selected": 1,
        "planned": 1,
        "replayed": 1,
        "skipped": 0,
        "invalid": 0,
        "results": [
            {
                "id": 1,
                "status": "replayed",
                "event_id": payload["event_id"],
                "order_id": payload["order_id"],
                "errors": [],
                "fixes": ["venue_id=V01"],
            }
        ],
    }
    assert len(producer.produced) == 1
    produced = producer.produced[0]
    assert produced["topic"] == "test.events"
    assert produced["key"] == b"ORD-0000001"
    assert json.loads(produced["value"])["venue_id"] == "V01"
    headers = produced["headers"]
    assert headers["x-replay-dead-letter-id"] == b"1"
    assert headers["x-replay-source-topic"] == b"pos.order-events"
    assert headers["x-replay-source-partition"] == b"2"
    assert headers["x-replay-source-offset"] == b"17"

    assert len(sink.replays) == 1
    assert sink.replays[0]["dead_letter_id"] == 1
    assert sink.replays[0]["event_id"] == payload["event_id"]
    assert sink.replays[0]["order_id"] == payload["order_id"]
    assert sink.replays[0]["replayed_payload"] == produced["value"].decode()

    replayer.close()
    assert sink.closed is True


def test_replayer_dry_run_plans_without_producing_or_auditing() -> None:
    replayer, producer, sink = make_replayer()
    record = dead_letter_record(payload_with(venue_id="V99"))

    summary = replayer.replay_dead_letters(
        [record], fixes=[parse_fix("venue_id=V01")], dry_run=True
    )

    assert summary["dry_run"] is True
    assert summary["planned"] == 1
    assert summary["replayed"] == 0
    assert summary["results"][0]["status"] == "would_replay"
    assert producer.produced == []
    assert sink.replays == []


def test_replayer_reports_invalid_records_and_only_produces_valid_ones() -> None:
    replayer, producer, sink = make_replayer()
    fixable = dead_letter_record(payload_with(venue_id="V99"), dead_letter_id=1)
    unfixable = dead_letter_record(
        payload_with(order_id=""), dead_letter_id=2, errors=["missing_order_id"]
    )

    summary = replayer.replay_dead_letters(
        [fixable, unfixable], fixes=[parse_fix("venue_id=V01")]
    )

    assert summary["selected"] == 2
    assert summary["planned"] == 1
    assert summary["replayed"] == 1
    assert summary["invalid"] == 1
    statuses = {item["id"]: item for item in summary["results"]}
    assert statuses[1]["status"] == "replayed"
    assert statuses[2] == {
        "id": 2,
        "status": "invalid",
        "event_id": None,
        "order_id": None,
        "errors": ["missing_order_id"],
        "fixes": ["venue_id=V01"],
    }
    assert len(producer.produced) == 1
    assert len(sink.replays) == 1


def test_replayer_skips_already_replayed_unless_requested() -> None:
    replayer, producer, sink = make_replayer()
    record = dead_letter_record(
        payload_with(venue_id="V99"), replay_count=1, errors=["unknown_venue"]
    )
    fixes = [parse_fix("venue_id=V01")]

    skipped = replayer.replay_dead_letters([record], fixes=fixes)
    assert skipped["skipped"] == 1
    assert skipped["planned"] == 0
    assert skipped["replayed"] == 0
    assert skipped["results"][0]["status"] == "skipped_already_replayed"
    assert producer.produced == []
    assert sink.replays == []

    replayed = replayer.replay_dead_letters([record], fixes=fixes, include_replayed=True)
    assert replayed["replayed"] == 1
    assert len(producer.produced) == 1
    assert len(sink.replays) == 1


def test_replayer_uses_payload_override_for_malformed_json() -> None:
    replayer, producer, _ = make_replayer()
    record = dead_letter_record(
        '{"event_id": "evt-broken"', key=None, errors=["invalid_json"]
    )
    payload = valid_payload()

    summary = replayer.replay_dead_letters([record], payload_text=json.dumps(payload))

    assert summary["replayed"] == 1
    produced = producer.produced[0]
    assert produced["key"] == payload["order_id"].encode()
    assert json.loads(produced["value"])["event_id"] == payload["event_id"]


def test_replayer_raises_on_delivery_failure_without_recording_replay() -> None:
    record = dead_letter_record(payload_with(venue_id="V99"))
    fixes = [parse_fix("venue_id=V01")]

    replayer, _, sink = make_replayer(fail_produce=True)
    with pytest.raises(ReplayError, match="Could not enqueue replay"):
        replayer.replay_dead_letters([record], fixes=fixes)
    assert sink.replays == []

    replayer, _, sink = make_replayer(delivery_error="broker refused")
    with pytest.raises(ReplayError, match="Replay delivery failed"):
        replayer.replay_dead_letters([record], fixes=fixes)
    assert sink.replays == []

    replayer, _, sink = make_replayer(flush_remaining=1)
    with pytest.raises(ReplayError, match="remaining=1"):
        replayer.replay_dead_letters([record], fixes=fixes)
    assert sink.replays == []


def test_cli_parser_accepts_dlq_commands() -> None:
    parser = build_parser()

    replay_args = parser.parse_args(
        [
            "dlq",
            "replay",
            "--all",
            "--fix",
            "venue_id=V01",
            "--fix",
            "items[0].quantity=2",
            "--dry-run",
            "--include-replayed",
        ]
    )
    assert replay_args.command == "dlq"
    assert replay_args.dlq_command == "replay"
    assert replay_args.all is True
    assert replay_args.fix == ["venue_id=V01", "items[0].quantity=2"]
    assert replay_args.dry_run is True
    assert replay_args.include_replayed is True

    list_args = parser.parse_args(
        ["dlq", "list", "--error", "unknown_venue", "--unreplayed", "--limit", "10"]
    )
    assert list_args.dlq_command == "list"
    assert list_args.error == "unknown_venue"
    assert list_args.unreplayed is True
    assert list_args.limit == 10

    show_args = parser.parse_args(["dlq", "show", "42"])
    assert show_args.dlq_command == "show"
    assert show_args.id == 42
