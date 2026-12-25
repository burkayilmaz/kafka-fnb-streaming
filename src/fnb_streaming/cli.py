"""Command-line interface for the F&B POS streaming pipeline."""

from __future__ import annotations

import argparse
import json
import logging
import signal
import sys
import threading
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path

from fnb_streaming.config import StreamConfig
from fnb_streaming.consumer import PosConsumer
from fnb_streaming.kafka_admin import ensure_topics
from fnb_streaming.producer import produce_demo_batch
from fnb_streaming.replay import DlqReplayer, ReplayError, parse_fix
from fnb_streaming.sink import PostgresSink

logger = logging.getLogger(__name__)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="fnb-stream",
        description="Kafka F&B POS event producer/consumer with DLQ and PostgreSQL sink.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    def add_config_args(command_parser: argparse.ArgumentParser) -> None:
        command_parser.add_argument("--bootstrap", default=None, help="Kafka bootstrap servers")
        command_parser.add_argument("--topic", default=None, help="POS events topic")
        command_parser.add_argument("--dlq-topic", default=None, help="Dead-letter topic")
        command_parser.add_argument("--group", default=None, help="Consumer group id")
        command_parser.add_argument("--dsn", default=None, help="PostgreSQL DSN")

    init_parser = subparsers.add_parser(
        "init", help="Apply PostgreSQL schema and create Kafka topics (idempotent)"
    )
    add_config_args(init_parser)

    init_db_parser = subparsers.add_parser("init-db", help="Apply PostgreSQL schema only")
    init_db_parser.add_argument("--dsn", default=None, help="PostgreSQL DSN")

    init_topics_parser = subparsers.add_parser(
        "init-topics", help="Create Kafka topics only (idempotent)"
    )
    init_topics_parser.add_argument("--bootstrap", default=None)
    init_topics_parser.add_argument("--topic", default=None)
    init_topics_parser.add_argument("--dlq-topic", default=None)

    produce_parser = subparsers.add_parser(
        "produce", help="Produce a deterministic synthetic batch of POS events"
    )
    produce_parser.add_argument("--bootstrap", default=None)
    produce_parser.add_argument("--topic", default=None)
    produce_parser.add_argument("--events", type=int, default=200, help="Primary event count")
    produce_parser.add_argument("--seed", type=int, default=42)
    produce_parser.add_argument(
        "--start-index",
        type=int,
        default=1,
        help="First event/order index; use an offset above previous batches to create new IDs",
    )
    produce_parser.add_argument(
        "--start-time",
        default=None,
        help="ISO timestamp base for generated events (default 2026-09-01T00:00:00Z)",
    )
    produce_parser.add_argument("--duplicate-rate", type=float, default=0.06)
    produce_parser.add_argument("--invalid-rate", type=float, default=0.08)
    produce_parser.add_argument("--malformed-rate", type=float, default=0.02)
    produce_parser.add_argument("--interval-ms", type=int, default=0)
    produce_parser.add_argument("--dry-run", action="store_true")

    consume_parser = subparsers.add_parser(
        "consume", help="Consume events, route invalid ones to DLQ and sink valid ones"
    )
    add_config_args(consume_parser)
    consume_parser.add_argument("--max-messages", type=int, default=None)
    consume_parser.add_argument("--idle-timeout", type=float, default=None)
    consume_parser.add_argument("--poll-timeout", type=float, default=None)
    consume_parser.add_argument("--batch-size", type=int, default=None)

    summary_parser = subparsers.add_parser("summary", help="Print sink counts from PostgreSQL")
    summary_parser.add_argument("--dsn", default=None, help="PostgreSQL DSN")

    dlq_parser = subparsers.add_parser("dlq", help="Inspect, fix and replay dead letters")
    dlq_subparsers = dlq_parser.add_subparsers(dest="dlq_command", required=True)

    dlq_list_parser = dlq_subparsers.add_parser(
        "list", help="List dead letters from the PostgreSQL audit table"
    )
    dlq_list_parser.add_argument("--dsn", default=None, help="PostgreSQL DSN")
    dlq_list_parser.add_argument("--limit", type=int, default=50)
    dlq_list_parser.add_argument("--error", default=None, help="Only this error code")
    dlq_list_parser.add_argument(
        "--unreplayed", action="store_true", help="Only dead letters without a replay"
    )
    dlq_list_parser.add_argument(
        "--full", action="store_true", help="Include full payloads instead of previews"
    )

    dlq_show_parser = dlq_subparsers.add_parser(
        "show", help="Show one dead letter with its full payload"
    )
    dlq_show_parser.add_argument("id", type=int)
    dlq_show_parser.add_argument("--dsn", default=None, help="PostgreSQL DSN")

    dlq_replay_parser = dlq_subparsers.add_parser(
        "replay", help="Validate fixed dead letters and re-produce them to the main topic"
    )
    add_config_args(dlq_replay_parser)
    selection = dlq_replay_parser.add_mutually_exclusive_group(required=True)
    selection.add_argument(
        "--id",
        type=int,
        action="append",
        dest="ids",
        metavar="ID",
        help="Dead letter id (repeatable)",
    )
    selection.add_argument("--all", action="store_true", help="Select all dead letters")
    selection.add_argument("--error", default=None, help="Select dead letters with this error code")
    dlq_replay_parser.add_argument(
        "--fix",
        action="append",
        default=[],
        metavar="PATH=VALUE",
        help="Patch a payload field, e.g. venue_id=V01 or items[0].quantity=2 (repeatable)",
    )
    dlq_replay_parser.add_argument(
        "--payload-file",
        default=None,
        help="Use this file as the corrected payload (only when replaying one dead letter)",
    )
    dlq_replay_parser.add_argument("--dry-run", action="store_true")
    dlq_replay_parser.add_argument(
        "--include-replayed",
        action="store_true",
        help="Replay dead letters that already have a replay record",
    )

    return parser


def _config_from_args(args: argparse.Namespace) -> StreamConfig:
    mapping = {
        "bootstrap": "bootstrap_servers",
        "topic": "topic",
        "dlq_topic": "dlq_topic",
        "group": "group_id",
        "dsn": "postgres_dsn",
        "poll_timeout": "poll_timeout_seconds",
        "batch_size": "batch_size",
    }
    overrides = {}
    for attr, field in mapping.items():
        value = getattr(args, attr, None)
        if value is not None:
            overrides[field] = value
    return StreamConfig.from_env().with_overrides(**overrides)


def _parse_start_time(value: str | None) -> datetime | None:
    if value is None:
        return None
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _init_db(dsn: str) -> None:
    sink = PostgresSink(dsn)
    try:
        sink.ensure_schema()
    finally:
        sink.close()


def _cmd_init(args: argparse.Namespace) -> int:
    config = _config_from_args(args)
    _init_db(config.postgres_dsn)
    topics = ensure_topics(
        config.bootstrap_servers,
        {config.topic: config.topic_partitions, config.dlq_topic: config.dlq_partitions},
    )
    print(json.dumps({"postgres": "schema_ready", "topics": topics}, indent=2))
    return 0


def _cmd_produce(args: argparse.Namespace) -> int:
    config = _config_from_args(args)
    summary = produce_demo_batch(
        config,
        n_events=args.events,
        seed=args.seed,
        start_index=args.start_index,
        start_time=_parse_start_time(args.start_time),
        duplicate_rate=args.duplicate_rate,
        invalid_rate=args.invalid_rate,
        malformed_rate=args.malformed_rate,
        interval_ms=args.interval_ms,
        dry_run=args.dry_run,
    )
    print(json.dumps(summary, indent=2))
    return 0


def _cmd_consume(args: argparse.Namespace) -> int:
    config = _config_from_args(args)
    stop_event = threading.Event()

    def _request_stop(signum, frame) -> None:  # noqa: ANN001
        logger.info("Received signal %s; finishing current batch", signum)
        stop_event.set()

    if threading.current_thread() is threading.main_thread():
        signal.signal(signal.SIGINT, _request_stop)
        signal.signal(signal.SIGTERM, _request_stop)

    consumer = PosConsumer(config)
    try:
        consumer.ensure_ready()
        stats = consumer.run(
            max_messages=args.max_messages,
            idle_timeout_seconds=args.idle_timeout,
            stop_event=stop_event,
        )
    finally:
        consumer.close()

    print(
        json.dumps(
            {
                "topic": config.topic,
                "dlq_topic": config.dlq_topic,
                "group_id": config.group_id,
                "stats": stats.as_dict(),
            },
            indent=2,
        )
    )
    return 0


def _cmd_summary(args: argparse.Namespace) -> int:
    config = _config_from_args(args)
    sink = PostgresSink(config.postgres_dsn)
    try:
        summary = sink.summary()
    finally:
        sink.close()
    print(json.dumps(summary, indent=2))
    return 0


def _truncate(text: str, limit: int = 120) -> str:
    if len(text) <= limit:
        return text
    return text[: limit - 3] + "..."


def _cmd_dlq(args: argparse.Namespace) -> int:
    if args.dlq_command == "list":
        config = _config_from_args(args)
        sink = PostgresSink(config.postgres_dsn)
        try:
            records = sink.list_dead_letters(
                limit=args.limit,
                error=args.error,
                include_replayed=not args.unreplayed,
            )
        finally:
            sink.close()
        if not args.full:
            for record in records:
                record["payload"] = _truncate(record["payload"])
        print(json.dumps(records, indent=2))
        return 0

    if args.dlq_command == "show":
        config = _config_from_args(args)
        sink = PostgresSink(config.postgres_dsn)
        try:
            record = sink.get_dead_letter(args.id)
        finally:
            sink.close()
        if record is None:
            raise ReplayError(f"Dead letter id={args.id} not found")
        print(json.dumps(record, indent=2))
        return 0

    if args.dlq_command == "replay":
        config = _config_from_args(args)
        fixes = [parse_fix(spec) for spec in args.fix]
        payload_text: str | None = None
        if args.payload_file is not None:
            try:
                payload_text = Path(args.payload_file).read_text(encoding="utf-8")
            except OSError as exc:
                raise ReplayError(
                    f"Could not read --payload-file {args.payload_file}: {exc}"
                ) from exc

        sink = PostgresSink(config.postgres_dsn)
        replayer: DlqReplayer | None = None
        try:
            if args.ids:
                records = []
                for dead_letter_id in dict.fromkeys(args.ids):
                    record = sink.get_dead_letter(dead_letter_id)
                    if record is None:
                        raise ReplayError(f"Dead letter id={dead_letter_id} not found")
                    records.append(record)
            else:
                records = sink.list_dead_letters(limit=None, error=args.error)
            if payload_text is not None and len(records) != 1:
                raise ReplayError(
                    "--payload-file can only be used when replaying exactly one dead letter"
                )
            replayer = DlqReplayer(config, sink=sink)
            summary = replayer.replay_dead_letters(
                records,
                fixes=fixes,
                payload_text=payload_text,
                dry_run=args.dry_run,
                include_replayed=args.include_replayed,
            )
        finally:
            if replayer is not None:
                replayer.close()
            else:
                sink.close()

        print(json.dumps(summary, indent=2))
        return 0 if summary["invalid"] == 0 else 1

    raise ReplayError(f"Unknown dlq command: {args.dlq_command}")


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    logging.basicConfig(
        stream=sys.stderr,
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    logging.getLogger("confluent_kafka").setLevel(logging.WARNING)

    try:
        if args.command == "init":
            return _cmd_init(args)
        if args.command == "init-db":
            _init_db(_config_from_args(args).postgres_dsn)
            print(json.dumps({"postgres": "schema_ready"}, indent=2))
            return 0
        if args.command == "init-topics":
            config = _config_from_args(args)
            topics = ensure_topics(
                config.bootstrap_servers,
                {config.topic: config.topic_partitions, config.dlq_topic: config.dlq_partitions},
            )
            print(json.dumps({"topics": topics}, indent=2))
            return 0
        if args.command == "produce":
            return _cmd_produce(args)
        if args.command == "consume":
            return _cmd_consume(args)
        if args.command == "summary":
            return _cmd_summary(args)
        if args.command == "dlq":
            return _cmd_dlq(args)
    except Exception as exc:  # noqa: BLE001 - CLI should return a clean non-zero exit
        logger.error("%s", exc)
        return 1
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
