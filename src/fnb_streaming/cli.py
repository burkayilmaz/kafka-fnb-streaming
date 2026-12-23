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

from fnb_streaming.config import StreamConfig
from fnb_streaming.consumer import PosConsumer
from fnb_streaming.kafka_admin import ensure_topics
from fnb_streaming.producer import produce_demo_batch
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
    except Exception as exc:  # noqa: BLE001 - CLI should return a clean non-zero exit
        logger.error("%s", exc)
        return 1
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
