"""Dead-letter replay: inspect, patch and re-produce rejected POS messages.

Dead letters stay untouched in the DLQ topic and ``ops.dead_letters`` audit table. A replay
validates a (possibly fixed) payload with the same pure validator as the consumer, produces
it back to the main topic with replay headers and records the delivery in
``ops.dead_letter_replays``.
"""

from __future__ import annotations

import copy
import json
import logging
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from confluent_kafka import Producer

from fnb_streaming.config import StreamConfig
from fnb_streaming.models import OrderEvent
from fnb_streaming.sink import PostgresSink
from fnb_streaming.validation import validate_event

logger = logging.getLogger(__name__)

_KEY_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_INDEX_RE = re.compile(r"\[(\d+)\]")


class ReplayError(RuntimeError):
    """Raised when a dead letter cannot be fixed, validated or re-produced."""


@dataclass(frozen=True)
class Fix:
    """One ``PATH=VALUE`` patch to apply to a JSON payload before replay."""

    spec: str
    path: str
    tokens: tuple[str | int, ...]
    value: Any


@dataclass(frozen=True)
class ReplayPlan:
    """Validated (or still-invalid) outcome of fixing one dead letter."""

    dead_letter_id: int
    payload: bytes
    key: bytes
    event: OrderEvent | None
    errors: tuple[str, ...]
    fixes: tuple[str, ...]

    @property
    def valid(self) -> bool:
        return self.event is not None and not self.errors


def _reject_json_constant(value: str) -> Any:
    raise ValueError(f"non-finite JSON number: {value}")


def _parse_fix_path(path: str) -> tuple[str | int, ...]:
    match = _KEY_RE.match(path)
    if match is None:
        raise ValueError("path must start with a field name")
    tokens: list[str | int] = [match.group(0)]
    pos = match.end()
    while pos < len(path):
        char = path[pos]
        if char == ".":
            key_match = _KEY_RE.match(path, pos + 1)
            if key_match is None:
                raise ValueError(f"expected field name at position {pos + 1}")
            tokens.append(key_match.group(0))
            pos = key_match.end()
        elif char == "[":
            index_match = _INDEX_RE.match(path, pos)
            if index_match is None:
                raise ValueError(f"expected [index] at position {pos}")
            tokens.append(int(index_match.group(1)))
            pos = index_match.end()
        else:
            raise ValueError(f"unexpected character {char!r} at position {pos}")
    return tuple(tokens)


def _coerce_fix_value(raw: str) -> Any:
    """Parse a fix value as JSON when possible, otherwise keep it as a raw string."""
    try:
        return json.loads(raw, parse_constant=_reject_json_constant)
    except ValueError:
        return raw


def parse_fix(spec: str) -> Fix:
    """Parse ``PATH=VALUE`` into a :class:`Fix` (e.g. ``venue_id=V01``)."""
    if "=" not in spec:
        raise ReplayError(f"Invalid fix {spec!r}: expected PATH=VALUE")
    path, raw_value = spec.split("=", 1)
    path = path.strip()
    if not path:
        raise ReplayError(f"Invalid fix {spec!r}: path is empty")
    try:
        tokens = _parse_fix_path(path)
    except ValueError as exc:
        raise ReplayError(f"Invalid fix path {path!r}: {exc}") from exc
    return Fix(spec=spec, path=path, tokens=tokens, value=_coerce_fix_value(raw_value))


def _set_path(payload: dict[str, Any], tokens: Sequence[str | int], value: Any) -> None:
    current: Any = payload
    for position, token in enumerate(tokens[:-1]):
        if isinstance(token, str):
            if not isinstance(current, dict) or token not in current:
                raise ValueError(f"field {token!r} not found at step {position + 1}")
            current = current[token]
        else:
            if not isinstance(current, list) or not (0 <= token < len(current)):
                raise ValueError(f"list index {token} out of range at step {position + 1}")
            current = current[token]

    last = tokens[-1]
    if isinstance(last, str):
        if not isinstance(current, dict):
            raise ValueError(f"cannot set field {last!r} on a non-object value")
        current[last] = value
        return
    if not isinstance(current, list) or not (0 <= last < len(current)):
        raise ValueError(f"list index {last} out of range")
    current[last] = value


def apply_fixes(payload_text: str, fixes: Sequence[Fix]) -> tuple[str, tuple[str, ...]]:
    """Apply fixes to a JSON object payload and return the serialized result."""
    if not fixes:
        return payload_text, ()
    try:
        payload = json.loads(payload_text, parse_constant=_reject_json_constant)
    except ValueError as exc:
        raise ReplayError(
            "Dead-letter payload is not valid JSON; provide a corrected payload with "
            "--payload-file instead of --fix"
        ) from exc
    if not isinstance(payload, dict):
        raise ReplayError("Dead-letter payload is not a JSON object; use --payload-file")

    patched = copy.deepcopy(payload)
    for fix in fixes:
        try:
            _set_path(patched, fix.tokens, copy.deepcopy(fix.value))
        except ValueError as exc:
            raise ReplayError(f"Could not apply fix {fix.spec!r}: {exc}") from exc
    try:
        text = json.dumps(patched, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    except ValueError as exc:
        raise ReplayError(f"Fixed payload is not valid JSON: {exc}") from exc
    return text, tuple(fix.spec for fix in fixes)


def plan_replay(
    dead_letter: Mapping[str, Any],
    *,
    fixes: Sequence[Fix] = (),
    payload_text: str | None = None,
) -> ReplayPlan:
    """Build a validated replay payload from one dead-letter record."""
    base_text = dead_letter["payload"] if payload_text is None else payload_text
    fixed_text, applied = apply_fixes(str(base_text), fixes)
    event, errors = validate_event(fixed_text)

    key_text = dead_letter.get("key")
    if key_text:
        key = str(key_text).encode("utf-8")
    elif event is not None:
        key = event.order_id.encode("utf-8")
    else:
        key = b""

    return ReplayPlan(
        dead_letter_id=int(dead_letter["id"]),
        payload=fixed_text.encode("utf-8"),
        key=key,
        event=event,
        errors=tuple(errors),
        fixes=applied,
    )


class DlqReplayer:
    """Validate fixed dead letters, produce them to the main topic and audit each replay."""

    def __init__(
        self,
        config: StreamConfig,
        *,
        sink: Any | None = None,
        producer: Any | None = None,
    ) -> None:
        self.config = config
        self._sink = sink if sink is not None else PostgresSink(config.postgres_dsn)
        self._producer = (
            producer
            if producer is not None
            else Producer(
                {
                    "bootstrap.servers": config.bootstrap_servers,
                    "client.id": f"{config.group_id}-replay-producer",
                    "enable.idempotence": True,
                    "acks": "all",
                    "message.timeout.ms": 15000,
                }
            )
        )
        self._delivery_errors: list[str] = []

    def _on_delivery(self, err, msg) -> None:  # noqa: ANN001 - confluent callback
        if err is not None:
            self._delivery_errors.append(str(err))
            logger.error("Replay delivery failed for key=%s: %s", msg.key(), err)

    def _publish(self, plan: ReplayPlan, record: Mapping[str, Any]) -> None:
        headers = [
            ("x-replay-dead-letter-id", str(plan.dead_letter_id).encode("utf-8")),
            ("x-replay-source-topic", str(record["source_topic"]).encode("utf-8")),
            ("x-replay-source-partition", str(record["source_partition"]).encode("utf-8")),
            ("x-replay-source-offset", str(record["source_offset"]).encode("utf-8")),
        ]
        try:
            self._producer.produce(
                self.config.topic,
                key=plan.key,
                value=plan.payload,
                headers=headers,
                callback=self._on_delivery,
            )
        except Exception as exc:
            raise ReplayError(
                f"Could not enqueue replay for dead letter id={plan.dead_letter_id}: {exc}"
            ) from exc

        remaining = self._producer.flush(15)
        if remaining > 0 or self._delivery_errors:
            errors = list(self._delivery_errors)
            self._delivery_errors.clear()
            raise ReplayError(
                f"Replay delivery failed for dead letter id={plan.dead_letter_id}: "
                f"remaining={remaining}, errors={errors}"
            )

    def replay_dead_letters(
        self,
        records: Sequence[Mapping[str, Any]],
        *,
        fixes: Sequence[Fix] = (),
        payload_text: str | None = None,
        dry_run: bool = False,
        include_replayed: bool = False,
    ) -> dict[str, Any]:
        """Replay the selected dead letters and return a JSON-ready summary."""
        results: list[dict[str, Any]] = []
        planned = replayed = skipped = invalid = 0

        for record in records:
            dead_letter_id = int(record["id"])
            if int(record.get("replay_count") or 0) > 0 and not include_replayed:
                skipped += 1
                results.append(
                    {
                        "id": dead_letter_id,
                        "status": "skipped_already_replayed",
                        "event_id": None,
                        "order_id": None,
                        "errors": list(record.get("errors") or []),
                        "fixes": [],
                    }
                )
                continue

            plan = plan_replay(record, fixes=fixes, payload_text=payload_text)
            if not plan.valid:
                invalid += 1
                results.append(
                    {
                        "id": dead_letter_id,
                        "status": "invalid",
                        "event_id": None,
                        "order_id": None,
                        "errors": list(plan.errors),
                        "fixes": list(plan.fixes),
                    }
                )
                continue

            assert plan.event is not None
            if dry_run:
                planned += 1
                results.append(
                    {
                        "id": dead_letter_id,
                        "status": "would_replay",
                        "event_id": plan.event.event_id,
                        "order_id": plan.event.order_id,
                        "errors": [],
                        "fixes": list(plan.fixes),
                    }
                )
                continue

            self._publish(plan, record)
            self._sink.record_replay(
                dead_letter_id=dead_letter_id,
                event_id=plan.event.event_id,
                order_id=plan.event.order_id,
                replayed_payload=plan.payload.decode("utf-8"),
            )
            planned += 1
            replayed += 1
            results.append(
                {
                    "id": dead_letter_id,
                    "status": "replayed",
                    "event_id": plan.event.event_id,
                    "order_id": plan.event.order_id,
                    "errors": [],
                    "fixes": list(plan.fixes),
                }
            )

        return {
            "topic": self.config.topic,
            "dry_run": dry_run,
            "selected": len(records),
            "planned": planned,
            "replayed": replayed,
            "skipped": skipped,
            "invalid": invalid,
            "results": results,
        }

    def close(self) -> None:
        try:
            self._producer.flush(10)
        finally:
            self._sink.close()

    def __enter__(self) -> DlqReplayer:
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()
