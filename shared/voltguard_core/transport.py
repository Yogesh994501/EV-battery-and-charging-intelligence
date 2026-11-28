"""Unified Kafka and Local HTTP-Relay stream transport for Condense & local dev."""

from __future__ import annotations

import json
import logging
import time
from dataclasses import dataclass
from typing import Any

import httpx

from .config import VoltGuardSettings

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ConsumedRecord:
    """Normalized record yielded by both Kafka and Local Relay consumers."""

    topic: str
    key: str | None
    value: bytes
    partition: int = 0
    offset: int = 0


def _build_kafka_base_conf(settings: VoltGuardSettings) -> dict[str, Any]:
    conf: dict[str, Any] = {
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "security.protocol": settings.kafka_security_protocol,
    }
    if settings.kafka_security_protocol.upper().startswith("SASL"):
        conf["sasl.mechanism"] = settings.kafka_sasl_mechanism
        conf["sasl.username"] = settings.kafka_sasl_username
        conf["sasl.password"] = settings.kafka_sasl_password
    return conf


class TopicProducer:
    """Publishes JSON records to either Condense Kafka or the local topic relay."""

    def __init__(self, settings: VoltGuardSettings) -> None:
        self.settings = settings
        self.mode = settings.transport_mode
        self._kafka_producer: Any = None
        self._http: httpx.Client | None = None

        if self.mode == "kafka":
            from confluent_kafka import Producer  # lazy import for local Windows dev without librdkafka

            conf = _build_kafka_base_conf(settings)
            conf.update({"acks": "all", "linger.ms": 10})
            self._kafka_producer = Producer(conf)
        else:
            self._http = httpx.Client(base_url=settings.local_relay_url, timeout=3.0)

    def publish(self, topic: str, key: str | None, payload: dict[str, Any] | bytes) -> None:
        """Serialize JSON if needed and enqueue/send to the target topic."""
        raw = payload if isinstance(payload, bytes) else json.dumps(payload, default=str).encode("utf-8")

        if self.mode == "kafka":
            assert self._kafka_producer is not None
            key_bytes = key.encode("utf-8") if key is not None else None
            for attempt in range(5):
                try:
                    self._kafka_producer.produce(topic=topic, key=key_bytes, value=raw)
                    self._kafka_producer.poll(0)
                    return
                except BufferError:
                    self._kafka_producer.poll(0.1 * (attempt + 1))
            self._kafka_producer.flush(2.0)
            self._kafka_producer.produce(topic=topic, key=key_bytes, value=raw)
            return

        assert self._http is not None
        resp = self._http.post(
            "/publish",
            json={"topic": topic, "key": key, "value": raw.decode("utf-8", errors="replace")},
        )
        resp.raise_for_status()

    def flush(self, timeout: float = 5.0) -> None:
        if self.mode == "kafka" and self._kafka_producer is not None:
            self._kafka_producer.flush(timeout)

    def close(self) -> None:
        self.flush(10.0)
        if self._http is not None:
            self._http.close()


class TopicConsumer:
    """Polls JSON records from either Condense Kafka or the local topic relay."""

    def __init__(
        self,
        settings: VoltGuardSettings,
        topics: list[str],
        group_suffix: str,
        auto_offset_reset: str | None = None,
        earliest_topics: set[str] | None = None,
    ) -> None:
        self.settings = settings
        self.mode = settings.transport_mode
        self.topics = topics
        self.group_id = f"{settings.kafka_consumer_group_prefix}-{group_suffix}"
        self.offset_reset = auto_offset_reset or settings.kafka_auto_offset_reset
        self.earliest_topics = earliest_topics or set()
        self._consumer: Any = None
        self._http: httpx.Client | None = None
        self._pending_offsets: dict[str, int] = {}

        if self.mode == "kafka":
            from confluent_kafka import OFFSET_BEGINNING, Consumer

            conf = _build_kafka_base_conf(settings)
            conf.update(
                {
                    "group.id": self.group_id,
                    "auto.offset.reset": self.offset_reset,
                    "enable.auto.commit": False,
                }
            )
            self._consumer = Consumer(conf)

            def _on_assign(consumer: Any, partitions: list[Any]) -> None:
                if self.earliest_topics:
                    for p in partitions:
                        if p.topic in self.earliest_topics:
                            p.offset = OFFSET_BEGINNING
                consumer.assign(partitions)

            self._consumer.subscribe(topics, on_assign=_on_assign)
        else:
            self._http = httpx.Client(base_url=settings.local_relay_url, timeout=5.0)

    def poll_batch(self, max_records: int = 50, timeout: float = 0.25) -> list[ConsumedRecord]:
        """Poll up to `max_records` without blocking the caller indefinitely."""
        if self.mode == "kafka":
            assert self._consumer is not None
            msgs = self._consumer.consume(num_messages=max_records, timeout=timeout)
            records: list[ConsumedRecord] = []
            for m in msgs:
                if m is None:
                    continue
                if m.error():
                    logger.warning("Kafka consumer error on %s: %s", m.topic(), m.error())
                    continue
                key_val = m.key().decode("utf-8", errors="replace") if m.key() else None
                records.append(
                    ConsumedRecord(
                        topic=m.topic(),
                        key=key_val,
                        value=m.value() or b"",
                        partition=m.partition(),
                        offset=m.offset(),
                    )
                )
            return records

        assert self._http is not None
        try:
            resp = self._http.get(
                "/poll",
                params={
                    "topics": ",".join(self.topics),
                    "group": self.group_id,
                    "reset": self.offset_reset,
                    "earliest_topics": ",".join(sorted(self.earliest_topics)),
                    "limit": max_records,
                },
            )
            resp.raise_for_status()
            items = resp.json().get("records", [])
            records = []
            for item in items:
                self._pending_offsets[item["topic"]] = item["offset"] + 1
                records.append(
                    ConsumedRecord(
                        topic=item["topic"],
                        key=item.get("key"),
                        value=str(item.get("value", "")).encode("utf-8"),
                        partition=0,
                        offset=int(item["offset"]),
                    )
                )
            if not records:
                time.sleep(min(timeout, 0.2))
            return records
        except httpx.HTTPError as exc:
            logger.debug("Local relay poll waiting: %s", exc)
            time.sleep(min(timeout, 0.3))
            return []

    def commit(self) -> None:
        """Commit offsets manually after downstream processing + producer flush."""
        if self.mode == "kafka" and self._consumer is not None:
            try:
                self._consumer.commit(asynchronous=False)
            except Exception as exc:  # noqa: BLE001
                logger.warning("Kafka commit failed: %s", exc)
        elif self._http is not None and self._pending_offsets:
            try:
                self._http.post(
                    "/commit",
                    json={"group": self.group_id, "offsets": dict(self._pending_offsets)},
                )
                self._pending_offsets.clear()
            except httpx.HTTPError as exc:
                logger.debug("Local relay commit skipped: %s", exc)

    def close(self) -> None:
        if self.mode == "kafka" and self._consumer is not None:
            self._consumer.close()
        if self._http is not None:
            self._http.close()
