"""Background stream consumer + bounded thread-safe state store for WebSocket bridge."""

from __future__ import annotations

import asyncio
import json
import logging
import threading
import time
from collections import deque
from typing import Any

from voltguard_core.config import VoltGuardSettings
from voltguard_core.transport import TopicConsumer

logger = logging.getLogger(__name__)


class BridgeStreamState:
    """Thread-safe latest snapshot store + bounded asyncio broadcast queues."""

    def __init__(self, settings: VoltGuardSettings) -> None:
        self.settings = settings
        self._lock = threading.Lock()
        self.vehicles: dict[str, dict[str, Any]] = {}
        self.chargers: dict[str, dict[str, Any]] = {}
        self.alerts: deque[dict[str, Any]] = deque(maxlen=50)
        self.recommendations: dict[str, dict[str, Any]] = {}
        self.sparklines: dict[str, deque[dict[str, Any]]] = {}
        self.dlq_count: int = 0
        self.kafka_connected: bool = False
        self._msg_times: deque[float] = deque(maxlen=500)
        self._latencies: deque[float] = deque(maxlen=100)
        self._loop: asyncio.AbstractEventLoop | None = None
        self.event_queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=500)
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self, loop: asyncio.AbstractEventLoop) -> None:
        self._loop = loop
        self._stop_event.clear()
        self._thread = threading.Thread(target=self._run_consumer_loop, daemon=True, name="bridge-consumer")
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        if self._thread is not None:
            self._thread.join(timeout=3.0)

    def _enqueue_ws(self, envelope: dict[str, Any], priority: bool = False) -> None:
        if self._loop is None or self._loop.is_closed():
            return

        def _put() -> None:
            if self.event_queue.full():
                if priority:
                    try:
                        self.event_queue.get_nowait()
                    except asyncio.QueueEmpty:
                        pass
                else:
                    try:
                        self.event_queue.get_nowait()
                    except asyncio.QueueEmpty:
                        return
            try:
                self.event_queue.put_nowait(envelope)
            except asyncio.QueueFull:
                pass

        self._loop.call_soon_threadsafe(_put)

    def reset_state(self) -> None:
        with self._lock:
            self.vehicles.clear()
            self.chargers.clear()
            self.alerts.clear()
            self.recommendations.clear()
            self.sparklines.clear()
            self.dlq_count = 0
            self._msg_times.clear()
            self._latencies.clear()
        self._enqueue_ws({"type": "reset", "payload": {}}, priority=True)

    def metrics_snapshot(self) -> dict[str, Any]:
        now = time.monotonic()
        with self._lock:
            recent = [t for t in self._msg_times if now - t <= 10.0]
            msg_per_sec = round(len(recent) / 10.0, 1)
            avg_ms = round(sum(self._latencies) / len(self._latencies), 2) if self._latencies else 0.0
            return {
                "msg_per_sec": msg_per_sec,
                "avg_processing_ms": avg_ms,
                "dlq_count": self.dlq_count,
                "kafka_connected": self.kafka_connected,
                "transport_mode": self.settings.transport_mode,
            }

    def full_snapshot(self) -> dict[str, Any]:
        with self._lock:
            vehicles = dict(self.vehicles)
            chargers = dict(self.chargers)
            alerts = list(self.alerts)
            recommendations = dict(self.recommendations)
            sparklines = {vid: list(buf) for vid, buf in self.sparklines.items()}
        return {
            "vehicles": vehicles,
            "chargers": chargers,
            "alerts": alerts,
            "recommendations": recommendations,
            "sparklines": sparklines,
            "metrics": self.metrics_snapshot(),
        }

    def _handle_record(self, topic: str, raw_bytes: bytes) -> None:
        payload = json.loads(raw_bytes.decode("utf-8", errors="replace"))
        if isinstance(payload, dict) and payload.get("__voltguard_control__") == "reset":
            if topic == self.settings.topic_charging_recs:
                self.reset_state()
            return

        now_mono = time.monotonic()
        if topic == self.settings.topic_telemetry_enriched:
            vid = payload["vehicle_id"]
            ts_str = str(payload.get("timestamp", ""))
            short_t = ts_str[11:19] if len(ts_str) >= 19 else ts_str
            pt = {
                "t": short_t,
                "soc": payload.get("soc_pct"),
                "temp": payload.get("pack_temp_c"),
                "delta_mv": payload.get("cell_delta_mv"),
                "r_mohm": payload.get("internal_res_mohm"),
            }
            with self._lock:
                self.vehicles[vid] = payload
                buf = self.sparklines.setdefault(vid, deque(maxlen=60))
                buf.append(pt)
                self._msg_times.append(now_mono)
                if isinstance(payload.get("processing_ms"), (int, float)):
                    self._latencies.append(float(payload["processing_ms"]))
            self._enqueue_ws({"type": "telemetry", "payload": payload})
        elif topic == self.settings.topic_chargers_raw:
            sid = payload["station_id"]
            with self._lock:
                self.chargers[sid] = payload
                self._msg_times.append(now_mono)
            self._enqueue_ws({"type": "charger", "payload": payload})
        elif topic == self.settings.topic_battery_alerts:
            with self._lock:
                self.alerts.appendleft(payload)
                self._msg_times.append(now_mono)
            self._enqueue_ws({"type": "alert", "payload": payload}, priority=True)
        elif topic == self.settings.topic_charging_recs:
            vid = payload["vehicle_id"]
            with self._lock:
                if payload.get("status") == "CLEARED":
                    self.recommendations.pop(vid, None)
                else:
                    self.recommendations[vid] = payload
                self._msg_times.append(now_mono)
            self._enqueue_ws({"type": "recommendation", "payload": payload}, priority=True)
        elif topic == self.settings.topic_dlq:
            with self._lock:
                self.dlq_count += 1

    def _run_consumer_loop(self) -> None:
        topics = [
            self.settings.topic_chargers_raw,
            self.settings.topic_telemetry_enriched,
            self.settings.topic_battery_alerts,
            self.settings.topic_charging_recs,
            self.settings.topic_dlq,
        ]
        backoff = 1.0
        while not self._stop_event.is_set():
            consumer: TopicConsumer | None = None
            try:
                consumer = TopicConsumer(
                    settings=self.settings,
                    topics=topics,
                    group_suffix="bridge",
                    earliest_topics={self.settings.topic_chargers_raw},
                )
                with self._lock:
                    self.kafka_connected = True
                backoff = 1.0

                while not self._stop_event.is_set():
                    records = consumer.poll_batch(max_records=60, timeout=0.25)
                    if not records:
                        continue
                    for rec in records:
                        try:
                            self._handle_record(rec.topic, rec.value)
                        except Exception as exc:  # noqa: BLE001
                            logger.warning("Bridge skipped invalid record on %s: %s", rec.topic, exc)
                    consumer.commit()
            except Exception as exc:  # noqa: BLE001
                with self._lock:
                    self.kafka_connected = False
                logger.warning("Bridge stream consumer reconnecting in %.1fs: %s", backoff, exc)
                self._stop_event.wait(backoff)
                backoff = min(15.0, backoff * 2.0)
            finally:
                if consumer is not None:
                    consumer.close()
