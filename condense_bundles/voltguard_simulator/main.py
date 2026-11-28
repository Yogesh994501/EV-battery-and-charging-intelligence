"""VoltGuard EV & Charger Simulator Condense Custom Input (Auto-generated single-file Condense bundle)."""

from __future__ import annotations

# === config.py ===
"""Environment-driven settings for VoltGuard services and Condense CTF workers."""


import os
from dataclasses import dataclass
from pathlib import Path
from dotenv import load_dotenv


@dataclass(frozen=True)
class VoltGuardSettings:
    """Resolved runtime configuration from environment variables."""

    transport_mode: str
    local_relay_url: str
    kafka_bootstrap_servers: str
    kafka_security_protocol: str
    kafka_sasl_mechanism: str
    kafka_sasl_username: str
    kafka_sasl_password: str
    kafka_consumer_group_prefix: str
    kafka_auto_offset_reset: str
    nats_url: str
    nats_auth_mechanism: str
    nats_username: str
    nats_password: str
    nats_token: str
    nats_creds_file: str
    nats_subject_prefix: str
    topic_telemetry_raw: str
    topic_chargers_raw: str
    topic_telemetry_enriched: str
    topic_battery_alerts: str
    topic_charging_recs: str
    topic_dlq: str
    bridge_port: int
    simulator_port: int
    simulator_url: str
    cors_origins: list[str]
    healthz_port: int


def _env_first(*keys: str, default: str = "") -> str:
    for k in keys:
        val = os.getenv(k)
        if val is not None and val.strip() != "":
            return val.strip()
    return default


def load_settings(
    default_healthz_port: int = 8081,
    default_transport_mode: str = "kafka",
) -> VoltGuardSettings:
    """Load configuration from `.env` (if present) and Condense/OS environment variables."""
    repo_env = Path(__file__).resolve().parents[2] / ".env"
    if repo_env.exists():
        load_dotenv(repo_env, override=False)
    else:
        load_dotenv(override=False)

    cors_raw = os.getenv("CORS_ORIGINS", "http://localhost:5173,http://127.0.0.1:5173")
    cors_origins = [o.strip() for o in cors_raw.split(",") if o.strip()]

    raw_proto = _env_first("KAFKA_SECURITY_PROTOCOL", default="SASL_SSL").upper()
    tls_enabled = os.getenv("KAFKA_TLS_ENABLED", "").strip().lower() in {"1", "true", "yes"}
    if raw_proto == "NONE":
        raw_proto = "SSL" if tls_enabled else "PLAINTEXT"
    elif raw_proto == "SASL_PLAINTEXT" and tls_enabled:
        raw_proto = "SASL_SSL"

    health_addr = os.getenv("HEALTH_ADDR", "").strip()
    if health_addr.startswith(":"):
        health_port = int(health_addr[1:])
    else:
        health_port = int(os.getenv("HEALTHZ_PORT", str(default_healthz_port)))

    return VoltGuardSettings(
        transport_mode=os.getenv("TRANSPORT_MODE", default_transport_mode).strip().lower(),
        local_relay_url=os.getenv("LOCAL_RELAY_URL", "http://127.0.0.1:8001/relay").rstrip("/"),
        kafka_bootstrap_servers=_env_first(
            "KAFKA_BOOTSTRAP_SERVERS", "KAFKA_BOOTSTRAP_SERVER_URL", default="localhost:9092"
        ),
        kafka_security_protocol=raw_proto,
        kafka_sasl_mechanism=_env_first(
            "KAFKA_SASL_MECHANISM", "KAFKA_SCRAM_AUTH_MECHANISM", default="SCRAM-SHA-512"
        ).upper(),
        kafka_sasl_username=_env_first("KAFKA_SASL_USERNAME", "KAFKA_USERNAME"),
        kafka_sasl_password=_env_first("KAFKA_SASL_PASSWORD", "KAFKA_PASSWORD"),
        kafka_consumer_group_prefix=os.getenv("KAFKA_CONSUMER_GROUP_PREFIX", "voltguard"),
        kafka_auto_offset_reset=_env_first(
            "KAFKA_AUTO_OFFSET_RESET", "KAFKA_CONSUME_FROM_OFFSET", default="latest"
        ).lower(),
        nats_url=_env_first("NATS_URL", default="nats://127.0.0.1:4222"),
        nats_auth_mechanism=_env_first("NATS_AUTH_MECHANISM", default="NONE").upper(),
        nats_username=_env_first("NATS_USERNAME"),
        nats_password=_env_first("NATS_PASSWORD"),
        nats_token=_env_first("NATS_TOKEN"),
        nats_creds_file=_env_first("NATS_CREDS_FILE"),
        nats_subject_prefix=_env_first("NATS_SUBJECT_PREFIX"),
        topic_telemetry_raw=_env_first("TOPIC_TELEMETRY_RAW", "PUBLISH_TOPIC", default="ev.telemetry.raw"),
        topic_chargers_raw=os.getenv("TOPIC_CHARGERS_RAW", "chargers.status.raw"),
        topic_telemetry_enriched=os.getenv("TOPIC_TELEMETRY_ENRICHED", "ev.telemetry.enriched"),
        topic_battery_alerts=os.getenv("TOPIC_BATTERY_ALERTS", "ev.alerts.battery"),
        topic_charging_recs=os.getenv("TOPIC_CHARGING_RECS", "ev.charging.recommendations"),
        topic_dlq=os.getenv("TOPIC_DLQ", "ev.telemetry.dlq"),
        bridge_port=int(os.getenv("BRIDGE_PORT", "8000")),
        simulator_port=int(os.getenv("SIMULATOR_PORT", "8001")),
        simulator_url=os.getenv("SIMULATOR_URL", "http://127.0.0.1:8001").rstrip("/"),
        cors_origins=cors_origins,
        healthz_port=health_port,
    )

# === runtime.py ===
"""Shared container lifecycle helpers (/healthz HTTP probe, signals, JSON logging)."""


import json
import logging
import signal
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Callable


def configure_json_logging(service_name: str, level: int = logging.INFO) -> logging.Logger:
    """Configure structured stdout logging for Condense CTF and local runs."""
    logging.basicConfig(
        level=level,
        format=f"%(asctime)s | {service_name} | %(levelname)s | %(message)s",
    )
    return logging.getLogger(service_name)


def start_healthz_server(port: int, status_fn: Callable[[], dict]) -> ThreadingHTTPServer:
    """Start a daemon HTTP server exposing /healthz and /readyz for Condense probes."""

    class _Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            if self.path not in ("/healthz", "/readyz"):
                self.send_response(404)
                self.end_headers()
                return
            body = json.dumps(status_fn()).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            return

    server = ThreadingHTTPServer(("0.0.0.0", port), _Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True, name=f"healthz-{port}")
    thread.start()
    return server


def install_shutdown_event() -> threading.Event:
    """Install SIGINT/SIGTERM handlers that set a shared shutdown threading.Event."""
    stop_event = threading.Event()

    def _handle(signum: int, _frame: object) -> None:
        logging.getLogger(__name__).info("Received signal %s; draining stream...", signum)
        stop_event.set()

    signal.signal(signal.SIGINT, _handle)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _handle)
    return stop_event

# === transport.py ===
"""Unified Kafka, NATS, and Local HTTP-Relay stream transport for Condense & local dev."""


import asyncio
import json
import logging
import queue
import threading
import time
from dataclasses import dataclass
from typing import Any

import httpx


logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ConsumedRecord:
    """Normalized record yielded by Kafka, NATS, and Local Relay consumers."""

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


def _nats_subject(settings: VoltGuardSettings, topic: str) -> str:
    prefix = settings.nats_subject_prefix.strip(".")
    return f"{prefix}.{topic}" if prefix else topic


def _nats_connect_kwargs(settings: VoltGuardSettings) -> dict[str, Any]:
    servers = [s.strip() for s in settings.nats_url.split(",") if s.strip()]
    kw: dict[str, Any] = {"servers": servers}
    mech = settings.nats_auth_mechanism
    if mech == "USERNAME_PASSWORD":
        kw["user"] = settings.nats_username
        kw["password"] = settings.nats_password
    elif mech == "TOKEN":
        kw["token"] = settings.nats_token
    elif mech == "JWT_NKEY_FILE" and settings.nats_creds_file:
        kw["user_credentials"] = settings.nats_creds_file
    return kw


class _NatsBridgeThread:
    """Background asyncio thread running nats-py cleanly behind sync TopicProducer/Consumer calls."""

    def __init__(self, settings: VoltGuardSettings) -> None:
        self.settings = settings
        self.loop = asyncio.new_event_loop()
        self.ready = threading.Event()
        self.error: BaseException | None = None
        self.nc: Any = None
        self._thread = threading.Thread(target=self._run, daemon=True, name="nats-io")
        self._thread.start()
        self.ready.wait(timeout=10.0)
        if self.error:
            raise RuntimeError(f"NATS connection failed: {self.error}") from self.error

    def _run(self) -> None:
        asyncio.set_event_loop(self.loop)
        try:
            import nats

            async def _init() -> None:
                self.nc = await nats.connect(**_nats_connect_kwargs(self.settings))

            self.loop.run_until_complete(_init())
            self.ready.set()
            self.loop.run_forever()
        except BaseException as exc:  # noqa: BLE001
            self.error = exc
            self.ready.set()
        finally:
            if self.nc is not None and not self.nc.is_closed:
                self.loop.run_until_complete(self.nc.close())
            self.loop.close()

    def run_coro(self, coro: Any, timeout: float = 5.0) -> Any:
        fut = asyncio.run_coroutine_threadsafe(coro, self.loop)
        return fut.result(timeout=timeout)

    def close(self) -> None:
        if self.loop.is_running():
            self.loop.call_soon_threadsafe(self.loop.stop)
            self._thread.join(timeout=3.0)


class TopicProducer:
    """Publishes JSON records to Condense Kafka, NATS, or the local topic relay."""

    def __init__(self, settings: VoltGuardSettings) -> None:
        self.settings = settings
        self.mode = settings.transport_mode
        self._kafka_producer: Any = None
        self._nats: _NatsBridgeThread | None = None
        self._http: httpx.Client | None = None

        if self.mode == "kafka":
            from confluent_kafka import Producer

            conf = _build_kafka_base_conf(settings)
            conf.update({"acks": "all", "linger.ms": 10})
            self._kafka_producer = Producer(conf)
        elif self.mode == "nats":
            self._nats = _NatsBridgeThread(settings)
        else:
            self._http = httpx.Client(base_url=settings.local_relay_url, timeout=3.0)

    def publish(self, topic: str, key: str | None, payload: dict[str, Any] | bytes) -> None:
        """Serialize JSON if needed and publish to the target topic/subject."""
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

        if self.mode == "nats":
            assert self._nats is not None and self._nats.nc is not None
            subj = _nats_subject(self.settings, topic)
            headers = {"Kafka-Key": key} if key else None
            self._nats.run_coro(self._nats.nc.publish(subj, raw, headers=headers))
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
        elif self.mode == "nats" and self._nats is not None and self._nats.nc is not None:
            self._nats.run_coro(self._nats.nc.flush(timeout=timeout), timeout=timeout + 1.0)

    def close(self) -> None:
        self.flush(10.0)
        if self._nats is not None:
            self._nats.close()
        if self._http is not None:
            self._http.close()


class TopicConsumer:
    """Polls JSON records from Condense Kafka, NATS, or the local topic relay."""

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
        self._nats: _NatsBridgeThread | None = None
        self._nats_queue: queue.Queue[ConsumedRecord] = queue.Queue(maxsize=2000)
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
        elif self.mode == "nats":
            self._nats = _NatsBridgeThread(settings)
            self._subscribe_nats()
        else:
            self._http = httpx.Client(base_url=settings.local_relay_url, timeout=5.0)

    def _subscribe_nats(self) -> None:
        assert self._nats is not None and self._nats.nc is not None

        async def _sub_all() -> None:
            for topic in self.topics:
                subj = _nats_subject(self.settings, topic)

                async def _cb(msg: Any, _topic: str = topic) -> None:
                    hdrs = msg.headers or {}
                    rec = ConsumedRecord(topic=_topic, key=hdrs.get("Kafka-Key"), value=msg.data)
                    try:
                        self._nats_queue.put_nowait(rec)
                    except queue.Full:
                        pass

                await self._nats.nc.subscribe(f"{subj}.*", queue=self.group_id, cb=_cb)
                await self._nats.nc.subscribe(subj, queue=self.group_id, cb=_cb)

        self._nats.run_coro(_sub_all())

    def poll_batch(self, max_records: int = 50, timeout: float = 0.25) -> list[ConsumedRecord]:
        """Poll up to `max_records` without blocking indefinitely."""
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

        if self.mode == "nats":
            records = []
            try:
                first = self._nats_queue.get(timeout=timeout)
                records.append(first)
                while len(records) < max_records:
                    records.append(self._nats_queue.get_nowait())
            except queue.Empty:
                pass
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
        elif self.mode == "local" and self._http is not None and self._pending_offsets:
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
        if self._nats is not None:
            self._nats.close()
        if self._http is not None:
            self._http.close()

# === fleet_engine.py ===
"""Deterministic Bengaluru EV fleet & charging hub simulation engine."""


import math
import random
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any


@dataclass
class SimVehicle:
    vehicle_id: str
    lat: float
    lon: float
    heading_rad: float
    speed_kmh: float
    soc: float
    pack_temp_c: float
    voltage_v: float
    current_a: float
    cell_delta_mv: float
    odometer_km: float
    charging_state: str = "DISCHARGING"
    fault_mode: str | None = None
    fault_step: int = 0


@dataclass
class SimCharger:
    station_id: str
    name: str
    lat: float
    lon: float
    total_ports: int
    available_ports: int
    queue_count: int
    max_kw: float
    avg_wait_min: float
    grid_load_pct: float
    liquid_cooled: bool
    status: str = "ONLINE"
    surged: bool = False


_SEED_HUBS: list[tuple[str, str, float, float, int, int, int, float, float, float, bool]] = [
    ("HUB-BLR-01", "MG Road SuperHub", 12.9756, 77.6066, 6, 3, 0, 150.0, 2.0, 58.0, False),
    ("HUB-BLR-02", "Indiranagar LiquidCool", 12.9784, 77.6408, 6, 4, 0, 120.0, 2.0, 48.0, True),
    ("HUB-BLR-03", "Koramangala GridPoint", 12.9352, 77.6245, 4, 2, 1, 60.0, 5.0, 62.0, False),
    ("HUB-BLR-04", "HSR Sector 2 Depot", 12.9121, 77.6446, 8, 5, 0, 60.0, 3.0, 42.0, True),
    ("HUB-BLR-05", "Whitefield Express DC", 12.9698, 77.7499, 6, 2, 2, 150.0, 10.0, 74.0, False),
    ("HUB-BLR-06", "Hebbal North Plaza", 13.0358, 77.5970, 4, 3, 0, 50.0, 2.0, 39.0, False),
    ("HUB-BLR-07", "Jayanagar EcoCharge", 12.9250, 77.5938, 4, 2, 0, 60.0, 4.0, 51.0, True),
    ("HUB-BLR-08", "Electronic City MegaHub", 12.8452, 77.6602, 8, 6, 0, 150.0, 2.0, 45.0, True),
]

_EV_COORDS: list[tuple[str, float, float, float, float]] = [
    ("EV-101", 12.9820, 77.5900, 78.0, 32.0),
    ("EV-102", 12.9610, 77.6120, 64.0, 33.5),
    ("EV-103", 12.9480, 77.5750, 52.0, 34.0),
    ("EV-104", 12.9720, 77.6020, 23.8, 36.5),  # Near MG Road (HUB-BLR-01) & low SoC by design
    ("EV-105", 12.9900, 77.6550, 84.0, 31.0),
    ("EV-106", 12.9200, 77.6300, 44.0, 34.5),
    ("EV-107", 12.9550, 77.6420, 61.0, 35.0),  # Healthy start, prime target for cell_imbalance
    ("EV-108", 13.0120, 77.5880, 39.0, 33.0),
    ("EV-109", 12.9330, 77.5980, 72.0, 32.5),
    ("EV-110", 12.9650, 77.7100, 21.5, 37.0),
    ("EV-111", 12.8950, 77.6500, 56.0, 33.8),
    ("EV-112", 12.9420, 77.6750, 88.0, 30.5),
]


class FleetEngine:
    """Stateful Bengaluru EV & Charger physics/scenario simulator."""

    def __init__(self, seed: int = 2026) -> None:
        self._rng = random.Random(seed)
        self.vehicles: dict[str, SimVehicle] = {}
        self.chargers: dict[str, SimCharger] = {}
        self._tick_count = 0
        self.reset()

    def reset(self) -> None:
        """Restore nominal fleet and charging hub initial conditions."""
        self._tick_count = 0
        self.vehicles = {
            vid: SimVehicle(
                vehicle_id=vid,
                lat=lat,
                lon=lon,
                heading_rad=self._rng.uniform(0.0, 2.0 * math.pi),
                speed_kmh=self._rng.uniform(32.0, 54.0),
                soc=soc,
                pack_temp_c=temp,
                voltage_v=375.0 + (soc / 100.0) * 42.0,
                current_a=85.0,
                cell_delta_mv=22.0,
                odometer_km=12000.0 + self._rng.uniform(500.0, 9000.0),
            )
            for vid, lat, lon, soc, temp in _EV_COORDS
        }
        self.chargers = {
            sid: SimCharger(
                station_id=sid,
                name=name,
                lat=lat,
                lon=lon,
                total_ports=total_p,
                available_ports=avail_p,
                queue_count=q,
                max_kw=kw,
                avg_wait_min=wait_m,
                grid_load_pct=grid_p,
                liquid_cooled=cooled,
            )
            for sid, name, lat, lon, total_p, avail_p, q, kw, wait_m, grid_p, cooled in _SEED_HUBS
        }

    def inject(self, scenario: str, target_id: str | None = None) -> str:
        """Apply a deterministic fault or congestion surge scenario."""
        if scenario == "reset":
            self.reset()
            return "fleet"

        if scenario == "thermal_spike":
            vid = target_id if target_id in self.vehicles else "EV-104"
            ev = self.vehicles[vid]
            ev.fault_mode = "thermal_spike"
            ev.fault_step = 0
            ev.pack_temp_c = max(ev.pack_temp_c, 47.0)
            return vid

        if scenario == "cell_imbalance":
            vid = target_id if target_id in self.vehicles else "EV-107"
            ev = self.vehicles[vid]
            ev.fault_mode = "cell_imbalance"
            ev.fault_step = 0
            ev.cell_delta_mv = 92.0
            return vid

        if scenario == "station_surge":
            sid = target_id if target_id in self.chargers else "HUB-BLR-01"
            hub = self.chargers[sid]
            hub.surged = True
            hub.available_ports = 0
            hub.queue_count = 5
            hub.avg_wait_min = 24.0
            hub.grid_load_pct = 93.0
            return sid

        raise ValueError(f"Unsupported scenario: {scenario}")

    def step_vehicles(self, dt_sec: float = 1.0) -> list[dict[str, Any]]:
        """Advance all EVs by dt_sec and emit Condense starter-kit compatible telemetry dicts."""
        self._tick_count += 1
        now = datetime.now(timezone.utc)
        now_iso = now.isoformat().replace("+00:00", "Z")
        events: list[dict[str, Any]] = []

        for idx, ev in enumerate(self.vehicles.values()):
            # Smooth wandering inside Bengaluru bounds [12.84..13.04, 77.53..77.75]
            ev.heading_rad += self._rng.uniform(-0.18, 0.18)
            dist_km = (ev.speed_kmh / 3600.0) * dt_sec
            dlat = (dist_km / 111.0) * math.cos(ev.heading_rad)
            dlon = (dist_km / 108.0) * math.sin(ev.heading_rad)
            ev.lat += dlat
            ev.lon += dlon
            if not (12.84 <= ev.lat <= 13.04):
                ev.heading_rad = math.pi - ev.heading_rad
                ev.lat = min(13.04, max(12.84, ev.lat))
            if not (77.53 <= ev.lon <= 77.75):
                ev.heading_rad = -ev.heading_rad
                ev.lon = min(77.75, max(77.53, ev.lon))

            ev.odometer_km += dist_km
            ev.speed_kmh = max(18.0, min(68.0, ev.speed_kmh + self._rng.uniform(-2.5, 2.5)))

            # Normal load oscillation + occasional acceleration pulse for realistic R_int observation
            base_current = 60.0 + (ev.speed_kmh * 1.1)
            if (self._tick_count + idx) % 7 == 0:
                base_current += 32.0
            ev.current_a = round(base_current + self._rng.uniform(-4.0, 4.0), 1)
            ev.soc = max(6.0, ev.soc - (0.015 * dt_sec))

            r_mohm = 34.0
            if ev.fault_mode == "thermal_spike":
                ev.fault_step += 1
                ev.pack_temp_c = min(66.0, ev.pack_temp_c + 0.35 * dt_sec)
                ev.current_a += 35.0
                r_mohm = 46.0
            elif ev.fault_mode == "cell_imbalance":
                ev.fault_step += 1
                ev.cell_delta_mv = min(185.0, ev.cell_delta_mv + 12.0 * dt_sec)
                r_mohm = 68.0 if ev.fault_step >= 2 else 36.0
            else:
                ev.pack_temp_c = max(29.0, min(42.0, ev.pack_temp_c + self._rng.uniform(-0.08, 0.08)))
                ev.cell_delta_mv = max(14.0, min(38.0, ev.cell_delta_mv + self._rng.uniform(-1.5, 1.5)))

            ocv = 358.0 + (ev.soc / 100.0) * 58.0
            ev.voltage_v = round(ocv - (ev.current_a * (r_mohm / 1000.0)), 2)

            avg_cell_mv = (ev.voltage_v * 1000.0) / 108.0
            min_cell_mv = round(avg_cell_mv - (ev.cell_delta_mv / 2.0), 1)
            max_cell_mv = round(avg_cell_mv + (ev.cell_delta_mv / 2.0), 1)

            events.append(
                {
                    "vehicle_id": ev.vehicle_id,
                    "timestamp": now_iso,
                    "latitude": round(ev.lat, 6),
                    "longitude": round(ev.lon, 6),
                    "speed_kmh": round(ev.speed_kmh, 1),
                    "soc": round(ev.soc, 2),
                    "odometer_km": round(ev.odometer_km, 2),
                    "charging_state": ev.charging_state,
                    "battery": {
                        "voltage": ev.voltage_v,
                        "current": round(ev.current_a, 1),
                        "temp_c": round(ev.pack_temp_c, 2),
                        "ambient_temp_c": 28.5,
                        "min_cell_mv": min_cell_mv,
                        "max_cell_mv": max_cell_mv,
                    },
                    "CAN": [{"id": 768, "data": f"{int(ev.soc * 10):04X}{int(ev.pack_temp_c * 10):04X}"}],
                }
            )
        return events

    def step_chargers(self) -> list[dict[str, Any]]:
        """Emit latest charging hub availability payloads."""
        now_iso = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        events: list[dict[str, Any]] = []
        for hub in self.chargers.values():
            if not hub.surged:
                drift = self._rng.choice([-2.0, 0.0, 2.0])
                hub.grid_load_pct = round(min(79.0, max(32.0, hub.grid_load_pct + drift)), 1)
            events.append(
                {
                    "station_id": hub.station_id,
                    "name": hub.name,
                    "timestamp": now_iso,
                    "latitude": hub.lat,
                    "longitude": hub.lon,
                    "total_ports": hub.total_ports,
                    "available_ports": hub.available_ports,
                    "queue_count": hub.queue_count,
                    "max_kw": hub.max_kw,
                    "avg_wait_min": hub.avg_wait_min,
                    "grid_load_pct": hub.grid_load_pct,
                    "liquid_cooled": hub.liquid_cooled,
                    "status": hub.status,
                }
            )
        return events

# === app.py ===
"""FastAPI EV & Charger Simulator + Local Topic Relay (port 8001)."""


import asyncio
import sys
import threading
from collections import deque
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Literal

from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel



settings = load_settings(default_healthz_port=8001, default_transport_mode="local")
logger = configure_json_logging("simulator")


class LocalTopicRelay:
    """Thread-safe in-memory topic log emulating Kafka partitions & consumer-group offsets."""

    def __init__(self, max_per_topic: int = 2000) -> None:
        self._lock = threading.Lock()
        self._max_per_topic = max_per_topic
        self._topics: dict[str, deque[dict[str, Any]]] = {}
        self._next_offset: dict[str, int] = {}
        self._group_offsets: dict[tuple[str, str], int] = {}

    def publish(self, topic: str, key: str | None, value: str) -> int:
        with self._lock:
            buf = self._topics.setdefault(topic, deque(maxlen=self._max_per_topic))
            offset = self._next_offset.get(topic, 0)
            self._next_offset[topic] = offset + 1
            buf.append({"topic": topic, "offset": offset, "key": key, "value": value})
            return offset

    def poll(
        self,
        topics: list[str],
        group: str,
        reset: str = "latest",
        earliest_topics: set[str] | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        earliest_set = earliest_topics or set()
        results: list[dict[str, Any]] = []
        with self._lock:
            for topic in topics:
                buf = self._topics.get(topic)
                if not buf:
                    if (group, topic) not in self._group_offsets:
                        self._group_offsets[(group, topic)] = 0
                    continue
                cursor_key = (group, topic)
                if cursor_key not in self._group_offsets:
                    if topic in earliest_set or reset == "earliest":
                        self._group_offsets[cursor_key] = buf[0]["offset"]
                    else:
                        self._group_offsets[cursor_key] = buf[0]["offset"]
                cursor = self._group_offsets[cursor_key]
                for item in buf:
                    if item["offset"] >= cursor:
                        results.append(item)
                        cursor = item["offset"] + 1
                        if len(results) >= limit:
                            break
                # Advance read cursor for continuous polling; commit persists explicit check.
                self._group_offsets[cursor_key] = cursor
                if len(results) >= limit:
                    break
        return results

    def commit(self, group: str, offsets: dict[str, int]) -> None:
        with self._lock:
            for topic, offset in offsets.items():
                cur = self._group_offsets.get((group, topic), 0)
                if offset > cur:
                    self._group_offsets[(group, topic)] = offset

    def reset_all(self) -> None:
        with self._lock:
            self._topics.clear()
            self._next_offset.clear()
            self._group_offsets.clear()


relay = LocalTopicRelay()
engine = FleetEngine()
_producer: TopicProducer | None = None


def _get_producer() -> TopicProducer:
    global _producer
    if _producer is None:
        _producer = TopicProducer(settings)
    return _producer


class RelayPublishRequest(BaseModel):
    topic: str
    key: str | None = None
    value: str


class RelayCommitRequest(BaseModel):
    group: str
    offsets: dict[str, int]


class InjectScenarioRequest(BaseModel):
    scenario: Literal["thermal_spike", "cell_imbalance", "station_surge", "reset"]
    target_id: str | None = None


def _emit_batch(include_chargers: bool = True) -> None:
    prod = _get_producer()
    if include_chargers:
        for ch in engine.step_chargers():
            prod.publish(settings.topic_chargers_raw, ch["station_id"], ch)
    for ev in engine.step_vehicles(dt_sec=1.0):
        prod.publish(settings.topic_telemetry_raw, ev["vehicle_id"], ev)
    prod.flush(2.0)


async def _sim_loop() -> None:
    tick = 0
    await asyncio.sleep(0.2)
    while True:
        try:
            _emit_batch(include_chargers=(tick % 2 == 0))
            tick += 1
        except Exception as exc:  # noqa: BLE001
            logger.warning("Simulator tick warning: %s", exc)
        await asyncio.sleep(1.0)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    global _producer
    _producer = TopicProducer(settings)
    task = asyncio.create_task(_sim_loop())
    logger.info("Simulator running (%s mode) on :%s", settings.transport_mode, settings.simulator_port)
    try:
        yield
    finally:
        task.cancel()
        if _producer is not None:
            _producer.close()


app = FastAPI(title="VoltGuard Simulator & Local Topic Relay", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.cors_origins,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/api/health")
@app.get("/healthz")
@app.get("/readyz")
def health() -> dict[str, Any]:
    return {"status": "ok", "transport_mode": settings.transport_mode, "vehicles": len(engine.vehicles), "chargers": len(engine.chargers)}


@app.post("/api/sim/inject")
def inject_scenario(req: InjectScenarioRequest) -> dict[str, Any]:
    try:
        affected = engine.inject(req.scenario, req.target_id)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    prod = _get_producer()
    if req.scenario == "reset":
        if settings.transport_mode == "local":
            relay.reset_all()
        ctrl = {"__voltguard_control__": "reset"}
        prod.publish(settings.topic_telemetry_raw, "control", ctrl)
        prod.publish(settings.topic_chargers_raw, "control", ctrl)
        prod.publish(settings.topic_battery_alerts, "control", ctrl)
        prod.flush(2.0)
        _emit_batch(include_chargers=True)
    else:
        _emit_batch(include_chargers=(req.scenario == "station_surge"))

    logger.info("Scenario injected: %s -> %s", req.scenario, affected)
    return {"status": "ok", "scenario": req.scenario, "target_id": affected}


@app.post("/relay/publish")
def relay_publish(req: RelayPublishRequest) -> dict[str, int]:
    offset = relay.publish(req.topic, req.key, req.value)
    return {"offset": offset}


@app.get("/relay/poll")
def relay_poll(
    topics: str = Query(...),
    group: str = Query(...),
    reset: str = Query("latest"),
    earliest_topics: str = Query(""),
    limit: int = Query(50, ge=1, le=200),
) -> dict[str, list[dict[str, Any]]]:
    topic_list = [t.strip() for t in topics.split(",") if t.strip()]
    earliest_set = {t.strip() for t in earliest_topics.split(",") if t.strip()}
    return {"records": relay.poll(topic_list, group, reset, earliest_set, limit)}


@app.post("/relay/commit")
def relay_commit(req: RelayCommitRequest) -> dict[str, str]:
    relay.commit(req.group, req.offsets)
    return {"status": "ok"}


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=settings.simulator_port)
