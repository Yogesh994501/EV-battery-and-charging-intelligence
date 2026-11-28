"""VoltGuard Smart Charger Router Condense Custom Transform (Auto-generated single-file Condense bundle)."""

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

# === schemas.py ===
"""Pydantic v2 data contracts and starter-kit payload normalizer."""


import math
from datetime import datetime, timezone
from typing import Any, Literal
from pydantic import BaseModel, Field, field_validator


HealthStatus = Literal["HEALTHY", "WATCH", "WARNING", "CRITICAL"]
AlertSeverity = Literal["WARNING", "CRITICAL"]
ChargingState = Literal["CHARGING", "DISCHARGING", "IDLE"]
StationOperationalStatus = Literal["ONLINE", "DEGRADED", "OFFLINE"]
RecommendationStatus = Literal["ACTIVE", "THERMAL_ABORT_CHARGING", "CLEARED", "NO_STATIONS_ONLINE"]


def _parse_timestamp(value: Any) -> datetime:
    """Parse ISO-8601 string or numeric epoch (sec/ms) into a timezone-aware UTC datetime."""
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc) if value.tzinfo else value.replace(tzinfo=timezone.utc)
    if isinstance(value, (int, float)) and math.isfinite(value):
        epoch_sec = value / 1000.0 if abs(value) > 1e12 else float(value)
        return datetime.fromtimestamp(epoch_sec, tz=timezone.utc)
    if isinstance(value, str) and value.strip():
        text = value.strip()
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        dt = datetime.fromisoformat(text)
        return dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    raise ValueError("Missing or invalid timestamp")


def _first_present(mapping: dict[str, Any], *keys: str) -> Any:
    """Return the first non-None value across flat keys or dotted nested keys."""
    for key in keys:
        if "." in key:
            head, tail = key.split(".", 1)
            nested = mapping.get(head)
            if isinstance(nested, dict) and nested.get(tail) is not None:
                return nested[tail]
        elif mapping.get(key) is not None:
            return mapping[key]
    return None


class NormalizedTelemetry(BaseModel):
    """Canonical EV telemetry event normalized from starter-kit or flat JSON payloads."""

    vehicle_id: str = Field(..., min_length=1)
    timestamp: datetime
    latitude: float = Field(..., ge=-90.0, le=90.0)
    longitude: float = Field(..., ge=-180.0, le=180.0)
    speed_kmh: float = Field(default=0.0, ge=0.0, le=350.0)
    soc_pct: float = Field(..., ge=0.0, le=100.0)
    charging_state: ChargingState
    pack_voltage_v: float = Field(..., gt=0.0, le=1500.0)
    pack_current_a: float = Field(..., ge=-2000.0, le=2000.0)
    pack_temp_c: float = Field(..., ge=-50.0, le=200.0)
    min_cell_mv: float | None = Field(default=None, gt=0.0, le=6000.0)
    max_cell_mv: float | None = Field(default=None, gt=0.0, le=6000.0)
    odometer_km: float | None = None
    ambient_temp_c: float | None = None

    @field_validator("latitude", "longitude", "speed_kmh", "soc_pct", "pack_voltage_v", "pack_current_a", "pack_temp_c")
    @classmethod
    def _ensure_finite(cls, v: float) -> float:
        if not math.isfinite(v):
            raise ValueError("Numeric telemetry field must be finite")
        return float(v)


class ChargerStatus(BaseModel):
    """Live charging hub availability, queue, and grid load snapshot."""

    station_id: str = Field(..., min_length=1)
    name: str = Field(..., min_length=1)
    timestamp: datetime
    latitude: float = Field(..., ge=-90.0, le=90.0)
    longitude: float = Field(..., ge=-180.0, le=180.0)
    total_ports: int = Field(..., ge=1)
    available_ports: int = Field(..., ge=0)
    queue_count: int = Field(default=0, ge=0)
    max_kw: float = Field(..., gt=0.0)
    avg_wait_min: float = Field(default=0.0, ge=0.0)
    grid_load_pct: float = Field(default=50.0, ge=0.0, le=100.0)
    liquid_cooled: bool = False
    status: StationOperationalStatus = "ONLINE"


class EnrichedTelemetry(BaseModel):
    """Output emitted by battery-guardrails transform onto `ev.telemetry.enriched`."""

    vehicle_id: str
    timestamp: datetime
    latitude: float
    longitude: float
    speed_kmh: float
    soc_pct: float
    charging_state: ChargingState
    pack_voltage_v: float
    pack_current_a: float
    pack_temp_c: float
    cell_delta_mv: float | None
    temp_rate_c_per_min: float
    internal_res_mohm: float
    projected_range_km: float
    health_score: int = Field(..., ge=0, le=100)
    health_status: HealthStatus
    active_flags: list[str]
    processed_at: datetime
    processing_ms: float = Field(..., ge=0.0)


class BatteryAlert(BaseModel):
    """WARNING/CRITICAL anomaly alert emitted onto `ev.alerts.battery`."""

    alert_id: str
    vehicle_id: str
    timestamp: datetime
    severity: AlertSeverity
    rule_code: str
    title: str
    message: str
    metrics: dict[str, float]


class StationAlternative(BaseModel):
    """Ranked runner-up station option returned inside ChargingRecommendation."""

    station_id: str
    name: str
    distance_km: float
    estimated_wait_min: float
    score: float
    rejection_reason: str


class ChargingRecommendation(BaseModel):
    """Smart charging dispatch or clearance emitted onto `ev.charging.recommendations`."""

    recommendation_id: str
    vehicle_id: str
    timestamp: datetime
    status: RecommendationStatus
    trigger_reason: str
    recommended_station_id: str | None = None
    recommended_station_name: str | None = None
    station_lat: float | None = None
    station_lon: float | None = None
    distance_km: float | None = None
    eta_min: float | None = None
    estimated_wait_min: float | None = None
    recommended_max_kw: float | None = None
    thermal_derating_applied: bool = False
    degraded_wait_warning: bool = False
    score: float = 0.0
    alternatives: list[StationAlternative] = Field(default_factory=list)


class DlqRecord(BaseModel):
    """Dead-letter record emitted on schema or JSON parse failures."""

    error_type: str
    error_message: str
    source_topic: str
    partition: int = 0
    offset: int = 0
    raw_payload: str
    timestamp: datetime


def normalize_raw_telemetry(payload: dict[str, Any]) -> NormalizedTelemetry:
    """Normalize flat or Condense nested starter-kit telemetry dictionaries into canonical form."""
    if not isinstance(payload, dict):
        raise ValueError("Telemetry payload must be a JSON object")

    vehicle_id = _first_present(payload, "vehicle_id", "vehicleId", "asset_id", "device_id")
    raw_ts = _first_present(payload, "timestamp", "ts", "event_time")
    timestamp = _parse_timestamp(raw_ts) if raw_ts is not None else datetime.now(timezone.utc)

    latitude = _first_present(payload, "latitude", "lat", "location.latitude", "location.lat")
    longitude = _first_present(payload, "longitude", "lon", "lng", "location.longitude", "location.lon", "location.lng")
    speed_kmh = _first_present(payload, "speed_kmh", "speed")
    soc_pct = _first_present(payload, "soc_pct", "soc", "battery.soc", "battery.state_of_charge_pct")
    pack_voltage_v = _first_present(payload, "pack_voltage_v", "battery.voltage", "battery.battery_voltage", "voltage")
    pack_current_a = _first_present(
        payload, "pack_current_a", "battery.current", "battery.battery_current_amp", "current"
    )
    pack_temp_c = _first_present(
        payload,
        "pack_temp_c",
        "battery.temp_c",
        "battery.temperature",
        "battery.battery_temp_max_c",
        "battery.battery_temp_avg_c",
        "temp_c",
    )

    min_cell_mv = _first_present(payload, "battery.min_cell_mv", "min_cell_mv")
    max_cell_mv = _first_present(payload, "battery.max_cell_mv", "max_cell_mv")
    if min_cell_mv is None:
        raw_cell_v_min = _first_present(payload, "battery.cell_voltage_min", "cell_voltage_min")
        if raw_cell_v_min is not None:
            v_min = float(raw_cell_v_min)
            min_cell_mv = round(v_min * 1000.0 if v_min < 20.0 else v_min, 2)
    if max_cell_mv is None:
        raw_cell_v_max = _first_present(payload, "battery.cell_voltage_max", "cell_voltage_max")
        if raw_cell_v_max is not None:
            v_max = float(raw_cell_v_max)
            max_cell_mv = round(v_max * 1000.0 if v_max < 20.0 else v_max, 2)

    odometer_km = _first_present(payload, "odometer_km")
    ambient_temp_c = _first_present(payload, "ambient_temp_c", "battery.ambient_temp_c")

    if pack_current_a is None:
        raise ValueError("Missing required battery current field")

    raw_state = _first_present(payload, "charging_state")
    is_charging_flag = _first_present(payload, "charging.is_charging", "is_charging")
    if isinstance(raw_state, str) and raw_state.upper() in {"CHARGING", "DISCHARGING", "IDLE"}:
        charging_state: ChargingState = raw_state.upper()  # type: ignore[assignment]
    elif isinstance(is_charging_flag, bool):
        charging_state = "CHARGING" if is_charging_flag else "DISCHARGING"
    else:
        charging_state = "CHARGING" if float(pack_current_a) < -2.0 else "DISCHARGING"

    return NormalizedTelemetry(
        vehicle_id=str(vehicle_id) if vehicle_id is not None else "",
        timestamp=timestamp,
        latitude=latitude,
        longitude=longitude,
        speed_kmh=0.0 if speed_kmh is None else speed_kmh,
        soc_pct=soc_pct,
        charging_state=charging_state,
        pack_voltage_v=pack_voltage_v,
        pack_current_a=pack_current_a,
        pack_temp_c=pack_temp_c,
        min_cell_mv=min_cell_mv,
        max_cell_mv=max_cell_mv,
        odometer_km=odometer_km,
        ambient_temp_c=ambient_temp_c,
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

# === charger_scoring.py ===
"""Health- and congestion-aware smart EV charging station router."""


import math
import time
from dataclasses import dataclass
from datetime import datetime, timezone


THERMAL_FLAGS = {
    "THERMAL_WATCH",
    "THERMAL_HIGH",
    "THERMAL_CRITICAL",
    "THERMAL_VELOCITY_HIGH",
    "THERMAL_RUNAWAY_RISK",
}
CRITICAL_THERMAL_FLAGS = {"THERMAL_CRITICAL", "THERMAL_RUNAWAY_RISK"}


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Compute great-circle distance between two WGS-84 coordinates in kilometers."""
    r_km = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2.0) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2.0) ** 2
    return 2.0 * r_km * math.asin(min(1.0, math.sqrt(a)))


@dataclass(frozen=True)
class _ScoredStation:
    station: ChargerStatus
    distance_km: float
    eta_min: float
    wait_min: float
    grid_penalty: float
    thermal_penalty: float
    total_cost: float
    score: float
    rejection_reason: str


def _score_station(
    telemetry: EnrichedTelemetry,
    station: ChargerStatus,
    thermal_stressed: bool,
) -> _ScoredStation:
    distance_km = round(haversine_km(telemetry.latitude, telemetry.longitude, station.latitude, station.longitude) * 1.25, 2)
    eta_min = round((distance_km / max(telemetry.speed_kmh, 25.0)) * 60.0, 1)
    wait_min = round((station.queue_count * 8.0) + (0.0 if station.available_ports > 0 else station.avg_wait_min), 1)
    grid_penalty = 10.0 if station.grid_load_pct > 85.0 else 0.0

    thermal_penalty = 0.0
    if thermal_stressed and not station.liquid_cooled:
        if station.max_kw > 100.0:
            thermal_penalty = 12.0
        elif station.max_kw > 60.0:
            thermal_penalty = 6.0

    total_cost = eta_min + wait_min + grid_penalty + thermal_penalty
    score = round(100.0 / (1.0 + total_cost / 30.0), 1)

    if station.status == "OFFLINE":
        reason = "Station OFFLINE"
    elif thermal_penalty >= 12.0:
        reason = "Non-cooled >100 kW thermal penalty"
    elif grid_penalty > 0:
        reason = f"Grid load {station.grid_load_pct:.0f}% (>85%)"
    elif wait_min >= eta_min and wait_min > 0:
        reason = f"Queue wait {wait_min:.1f} min"
    else:
        reason = f"Higher total ETA + wait ({eta_min + wait_min:.1f} min)"

    return _ScoredStation(
        station=station,
        distance_km=distance_km,
        eta_min=eta_min,
        wait_min=wait_min,
        grid_penalty=grid_penalty,
        thermal_penalty=thermal_penalty,
        total_cost=total_cost,
        score=score,
        rejection_reason=reason,
    )


class ChargerRouterEngine:
    """Multi-stream router pairing enriched EV state with live charging station telemetry."""

    def __init__(self, warmup_grace_sec: float = 3.0, refresh_sec: float = 15.0) -> None:
        self.warmup_grace_sec = warmup_grace_sec
        self.refresh_sec = refresh_sec
        self._boot_epoch = time.monotonic()
        self._stations: dict[str, ChargerStatus] = {}
        self._latest_ev: dict[str, EnrichedTelemetry] = {}
        self._deferred_evs: dict[str, EnrichedTelemetry] = {}
        self._active_recs: dict[str, ChargingRecommendation] = {}
        self._last_emit_epoch: dict[str, float] = {}

    def reset(self) -> None:
        """Clear cached station state, active recommendations, and warmup timers."""
        self._stations.clear()
        self._latest_ev.clear()
        self._deferred_evs.clear()
        self._active_recs.clear()
        self._last_emit_epoch.clear()
        self._boot_epoch = time.monotonic()

    def update_charger(self, station: ChargerStatus, now_epoch: float | None = None) -> list[ChargingRecommendation]:
        """Cache station update and re-evaluate deferred or affected EV recommendations."""
        now = time.time() if now_epoch is None else now_epoch
        was_empty = len(self._stations) == 0
        self._stations[station.station_id] = station

        emitted: list[ChargingRecommendation] = []
        if was_empty and self._deferred_evs:
            deferred = list(self._deferred_evs.values())
            self._deferred_evs.clear()
            for ev in deferred:
                rec = self.evaluate_vehicle(ev, now_epoch=now)
                if rec is not None:
                    emitted.append(rec)

        # Re-evaluate vehicles actively dispatched to this station (or all triggered if station came back online).
        for vid, prev_rec in list(self._active_recs.items()):
            ev = self._latest_ev.get(vid)
            if ev is None:
                continue
            station_changed = prev_rec.recommended_station_id == station.station_id
            recovered_grid = prev_rec.status == "NO_STATIONS_ONLINE" and station.status == "ONLINE"
            became_better_open = station.status == "ONLINE" and station.available_ports > 0
            if station_changed or recovered_grid or became_better_open:
                rec = self.evaluate_vehicle(ev, now_epoch=now, force_recheck=station_changed or recovered_grid)
                if rec is not None:
                    emitted.append(rec)
        return emitted

    def evaluate_vehicle(
        self,
        telemetry: EnrichedTelemetry,
        now_epoch: float | None = None,
        force_recheck: bool = False,
    ) -> ChargingRecommendation | None:
        """Evaluate whether a vehicle needs charging/thermal dispatch or clearance."""
        now = time.time() if now_epoch is None else now_epoch
        self._latest_ev[telemetry.vehicle_id] = telemetry

        if not self._stations and (time.monotonic() - self._boot_epoch) < self.warmup_grace_sec:
            self._deferred_evs[telemetry.vehicle_id] = telemetry
            return None

        flags = set(telemetry.active_flags)
        thermal_stressed = (
            telemetry.pack_temp_c >= 48.0
            or telemetry.temp_rate_c_per_min >= 1.5
            or bool(flags & THERMAL_FLAGS)
        )
        critical_thermal = telemetry.pack_temp_c >= 60.0 or bool(flags & CRITICAL_THERMAL_FLAGS)
        low_energy = telemetry.soc_pct <= 25.0 or telemetry.projected_range_km <= 35.0
        prev_rec = self._active_recs.get(telemetry.vehicle_id)
        ts_dt = datetime.fromtimestamp(now, tz=timezone.utc)
        rec_id = f"rec-{telemetry.vehicle_id}-{int(now * 1000)}"

        # Vehicle plugged in and charging safely: clear any prior routing arc unless critical thermal abort.
        if telemetry.charging_state == "CHARGING" and not critical_thermal:
            if prev_rec is not None and prev_rec.status != "CLEARED":
                cleared = ChargingRecommendation(
                    recommendation_id=rec_id,
                    vehicle_id=telemetry.vehicle_id,
                    timestamp=ts_dt,
                    status="CLEARED",
                    trigger_reason="RECOVERED",
                )
                self._active_recs.pop(telemetry.vehicle_id, None)
                self._last_emit_epoch[telemetry.vehicle_id] = now
                return cleared
            return None

        # Recovered while driving / idling.
        if not thermal_stressed and not low_energy:
            if prev_rec is not None and telemetry.soc_pct > 28.0:
                cleared = ChargingRecommendation(
                    recommendation_id=rec_id,
                    vehicle_id=telemetry.vehicle_id,
                    timestamp=ts_dt,
                    status="CLEARED",
                    trigger_reason="RECOVERED",
                )
                self._active_recs.pop(telemetry.vehicle_id, None)
                self._last_emit_epoch[telemetry.vehicle_id] = now
                return cleared
            return None

        # Determine trigger reason & recommendation status.
        if telemetry.charging_state == "CHARGING" and critical_thermal:
            rec_status: RecommendationStatus = "THERMAL_ABORT_CHARGING"
            trigger_reason = "CRITICAL_THERMAL_ABORT"
        else:
            rec_status = "ACTIVE"
            if low_energy and thermal_stressed:
                trigger_reason = "LOW_SOC_AND_THERMAL_STRESS"
            elif thermal_stressed:
                trigger_reason = "THERMAL_STRESS"
            elif telemetry.soc_pct <= 25.0:
                trigger_reason = "LOW_SOC"
            else:
                trigger_reason = "LOW_RANGE"

        online_stations = [s for s in self._stations.values() if s.status != "OFFLINE"]
        if not online_stations:
            no_station_rec = ChargingRecommendation(
                recommendation_id=rec_id,
                vehicle_id=telemetry.vehicle_id,
                timestamp=ts_dt,
                status="NO_STATIONS_ONLINE",
                trigger_reason="ALL_STATIONS_OFFLINE",
                degraded_wait_warning=True,
                score=0.0,
            )
            if self._should_emit(telemetry.vehicle_id, no_station_rec, prev_rec, now, force_recheck):
                self._active_recs[telemetry.vehicle_id] = no_station_rec
                self._last_emit_epoch[telemetry.vehicle_id] = now
                return no_station_rec
            return None

        eligible = [s for s in online_stations if not (s.available_ports == 0 and s.queue_count >= 6)]
        degraded_wait = len(eligible) == 0
        pool = eligible if eligible else online_stations

        scored = sorted(
            (_score_station(telemetry, st, thermal_stressed) for st in pool),
            key=lambda item: (-item.score, item.total_cost, item.station.station_id),
        )
        best = scored[0]
        alternatives = [
            StationAlternative(
                station_id=alt.station.station_id,
                name=alt.station.name,
                distance_km=alt.distance_km,
                estimated_wait_min=alt.wait_min,
                score=alt.score,
                rejection_reason=alt.rejection_reason,
            )
            for alt in scored[1:4]
        ]

        recommended_max_kw = min(best.station.max_kw, 60.0) if thermal_stressed else best.station.max_kw
        recommendation = ChargingRecommendation(
            recommendation_id=rec_id,
            vehicle_id=telemetry.vehicle_id,
            timestamp=ts_dt,
            status=rec_status,
            trigger_reason=trigger_reason,
            recommended_station_id=best.station.station_id,
            recommended_station_name=best.station.name,
            station_lat=best.station.latitude,
            station_lon=best.station.longitude,
            distance_km=best.distance_km,
            eta_min=best.eta_min,
            estimated_wait_min=best.wait_min,
            recommended_max_kw=recommended_max_kw,
            thermal_derating_applied=thermal_stressed and best.station.max_kw > 60.0,
            degraded_wait_warning=degraded_wait or best.wait_min >= 15.0,
            score=best.score,
            alternatives=alternatives,
        )

        if self._should_emit(telemetry.vehicle_id, recommendation, prev_rec, now, force_recheck):
            self._active_recs[telemetry.vehicle_id] = recommendation
            self._last_emit_epoch[telemetry.vehicle_id] = now
            return recommendation
        return None

    def _should_emit(
        self,
        vehicle_id: str,
        current: ChargingRecommendation,
        previous: ChargingRecommendation | None,
        now: float,
        force_recheck: bool,
    ) -> bool:
        if previous is None:
            return True
        if previous.status != current.status:
            return True
        if previous.recommended_station_id != current.recommended_station_id:
            return True
        if force_recheck and abs(previous.score - current.score) >= 5.0:
            return True
        last_ts = self._last_emit_epoch.get(vehicle_id, 0.0)
        return (now - last_ts) >= self.refresh_sec

# === main.py ===
"""Condense Custom Transform #2: Smart Health- & Congestion-Aware Charger Router."""


import json
import sys
from pathlib import Path




def run() -> None:
    """Run the charger-router multi-topic streaming transform loop until shutdown."""
    settings = load_settings(default_healthz_port=8082)
    logger = configure_json_logging("charger-router")
    stop_event = install_shutdown_event()

    engine = ChargerRouterEngine(warmup_grace_sec=3.0, refresh_sec=15.0)
    stats = {"ev_events": 0, "charger_events": 0, "recommendations": 0, "mode": settings.transport_mode}
    health_srv = start_healthz_server(settings.healthz_port, lambda: {"status": "ok", **stats})

    consumer = TopicConsumer(
        settings=settings,
        topics=[settings.topic_chargers_raw, settings.topic_telemetry_enriched],
        group_suffix="router",
        earliest_topics={settings.topic_chargers_raw},
    )
    producer = TopicProducer(settings=settings)
    logger.info(
        "Started charger-router transform (%s): (%s, %s) -> %s",
        settings.transport_mode,
        settings.topic_chargers_raw,
        settings.topic_telemetry_enriched,
        settings.topic_charging_recs,
    )

    try:
        while not stop_event.is_set():
            records = consumer.poll_batch(max_records=50, timeout=0.25)
            if not records:
                continue

            for rec in records:
                try:
                    payload = json.loads(rec.value.decode("utf-8", errors="replace"))
                    if isinstance(payload, dict) and payload.get("__voltguard_control__") == "reset":
                        engine.reset()
                        producer.publish(settings.topic_charging_recs, "control", payload)
                        logger.info("Reset ChargerRouterEngine state via control envelope")
                        continue

                    if rec.topic == settings.topic_chargers_raw:
                        station = ChargerStatus.model_validate(payload)
                        stats["charger_events"] += 1
                        for rec_out in engine.update_charger(station):
                            producer.publish(
                                settings.topic_charging_recs,
                                rec_out.vehicle_id,
                                rec_out.model_dump(mode="json"),
                            )
                            stats["recommendations"] += 1
                    elif rec.topic == settings.topic_telemetry_enriched:
                        enriched = EnrichedTelemetry.model_validate(payload)
                        stats["ev_events"] += 1
                        rec_out = engine.evaluate_vehicle(enriched)
                        if rec_out is not None:
                            producer.publish(
                                settings.topic_charging_recs,
                                rec_out.vehicle_id,
                                rec_out.model_dump(mode="json"),
                            )
                            stats["recommendations"] += 1
                            logger.info(
                                "Recommendation emitted: %s -> %s (%s, score=%.1f)",
                                rec_out.vehicle_id,
                                rec_out.recommended_station_id,
                                rec_out.status,
                                rec_out.score,
                            )
                except Exception as exc:  # noqa: BLE001
                    logger.warning("Skipping invalid %s event: %s", rec.topic, exc)

            producer.flush(5.0)
            consumer.commit()
    finally:
        producer.close()
        consumer.close()
        health_srv.shutdown()
        logger.info("charger-router shut down cleanly")


if __name__ == "__main__":
    run()
