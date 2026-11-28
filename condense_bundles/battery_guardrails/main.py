"""VoltGuard Battery Guardrails Condense Custom Transform (Auto-generated single-file Condense bundle)."""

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

# === battery_math.py ===
"""Stateful sliding-window EV BMS anomaly detection and health scoring."""


import bisect
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Callable


MAX_WINDOW_SAMPLES = 300
WINDOW_HORIZON_SEC = 60.0
OUT_OF_ORDER_GRACE_SEC = 5.0
MIN_RINT_DELTA_I = 15.0
MIN_RINT_DT_SEC = 0.2
MAX_RINT_DT_SEC = 5.0
RINT_EMA_ALPHA = 0.25


@dataclass(frozen=True)
class _RuleSpec:
    """Declarative rule metadata for scoring and alert formatting."""

    code: str
    severity: str  # "WATCH" | "WARNING" | "CRITICAL"
    penalty: int
    title: str
    predicate: Callable[[dict[str, float]], bool]
    message_fn: Callable[[dict[str, float]], str]
    metric_keys: tuple[str, ...]


_RULES: tuple[_RuleSpec, ...] = (
    _RuleSpec(
        code="THERMAL_CRITICAL",
        severity="CRITICAL",
        penalty=45,
        title="Critical Battery Over-Temperature",
        predicate=lambda m: m["pack_temp_c"] >= 60.0,
        message_fn=lambda m: f"Pack at {m['pack_temp_c']:.1f}°C (>=60°C). Stop & isolate immediately.",
        metric_keys=("pack_temp_c", "temp_rate_c_per_min"),
    ),
    _RuleSpec(
        code="THERMAL_HIGH",
        severity="WARNING",
        penalty=25,
        title="High Battery Temperature",
        predicate=lambda m: 52.0 <= m["pack_temp_c"] < 60.0,
        message_fn=lambda m: f"Pack at {m['pack_temp_c']:.1f}°C (>=52°C). Derate fast charging.",
        metric_keys=("pack_temp_c", "temp_rate_c_per_min"),
    ),
    _RuleSpec(
        code="THERMAL_WATCH",
        severity="WATCH",
        penalty=5,
        title="Elevated Battery Temperature Watch",
        predicate=lambda m: 48.0 <= m["pack_temp_c"] < 52.0,
        message_fn=lambda m: f"Pack warming to {m['pack_temp_c']:.1f}°C.",
        metric_keys=("pack_temp_c",),
    ),
    _RuleSpec(
        code="THERMAL_RUNAWAY_RISK",
        severity="CRITICAL",
        penalty=40,
        title="Thermal Runaway Velocity Risk",
        predicate=lambda m: m["temp_rate_c_per_min"] >= 2.5,
        message_fn=lambda m: f"Pack heating at +{m['temp_rate_c_per_min']:.2f}°C/min (>=2.5°C/min).",
        metric_keys=("pack_temp_c", "temp_rate_c_per_min"),
    ),
    _RuleSpec(
        code="THERMAL_VELOCITY_HIGH",
        severity="WARNING",
        penalty=20,
        title="Rapid Battery Heating Detected",
        predicate=lambda m: 1.5 <= m["temp_rate_c_per_min"] < 2.5,
        message_fn=lambda m: f"Pack heating at +{m['temp_rate_c_per_min']:.2f}°C/min (>=1.5°C/min).",
        metric_keys=("pack_temp_c", "temp_rate_c_per_min"),
    ),
    _RuleSpec(
        code="CELL_IMBALANCE_CRITICAL",
        severity="CRITICAL",
        penalty=35,
        title="Critical Cell Voltage Imbalance",
        predicate=lambda m: m.get("cell_delta_mv", -1.0) >= 150.0,
        message_fn=lambda m: f"Cell spread {m['cell_delta_mv']:.0f} mV (>=150 mV). Service required.",
        metric_keys=("cell_delta_mv", "pack_voltage_v"),
    ),
    _RuleSpec(
        code="CELL_IMBALANCE_HIGH",
        severity="WARNING",
        penalty=18,
        title="Cell Voltage Imbalance Detected",
        predicate=lambda m: 80.0 <= m.get("cell_delta_mv", -1.0) < 150.0,
        message_fn=lambda m: f"Cell spread {m['cell_delta_mv']:.0f} mV (>=80 mV). Rebalance recommended.",
        metric_keys=("cell_delta_mv", "pack_voltage_v"),
    ),
    _RuleSpec(
        code="INTERNAL_RESISTANCE_SPIKE",
        severity="WARNING",
        penalty=15,
        title="Internal Resistance Spike",
        predicate=lambda m: m["internal_res_mohm"] >= m["baseline_mohm"] * 1.6,
        message_fn=lambda m: (
            f"Pack R_int {m['internal_res_mohm']:.1f} mΩ vs {m['baseline_mohm']:.1f} mΩ baseline."
        ),
        metric_keys=("internal_res_mohm", "pack_voltage_v", "pack_current_a"),
    ),
    _RuleSpec(
        code="CRITICAL_LOW_SOC",
        severity="WARNING",
        penalty=10,
        title="Critical Low State of Charge",
        predicate=lambda m: m["soc_pct"] <= 15.0,
        message_fn=lambda m: f"SoC at {m['soc_pct']:.1f}% ({m['projected_range_km']:.1f} km range left).",
        metric_keys=("soc_pct", "projected_range_km"),
    ),
    _RuleSpec(
        code="LOW_SOC",
        severity="WATCH",
        penalty=5,
        title="Low State of Charge Watch",
        predicate=lambda m: 15.0 < m["soc_pct"] <= 25.0,
        message_fn=lambda m: f"SoC at {m['soc_pct']:.1f}%.",
        metric_keys=("soc_pct", "projected_range_km"),
    ),
)

_SEVERITY_ORDER = {"HEALTHY": 0, "WATCH": 1, "WARNING": 2, "CRITICAL": 3}


@dataclass
class _VehicleState:
    """Bounded per-vehicle streaming state."""

    samples: list[tuple[float, int, NormalizedTelemetry]] = field(default_factory=list)
    seq: int = 0
    latest_ts: float | None = None
    internal_res_mohm: float = 35.0
    alert_history: dict[str, tuple[str, float]] = field(default_factory=dict)


def _compute_temp_slope_c_per_min(samples: list[tuple[float, int, NormalizedTelemetry]]) -> float:
    """Compute OLS temperature slope (°C/min) across samples spanning >=10 seconds."""
    if len(samples) < 3:
        return 0.0
    t0 = samples[0][0]
    span_sec = samples[-1][0] - t0
    if span_sec < 10.0:
        return 0.0

    xs = [(ts - t0) / 60.0 for ts, _, _ in samples]
    ys = [s.pack_temp_c for _, _, s in samples]
    n = float(len(xs))
    mean_x = sum(xs) / n
    mean_y = sum(ys) / n
    denom = sum((x - mean_x) ** 2 for x in xs)
    if denom <= 1e-9:
        return 0.0
    numer = sum((x - mean_x) * (y - mean_y) for x, y in zip(xs, ys))
    return round(numer / denom, 3)


def _maybe_update_rint(
    prev: NormalizedTelemetry,
    prev_ts: float,
    curr: NormalizedTelemetry,
    curr_ts: float,
    current_rint: float,
) -> float:
    """Update smoothed internal resistance (mOhm) when a clean load step occurs."""
    dt = curr_ts - prev_ts
    if dt < MIN_RINT_DT_SEC or dt > MAX_RINT_DT_SEC:
        return current_rint
    if prev.charging_state != curr.charging_state:
        return current_rint
    delta_i = curr.pack_current_a - prev.pack_current_a
    delta_v = curr.pack_voltage_v - prev.pack_voltage_v
    if abs(delta_i) < MIN_RINT_DELTA_I:
        return current_rint
    # Physical sign guard: higher discharge current (+dI) drops terminal voltage (-dV).
    if delta_v * delta_i >= 0.0:
        return current_rint
    r_inst = min(300.0, max(5.0, abs(delta_v / delta_i) * 1000.0))
    return round(RINT_EMA_ALPHA * r_inst + (1.0 - RINT_EMA_ALPHA) * current_rint, 2)


class BatteryGuardrailsTracker:
    """Real-time stateful BMS anomaly detector and health scorer per EV."""

    def __init__(
        self,
        nominal_range_km: float = 320.0,
        baseline_mohm: float = 35.0,
        cooldown_sec: float = 15.0,
    ) -> None:
        self.nominal_range_km = nominal_range_km
        self.baseline_mohm = baseline_mohm
        self.cooldown_sec = cooldown_sec
        self._vehicles: dict[str, _VehicleState] = {}

    def reset(self, vehicle_id: str | None = None) -> None:
        """Clear state for one vehicle or all tracked vehicles."""
        if vehicle_id is None:
            self._vehicles.clear()
        else:
            self._vehicles.pop(vehicle_id, None)

    def _compute_projected_range_km(self, soc_pct: float, pack_temp_c: float) -> float:
        thermal_factor = max(0.70, 1.0 - max(0.0, (pack_temp_c - 40.0) * 0.006))
        return round((soc_pct / 100.0) * self.nominal_range_km * thermal_factor, 1)

    def process(
        self,
        sample: NormalizedTelemetry,
        now_ts: datetime | None = None,
    ) -> tuple[EnrichedTelemetry, list[BatteryAlert]]:
        """Process one normalized EV telemetry event and return enriched output plus new alerts."""
        proc_start = time.perf_counter()
        proc_wall = now_ts or datetime.now(timezone.utc)
        sample_epoch = sample.timestamp.timestamp()

        state = self._vehicles.get(sample.vehicle_id)
        if state is None:
            state = _VehicleState(internal_res_mohm=self.baseline_mohm)
            self._vehicles[sample.vehicle_id] = state

        # Reject out-of-order stale events older than latest_ts - 5s, but keep state consistent.
        stale = state.latest_ts is not None and sample_epoch < (state.latest_ts - OUT_OF_ORDER_GRACE_SEC)
        if not stale:
            state.seq += 1
            entry = (sample_epoch, state.seq, sample)
            idx = bisect.bisect_left(state.samples, entry)
            state.samples.insert(idx, entry)
            if state.latest_ts is None or sample_epoch > state.latest_ts:
                state.latest_ts = sample_epoch

            # Update internal resistance strictly against timestamp-preceding neighbor.
            if idx > 0:
                prev_ts, _, prev_sample = state.samples[idx - 1]
                state.internal_res_mohm = _maybe_update_rint(
                    prev_sample, prev_ts, sample, sample_epoch, state.internal_res_mohm
                )

            cutoff = state.latest_ts - WINDOW_HORIZON_SEC
            while state.samples and (state.samples[0][0] < cutoff or len(state.samples) > MAX_WINDOW_SAMPLES):
                state.samples.pop(0)

        temp_rate = _compute_temp_slope_c_per_min(state.samples)
        cell_delta_mv: float | None = None
        if sample.min_cell_mv is not None and sample.max_cell_mv is not None:
            cell_delta_mv = round(max(0.0, sample.max_cell_mv - sample.min_cell_mv), 1)

        projected_range_km = self._compute_projected_range_km(sample.soc_pct, sample.pack_temp_c)

        metric_ctx: dict[str, float] = {
            "pack_temp_c": sample.pack_temp_c,
            "temp_rate_c_per_min": temp_rate,
            "internal_res_mohm": state.internal_res_mohm,
            "baseline_mohm": self.baseline_mohm,
            "soc_pct": sample.soc_pct,
            "projected_range_km": projected_range_km,
            "pack_voltage_v": sample.pack_voltage_v,
            "pack_current_a": sample.pack_current_a,
        }
        if cell_delta_mv is not None:
            metric_ctx["cell_delta_mv"] = cell_delta_mv

        active_flags: list[str] = []
        penalty_sum = 0
        highest_severity: HealthStatus = "HEALTHY"
        alerts: list[BatteryAlert] = []
        emit_epoch = proc_wall.timestamp()
        epoch_ms = int(emit_epoch * 1000)

        for rule in _RULES:
            if not rule.predicate(metric_ctx):
                continue
            active_flags.append(rule.code)
            penalty_sum += rule.penalty
            if _SEVERITY_ORDER[rule.severity] > _SEVERITY_ORDER[highest_severity]:
                highest_severity = rule.severity  # type: ignore[assignment]

            if rule.severity in ("WARNING", "CRITICAL"):
                prev_record = state.alert_history.get(rule.code)
                should_emit = (
                    prev_record is None
                    or (emit_epoch - prev_record[1]) >= self.cooldown_sec
                    or _SEVERITY_ORDER[rule.severity] > _SEVERITY_ORDER[prev_record[0]]
                )
                if should_emit:
                    state.alert_history[rule.code] = (rule.severity, emit_epoch)
                    sev: AlertSeverity = rule.severity  # type: ignore[assignment]
                    alerts.append(
                        BatteryAlert(
                            alert_id=f"alt-{sample.vehicle_id}-{rule.code}-{epoch_ms}",
                            vehicle_id=sample.vehicle_id,
                            timestamp=proc_wall,
                            severity=sev,
                            rule_code=rule.code,
                            title=rule.title,
                            message=rule.message_fn(metric_ctx),
                            metrics={k: round(metric_ctx[k], 3) for k in rule.metric_keys if k in metric_ctx},
                        )
                    )

        health_score = max(0, min(100, 100 - penalty_sum))
        processing_ms = round((time.perf_counter() - proc_start) * 1000.0, 3)

        enriched = EnrichedTelemetry(
            vehicle_id=sample.vehicle_id,
            timestamp=sample.timestamp,
            latitude=sample.latitude,
            longitude=sample.longitude,
            speed_kmh=sample.speed_kmh,
            soc_pct=sample.soc_pct,
            charging_state=sample.charging_state,
            pack_voltage_v=sample.pack_voltage_v,
            pack_current_a=sample.pack_current_a,
            pack_temp_c=sample.pack_temp_c,
            cell_delta_mv=cell_delta_mv,
            temp_rate_c_per_min=temp_rate,
            internal_res_mohm=state.internal_res_mohm,
            projected_range_km=projected_range_km,
            health_score=health_score,
            health_status=highest_severity,
            active_flags=active_flags,
            processed_at=proc_wall,
            processing_ms=processing_ms,
        )
        return enriched, alerts

# === main.py ===
"""Condense Custom Transform #1: Real-time EV Battery Guardrails."""


import json
import sys
from datetime import datetime, timezone
from pathlib import Path

# Support both repo execution (../../shared) and bundled Condense CTF execution (./voltguard_core).



def run() -> None:
    """Run the battery-guardrails Kafka/local transform loop until shutdown."""
    settings = load_settings(default_healthz_port=8081)
    logger = configure_json_logging("battery-guardrails")
    stop_event = install_shutdown_event()

    tracker = BatteryGuardrailsTracker()
    stats = {"processed": 0, "alerts": 0, "dlq": 0, "mode": settings.transport_mode}
    health_srv = start_healthz_server(settings.healthz_port, lambda: {"status": "ok", **stats})

    consumer = TopicConsumer(
        settings=settings,
        topics=[settings.topic_telemetry_raw],
        group_suffix="guardrails",
    )
    producer = TopicProducer(settings=settings)
    logger.info(
        "Started battery-guardrails transform (%s): %s -> %s, %s",
        settings.transport_mode,
        settings.topic_telemetry_raw,
        settings.topic_telemetry_enriched,
        settings.topic_battery_alerts,
    )

    try:
        while not stop_event.is_set():
            records = consumer.poll_batch(max_records=50, timeout=0.25)
            if not records:
                continue

            for rec in records:
                raw_text = rec.value.decode("utf-8", errors="replace")
                try:
                    payload = json.loads(raw_text)
                    if isinstance(payload, dict) and payload.get("__voltguard_control__") == "reset":
                        tracker.reset()
                        producer.publish(settings.topic_telemetry_enriched, "control", payload)
                        logger.info("Reset BatteryGuardrailsTracker state via control envelope")
                        continue

                    normalized = normalize_raw_telemetry(payload)
                    enriched, alerts = tracker.process(normalized)
                    producer.publish(
                        settings.topic_telemetry_enriched,
                        enriched.vehicle_id,
                        enriched.model_dump(mode="json"),
                    )
                    stats["processed"] += 1

                    for alert in alerts:
                        producer.publish(
                            settings.topic_battery_alerts,
                            alert.vehicle_id,
                            alert.model_dump(mode="json"),
                        )
                        stats["alerts"] += 1
                        logger.info(
                            "Alert emitted: %s | %s | %s",
                            alert.vehicle_id,
                            alert.severity,
                            alert.rule_code,
                        )
                except Exception as exc:  # noqa: BLE001
                    stats["dlq"] += 1
                    dlq = DlqRecord(
                        error_type=type(exc).__name__,
                        error_message=str(exc),
                        source_topic=rec.topic,
                        partition=rec.partition,
                        offset=rec.offset,
                        raw_payload=raw_text[:2000],
                        timestamp=datetime.now(timezone.utc),
                    )
                    producer.publish(settings.topic_dlq, rec.key or "unknown", dlq.model_dump(mode="json"))
                    logger.warning("Routed malformed telemetry to DLQ: %s", exc)

            producer.flush(5.0)
            consumer.commit()
    finally:
        producer.close()
        consumer.close()
        health_srv.shutdown()
        logger.info("battery-guardrails shut down cleanly")


if __name__ == "__main__":
    run()
