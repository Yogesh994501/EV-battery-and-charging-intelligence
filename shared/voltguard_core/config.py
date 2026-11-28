"""Environment-driven settings for VoltGuard services and Condense CTF workers."""

from __future__ import annotations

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


def load_settings(
    default_healthz_port: int = 8081,
    default_transport_mode: str = "kafka",
) -> VoltGuardSettings:
    """Load configuration from `.env` (if present) and OS environment variables."""
    repo_env = Path(__file__).resolve().parents[2] / ".env"
    if repo_env.exists():
        load_dotenv(repo_env, override=False)
    else:
        load_dotenv(override=False)

    cors_raw = os.getenv("CORS_ORIGINS", "http://localhost:5173,http://127.0.0.1:5173")
    cors_origins = [o.strip() for o in cors_raw.split(",") if o.strip()]

    return VoltGuardSettings(
        transport_mode=os.getenv("TRANSPORT_MODE", default_transport_mode).strip().lower(),
        local_relay_url=os.getenv("LOCAL_RELAY_URL", "http://127.0.0.1:8001/relay").rstrip("/"),
        kafka_bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        kafka_security_protocol=os.getenv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT"),
        kafka_sasl_mechanism=os.getenv("KAFKA_SASL_MECHANISM", "PLAIN"),
        kafka_sasl_username=os.getenv("KAFKA_SASL_USERNAME", ""),
        kafka_sasl_password=os.getenv("KAFKA_SASL_PASSWORD", ""),
        kafka_consumer_group_prefix=os.getenv("KAFKA_CONSUMER_GROUP_PREFIX", "voltguard"),
        kafka_auto_offset_reset=os.getenv("KAFKA_AUTO_OFFSET_RESET", "latest"),
        topic_telemetry_raw=os.getenv("TOPIC_TELEMETRY_RAW", "ev.telemetry.raw"),
        topic_chargers_raw=os.getenv("TOPIC_CHARGERS_RAW", "chargers.status.raw"),
        topic_telemetry_enriched=os.getenv("TOPIC_TELEMETRY_ENRICHED", "ev.telemetry.enriched"),
        topic_battery_alerts=os.getenv("TOPIC_BATTERY_ALERTS", "ev.alerts.battery"),
        topic_charging_recs=os.getenv("TOPIC_CHARGING_RECS", "ev.charging.recommendations"),
        topic_dlq=os.getenv("TOPIC_DLQ", "ev.telemetry.dlq"),
        bridge_port=int(os.getenv("BRIDGE_PORT", "8000")),
        simulator_port=int(os.getenv("SIMULATOR_PORT", "8001")),
        simulator_url=os.getenv("SIMULATOR_URL", "http://127.0.0.1:8001").rstrip("/"),
        cors_origins=cors_origins,
        healthz_port=int(os.getenv("HEALTHZ_PORT", str(default_healthz_port))),
    )
