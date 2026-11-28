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
