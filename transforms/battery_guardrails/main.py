"""Condense Custom Transform #1: Real-time EV Battery Guardrails."""

from __future__ import annotations

import json
import sys
from datetime import datetime, timezone
from pathlib import Path

# Support both repo execution (../../shared) and bundled Condense CTF execution (./voltguard_core).
_HERE = Path(__file__).resolve()
if not (_HERE.parent / "voltguard_core").exists():
    _SHARED = _HERE.parents[2] / "shared"
    if _SHARED.exists() and str(_SHARED) not in sys.path:
        sys.path.insert(0, str(_SHARED))

from voltguard_core.battery_math import BatteryGuardrailsTracker  # noqa: E402
from voltguard_core.config import load_settings  # noqa: E402
from voltguard_core.runtime import configure_json_logging, install_shutdown_event, start_healthz_server  # noqa: E402
from voltguard_core.schemas import DlqRecord, normalize_raw_telemetry  # noqa: E402
from voltguard_core.transport import TopicConsumer, TopicProducer  # noqa: E402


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
