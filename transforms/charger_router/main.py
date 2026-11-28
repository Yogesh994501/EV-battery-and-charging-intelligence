"""Condense Custom Transform #2: Smart Health- & Congestion-Aware Charger Router."""

from __future__ import annotations

import json
import sys
from pathlib import Path

_HERE = Path(__file__).resolve()
if not (_HERE.parent / "voltguard_core").exists():
    _SHARED = _HERE.parents[2] / "shared"
    if _SHARED.exists() and str(_SHARED) not in sys.path:
        sys.path.insert(0, str(_SHARED))

from voltguard_core.charger_scoring import ChargerRouterEngine  # noqa: E402
from voltguard_core.config import load_settings  # noqa: E402
from voltguard_core.runtime import configure_json_logging, install_shutdown_event, start_healthz_server  # noqa: E402
from voltguard_core.schemas import ChargerStatus, EnrichedTelemetry  # noqa: E402
from voltguard_core.transport import TopicConsumer, TopicProducer  # noqa: E402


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
