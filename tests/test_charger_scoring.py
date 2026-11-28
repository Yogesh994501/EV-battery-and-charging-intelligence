"""Unit tests for smart EV charger routing, thermal derating, and mid-trip re-route."""

from __future__ import annotations

import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "shared"))

from voltguard_core.charger_scoring import ChargerRouterEngine  # noqa: E402
from voltguard_core.schemas import ChargerStatus, EnrichedTelemetry  # noqa: E402


def _charger(
    sid: str,
    lat: float,
    lon: float,
    avail: int = 3,
    queue: int = 0,
    max_kw: float = 120.0,
    cooled: bool = False,
    wait_min: float = 4.0,
    status: str = "ONLINE",
) -> ChargerStatus:
    return ChargerStatus(
        station_id=sid,
        name=f"Hub {sid}",
        timestamp=datetime(2026, 11, 28, 12, 0, 0, tzinfo=timezone.utc),
        latitude=lat,
        longitude=lon,
        total_ports=6,
        available_ports=avail,
        queue_count=queue,
        max_kw=max_kw,
        avg_wait_min=wait_min,
        grid_load_pct=50.0,
        liquid_cooled=cooled,
        status=status,  # type: ignore[arg-type]
    )


def _ev(
    vid: str = "EV-104",
    soc: float = 20.0,
    temp_c: float = 35.0,
    flags: list[str] | None = None,
    charging_state: str = "DISCHARGING",
) -> EnrichedTelemetry:
    return EnrichedTelemetry(
        vehicle_id=vid,
        timestamp=datetime(2026, 11, 28, 12, 0, 0, tzinfo=timezone.utc),
        latitude=12.9716,
        longitude=77.5946,
        speed_kmh=40.0,
        soc_pct=soc,
        charging_state=charging_state,  # type: ignore[arg-type]
        pack_voltage_v=385.0,
        pack_current_a=80.0,
        pack_temp_c=temp_c,
        cell_delta_mv=25.0,
        temp_rate_c_per_min=0.0,
        internal_res_mohm=35.0,
        projected_range_km=soc * 3.2,
        health_score=90,
        health_status="WATCH",
        active_flags=flags or ["LOW_SOC"],
        processed_at=datetime(2026, 11, 28, 12, 0, 0, tzinfo=timezone.utc),
        processing_ms=1.0,
    )


def test_warmup_defers_until_first_charger_arrives() -> None:
    router = ChargerRouterEngine(warmup_grace_sec=5.0)
    assert router.evaluate_vehicle(_ev(), now_epoch=1000.0) is None
    emitted = router.update_charger(_charger("HUB-A", 12.975, 77.600), now_epoch=1001.0)
    assert len(emitted) == 1
    assert emitted[0].recommended_station_id == "HUB-A"


def test_congested_nearest_hub_loses_to_open_hub_and_reroutes_on_surge() -> None:
    router = ChargerRouterEngine(warmup_grace_sec=0.0)
    router.update_charger(_charger("HUB-NEAR-BUSY", 12.972, 77.596, avail=0, queue=4, wait_min=15.0), now_epoch=100.0)
    router.update_charger(_charger("HUB-OPEN", 12.980, 77.615, avail=3, queue=0, wait_min=2.0), now_epoch=100.0)

    rec = router.evaluate_vehicle(_ev(), now_epoch=101.0)
    assert rec is not None
    assert rec.recommended_station_id == "HUB-OPEN"
    assert len(rec.alternatives) == 1

    # Now HUB-OPEN gets surged full -> should auto re-route if third hub is available
    router.update_charger(_charger("HUB-BACKUP", 12.985, 77.620, avail=2, queue=0), now_epoch=102.0)
    reroutes = router.update_charger(
        _charger("HUB-OPEN", 12.980, 77.615, avail=0, queue=5, wait_min=24.0),
        now_epoch=103.0,
    )
    assert any(r.recommended_station_id == "HUB-BACKUP" for r in reroutes)


def test_thermal_stress_applies_derating_and_prefers_cooled_station() -> None:
    router = ChargerRouterEngine(warmup_grace_sec=0.0)
    router.update_charger(_charger("HUB-UNCOOLED-150", 12.975, 77.600, max_kw=150.0, cooled=False), now_epoch=100.0)
    router.update_charger(_charger("HUB-COOLED-120", 12.976, 77.602, max_kw=120.0, cooled=True), now_epoch=100.0)

    ev = _ev(soc=45.0, temp_c=50.5, flags=["THERMAL_WATCH"])
    rec = router.evaluate_vehicle(ev, now_epoch=101.0)
    assert rec is not None
    assert rec.recommended_station_id == "HUB-COOLED-120"
    assert rec.thermal_derating_applied is True
    assert rec.recommended_max_kw == 60.0


def test_charging_recovery_emits_cleared() -> None:
    router = ChargerRouterEngine(warmup_grace_sec=0.0)
    router.update_charger(_charger("HUB-A", 12.975, 77.600), now_epoch=100.0)
    rec = router.evaluate_vehicle(_ev(soc=20.0), now_epoch=101.0)
    assert rec is not None and rec.status == "ACTIVE"

    cleared = router.evaluate_vehicle(
        _ev(soc=24.0, temp_c=35.0, flags=[], charging_state="CHARGING"),
        now_epoch=105.0,
    )
    assert cleared is not None and cleared.status == "CLEARED"
