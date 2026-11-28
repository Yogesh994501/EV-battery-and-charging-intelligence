"""Unit tests for VoltGuard stateful BMS anomaly math and alert cooldowns."""

from __future__ import annotations

import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "shared"))

from voltguard_core.battery_math import BatteryGuardrailsTracker  # noqa: E402
from voltguard_core.schemas import NormalizedTelemetry  # noqa: E402


def _make_sample(
    vid: str = "EV-104",
    offset_sec: float = 0.0,
    soc_pct: float = 70.0,
    temp_c: float = 34.0,
    voltage_v: float = 400.0,
    current_a: float = 60.0,
    min_cell_mv: float | None = 3690.0,
    max_cell_mv: float | None = 3715.0,
    charging_state: str = "DISCHARGING",
) -> NormalizedTelemetry:
    base = datetime(2026, 11, 28, 12, 0, 0, tzinfo=timezone.utc)
    return NormalizedTelemetry(
        vehicle_id=vid,
        timestamp=base + timedelta(seconds=offset_sec),
        latitude=12.9716,
        longitude=77.5946,
        speed_kmh=40.0,
        soc_pct=soc_pct,
        charging_state=charging_state,  # type: ignore[arg-type]
        pack_voltage_v=voltage_v,
        pack_current_a=current_a,
        pack_temp_c=temp_c,
        min_cell_mv=min_cell_mv,
        max_cell_mv=max_cell_mv,
    )


def test_thermal_velocity_detected_before_critical_threshold() -> None:
    tracker = BatteryGuardrailsTracker()
    base = datetime(2026, 11, 28, 12, 0, 0, tzinfo=timezone.utc)
    alerts_all = []
    # +2.0 C/min ramp from 45.0C to 46.0C over 30s (still well below 52C static threshold).
    for i in range(6):
        sec = i * 6.0
        temp = 45.0 + (2.0 * (sec / 60.0))
        enriched, alerts = tracker.process(
            _make_sample(offset_sec=sec, temp_c=temp),
            now_ts=base + timedelta(seconds=sec),
        )
        alerts_all.extend(alerts)

    assert 1.95 <= enriched.temp_rate_c_per_min <= 2.05
    assert "THERMAL_VELOCITY_HIGH" in enriched.active_flags
    assert any(a.rule_code == "THERMAL_VELOCITY_HIGH" and a.severity == "WARNING" for a in alerts_all)


def test_cell_imbalance_critical_and_cooldown_escalation() -> None:
    tracker = BatteryGuardrailsTracker(cooldown_sec=15.0)
    base = datetime(2026, 11, 28, 12, 0, 0, tzinfo=timezone.utc)

    # First warning at 100 mV spread
    e1, a1 = tracker.process(_make_sample(offset_sec=0, min_cell_mv=3600, max_cell_mv=3700), now_ts=base)
    assert "CELL_IMBALANCE_HIGH" in e1.active_flags
    assert len(a1) == 1

    # Repeated warning within cooldown is suppressed
    _, a2 = tracker.process(
        _make_sample(offset_sec=5, min_cell_mv=3600, max_cell_mv=3705),
        now_ts=base + timedelta(seconds=5),
    )
    assert len(a2) == 0

    # Escalation to critical (>=150 mV) bypasses cooldown immediately
    e3, a3 = tracker.process(
        _make_sample(offset_sec=8, min_cell_mv=3560, max_cell_mv=3720),
        now_ts=base + timedelta(seconds=8),
    )
    assert e3.health_status == "CRITICAL"
    assert e3.health_score <= 65
    assert any(a.rule_code == "CELL_IMBALANCE_CRITICAL" for a in a3)


def test_rint_physical_sign_and_mode_switch_guards() -> None:
    tracker = BatteryGuardrailsTracker(baseline_mohm=35.0)
    base = datetime(2026, 11, 28, 12, 0, 0, tzinfo=timezone.utc)

    tracker.process(_make_sample(offset_sec=0, voltage_v=400.0, current_a=50.0), now_ts=base)
    # Valid load jump: dI=+100A, dV=-6.0V -> r_inst=60mOhm -> EMA = 0.25*60 + 0.75*35 = 41.25
    e2, _ = tracker.process(
        _make_sample(offset_sec=1, voltage_v=394.0, current_a=150.0),
        now_ts=base + timedelta(seconds=1),
    )
    assert e2.internal_res_mohm == 41.25

    # Switching from DISCHARGING to CHARGING must NOT pollute R_int
    e3, _ = tracker.process(
        _make_sample(offset_sec=2, voltage_v=412.0, current_a=-80.0, charging_state="CHARGING"),
        now_ts=base + timedelta(seconds=2),
    )
    assert e3.internal_res_mohm == 41.25


def test_stale_out_of_order_sample_ignored() -> None:
    tracker = BatteryGuardrailsTracker()
    base = datetime(2026, 11, 28, 12, 0, 0, tzinfo=timezone.utc)
    tracker.process(_make_sample(offset_sec=20, temp_c=35.0), now_ts=base + timedelta(seconds=20))
    # 12s older than latest_ts (beyond 5s grace window) -> shouldn't perturb slope
    e_late, _ = tracker.process(_make_sample(offset_sec=8, temp_c=50.0), now_ts=base + timedelta(seconds=21))
    assert e_late.temp_rate_c_per_min == 0.0
