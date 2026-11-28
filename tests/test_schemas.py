"""Unit tests for VoltGuard schemas and Condense starter-kit payload normalizer."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest
from pydantic import ValidationError

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "shared"))

from voltguard_core.schemas import normalize_raw_telemetry  # noqa: E402


def test_normalize_nested_starter_kit_payload() -> None:
    raw = {
        "vehicleId": "EV-201",
        "ts": 1764337510250,
        "lat": 12.9716,
        "lon": 77.5946,
        "speed": 45.0,
        "soc": 28.5,
        "battery": {
            "voltage": 392.4,
            "current": 110.0,
            "temp_c": 41.2,
            "ambient_temp_c": 27.0,
        },
        "CAN": [{"id": 768, "data": "0F002A1E"}],
    }
    norm = normalize_raw_telemetry(raw)
    assert norm.vehicle_id == "EV-201"
    assert norm.soc_pct == 28.5
    assert norm.pack_voltage_v == 392.4
    assert norm.pack_current_a == 110.0
    assert norm.pack_temp_c == 41.2
    assert norm.min_cell_mv is None
    assert norm.max_cell_mv is None
    assert norm.charging_state == "DISCHARGING"


def test_normalize_infers_charging_from_negative_current() -> None:
    raw = {
        "vehicle_id": "EV-202",
        "timestamp": "2026-11-28T13:45:10Z",
        "latitude": 12.97,
        "longitude": 77.60,
        "soc_pct": 54.0,
        "pack_voltage_v": 405.0,
        "pack_current_a": -85.0,
        "pack_temp_c": 37.0,
        "min_cell_mv": 3720.0,
        "max_cell_mv": 3745.0,
    }
    norm = normalize_raw_telemetry(raw)
    assert norm.charging_state == "CHARGING"
    assert norm.min_cell_mv == 3720.0
    assert norm.max_cell_mv == 3745.0


def test_normalize_rejects_out_of_range_soc() -> None:
    raw = {
        "vehicle_id": "EV-BAD",
        "latitude": 12.97,
        "longitude": 77.60,
        "soc": 135.0,
        "battery": {"voltage": 390.0, "current": 10.0, "temp_c": 32.0},
    }
    with pytest.raises(ValidationError):
        normalize_raw_telemetry(raw)


def test_normalize_official_condense_ev_simulator_payload() -> None:
    """Exact payload emitted by github.com/condense-io/condense-data-simulator/utils/evDataSimulator.js."""
    raw = {
        "schema_version": "1.0",
        "event_type": "ev_battery_telemetry",
        "asset_id": "EV_044",
        "asset_type": "electric_car",
        "device_id": "BMS_044",
        "timestamp": "2026-11-28T08:56:00.000Z",
        "make_model": "Tata Nexon EV",
        "odometer_km": 52100.4,
        "battery": {
            "battery_voltage": 334.2,
            "battery_current_amp": 42.5,
            "battery_capacity_kwh": 40.5,
            "state_of_charge_pct": 24.0,
            "state_of_health_pct": 89.0,
            "battery_temp_min_c": 36.0,
            "battery_temp_max_c": 41.0,
            "battery_temp_avg_c": 38.5,
            "cell_voltage_min": 3.41,
            "cell_voltage_max": 3.57,
        },
        "charging": {
            "is_charging": False,
            "charging_station_id": None,
        },
        "location": {
            "latitude": 12.9616,
            "longitude": 77.6387,
        },
    }
    norm = normalize_raw_telemetry(raw)
    assert norm.vehicle_id == "EV_044"
    assert norm.latitude == 12.9616
    assert norm.longitude == 77.6387
    assert norm.soc_pct == 24.0
    assert norm.pack_voltage_v == 334.2
    assert norm.pack_current_a == 42.5
    assert norm.pack_temp_c == 41.0
    assert norm.min_cell_mv == 3410.0
    assert norm.max_cell_mv == 3570.0
    assert norm.charging_state == "DISCHARGING"
