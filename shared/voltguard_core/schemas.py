"""Pydantic v2 data contracts and starter-kit payload normalizer."""

from __future__ import annotations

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
