"""Deterministic Bengaluru EV fleet & charging hub simulation engine."""

from __future__ import annotations

import math
import random
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any


@dataclass
class SimVehicle:
    vehicle_id: str
    lat: float
    lon: float
    heading_rad: float
    speed_kmh: float
    soc: float
    pack_temp_c: float
    voltage_v: float
    current_a: float
    cell_delta_mv: float
    odometer_km: float
    charging_state: str = "DISCHARGING"
    fault_mode: str | None = None
    fault_step: int = 0


@dataclass
class SimCharger:
    station_id: str
    name: str
    lat: float
    lon: float
    total_ports: int
    available_ports: int
    queue_count: int
    max_kw: float
    avg_wait_min: float
    grid_load_pct: float
    liquid_cooled: bool
    status: str = "ONLINE"
    surged: bool = False


_SEED_HUBS: list[tuple[str, str, float, float, int, int, int, float, float, float, bool]] = [
    ("HUB-BLR-01", "MG Road SuperHub", 12.9756, 77.6066, 6, 3, 0, 150.0, 2.0, 58.0, False),
    ("HUB-BLR-02", "Indiranagar LiquidCool", 12.9784, 77.6408, 6, 4, 0, 120.0, 2.0, 48.0, True),
    ("HUB-BLR-03", "Koramangala GridPoint", 12.9352, 77.6245, 4, 2, 1, 60.0, 5.0, 62.0, False),
    ("HUB-BLR-04", "HSR Sector 2 Depot", 12.9121, 77.6446, 8, 5, 0, 60.0, 3.0, 42.0, True),
    ("HUB-BLR-05", "Whitefield Express DC", 12.9698, 77.7499, 6, 2, 2, 150.0, 10.0, 74.0, False),
    ("HUB-BLR-06", "Hebbal North Plaza", 13.0358, 77.5970, 4, 3, 0, 50.0, 2.0, 39.0, False),
    ("HUB-BLR-07", "Jayanagar EcoCharge", 12.9250, 77.5938, 4, 2, 0, 60.0, 4.0, 51.0, True),
    ("HUB-BLR-08", "Electronic City MegaHub", 12.8452, 77.6602, 8, 6, 0, 150.0, 2.0, 45.0, True),
]

_EV_COORDS: list[tuple[str, float, float, float, float]] = [
    ("EV-101", 12.9820, 77.5900, 78.0, 32.0),
    ("EV-102", 12.9610, 77.6120, 64.0, 33.5),
    ("EV-103", 12.9480, 77.5750, 52.0, 34.0),
    ("EV-104", 12.9720, 77.6020, 23.8, 36.5),  # Near MG Road (HUB-BLR-01) & low SoC by design
    ("EV-105", 12.9900, 77.6550, 84.0, 31.0),
    ("EV-106", 12.9200, 77.6300, 44.0, 34.5),
    ("EV-107", 12.9550, 77.6420, 61.0, 35.0),  # Healthy start, prime target for cell_imbalance
    ("EV-108", 13.0120, 77.5880, 39.0, 33.0),
    ("EV-109", 12.9330, 77.5980, 72.0, 32.5),
    ("EV-110", 12.9650, 77.7100, 21.5, 37.0),
    ("EV-111", 12.8950, 77.6500, 56.0, 33.8),
    ("EV-112", 12.9420, 77.6750, 88.0, 30.5),
]


class FleetEngine:
    """Stateful Bengaluru EV & Charger physics/scenario simulator."""

    def __init__(self, seed: int = 2026) -> None:
        self._rng = random.Random(seed)
        self.vehicles: dict[str, SimVehicle] = {}
        self.chargers: dict[str, SimCharger] = {}
        self._tick_count = 0
        self.reset()

    def reset(self) -> None:
        """Restore nominal fleet and charging hub initial conditions."""
        self._tick_count = 0
        self.vehicles = {
            vid: SimVehicle(
                vehicle_id=vid,
                lat=lat,
                lon=lon,
                heading_rad=self._rng.uniform(0.0, 2.0 * math.pi),
                speed_kmh=self._rng.uniform(32.0, 54.0),
                soc=soc,
                pack_temp_c=temp,
                voltage_v=375.0 + (soc / 100.0) * 42.0,
                current_a=85.0,
                cell_delta_mv=22.0,
                odometer_km=12000.0 + self._rng.uniform(500.0, 9000.0),
            )
            for vid, lat, lon, soc, temp in _EV_COORDS
        }
        self.chargers = {
            sid: SimCharger(
                station_id=sid,
                name=name,
                lat=lat,
                lon=lon,
                total_ports=total_p,
                available_ports=avail_p,
                queue_count=q,
                max_kw=kw,
                avg_wait_min=wait_m,
                grid_load_pct=grid_p,
                liquid_cooled=cooled,
            )
            for sid, name, lat, lon, total_p, avail_p, q, kw, wait_m, grid_p, cooled in _SEED_HUBS
        }

    def inject(self, scenario: str, target_id: str | None = None) -> str:
        """Apply a deterministic fault or congestion surge scenario."""
        if scenario == "reset":
            self.reset()
            return "fleet"

        if scenario == "thermal_spike":
            vid = target_id if target_id in self.vehicles else "EV-104"
            ev = self.vehicles[vid]
            ev.fault_mode = "thermal_spike"
            ev.fault_step = 0
            ev.pack_temp_c = max(ev.pack_temp_c, 47.0)
            return vid

        if scenario == "cell_imbalance":
            vid = target_id if target_id in self.vehicles else "EV-107"
            ev = self.vehicles[vid]
            ev.fault_mode = "cell_imbalance"
            ev.fault_step = 0
            ev.cell_delta_mv = 92.0
            return vid

        if scenario == "station_surge":
            sid = target_id if target_id in self.chargers else "HUB-BLR-01"
            hub = self.chargers[sid]
            hub.surged = True
            hub.available_ports = 0
            hub.queue_count = 5
            hub.avg_wait_min = 24.0
            hub.grid_load_pct = 93.0
            return sid

        raise ValueError(f"Unsupported scenario: {scenario}")

    def step_vehicles(self, dt_sec: float = 1.0) -> list[dict[str, Any]]:
        """Advance all EVs by dt_sec and emit Condense starter-kit compatible telemetry dicts."""
        self._tick_count += 1
        now = datetime.now(timezone.utc)
        now_iso = now.isoformat().replace("+00:00", "Z")
        events: list[dict[str, Any]] = []

        for idx, ev in enumerate(self.vehicles.values()):
            # Smooth wandering inside Bengaluru bounds [12.84..13.04, 77.53..77.75]
            ev.heading_rad += self._rng.uniform(-0.18, 0.18)
            dist_km = (ev.speed_kmh / 3600.0) * dt_sec
            dlat = (dist_km / 111.0) * math.cos(ev.heading_rad)
            dlon = (dist_km / 108.0) * math.sin(ev.heading_rad)
            ev.lat += dlat
            ev.lon += dlon
            if not (12.84 <= ev.lat <= 13.04):
                ev.heading_rad = math.pi - ev.heading_rad
                ev.lat = min(13.04, max(12.84, ev.lat))
            if not (77.53 <= ev.lon <= 77.75):
                ev.heading_rad = -ev.heading_rad
                ev.lon = min(77.75, max(77.53, ev.lon))

            ev.odometer_km += dist_km
            ev.speed_kmh = max(18.0, min(68.0, ev.speed_kmh + self._rng.uniform(-2.5, 2.5)))

            # Normal load oscillation + occasional acceleration pulse for realistic R_int observation
            base_current = 60.0 + (ev.speed_kmh * 1.1)
            if (self._tick_count + idx) % 7 == 0:
                base_current += 32.0
            ev.current_a = round(base_current + self._rng.uniform(-4.0, 4.0), 1)
            ev.soc = max(6.0, ev.soc - (0.015 * dt_sec))

            r_mohm = 34.0
            if ev.fault_mode == "thermal_spike":
                ev.fault_step += 1
                ev.pack_temp_c = min(66.0, ev.pack_temp_c + 0.35 * dt_sec)
                ev.current_a += 35.0
                r_mohm = 46.0
            elif ev.fault_mode == "cell_imbalance":
                ev.fault_step += 1
                ev.cell_delta_mv = min(185.0, ev.cell_delta_mv + 12.0 * dt_sec)
                r_mohm = 68.0 if ev.fault_step >= 2 else 36.0
            else:
                ev.pack_temp_c = max(29.0, min(42.0, ev.pack_temp_c + self._rng.uniform(-0.08, 0.08)))
                ev.cell_delta_mv = max(14.0, min(38.0, ev.cell_delta_mv + self._rng.uniform(-1.5, 1.5)))

            ocv = 358.0 + (ev.soc / 100.0) * 58.0
            ev.voltage_v = round(ocv - (ev.current_a * (r_mohm / 1000.0)), 2)

            avg_cell_mv = (ev.voltage_v * 1000.0) / 108.0
            min_cell_mv = round(avg_cell_mv - (ev.cell_delta_mv / 2.0), 1)
            max_cell_mv = round(avg_cell_mv + (ev.cell_delta_mv / 2.0), 1)

            events.append(
                {
                    "vehicle_id": ev.vehicle_id,
                    "timestamp": now_iso,
                    "latitude": round(ev.lat, 6),
                    "longitude": round(ev.lon, 6),
                    "speed_kmh": round(ev.speed_kmh, 1),
                    "soc": round(ev.soc, 2),
                    "odometer_km": round(ev.odometer_km, 2),
                    "charging_state": ev.charging_state,
                    "battery": {
                        "voltage": ev.voltage_v,
                        "current": round(ev.current_a, 1),
                        "temp_c": round(ev.pack_temp_c, 2),
                        "ambient_temp_c": 28.5,
                        "min_cell_mv": min_cell_mv,
                        "max_cell_mv": max_cell_mv,
                    },
                    "CAN": [{"id": 768, "data": f"{int(ev.soc * 10):04X}{int(ev.pack_temp_c * 10):04X}"}],
                }
            )
        return events

    def step_chargers(self) -> list[dict[str, Any]]:
        """Emit latest charging hub availability payloads."""
        now_iso = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        events: list[dict[str, Any]] = []
        for hub in self.chargers.values():
            if not hub.surged:
                drift = self._rng.choice([-2.0, 0.0, 2.0])
                hub.grid_load_pct = round(min(79.0, max(32.0, hub.grid_load_pct + drift)), 1)
            events.append(
                {
                    "station_id": hub.station_id,
                    "name": hub.name,
                    "timestamp": now_iso,
                    "latitude": hub.lat,
                    "longitude": hub.lon,
                    "total_ports": hub.total_ports,
                    "available_ports": hub.available_ports,
                    "queue_count": hub.queue_count,
                    "max_kw": hub.max_kw,
                    "avg_wait_min": hub.avg_wait_min,
                    "grid_load_pct": hub.grid_load_pct,
                    "liquid_cooled": hub.liquid_cooled,
                    "status": hub.status,
                }
            )
        return events
