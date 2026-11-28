"""Health- and congestion-aware smart EV charging station router."""

from __future__ import annotations

import math
import time
from dataclasses import dataclass
from datetime import datetime, timezone

from .schemas import (
    ChargerStatus,
    ChargingRecommendation,
    EnrichedTelemetry,
    RecommendationStatus,
    StationAlternative,
)

THERMAL_FLAGS = {
    "THERMAL_WATCH",
    "THERMAL_HIGH",
    "THERMAL_CRITICAL",
    "THERMAL_VELOCITY_HIGH",
    "THERMAL_RUNAWAY_RISK",
}
CRITICAL_THERMAL_FLAGS = {"THERMAL_CRITICAL", "THERMAL_RUNAWAY_RISK"}


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Compute great-circle distance between two WGS-84 coordinates in kilometers."""
    r_km = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2.0) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2.0) ** 2
    return 2.0 * r_km * math.asin(min(1.0, math.sqrt(a)))


@dataclass(frozen=True)
class _ScoredStation:
    station: ChargerStatus
    distance_km: float
    eta_min: float
    wait_min: float
    grid_penalty: float
    thermal_penalty: float
    total_cost: float
    score: float
    rejection_reason: str


def _score_station(
    telemetry: EnrichedTelemetry,
    station: ChargerStatus,
    thermal_stressed: bool,
) -> _ScoredStation:
    distance_km = round(haversine_km(telemetry.latitude, telemetry.longitude, station.latitude, station.longitude) * 1.25, 2)
    eta_min = round((distance_km / max(telemetry.speed_kmh, 25.0)) * 60.0, 1)
    wait_min = round((station.queue_count * 8.0) + (0.0 if station.available_ports > 0 else station.avg_wait_min), 1)
    grid_penalty = 10.0 if station.grid_load_pct > 85.0 else 0.0

    thermal_penalty = 0.0
    if thermal_stressed and not station.liquid_cooled:
        if station.max_kw > 100.0:
            thermal_penalty = 12.0
        elif station.max_kw > 60.0:
            thermal_penalty = 6.0

    total_cost = eta_min + wait_min + grid_penalty + thermal_penalty
    score = round(100.0 / (1.0 + total_cost / 30.0), 1)

    if station.status == "OFFLINE":
        reason = "Station OFFLINE"
    elif thermal_penalty >= 12.0:
        reason = "Non-cooled >100 kW thermal penalty"
    elif grid_penalty > 0:
        reason = f"Grid load {station.grid_load_pct:.0f}% (>85%)"
    elif wait_min >= eta_min and wait_min > 0:
        reason = f"Queue wait {wait_min:.1f} min"
    else:
        reason = f"Higher total ETA + wait ({eta_min + wait_min:.1f} min)"

    return _ScoredStation(
        station=station,
        distance_km=distance_km,
        eta_min=eta_min,
        wait_min=wait_min,
        grid_penalty=grid_penalty,
        thermal_penalty=thermal_penalty,
        total_cost=total_cost,
        score=score,
        rejection_reason=reason,
    )


class ChargerRouterEngine:
    """Multi-stream router pairing enriched EV state with live charging station telemetry."""

    def __init__(self, warmup_grace_sec: float = 3.0, refresh_sec: float = 15.0) -> None:
        self.warmup_grace_sec = warmup_grace_sec
        self.refresh_sec = refresh_sec
        self._boot_epoch = time.monotonic()
        self._stations: dict[str, ChargerStatus] = {}
        self._latest_ev: dict[str, EnrichedTelemetry] = {}
        self._deferred_evs: dict[str, EnrichedTelemetry] = {}
        self._active_recs: dict[str, ChargingRecommendation] = {}
        self._last_emit_epoch: dict[str, float] = {}

    def reset(self) -> None:
        """Clear cached station state, active recommendations, and warmup timers."""
        self._stations.clear()
        self._latest_ev.clear()
        self._deferred_evs.clear()
        self._active_recs.clear()
        self._last_emit_epoch.clear()
        self._boot_epoch = time.monotonic()

    def update_charger(self, station: ChargerStatus, now_epoch: float | None = None) -> list[ChargingRecommendation]:
        """Cache station update and re-evaluate deferred or affected EV recommendations."""
        now = time.time() if now_epoch is None else now_epoch
        was_empty = len(self._stations) == 0
        self._stations[station.station_id] = station

        emitted: list[ChargingRecommendation] = []
        if was_empty and self._deferred_evs:
            deferred = list(self._deferred_evs.values())
            self._deferred_evs.clear()
            for ev in deferred:
                rec = self.evaluate_vehicle(ev, now_epoch=now)
                if rec is not None:
                    emitted.append(rec)

        # Re-evaluate vehicles actively dispatched to this station (or all triggered if station came back online).
        for vid, prev_rec in list(self._active_recs.items()):
            ev = self._latest_ev.get(vid)
            if ev is None:
                continue
            station_changed = prev_rec.recommended_station_id == station.station_id
            recovered_grid = prev_rec.status == "NO_STATIONS_ONLINE" and station.status == "ONLINE"
            became_better_open = station.status == "ONLINE" and station.available_ports > 0
            if station_changed or recovered_grid or became_better_open:
                rec = self.evaluate_vehicle(ev, now_epoch=now, force_recheck=station_changed or recovered_grid)
                if rec is not None:
                    emitted.append(rec)
        return emitted

    def evaluate_vehicle(
        self,
        telemetry: EnrichedTelemetry,
        now_epoch: float | None = None,
        force_recheck: bool = False,
    ) -> ChargingRecommendation | None:
        """Evaluate whether a vehicle needs charging/thermal dispatch or clearance."""
        now = time.time() if now_epoch is None else now_epoch
        self._latest_ev[telemetry.vehicle_id] = telemetry

        if not self._stations and (time.monotonic() - self._boot_epoch) < self.warmup_grace_sec:
            self._deferred_evs[telemetry.vehicle_id] = telemetry
            return None

        flags = set(telemetry.active_flags)
        thermal_stressed = (
            telemetry.pack_temp_c >= 48.0
            or telemetry.temp_rate_c_per_min >= 1.5
            or bool(flags & THERMAL_FLAGS)
        )
        critical_thermal = telemetry.pack_temp_c >= 60.0 or bool(flags & CRITICAL_THERMAL_FLAGS)
        low_energy = telemetry.soc_pct <= 25.0 or telemetry.projected_range_km <= 35.0
        prev_rec = self._active_recs.get(telemetry.vehicle_id)
        ts_dt = datetime.fromtimestamp(now, tz=timezone.utc)
        rec_id = f"rec-{telemetry.vehicle_id}-{int(now * 1000)}"

        # Vehicle plugged in and charging safely: clear any prior routing arc unless critical thermal abort.
        if telemetry.charging_state == "CHARGING" and not critical_thermal:
            if prev_rec is not None and prev_rec.status != "CLEARED":
                cleared = ChargingRecommendation(
                    recommendation_id=rec_id,
                    vehicle_id=telemetry.vehicle_id,
                    timestamp=ts_dt,
                    status="CLEARED",
                    trigger_reason="RECOVERED",
                )
                self._active_recs.pop(telemetry.vehicle_id, None)
                self._last_emit_epoch[telemetry.vehicle_id] = now
                return cleared
            return None

        # Recovered while driving / idling.
        if not thermal_stressed and not low_energy:
            if prev_rec is not None and telemetry.soc_pct > 28.0:
                cleared = ChargingRecommendation(
                    recommendation_id=rec_id,
                    vehicle_id=telemetry.vehicle_id,
                    timestamp=ts_dt,
                    status="CLEARED",
                    trigger_reason="RECOVERED",
                )
                self._active_recs.pop(telemetry.vehicle_id, None)
                self._last_emit_epoch[telemetry.vehicle_id] = now
                return cleared
            return None

        # Determine trigger reason & recommendation status.
        if telemetry.charging_state == "CHARGING" and critical_thermal:
            rec_status: RecommendationStatus = "THERMAL_ABORT_CHARGING"
            trigger_reason = "CRITICAL_THERMAL_ABORT"
        else:
            rec_status = "ACTIVE"
            if low_energy and thermal_stressed:
                trigger_reason = "LOW_SOC_AND_THERMAL_STRESS"
            elif thermal_stressed:
                trigger_reason = "THERMAL_STRESS"
            elif telemetry.soc_pct <= 25.0:
                trigger_reason = "LOW_SOC"
            else:
                trigger_reason = "LOW_RANGE"

        online_stations = [s for s in self._stations.values() if s.status != "OFFLINE"]
        if not online_stations:
            no_station_rec = ChargingRecommendation(
                recommendation_id=rec_id,
                vehicle_id=telemetry.vehicle_id,
                timestamp=ts_dt,
                status="NO_STATIONS_ONLINE",
                trigger_reason="ALL_STATIONS_OFFLINE",
                degraded_wait_warning=True,
                score=0.0,
            )
            if self._should_emit(telemetry.vehicle_id, no_station_rec, prev_rec, now, force_recheck):
                self._active_recs[telemetry.vehicle_id] = no_station_rec
                self._last_emit_epoch[telemetry.vehicle_id] = now
                return no_station_rec
            return None

        eligible = [s for s in online_stations if not (s.available_ports == 0 and s.queue_count >= 6)]
        degraded_wait = len(eligible) == 0
        pool = eligible if eligible else online_stations

        scored = sorted(
            (_score_station(telemetry, st, thermal_stressed) for st in pool),
            key=lambda item: (-item.score, item.total_cost, item.station.station_id),
        )
        best = scored[0]
        alternatives = [
            StationAlternative(
                station_id=alt.station.station_id,
                name=alt.station.name,
                distance_km=alt.distance_km,
                estimated_wait_min=alt.wait_min,
                score=alt.score,
                rejection_reason=alt.rejection_reason,
            )
            for alt in scored[1:4]
        ]

        recommended_max_kw = min(best.station.max_kw, 60.0) if thermal_stressed else best.station.max_kw
        recommendation = ChargingRecommendation(
            recommendation_id=rec_id,
            vehicle_id=telemetry.vehicle_id,
            timestamp=ts_dt,
            status=rec_status,
            trigger_reason=trigger_reason,
            recommended_station_id=best.station.station_id,
            recommended_station_name=best.station.name,
            station_lat=best.station.latitude,
            station_lon=best.station.longitude,
            distance_km=best.distance_km,
            eta_min=best.eta_min,
            estimated_wait_min=best.wait_min,
            recommended_max_kw=recommended_max_kw,
            thermal_derating_applied=thermal_stressed and best.station.max_kw > 60.0,
            degraded_wait_warning=degraded_wait or best.wait_min >= 15.0,
            score=best.score,
            alternatives=alternatives,
        )

        if self._should_emit(telemetry.vehicle_id, recommendation, prev_rec, now, force_recheck):
            self._active_recs[telemetry.vehicle_id] = recommendation
            self._last_emit_epoch[telemetry.vehicle_id] = now
            return recommendation
        return None

    def _should_emit(
        self,
        vehicle_id: str,
        current: ChargingRecommendation,
        previous: ChargingRecommendation | None,
        now: float,
        force_recheck: bool,
    ) -> bool:
        if previous is None:
            return True
        if previous.status != current.status:
            return True
        if previous.recommended_station_id != current.recommended_station_id:
            return True
        if force_recheck and abs(previous.score - current.score) >= 5.0:
            return True
        last_ts = self._last_emit_epoch.get(vehicle_id, 0.0)
        return (now - last_ts) >= self.refresh_sec
