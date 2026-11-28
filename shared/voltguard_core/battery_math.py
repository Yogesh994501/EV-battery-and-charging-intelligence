"""Stateful sliding-window EV BMS anomaly detection and health scoring."""

from __future__ import annotations

import bisect
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Callable

from .schemas import (
    AlertSeverity,
    BatteryAlert,
    EnrichedTelemetry,
    HealthStatus,
    NormalizedTelemetry,
)

MAX_WINDOW_SAMPLES = 300
WINDOW_HORIZON_SEC = 60.0
OUT_OF_ORDER_GRACE_SEC = 5.0
MIN_RINT_DELTA_I = 15.0
MIN_RINT_DT_SEC = 0.2
MAX_RINT_DT_SEC = 5.0
RINT_EMA_ALPHA = 0.25


@dataclass(frozen=True)
class _RuleSpec:
    """Declarative rule metadata for scoring and alert formatting."""

    code: str
    severity: str  # "WATCH" | "WARNING" | "CRITICAL"
    penalty: int
    title: str
    predicate: Callable[[dict[str, float]], bool]
    message_fn: Callable[[dict[str, float]], str]
    metric_keys: tuple[str, ...]


_RULES: tuple[_RuleSpec, ...] = (
    _RuleSpec(
        code="THERMAL_CRITICAL",
        severity="CRITICAL",
        penalty=45,
        title="Critical Battery Over-Temperature",
        predicate=lambda m: m["pack_temp_c"] >= 60.0,
        message_fn=lambda m: f"Pack at {m['pack_temp_c']:.1f}°C (>=60°C). Stop & isolate immediately.",
        metric_keys=("pack_temp_c", "temp_rate_c_per_min"),
    ),
    _RuleSpec(
        code="THERMAL_HIGH",
        severity="WARNING",
        penalty=25,
        title="High Battery Temperature",
        predicate=lambda m: 52.0 <= m["pack_temp_c"] < 60.0,
        message_fn=lambda m: f"Pack at {m['pack_temp_c']:.1f}°C (>=52°C). Derate fast charging.",
        metric_keys=("pack_temp_c", "temp_rate_c_per_min"),
    ),
    _RuleSpec(
        code="THERMAL_WATCH",
        severity="WATCH",
        penalty=5,
        title="Elevated Battery Temperature Watch",
        predicate=lambda m: 48.0 <= m["pack_temp_c"] < 52.0,
        message_fn=lambda m: f"Pack warming to {m['pack_temp_c']:.1f}°C.",
        metric_keys=("pack_temp_c",),
    ),
    _RuleSpec(
        code="THERMAL_RUNAWAY_RISK",
        severity="CRITICAL",
        penalty=40,
        title="Thermal Runaway Velocity Risk",
        predicate=lambda m: m["temp_rate_c_per_min"] >= 2.5,
        message_fn=lambda m: f"Pack heating at +{m['temp_rate_c_per_min']:.2f}°C/min (>=2.5°C/min).",
        metric_keys=("pack_temp_c", "temp_rate_c_per_min"),
    ),
    _RuleSpec(
        code="THERMAL_VELOCITY_HIGH",
        severity="WARNING",
        penalty=20,
        title="Rapid Battery Heating Detected",
        predicate=lambda m: 1.5 <= m["temp_rate_c_per_min"] < 2.5,
        message_fn=lambda m: f"Pack heating at +{m['temp_rate_c_per_min']:.2f}°C/min (>=1.5°C/min).",
        metric_keys=("pack_temp_c", "temp_rate_c_per_min"),
    ),
    _RuleSpec(
        code="CELL_IMBALANCE_CRITICAL",
        severity="CRITICAL",
        penalty=35,
        title="Critical Cell Voltage Imbalance",
        predicate=lambda m: m.get("cell_delta_mv", -1.0) >= 150.0,
        message_fn=lambda m: f"Cell spread {m['cell_delta_mv']:.0f} mV (>=150 mV). Service required.",
        metric_keys=("cell_delta_mv", "pack_voltage_v"),
    ),
    _RuleSpec(
        code="CELL_IMBALANCE_HIGH",
        severity="WARNING",
        penalty=18,
        title="Cell Voltage Imbalance Detected",
        predicate=lambda m: 80.0 <= m.get("cell_delta_mv", -1.0) < 150.0,
        message_fn=lambda m: f"Cell spread {m['cell_delta_mv']:.0f} mV (>=80 mV). Rebalance recommended.",
        metric_keys=("cell_delta_mv", "pack_voltage_v"),
    ),
    _RuleSpec(
        code="INTERNAL_RESISTANCE_SPIKE",
        severity="WARNING",
        penalty=15,
        title="Internal Resistance Spike",
        predicate=lambda m: m["internal_res_mohm"] >= m["baseline_mohm"] * 1.6,
        message_fn=lambda m: (
            f"Pack R_int {m['internal_res_mohm']:.1f} mΩ vs {m['baseline_mohm']:.1f} mΩ baseline."
        ),
        metric_keys=("internal_res_mohm", "pack_voltage_v", "pack_current_a"),
    ),
    _RuleSpec(
        code="CRITICAL_LOW_SOC",
        severity="WARNING",
        penalty=10,
        title="Critical Low State of Charge",
        predicate=lambda m: m["soc_pct"] <= 15.0,
        message_fn=lambda m: f"SoC at {m['soc_pct']:.1f}% ({m['projected_range_km']:.1f} km range left).",
        metric_keys=("soc_pct", "projected_range_km"),
    ),
    _RuleSpec(
        code="LOW_SOC",
        severity="WATCH",
        penalty=5,
        title="Low State of Charge Watch",
        predicate=lambda m: 15.0 < m["soc_pct"] <= 25.0,
        message_fn=lambda m: f"SoC at {m['soc_pct']:.1f}%.",
        metric_keys=("soc_pct", "projected_range_km"),
    ),
)

_SEVERITY_ORDER = {"HEALTHY": 0, "WATCH": 1, "WARNING": 2, "CRITICAL": 3}


@dataclass
class _VehicleState:
    """Bounded per-vehicle streaming state."""

    samples: list[tuple[float, int, NormalizedTelemetry]] = field(default_factory=list)
    seq: int = 0
    latest_ts: float | None = None
    internal_res_mohm: float = 35.0
    alert_history: dict[str, tuple[str, float]] = field(default_factory=dict)


def _compute_temp_slope_c_per_min(samples: list[tuple[float, int, NormalizedTelemetry]]) -> float:
    """Compute OLS temperature slope (°C/min) across samples spanning >=10 seconds."""
    if len(samples) < 3:
        return 0.0
    t0 = samples[0][0]
    span_sec = samples[-1][0] - t0
    if span_sec < 10.0:
        return 0.0

    xs = [(ts - t0) / 60.0 for ts, _, _ in samples]
    ys = [s.pack_temp_c for _, _, s in samples]
    n = float(len(xs))
    mean_x = sum(xs) / n
    mean_y = sum(ys) / n
    denom = sum((x - mean_x) ** 2 for x in xs)
    if denom <= 1e-9:
        return 0.0
    numer = sum((x - mean_x) * (y - mean_y) for x, y in zip(xs, ys))
    return round(numer / denom, 3)


def _maybe_update_rint(
    prev: NormalizedTelemetry,
    prev_ts: float,
    curr: NormalizedTelemetry,
    curr_ts: float,
    current_rint: float,
) -> float:
    """Update smoothed internal resistance (mOhm) when a clean load step occurs."""
    dt = curr_ts - prev_ts
    if dt < MIN_RINT_DT_SEC or dt > MAX_RINT_DT_SEC:
        return current_rint
    if prev.charging_state != curr.charging_state:
        return current_rint
    delta_i = curr.pack_current_a - prev.pack_current_a
    delta_v = curr.pack_voltage_v - prev.pack_voltage_v
    if abs(delta_i) < MIN_RINT_DELTA_I:
        return current_rint
    # Physical sign guard: higher discharge current (+dI) drops terminal voltage (-dV).
    if delta_v * delta_i >= 0.0:
        return current_rint
    r_inst = min(300.0, max(5.0, abs(delta_v / delta_i) * 1000.0))
    return round(RINT_EMA_ALPHA * r_inst + (1.0 - RINT_EMA_ALPHA) * current_rint, 2)


class BatteryGuardrailsTracker:
    """Real-time stateful BMS anomaly detector and health scorer per EV."""

    def __init__(
        self,
        nominal_range_km: float = 320.0,
        baseline_mohm: float = 35.0,
        cooldown_sec: float = 15.0,
    ) -> None:
        self.nominal_range_km = nominal_range_km
        self.baseline_mohm = baseline_mohm
        self.cooldown_sec = cooldown_sec
        self._vehicles: dict[str, _VehicleState] = {}

    def reset(self, vehicle_id: str | None = None) -> None:
        """Clear state for one vehicle or all tracked vehicles."""
        if vehicle_id is None:
            self._vehicles.clear()
        else:
            self._vehicles.pop(vehicle_id, None)

    def _compute_projected_range_km(self, soc_pct: float, pack_temp_c: float) -> float:
        thermal_factor = max(0.70, 1.0 - max(0.0, (pack_temp_c - 40.0) * 0.006))
        return round((soc_pct / 100.0) * self.nominal_range_km * thermal_factor, 1)

    def process(
        self,
        sample: NormalizedTelemetry,
        now_ts: datetime | None = None,
    ) -> tuple[EnrichedTelemetry, list[BatteryAlert]]:
        """Process one normalized EV telemetry event and return enriched output plus new alerts."""
        proc_start = time.perf_counter()
        proc_wall = now_ts or datetime.now(timezone.utc)
        sample_epoch = sample.timestamp.timestamp()

        state = self._vehicles.get(sample.vehicle_id)
        if state is None:
            state = _VehicleState(internal_res_mohm=self.baseline_mohm)
            self._vehicles[sample.vehicle_id] = state

        # Reject out-of-order stale events older than latest_ts - 5s, but keep state consistent.
        stale = state.latest_ts is not None and sample_epoch < (state.latest_ts - OUT_OF_ORDER_GRACE_SEC)
        if not stale:
            state.seq += 1
            entry = (sample_epoch, state.seq, sample)
            idx = bisect.bisect_left(state.samples, entry)
            state.samples.insert(idx, entry)
            if state.latest_ts is None or sample_epoch > state.latest_ts:
                state.latest_ts = sample_epoch

            # Update internal resistance strictly against timestamp-preceding neighbor.
            if idx > 0:
                prev_ts, _, prev_sample = state.samples[idx - 1]
                state.internal_res_mohm = _maybe_update_rint(
                    prev_sample, prev_ts, sample, sample_epoch, state.internal_res_mohm
                )

            cutoff = state.latest_ts - WINDOW_HORIZON_SEC
            while state.samples and (state.samples[0][0] < cutoff or len(state.samples) > MAX_WINDOW_SAMPLES):
                state.samples.pop(0)

        temp_rate = _compute_temp_slope_c_per_min(state.samples)
        cell_delta_mv: float | None = None
        if sample.min_cell_mv is not None and sample.max_cell_mv is not None:
            cell_delta_mv = round(max(0.0, sample.max_cell_mv - sample.min_cell_mv), 1)

        projected_range_km = self._compute_projected_range_km(sample.soc_pct, sample.pack_temp_c)

        metric_ctx: dict[str, float] = {
            "pack_temp_c": sample.pack_temp_c,
            "temp_rate_c_per_min": temp_rate,
            "internal_res_mohm": state.internal_res_mohm,
            "baseline_mohm": self.baseline_mohm,
            "soc_pct": sample.soc_pct,
            "projected_range_km": projected_range_km,
            "pack_voltage_v": sample.pack_voltage_v,
            "pack_current_a": sample.pack_current_a,
        }
        if cell_delta_mv is not None:
            metric_ctx["cell_delta_mv"] = cell_delta_mv

        active_flags: list[str] = []
        penalty_sum = 0
        highest_severity: HealthStatus = "HEALTHY"
        alerts: list[BatteryAlert] = []
        emit_epoch = proc_wall.timestamp()
        epoch_ms = int(emit_epoch * 1000)

        for rule in _RULES:
            if not rule.predicate(metric_ctx):
                continue
            active_flags.append(rule.code)
            penalty_sum += rule.penalty
            if _SEVERITY_ORDER[rule.severity] > _SEVERITY_ORDER[highest_severity]:
                highest_severity = rule.severity  # type: ignore[assignment]

            if rule.severity in ("WARNING", "CRITICAL"):
                prev_record = state.alert_history.get(rule.code)
                should_emit = (
                    prev_record is None
                    or (emit_epoch - prev_record[1]) >= self.cooldown_sec
                    or _SEVERITY_ORDER[rule.severity] > _SEVERITY_ORDER[prev_record[0]]
                )
                if should_emit:
                    state.alert_history[rule.code] = (rule.severity, emit_epoch)
                    sev: AlertSeverity = rule.severity  # type: ignore[assignment]
                    alerts.append(
                        BatteryAlert(
                            alert_id=f"alt-{sample.vehicle_id}-{rule.code}-{epoch_ms}",
                            vehicle_id=sample.vehicle_id,
                            timestamp=proc_wall,
                            severity=sev,
                            rule_code=rule.code,
                            title=rule.title,
                            message=rule.message_fn(metric_ctx),
                            metrics={k: round(metric_ctx[k], 3) for k in rule.metric_keys if k in metric_ctx},
                        )
                    )

        health_score = max(0, min(100, 100 - penalty_sum))
        processing_ms = round((time.perf_counter() - proc_start) * 1000.0, 3)

        enriched = EnrichedTelemetry(
            vehicle_id=sample.vehicle_id,
            timestamp=sample.timestamp,
            latitude=sample.latitude,
            longitude=sample.longitude,
            speed_kmh=sample.speed_kmh,
            soc_pct=sample.soc_pct,
            charging_state=sample.charging_state,
            pack_voltage_v=sample.pack_voltage_v,
            pack_current_a=sample.pack_current_a,
            pack_temp_c=sample.pack_temp_c,
            cell_delta_mv=cell_delta_mv,
            temp_rate_c_per_min=temp_rate,
            internal_res_mohm=state.internal_res_mohm,
            projected_range_km=projected_range_km,
            health_score=health_score,
            health_status=highest_severity,
            active_flags=active_flags,
            processed_at=proc_wall,
            processing_ms=processing_ms,
        )
        return enriched, alerts
