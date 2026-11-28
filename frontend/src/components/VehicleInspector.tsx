import { Activity, BatteryCharging, Gauge, Thermometer, Zap } from "lucide-react";
import type { ChargingRecommendation, EnrichedTelemetry, SparklinePoint } from "../types/telemetry";

interface VehicleInspectorProps {
  vehicle: EnrichedTelemetry | null;
  sparkline: SparklinePoint[];
  recommendation: ChargingRecommendation | null;
}

function MiniSparkline({
  points,
  accessor,
  color,
  unit,
  label,
}: {
  points: SparklinePoint[];
  accessor: (p: SparklinePoint) => number | null;
  color: string;
  unit: string;
  label: string;
}) {
  const values = points.map(accessor).filter((v): v is number => v !== null);
  if (values.length < 2) {
    return (
      <div className="rounded-lg border border-slate-800 bg-slate-900/60 p-2.5">
        <div className="text-[11px] text-slate-400">{label}</div>
        <div className="mt-2 text-xs text-slate-500">Collecting samples...</div>
      </div>
    );
  }
  const min = Math.min(...values);
  const max = Math.max(...values);
  const span = Math.max(0.5, max - min);
  const w = 180;
  const h = 42;
  const coords = values
    .map((v, idx) => {
      const x = (idx / (values.length - 1)) * w;
      const y = h - ((v - min) / span) * (h - 6) - 3;
      return `${x.toFixed(1)},${y.toFixed(1)}`;
    })
    .join(" ");

  return (
    <div className="rounded-lg border border-slate-800 bg-slate-900/60 p-2.5">
      <div className="flex items-center justify-between text-[11px]">
        <span className="text-slate-400">{label}</span>
        <span className="font-mono font-semibold text-slate-200">
          {values[values.length - 1].toFixed(1)} {unit}
        </span>
      </div>
      <svg viewBox={`0 0 ${w} ${h}`} className="mt-1.5 h-10 w-full overflow-visible">
        <polyline fill="none" stroke={color} strokeWidth="2" points={coords} />
      </svg>
    </div>
  );
}

const BADGE_STYLE: Record<string, string> = {
  HEALTHY: "border-emerald-500/40 bg-emerald-500/15 text-emerald-300",
  WATCH: "border-amber-500/40 bg-amber-500/15 text-amber-300",
  WARNING: "border-orange-500/40 bg-orange-500/15 text-orange-300",
  CRITICAL: "border-red-500/50 bg-red-500/20 text-red-300 animate-pulse",
};

export function VehicleInspector({ vehicle, sparkline, recommendation }: VehicleInspectorProps) {
  if (!vehicle) {
    return (
      <div className="rounded-xl border border-slate-800 bg-slate-900/60 p-5 text-sm text-slate-400">
        Waiting for live EV telemetry stream from Condense...
      </div>
    );
  }

  return (
    <div className="space-y-3 rounded-xl border border-slate-800 bg-slate-900/70 p-4">
      <div className="flex items-center justify-between">
        <div>
          <div className="flex items-center gap-2">
            <h2 className="text-lg font-bold text-white">{vehicle.vehicle_id}</h2>
            <span className={`rounded-full border px-2.5 py-0.5 text-xs font-semibold ${BADGE_STYLE[vehicle.health_status]}`}>
              {vehicle.health_status} · {vehicle.health_score}/100
            </span>
          </div>
          <p className="mt-0.5 text-xs text-slate-400">
            {vehicle.charging_state} · {vehicle.speed_kmh.toFixed(0)} km/h · Est. Range {vehicle.projected_range_km.toFixed(1)} km
          </p>
        </div>
        <div className="text-right font-mono text-xs text-slate-400">
          <div>{vehicle.pack_voltage_v.toFixed(1)} V</div>
          <div>{vehicle.pack_current_a.toFixed(1)} A</div>
        </div>
      </div>

      <div className="grid grid-cols-2 gap-2.5 sm:grid-cols-4">
        <div className="rounded-lg border border-slate-800 bg-slate-950/60 p-2.5">
          <div className="flex items-center gap-1 text-[11px] text-slate-400">
            <BatteryCharging className="h-3.5 w-3.5 text-sky-400" /> SoC
          </div>
          <div className="mt-1 font-mono text-base font-bold text-white">{vehicle.soc_pct.toFixed(1)}%</div>
        </div>
        <div className="rounded-lg border border-slate-800 bg-slate-950/60 p-2.5">
          <div className="flex items-center gap-1 text-[11px] text-slate-400">
            <Thermometer className="h-3.5 w-3.5 text-orange-400" /> Pack Temp
          </div>
          <div className="mt-1 font-mono text-base font-bold text-white">
            {vehicle.pack_temp_c.toFixed(1)}°C
            <span className="ml-1 text-[11px] text-slate-400">
              ({vehicle.temp_rate_c_per_min >= 0 ? "+" : ""}
              {vehicle.temp_rate_c_per_min.toFixed(2)}/m)
            </span>
          </div>
        </div>
        <div className="rounded-lg border border-slate-800 bg-slate-950/60 p-2.5">
          <div className="flex items-center gap-1 text-[11px] text-slate-400">
            <Zap className="h-3.5 w-3.5 text-amber-400" /> Cell Spread
          </div>
          <div className="mt-1 font-mono text-base font-bold text-white">
            {vehicle.cell_delta_mv !== null ? `${vehicle.cell_delta_mv.toFixed(0)} mV` : "N/A"}
          </div>
        </div>
        <div className="rounded-lg border border-slate-800 bg-slate-950/60 p-2.5">
          <div className="flex items-center gap-1 text-[11px] text-slate-400">
            <Gauge className="h-3.5 w-3.5 text-emerald-400" /> Pack R_int
          </div>
          <div className="mt-1 font-mono text-base font-bold text-white">{vehicle.internal_res_mohm.toFixed(1)} mΩ</div>
        </div>
      </div>

      <div className="grid grid-cols-1 gap-2.5 sm:grid-cols-2">
        <MiniSparkline points={sparkline} accessor={(p) => p.temp} color="#f97316" unit="°C" label="Pack Temp Trend" />
        <MiniSparkline points={sparkline} accessor={(p) => p.delta_mv} color="#eab308" unit="mV" label="Cell Imbalance Trend" />
      </div>

      {vehicle.active_flags.length > 0 && (
        <div className="flex flex-wrap gap-1.5">
          {vehicle.active_flags.map((flag) => (
            <span key={flag} className="rounded bg-slate-800 px-2 py-0.5 font-mono text-[11px] text-slate-200">
              {flag}
            </span>
          ))}
        </div>
      )}

      {recommendation && (
        <div className="rounded-lg border border-sky-500/40 bg-sky-950/30 p-3">
          <div className="flex items-center justify-between">
            <div className="flex items-center gap-1.5 text-xs font-semibold text-sky-300">
              <Activity className="h-4 w-4" />
              Smart Charging Dispatch ({recommendation.trigger_reason})
            </div>
            <span className="font-mono text-xs font-bold text-sky-200">Score {recommendation.score}</span>
          </div>
          {recommendation.recommended_station_name ? (
            <div className="mt-1.5 text-xs text-slate-200">
              Route to <strong>{recommendation.recommended_station_name}</strong> ({recommendation.recommended_station_id}) ·{" "}
              {recommendation.distance_km} km · ETA {recommendation.eta_min}m · Wait {recommendation.estimated_wait_min}m
              {recommendation.thermal_derating_applied && (
                <span className="ml-2 inline-block rounded bg-orange-500/20 px-1.5 py-0.5 text-[10px] font-semibold text-orange-300">
                  DERATED TO {recommendation.recommended_max_kw} kW
                </span>
              )}
            </div>
          ) : (
            <div className="mt-1.5 text-xs text-red-300">No charging stations currently online.</div>
          )}
          {recommendation.alternatives.length > 0 && (
            <div className="mt-2 space-y-1 border-t border-sky-900/60 pt-1.5 text-[11px] text-slate-400">
              {recommendation.alternatives.map((alt) => (
                <div key={alt.station_id} className="flex justify-between">
                  <span>Alt: {alt.name} (Score {alt.score})</span>
                  <span className="text-slate-500">{alt.rejection_reason}</span>
                </div>
              ))}
            </div>
          )}
        </div>
      )}
    </div>
  );
}
