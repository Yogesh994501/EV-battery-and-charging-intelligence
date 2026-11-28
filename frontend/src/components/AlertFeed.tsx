import { AlertTriangle, Navigation } from "lucide-react";
import type { BatteryAlert, ChargingRecommendation } from "../types/telemetry";

interface AlertFeedProps {
  alerts: BatteryAlert[];
  recommendations: ChargingRecommendation[];
  onSelectVehicle: (vehicleId: string) => void;
}

export function AlertFeed({ alerts, recommendations, onSelectVehicle }: AlertFeedProps) {
  return (
    <div className="grid grid-cols-1 gap-3 lg:grid-cols-2">
      <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-3.5">
        <div className="mb-2.5 flex items-center justify-between">
          <h3 className="flex items-center gap-1.5 text-xs font-semibold uppercase tracking-wider text-slate-300">
            <AlertTriangle className="h-3.5 w-3.5 text-orange-400" />
            Live Battery Guardrails ({alerts.length})
          </h3>
          <span className="font-mono text-[11px] text-slate-500">ev.alerts.battery</span>
        </div>
        <div className="max-h-56 space-y-2 overflow-y-auto pr-1">
          {alerts.length === 0 ? (
            <div className="py-6 text-center text-xs text-slate-500">
              All monitored EV packs within nominal guardrails.
            </div>
          ) : (
            alerts.map((a) => (
              <button
                key={a.alert_id}
                onClick={() => onSelectVehicle(a.vehicle_id)}
                className="w-full rounded-lg border border-slate-800 bg-slate-950/70 p-2.5 text-left transition hover:border-slate-700"
              >
                <div className="flex items-center justify-between text-xs">
                  <span className="font-bold text-white">{a.vehicle_id} · {a.title}</span>
                  <span
                    className={`rounded px-1.5 py-0.5 text-[10px] font-bold ${
                      a.severity === "CRITICAL"
                        ? "bg-red-500/20 text-red-300"
                        : "bg-orange-500/20 text-orange-300"
                    }`}
                  >
                    {a.severity}
                  </span>
                </div>
                <p className="mt-1 text-[11px] text-slate-400">{a.message}</p>
              </button>
            ))
          )}
        </div>
      </div>

      <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-3.5">
        <div className="mb-2.5 flex items-center justify-between">
          <h3 className="flex items-center gap-1.5 text-xs font-semibold uppercase tracking-wider text-slate-300">
            <Navigation className="h-3.5 w-3.5 text-sky-400" />
            Active Charger Dispatches ({recommendations.length})
          </h3>
          <span className="font-mono text-[11px] text-slate-500">ev.charging.recommendations</span>
        </div>
        <div className="max-h-56 space-y-2 overflow-y-auto pr-1">
          {recommendations.length === 0 ? (
            <div className="py-6 text-center text-xs text-slate-500">
              No active low-SoC or thermal charging dispatches.
            </div>
          ) : (
            recommendations.map((rec) => (
              <button
                key={rec.recommendation_id}
                onClick={() => onSelectVehicle(rec.vehicle_id)}
                className="w-full rounded-lg border border-slate-800 bg-slate-950/70 p-2.5 text-left transition hover:border-slate-700"
              >
                <div className="flex items-center justify-between text-xs">
                  <span className="font-bold text-white">
                    {rec.vehicle_id} → {rec.recommended_station_name || "No Station"}
                  </span>
                  <span className="font-mono text-[11px] text-sky-300">Score {rec.score}</span>
                </div>
                <div className="mt-1 flex flex-wrap gap-2 text-[11px] text-slate-400">
                  <span>{rec.trigger_reason}</span>
                  {rec.eta_min !== null && <span>· ETA {rec.eta_min}m</span>}
                  {rec.estimated_wait_min !== null && <span>· Wait {rec.estimated_wait_min}m</span>}
                  {rec.thermal_derating_applied && <span className="text-orange-300">· Derated {rec.recommended_max_kw}kW</span>}
                </div>
              </button>
            ))
          )}
        </div>
      </div>
    </div>
  );
}
