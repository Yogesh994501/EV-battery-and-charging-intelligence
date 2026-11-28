import { CircleMarker, MapContainer, Polyline, Popup, TileLayer, Tooltip } from "react-leaflet";
import type { ChargerStatus, ChargingRecommendation, EnrichedTelemetry, HealthStatus } from "../types/telemetry";

interface FleetMapProps {
  vehicles: EnrichedTelemetry[];
  chargers: ChargerStatus[];
  recommendations: Record<string, ChargingRecommendation>;
  selectedVehicleId: string | null;
  onSelectVehicle: (vehicleId: string) => void;
}

const STATUS_COLORS: Record<HealthStatus, string> = {
  HEALTHY: "#10b981",
  WATCH: "#f59e0b",
  WARNING: "#f97316",
  CRITICAL: "#ef4444",
};

export function FleetMap({
  vehicles,
  chargers,
  recommendations,
  selectedVehicleId,
  onSelectVehicle,
}: FleetMapProps) {
  return (
    <div className="relative h-[430px] w-full overflow-hidden rounded-xl border border-slate-800 bg-slate-950">
      <MapContainer
        center={[12.955, 77.625]}
        zoom={12}
        className="h-full w-full"
        zoomControl={true}
      >
        <TileLayer
          attribution="&copy; OpenStreetMap &copy; CARTO"
          url="https://{s}.basemaps.cartocdn.com/dark_all/{z}/{x}/{y}{r}.png"
        />

        {vehicles.map((ev) => {
          const rec = recommendations[ev.vehicle_id];
          if (!rec || rec.station_lat === null || rec.station_lon === null) return null;
          const isAbort = rec.status === "THERMAL_ABORT_CHARGING";
          return (
            <Polyline
              key={`arc-${ev.vehicle_id}`}
              positions={[
                [ev.latitude, ev.longitude],
                [rec.station_lat, rec.station_lon],
              ]}
              pathOptions={{
                color: isAbort ? "#ef4444" : "#38bdf8",
                weight: ev.vehicle_id === selectedVehicleId ? 3.5 : 2,
                dashArray: "6 6",
                opacity: 0.85,
              }}
            >
              <Tooltip sticky>
                <div className="text-xs">
                  <strong>{ev.vehicle_id}</strong> → {rec.recommended_station_name}
                  <br />
                  ETA {rec.eta_min}m · Wait {rec.estimated_wait_min}m · Cap {rec.recommended_max_kw} kW
                </div>
              </Tooltip>
            </Polyline>
          );
        })}

        {chargers.map((hub) => {
          const congested = hub.available_ports === 0 || hub.grid_load_pct > 85;
          const color = hub.status === "OFFLINE" ? "#64748b" : congested ? "#f97316" : "#38bdf8";
          return (
            <CircleMarker
              key={hub.station_id}
              center={[hub.latitude, hub.longitude]}
              radius={9}
              pathOptions={{
                color,
                fillColor: color,
                fillOpacity: 0.35,
                weight: 2.5,
              }}
            >
              <Popup>
                <div className="text-xs text-slate-900">
                  <div className="font-bold">{hub.name} ({hub.station_id})</div>
                  <div>Ports: {hub.available_ports}/{hub.total_ports} free · Queue: {hub.queue_count}</div>
                  <div>Max Power: {hub.max_kw} kW {hub.liquid_cooled ? "· Liquid-Cooled" : ""}</div>
                  <div>Grid Load: {hub.grid_load_pct}% · Wait: {hub.avg_wait_min} min</div>
                </div>
              </Popup>
            </CircleMarker>
          );
        })}

        {vehicles.map((ev) => {
          const color = STATUS_COLORS[ev.health_status];
          const selected = ev.vehicle_id === selectedVehicleId;
          return (
            <CircleMarker
              key={ev.vehicle_id}
              center={[ev.latitude, ev.longitude]}
              radius={selected ? 10 : 7}
              pathOptions={{
                color: selected ? "#ffffff" : color,
                fillColor: color,
                fillOpacity: 0.9,
                weight: selected ? 3 : 1.5,
              }}
              eventHandlers={{
                click: () => onSelectVehicle(ev.vehicle_id),
              }}
            >
              <Tooltip direction="top" offset={[0, -6]}>
                <div className="text-xs font-medium">
                  {ev.vehicle_id} · {ev.soc_pct.toFixed(0)}% SoC · {ev.pack_temp_c.toFixed(1)}°C
                </div>
              </Tooltip>
            </CircleMarker>
          );
        })}
      </MapContainer>

      <div className="pointer-events-none absolute bottom-3 left-3 z-[400] flex flex-wrap gap-3 rounded-lg border border-slate-800 bg-slate-950/90 px-3 py-1.5 text-xs text-slate-300 backdrop-blur">
        <span className="flex items-center gap-1.5"><span className="h-2.5 w-2.5 rounded-full bg-emerald-500" />Healthy</span>
        <span className="flex items-center gap-1.5"><span className="h-2.5 w-2.5 rounded-full bg-amber-500" />Watch</span>
        <span className="flex items-center gap-1.5"><span className="h-2.5 w-2.5 rounded-full bg-orange-500" />Warning</span>
        <span className="flex items-center gap-1.5"><span className="h-2.5 w-2.5 rounded-full bg-red-500" />Critical</span>
        <span className="flex items-center gap-1.5"><span className="h-2.5 w-2.5 rounded-full border-2 border-sky-400 bg-sky-400/30" />Charging Hub</span>
      </div>
    </div>
  );
}
