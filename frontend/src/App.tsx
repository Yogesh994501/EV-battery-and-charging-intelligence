import { useMemo, useState } from "react";
import { Cpu, Radio } from "lucide-react";
import { AlertFeed } from "./components/AlertFeed";
import { DemoControls } from "./components/DemoControls";
import { FleetMap } from "./components/FleetMap";
import { VehicleInspector } from "./components/VehicleInspector";
import { useVoltGuardStream } from "./hooks/useVoltGuardStream";

export function App() {
  const { vehicles, chargers, alerts, recommendations, sparklines, metrics, wsConnected } = useVoltGuardStream();
  const [selectedId, setSelectedId] = useState<string>("EV-104");

  const vehicleList = useMemo(
    () => Object.values(vehicles).sort((a, b) => a.health_score - b.health_score || a.vehicle_id.localeCompare(b.vehicle_id)),
    [vehicles],
  );
  const chargerList = useMemo(
    () => Object.values(chargers).sort((a, b) => a.station_id.localeCompare(b.station_id)),
    [chargers],
  );
  const recList = useMemo(() => Object.values(recommendations), [recommendations]);

  const activeVehicle = vehicles[selectedId] || vehicleList[0] || null;
  const activeSparkline = activeVehicle ? sparklines[activeVehicle.vehicle_id] || [] : [];
  const activeRec = activeVehicle ? recommendations[activeVehicle.vehicle_id] || null : null;

  return (
    <div className="min-h-screen bg-slate-950 text-slate-100">
      <header className="border-b border-slate-800 bg-slate-900/80 px-5 py-3 backdrop-blur">
        <div className="mx-auto flex max-w-7xl flex-wrap items-center justify-between gap-3">
          <div className="flex items-center gap-3">
            <div className="flex h-9 w-9 items-center justify-center rounded-lg bg-sky-500/20 text-sky-400">
              <Cpu className="h-5 w-5" />
            </div>
            <div>
              <h1 className="text-base font-bold tracking-tight text-white">
                VoltGuard <span className="font-normal text-slate-400">| EV Battery & Charging Intelligence</span>
              </h1>
              <p className="text-xs text-slate-400">Configure 2026 · Powered by Condense Streaming Backbone</p>
            </div>
          </div>

          <div className="flex flex-wrap items-center gap-2 font-mono text-xs">
            <span className="flex items-center gap-1.5 rounded-full border border-slate-700 bg-slate-950 px-2.5 py-1">
              <Radio className={`h-3.5 w-3.5 ${wsConnected && metrics.kafka_connected ? "text-emerald-400" : "text-amber-400"}`} />
              {metrics.transport_mode.toUpperCase()} · {wsConnected ? "LIVE" : "RECONNECTING"}
            </span>
            <span className="rounded-full border border-slate-800 bg-slate-950 px-2.5 py-1 text-slate-300">
              {metrics.msg_per_sec} evt/s
            </span>
            <span className="rounded-full border border-slate-800 bg-slate-950 px-2.5 py-1 text-slate-300">
              {metrics.avg_processing_ms} ms
            </span>
            <span className="rounded-full border border-slate-800 bg-slate-950 px-2.5 py-1 text-slate-400">
              DLQ {metrics.dlq_count}
            </span>
          </div>
        </div>
      </header>

      <main className="mx-auto max-w-7xl space-y-4 p-4">
        <DemoControls
          vehicleIds={vehicleList.map((v) => v.vehicle_id)}
          chargerIds={chargerList.map((c) => c.station_id)}
        />

        <div className="grid grid-cols-1 gap-4 lg:grid-cols-12">
          <div className="space-y-3 lg:col-span-7">
            <FleetMap
              vehicles={vehicleList}
              chargers={chargerList}
              recommendations={recommendations}
              selectedVehicleId={activeVehicle?.vehicle_id || null}
              onSelectVehicle={setSelectedId}
            />
            <div className="flex gap-2 overflow-x-auto pb-1">
              {vehicleList.map((ev) => {
                const selected = activeVehicle?.vehicle_id === ev.vehicle_id;
                return (
                  <button
                    key={ev.vehicle_id}
                    onClick={() => setSelectedId(ev.vehicle_id)}
                    className={`shrink-0 rounded-lg border px-2.5 py-1.5 text-left text-xs transition ${
                      selected
                        ? "border-sky-400 bg-sky-500/15 text-white"
                        : "border-slate-800 bg-slate-900/70 text-slate-300 hover:border-slate-700"
                    }`}
                  >
                    <div className="font-bold">{ev.vehicle_id}</div>
                    <div className="font-mono text-[11px] text-slate-400">
                      {ev.soc_pct.toFixed(0)}% · {ev.pack_temp_c.toFixed(1)}°C
                    </div>
                  </button>
                );
              })}
            </div>
          </div>

          <div className="lg:col-span-5">
            <VehicleInspector
              vehicle={activeVehicle}
              sparkline={activeSparkline}
              recommendation={activeRec}
            />
          </div>
        </div>

        <AlertFeed
          alerts={alerts}
          recommendations={recList}
          onSelectVehicle={setSelectedId}
        />
      </main>
    </div>
  );
}

export default App;
