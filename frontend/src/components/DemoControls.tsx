import { useState } from "react";
import { Flame, RotateCcw, ServerCrash, Zap } from "lucide-react";

interface DemoControlsProps {
  vehicleIds: string[];
  chargerIds: string[];
}

export function DemoControls({ vehicleIds, chargerIds }: DemoControlsProps) {
  const [busy, setBusy] = useState(false);
  const [feedback, setFeedback] = useState<string>("");
  const [evTarget, setEvTarget] = useState<string>("EV-104");
  const [hubTarget, setHubTarget] = useState<string>("HUB-BLR-01");

  async function trigger(scenario: string, targetId?: string) {
    setBusy(true);
    setFeedback("");
    try {
      const res = await fetch("/api/sim/inject", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ scenario, target_id: targetId }),
      });
      const data = await res.json();
      if (!res.ok) throw new Error(data.detail || "Failed");
      setFeedback(`Triggered ${data.scenario} on ${data.target_id}`);
    } catch (err) {
      setFeedback(err instanceof Error ? err.message : "Injection failed");
    } finally {
      setBusy(false);
    }
  }

  return (
    <div className="flex flex-wrap items-center justify-between gap-2.5 rounded-xl border border-slate-800 bg-slate-900/70 px-3.5 py-2.5">
      <div className="flex flex-wrap items-center gap-2">
        <span className="text-xs font-semibold uppercase tracking-wider text-slate-400">Demo Fault Injector:</span>
        <select
          value={evTarget}
          onChange={(e) => setEvTarget(e.target.value)}
          className="rounded-md border border-slate-700 bg-slate-950 px-2 py-1 text-xs text-slate-200"
        >
          {(vehicleIds.length ? vehicleIds : ["EV-104", "EV-107"]).map((id) => (
            <option key={id} value={id}>{id}</option>
          ))}
        </select>
        <button
          disabled={busy}
          onClick={() => trigger("thermal_spike", evTarget)}
          className="flex items-center gap-1.5 rounded-lg bg-orange-600/90 px-3 py-1.5 text-xs font-semibold text-white transition hover:bg-orange-500 disabled:opacity-50"
        >
          <Flame className="h-3.5 w-3.5" /> Thermal Spike
        </button>
        <button
          disabled={busy}
          onClick={() => trigger("cell_imbalance", evTarget === "EV-104" ? "EV-107" : evTarget)}
          className="flex items-center gap-1.5 rounded-lg bg-amber-600/90 px-3 py-1.5 text-xs font-semibold text-white transition hover:bg-amber-500 disabled:opacity-50"
        >
          <Zap className="h-3.5 w-3.5" /> Cell Imbalance
        </button>
        <select
          value={hubTarget}
          onChange={(e) => setHubTarget(e.target.value)}
          className="rounded-md border border-slate-700 bg-slate-950 px-2 py-1 text-xs text-slate-200"
        >
          {(chargerIds.length ? chargerIds : ["HUB-BLR-01", "HUB-BLR-02"]).map((id) => (
            <option key={id} value={id}>{id}</option>
          ))}
        </select>
        <button
          disabled={busy}
          onClick={() => trigger("station_surge", hubTarget)}
          className="flex items-center gap-1.5 rounded-lg bg-sky-600/90 px-3 py-1.5 text-xs font-semibold text-white transition hover:bg-sky-500 disabled:opacity-50"
        >
          <ServerCrash className="h-3.5 w-3.5" /> Station Surge
        </button>
        <button
          disabled={busy}
          onClick={() => trigger("reset")}
          className="flex items-center gap-1.5 rounded-lg border border-slate-700 bg-slate-800 px-3 py-1.5 text-xs font-semibold text-slate-200 transition hover:bg-slate-700 disabled:opacity-50"
        >
          <RotateCcw className="h-3.5 w-3.5" /> Reset Fleet
        </button>
      </div>
      {feedback && <span className="font-mono text-xs text-emerald-400">{feedback}</span>}
    </div>
  );
}
