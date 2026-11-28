import { useEffect, useRef, useState } from "react";
import type {
  BatteryAlert,
  ChargerStatus,
  ChargingRecommendation,
  EnrichedTelemetry,
  PipelineMetrics,
  SnapshotResponse,
  SparklinePoint,
} from "../types/telemetry";

interface StreamState {
  vehicles: Record<string, EnrichedTelemetry>;
  chargers: Record<string, ChargerStatus>;
  alerts: BatteryAlert[];
  recommendations: Record<string, ChargingRecommendation>;
  sparklines: Record<string, SparklinePoint[]>;
  metrics: PipelineMetrics;
  wsConnected: boolean;
}

const EMPTY_METRICS: PipelineMetrics = {
  msg_per_sec: 0,
  avg_processing_ms: 0,
  dlq_count: 0,
  kafka_connected: false,
  transport_mode: "local",
};

export function useVoltGuardStream() {
  const [state, setState] = useState<StreamState>({
    vehicles: {},
    chargers: {},
    alerts: [],
    recommendations: {},
    sparklines: {},
    metrics: EMPTY_METRICS,
    wsConnected: false,
  });

  const retryRef = useRef<number | null>(null);

  useEffect(() => {
    let active = true;
    let ws: WebSocket | null = null;

    async function hydrate() {
      try {
        const res = await fetch("/api/snapshot");
        if (!res.ok) return;
        const snap: SnapshotResponse = await res.json();
        if (!active) return;
        setState((prev) => ({
          ...prev,
          vehicles: snap.vehicles || {},
          chargers: snap.chargers || {},
          alerts: snap.alerts || [],
          recommendations: snap.recommendations || {},
          sparklines: snap.sparklines || {},
          metrics: snap.metrics || prev.metrics,
        }));
      } catch {
        // Bridge may still be booting; WS reconnect will follow.
      }
    }

    function connect() {
      if (!active) return;
      const proto = window.location.protocol === "https:" ? "wss:" : "ws:";
      ws = new WebSocket(`${proto}//${window.location.host}/ws/stream`);

      ws.onopen = () => {
        if (!active) return;
        setState((prev) => ({ ...prev, wsConnected: true }));
        hydrate();
      };

      ws.onmessage = (event) => {
        if (!active) return;
        try {
          const msg = JSON.parse(event.data);
          if (msg.type === "reset") {
            setState((prev) => ({
              ...prev,
              vehicles: {},
              chargers: {},
              alerts: [],
              recommendations: {},
              sparklines: {},
            }));
            return;
          }
          if (msg.type === "telemetry") {
            const ev: EnrichedTelemetry = msg.payload;
            const pt: SparklinePoint = {
              t: ev.timestamp.slice(11, 19),
              soc: ev.soc_pct,
              temp: ev.pack_temp_c,
              delta_mv: ev.cell_delta_mv,
              r_mohm: ev.internal_res_mohm,
            };
            setState((prev) => {
              const hist = prev.sparklines[ev.vehicle_id] || [];
              const nextHist = [...hist.slice(-59), pt];
              return {
                ...prev,
                vehicles: { ...prev.vehicles, [ev.vehicle_id]: ev },
                sparklines: { ...prev.sparklines, [ev.vehicle_id]: nextHist },
              };
            });
          } else if (msg.type === "charger") {
            const ch: ChargerStatus = msg.payload;
            setState((prev) => ({
              ...prev,
              chargers: { ...prev.chargers, [ch.station_id]: ch },
            }));
          } else if (msg.type === "alert") {
            const alert: BatteryAlert = msg.payload;
            setState((prev) => ({
              ...prev,
              alerts: [alert, ...prev.alerts.filter((a) => a.alert_id !== alert.alert_id)].slice(0, 50),
            }));
          } else if (msg.type === "recommendation") {
            const rec: ChargingRecommendation = msg.payload;
            setState((prev) => {
              const nextRecs = { ...prev.recommendations };
              if (rec.status === "CLEARED") {
                delete nextRecs[rec.vehicle_id];
              } else {
                nextRecs[rec.vehicle_id] = rec;
              }
              return { ...prev, recommendations: nextRecs };
            });
          } else if (msg.type === "metrics") {
            setState((prev) => ({ ...prev, metrics: msg.payload }));
          }
        } catch {
          // Ignore malformed WS chunk
        }
      };

      ws.onclose = () => {
        if (!active) return;
        setState((prev) => ({ ...prev, wsConnected: false }));
        retryRef.current = window.setTimeout(connect, 1500);
      };
    }

    hydrate();
    connect();

    return () => {
      active = false;
      if (retryRef.current) window.clearTimeout(retryRef.current);
      if (ws) ws.close();
    };
  }, []);

  return state;
}
