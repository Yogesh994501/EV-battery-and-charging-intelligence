# Technical Specification: VoltGuard — Real-Time EV Battery Guardrails & Smart Charging Intelligence

**Metadata**
- **Title:** VoltGuard Streaming Pipeline & Live Fleet Charging Intelligence Dashboard
- **Author:** Configure 2026 Team / Antigravity Architect
- **Date:** 2026-11-28
- **Status:** Reviewed & Resolved (Pending User Confirmation of Starter-Kit JSON Schema)
- **Target Release:** Configure 2026 Hackathon Submission (Nov 29, 2026)

---

## 1. Summary & Motivation
VoltGuard is a real-time EV mobility intelligence platform built for the **Configure 2026** hackathon under the **EV Battery and Charging Intelligence** track. Every hackathon submission must execute its ingestion, processing, transformation, and routing in real time on **Condense** (Kafka-native streaming platform) using strictly synthetic/sandboxed telemetry.

VoltGuard streams simulated EV fleet BMS/GPS telemetry and charging hub status into Condense, runs two Python Custom Transforms inside Condense's Custom Transformation Framework (CTF) to detect early battery anomalies and compute health- and congestion-aware charging dispatches, and streams enriched events to a FastAPI WebSocket bridge and React/Vite operator command center.

---

## 2. Goals & Non-Goals

### Goals
1. **Condense-Native Multi-Stage Pipeline:** Deploy two independent Python Custom Transforms (`battery-guardrails` and `charger-router`) connected via Kafka topics so the pipeline auto-materializes visually on the Condense canvas.
2. **Real-Time BMS Anomaly Detection (< 500 ms transform processing):**
   - Detect thermal watch (`>= 48°C`), thermal warning (`>= 52°C`), thermal critical (`>= 60°C`), and thermal runaway velocity (`dT/dt >= 1.5°C/min` Warning, `>= 2.5°C/min` Critical).
   - Detect cell voltage imbalance (`max_cell_mv - min_cell_mv >= 80 mV` Warning, `>= 150 mV` Critical).
   - Detect internal resistance spikes under load (`|ΔV / ΔI|` with physical sign guard against static pack baseline `35.0 mΩ`).
   - Compute deterministic `projected_range_km`, `health_score` (0–100), and `health_status` (`HEALTHY`, `WATCH`, `WARNING`, `CRITICAL`).
3. **Health- & Congestion-Aware Smart Charger Routing:**
   - Trigger station scoring when `soc_pct <= 25%`, `projected_range_km <= 35 km`, or a thermal flag is active while `charging_state != "CHARGING"` (or emit immediate `THERMAL_ABORT_CHARGING` if `CRITICAL` thermal fault occurs while charging).
   - Rank candidate stations using travel ETA, queue wait time, grid load, and thermal derating (preferring liquid-cooled or `<= 60 kW` stations when thermally stressed).
   - Emit `CLEARED` events when vehicles recover or begin healthy charging, and `NO_STATIONS_ONLINE` degraded alerts if no station is `ONLINE`.
4. **Live Interactive React/Vite Dashboard & Scenario Simulator:**
   - Live fleet + charger map, per-vehicle BMS telemetry sparklines, real-time alert & recommendation feed, pipeline latency/throughput/DLQ status bar, and one-click scenario triggers (`thermal_spike`, `cell_imbalance`, `station_surge`, `reset`).
5. **Dual Transport Parity (`kafka` & `local`):**
   - Primary `TRANSPORT_MODE=kafka` connects directly to Condense Kafka (SASL/SSL or plaintext) or local Docker Redpanda/Kafka.
   - Built-in `TRANSPORT_MODE=local` runs an in-process/local HTTP-JSONL topic relay mimicking the exact 6 Kafka topics so the full E2E pipeline and UI can run and be tested on Windows machines without Docker installed.

### Non-Goals
- Direct connection to physical CAN buses, real EVs, or live OCPP chargers.
- Persistent historical database archival (bounded in-memory ring buffers suffice).
- Multi-tenant auth/RBAC or ML model training pipelines.

---

## 3. System Architecture & Component Boundaries

```mermaid
flowchart LR
    subgraph Sandbox["Synthetic Mobility Sandbox (simulator/app.py :8001)"]
        Sim["Fleet & Charger Simulator<br/>12 EVs (1 Hz) + 8 Hubs (0.5 Hz)<br/>+ POST /api/sim/inject"]
    end

    subgraph Condense["Condense Streaming Backbone (Kafka / Local Topic Relay)"]
        T1["Topic: ev.telemetry.raw"]
        T2["Topic: chargers.status.raw"]
        CT1["Custom Transform 1:<br/>battery-guardrails (Python)"]
        CT2["Custom Transform 2:<br/>charger-router (Python)"]
        T3["Topic: ev.telemetry.enriched"]
        T4["Topic: ev.alerts.battery"]
        T5["Topic: ev.charging.recommendations"]
        TDLQ["Topic: ev.telemetry.dlq"]
    end

    subgraph ConsumerApp["Real-Time Dashboard Layer"]
        Bridge["FastAPI Bridge (bridge/app.py :8000)<br/>Thread Kafka Consumer -> Bounded Async Queues<br/>GET /api/snapshot, POST /api/sim/inject Proxy"]
        UI["React + Vite Live UI (:5173)<br/>Map + BMS Sparklines + Alert Feed + DemoControls"]
    end

    Sim -->|JSON Telemetry| T1
    Sim -->|JSON Station State| T2
    T1 --> CT1
    CT1 -->|Enriched| T3
    CT1 -->|WARNING / CRITICAL| T4
    CT1 -->|Invalid Schema/JSON| TDLQ
    T3 --> CT2
    T2 --> CT2
    CT2 --> T5
    T2 --> Bridge
    T3 --> Bridge
    T4 --> Bridge
    T5 --> Bridge
    TDLQ --> Bridge
    Bridge <-->|"WS /ws/stream + HTTP /api/*"| UI
    Bridge -->|HTTP Proxy :8001| Sim
```

### Repository & Packaging Structure
Project root: `C:\Users\yy003\.gemini\antigravity\scratch\voltguard-ev-intelligence`

```text
voltguard-ev-intelligence/
├── concepts_brief.md
├── docs/designs/
│   ├── ev-battery-charging-guardrails.md
│   └── goldfish_triage.md
├── docker-compose.yml                  # Redpanda (dual listener :9092 host / :29092 internal) + init topics
├── .env.example
├── scripts/
│   ├── bundle_ctf.py                   # Copies shared/voltguard_core into each transform/ for Condense IDE upload
│   └── run_local_demo.ps1              # Starts local relay/simulator + transforms + bridge + Vite UI
├── shared/
│   ├── pyproject.toml                  # Installable package: voltguard-core
│   └── voltguard_core/
│       ├── __init__.py
│       ├── schemas.py                  # Pydantic v2 models + starter-kit normalizer + DLQ/API envelopes
│       ├── battery_math.py             # BatteryGuardrailsTracker (sorted window, dT/dt, ΔV, R_int, alerts)
│       ├── charger_scoring.py          # ChargerRouterEngine (station cache, warmup, smooth score, hysteresis)
│       └── transport.py                # Unified TopicConsumer / TopicProducer (kafka | local relay)
├── transforms/
│   ├── battery_guardrails/             # Condense CTF Package #1
│   │   ├── main.py                     # Kafka/local loop + /healthz (:8081) + SIGTERM drain
│   │   ├── requirements.txt
│   │   └── Dockerfile                  # Repo-root build context (`docker build -f transforms/battery_guardrails/Dockerfile .`)
│   └── charger_router/                 # Condense CTF Package #2
│       ├── main.py                     # Multi-topic consumer + warmup gate + /healthz (:8082) + SIGTERM drain
│       ├── requirements.txt
│       └── Dockerfile
├── simulator/
│   ├── app.py                          # FastAPI (:8001) + async 1 Hz EV & 0.5 Hz Charger producers
│   ├── fleet_engine.py                 # Bengaluru seed routes, physics, fault/surge injection, reset
│   └── requirements.txt
├── bridge/
│   ├── app.py                          # FastAPI (:8000): GET /api/health, GET /api/snapshot, WS /ws/stream, /api/sim/* proxy
│   ├── stream_worker.py                # Daemon consumer thread -> bounded asyncio.Queues -> WS fanout
│   └── requirements.txt
├── frontend/                           # React 18 + Vite + TypeScript + Tailwind + Leaflet
│   ├── package.json
│   ├── vite.config.ts                  # Proxies `/api` -> http://localhost:8000 and `/ws` -> ws://localhost:8000 (ws: true)
│   └── src/
│       ├── App.tsx
│       ├── types/telemetry.ts
│       ├── hooks/useVoltGuardStream.ts
│       └── components/
│           ├── FleetMap.tsx
│           ├── VehicleInspector.tsx
│           ├── AlertFeed.tsx
│           └── DemoControls.tsx
└── tests/
    ├── test_schemas.py
    ├── test_battery_math.py
    ├── test_charger_scoring.py
    ├── test_local_pipeline_e2e.py
    └── test_kafka_pipeline_e2e.py      # Gated by `@pytest.mark.integration` (`RUN_KAFKA_E2E=1`)
```

### Pinned Dependency Matrix
- **Python (`3.11`–`3.13`):**
  - `shared`: `pydantic>=2.9,<3`, `confluent-kafka>=2.6,<3` (optional at runtime when `TRANSPORT_MODE=local`, required for `kafka` / Docker).
  - `transforms/*`: `pydantic>=2.9,<3`, `confluent-kafka>=2.6,<3`, `python-dotenv>=1.0`.
  - `simulator` & `bridge`: `fastapi>=0.115`, `uvicorn[standard]>=0.32`, `httpx>=0.27`, `pydantic>=2.9,<3`, `python-dotenv>=1.0`, `confluent-kafka>=2.6,<3` (for Kafka mode).
  - `tests`: `pytest>=8.0`, `httpx>=0.27`.
- **Frontend (`frontend/package.json`):**
  - `react@^18.3.1`, `react-dom@^18.3.1`, `leaflet@^1.9.4`, `react-leaflet@^4.2.1`, `lucide-react@^0.460.0`
  - Dev: `vite@^6.0.0`, `typescript@^5.6.0`, `@vitejs/plugin-react@^4.3.0`, `tailwindcss@^3.4.0`, `@types/leaflet@^1.9.12`, `@types/react@^18.3.0`, `@types/react-dom@^18.3.0`.

---

## 4. API & Data Contracts

### 4.1 Environment Configuration Contract (`.env` / Condense CTF ENVs)
| Variable | Default | Description |
| :--- | :--- | :--- |
| `TRANSPORT_MODE` | `local` (dev) / `kafka` (CTF/Docker) | `kafka` (Confluent/Condense Kafka) or `local` (local topic broker for Docker-free Windows dev) |
| `LOCAL_RELAY_URL` | `http://127.0.0.1:8001/relay` | Local topic broker endpoint hosted by `simulator/app.py` when `TRANSPORT_MODE=local` |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Broker list (`redpanda:29092` inside Docker, or Condense cluster endpoint) |
| `KAFKA_SECURITY_PROTOCOL` | `PLAINTEXT` | `PLAINTEXT`, `SSL`, or `SASL_SSL` |
| `KAFKA_SASL_MECHANISM` | `PLAIN` | `PLAIN`, `SCRAM-SHA-256`, or `SCRAM-SHA-512` |
| `KAFKA_SASL_USERNAME` | `""` | Condense Kafka username |
| `KAFKA_SASL_PASSWORD` | `""` | Condense Kafka password |
| `KAFKA_CONSUMER_GROUP_PREFIX` | `voltguard` | Prefix for consumer group IDs (`voltguard-guardrails`, `voltguard-router`, `voltguard-bridge`) |
| `KAFKA_AUTO_OFFSET_RESET` | `latest` | Default offset policy (`charger-router` forces `earliest` on `chargers.status.raw` if needed) |
| `TOPIC_TELEMETRY_RAW` | `ev.telemetry.raw` | Raw EV telemetry input topic |
| `TOPIC_CHARGERS_RAW` | `chargers.status.raw` | Raw station status topic (`cleanup.policy=compact` recommended) |
| `TOPIC_TELEMETRY_ENRICHED` | `ev.telemetry.enriched` | Output from `battery-guardrails` |
| `TOPIC_BATTERY_ALERTS` | `ev.alerts.battery` | `WARNING`/`CRITICAL` alert events |
| `TOPIC_CHARGING_RECS` | `ev.charging.recommendations` | Dispatch / clear recommendations from `charger-router` |
| `TOPIC_DLQ` | `ev.telemetry.dlq` | Malformed raw payload dead-letter topic |
| `BRIDGE_PORT` | `8000` | FastAPI WebSocket bridge port |
| `SIMULATOR_PORT` | `8001` | FastAPI simulator + local topic relay port |
| `SIMULATOR_URL` | `http://127.0.0.1:8001` | Base URL used by `bridge` to proxy `/api/sim/*` |
| `HEALTHZ_PORT` | `8081` / `8082` | Lightweight HTTP `/healthz` port inside transforms |

### 4.2 Kafka Topic Schemas (JSON, UTF-8)

#### A. Input: `ev.telemetry.raw` (Key: `vehicle_id`)
`normalize_raw_telemetry(raw_dict)` accepts **both** flat payloads and nested Condense starter-kit payloads with explicit alias precedence:
- `vehicle_id`: `vehicle_id` | `vehicleId` | `device_id` | `asset_id` (required non-empty string)
- `timestamp`: `timestamp` | `ts` | `event_time` (ISO-8601 string or epoch ms/sec -> UTC ISO string)
- `latitude` / `longitude`: `latitude`/`lat`, `longitude`/`lon`/`lng`
- `speed_kmh`: `speed_kmh` | `speed` (default `0.0`)
- `soc_pct`: `soc_pct` | `soc` | `battery.soc` (clamped `[0.0, 100.0]`, required)
- `charging_state`: `charging_state` (default inferred: `"CHARGING"` if `pack_current_a < -2.0` else `"DISCHARGING"`)
- `pack_voltage_v`: `pack_voltage_v` | `battery.voltage` | `voltage` (required)
- `pack_current_a`: `pack_current_a` | `battery.current` | `current` (`> 0` discharge, `< 0` charge; required)
- `pack_temp_c`: `pack_temp_c` | `battery.temp_c` | `battery.temperature` | `temp_c` (required)
- `min_cell_mv` / `max_cell_mv`: `battery.min_cell_mv` | `min_cell_mv`, `battery.max_cell_mv` | `max_cell_mv` (optional `float | None`)
- Optional metadata preserved/ignored without decoding errors: `odometer_km`, `ambient_temp_c`, `CAN` (array of `{id, data}`).

#### B. Input: `chargers.status.raw` (Key: `station_id`)
```json
{
  "station_id": "HUB-BLR-02",
  "name": "Indiranagar FastHub",
  "timestamp": "2026-11-28T13:45:10.000Z",
  "latitude": 12.9784,
  "longitude": 77.6408,
  "total_ports": 6,
  "available_ports": 2,
  "queue_count": 1,
  "max_kw": 120.0,
  "avg_wait_min": 6.0,
  "grid_load_pct": 64.0,
  "liquid_cooled": true,
  "status": "ONLINE"
}
```
`status`: `"ONLINE" | "DEGRADED" | "OFFLINE"`.

#### C. Output: `ev.telemetry.enriched` (Key: `vehicle_id`)
```json
{
  "vehicle_id": "EV-104",
  "timestamp": "2026-11-28T13:45:10.250Z",
  "latitude": 12.9716,
  "longitude": 77.5946,
  "speed_kmh": 42.5,
  "soc_pct": 22.4,
  "charging_state": "DISCHARGING",
  "pack_voltage_v": 384.2,
  "pack_current_a": 145.0,
  "pack_temp_c": 48.8,
  "cell_delta_mv": 55.0,
  "temp_rate_c_per_min": 1.85,
  "internal_res_mohm": 42.3,
  "projected_range_km": 67.9,
  "health_score": 68,
  "health_status": "WARNING",
  "active_flags": ["THERMAL_WATCH", "THERMAL_VELOCITY_HIGH", "LOW_SOC"],
  "processed_at": "2026-11-28T13:45:10.312Z",
  "processing_ms": 2.4
}
```

#### D. Output: `ev.alerts.battery` (Key: `vehicle_id`)
Emitted **only** for rules of severity `WARNING` or `CRITICAL` (`WATCH` rules remain on `ev.telemetry.enriched.active_flags` without alert spam).  
`alert_id` format: `alt-{vehicle_id}-{rule_code}-{epoch_ms}` (collision-free across concurrent rules).

| `rule_code` | Severity | Penalty | Title | Message Template | Key `metrics` |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `THERMAL_CRITICAL` | `CRITICAL` | `-45` | `Critical Battery Over-Temperature` | `Pack at {pack_temp_c:.1f}°C (>=60°C). Stop & isolate.` | `pack_temp_c`, `temp_rate_c_per_min` |
| `THERMAL_HIGH` | `WARNING` | `-25` | `High Battery Temperature` | `Pack at {pack_temp_c:.1f}°C (>=52°C). Derate load.` | `pack_temp_c`, `temp_rate_c_per_min` |
| `THERMAL_WATCH` | `WATCH` | `-5` | *(no alert emitted)* | *(triggers thermal-aware routing)* | — |
| `THERMAL_RUNAWAY_RISK` | `CRITICAL` | `-40` | `Thermal Runaway Velocity Risk` | `Heating at +{temp_rate_c_per_min:.2f}°C/min.` | `pack_temp_c`, `temp_rate_c_per_min` |
| `THERMAL_VELOCITY_HIGH` | `WARNING` | `-20` | `Rapid Battery Heating Detected` | `Heating at +{temp_rate_c_per_min:.2f}°C/min.` | `pack_temp_c`, `temp_rate_c_per_min` |
| `CELL_IMBALANCE_CRITICAL` | `CRITICAL` | `-35` | `Critical Cell Voltage Imbalance` | `Cell spread {cell_delta_mv:.0f} mV (>=150 mV).` | `cell_delta_mv`, `pack_voltage_v` |
| `CELL_IMBALANCE_HIGH` | `WARNING` | `-18` | `Cell Voltage Imbalance Detected` | `Cell spread {cell_delta_mv:.0f} mV (>=80 mV).` | `cell_delta_mv`, `pack_voltage_v` |
| `INTERNAL_RESISTANCE_SPIKE` | `WARNING` | `-15` | `Internal Resistance Spike` | `Pack R_int {internal_res_mohm:.1f} mΩ vs 35.0 mΩ baseline.` | `internal_res_mohm`, `pack_voltage_v`, `pack_current_a` |
| `CRITICAL_LOW_SOC` | `WARNING` | `-10` | `Critical Low State of Charge` | `SoC at {soc_pct:.1f}% ({projected_range_km:.1f} km left).` | `soc_pct`, `projected_range_km` |
| `LOW_SOC` | `WATCH` | `-5` | *(no alert emitted)* | *(triggers smart charger routing)* | — |

#### E. Output: `ev.charging.recommendations` (Key: `vehicle_id`)
```json
{
  "recommendation_id": "rec-EV-104-1764337510420",
  "vehicle_id": "EV-104",
  "timestamp": "2026-11-28T13:45:10.420Z",
  "status": "ACTIVE",
  "trigger_reason": "LOW_SOC_AND_THERMAL_STRESS",
  "recommended_station_id": "HUB-BLR-02",
  "recommended_station_name": "Indiranagar FastHub",
  "station_lat": 12.9784,
  "station_lon": 77.6408,
  "distance_km": 5.1,
  "eta_min": 9.5,
  "estimated_wait_min": 6.0,
  "recommended_max_kw": 60.0,
  "thermal_derating_applied": true,
  "degraded_wait_warning": false,
  "score": 68.4,
  "alternatives": [
    {
      "station_id": "HUB-BLR-05",
      "name": "Koramangala SuperCharge",
      "distance_km": 3.4,
      "estimated_wait_min": 18.0,
      "score": 49.2,
      "rejection_reason": "Queue wait 18.0 min"
    }
  ]
}
```
- `status`: `"ACTIVE" | "THERMAL_ABORT_CHARGING" | "CLEARED" | "NO_STATIONS_ONLINE"`
- `trigger_reason` enum: `"LOW_SOC" | "LOW_RANGE" | "THERMAL_STRESS" | "LOW_SOC_AND_THERMAL_STRESS" | "CRITICAL_THERMAL_ABORT" | "RECOVERED" | "ALL_STATIONS_OFFLINE"`
- `alternatives`: up to top 3 remaining stations sorted by `score` descending; `rejection_reason` selects highest-contributing penalty (`"Station OFFLINE"`, `"Grid load > 85%"`, `"Non-cooled >100 kW thermal penalty"`, `"Queue wait X min"`, or `"Higher total ETA + wait"`).

#### F. Output: `ev.telemetry.dlq` (Key: `raw_key` or `"unknown"`)
```json
{
  "error_type": "ValidationError",
  "error_message": "soc_pct: Input should be less than or equal to 100",
  "source_topic": "ev.telemetry.raw",
  "partition": 0,
  "offset": 142,
  "raw_payload": "{...}",
  "timestamp": "2026-11-28T13:45:10.500Z"
}
```

### 4.3 Concrete Domain Module Signatures (`shared/voltguard_core`)

#### `schemas.py`
- `normalize_raw_telemetry(payload: dict[str, Any]) -> NormalizedTelemetry`
- Models: `NormalizedTelemetry`, `ChargerStatus`, `EnrichedTelemetry`, `BatteryAlert`, `StationAlternative`, `ChargingRecommendation`, `DlqRecord`.

#### `battery_math.py`
- Class `BatteryGuardrailsTracker(nominal_range_km: float = 320.0, baseline_mohm: float = 35.0, cooldown_sec: float = 15.0)`:
  - `process(sample: NormalizedTelemetry, now_ts: datetime | None = None) -> tuple[EnrichedTelemetry, list[BatteryAlert]]`
  - `reset(vehicle_id: str | None = None) -> None`
- Exact formulas:
  - **Window management:** Sorted list of `(ts_epoch, sample)` via `bisect.insort`; ignore samples with `ts_epoch < latest_ts - 5.0`; prune entries with `ts_epoch < latest_ts - 60.0` (hard cap `300` entries).
  - **Projected range:** `round((soc_pct / 100.0) * nominal_range_km * max(0.70, 1.0 - max(0.0, (pack_temp_c - 40.0) * 0.006)), 1)`.
  - **`temp_rate_c_per_min`:** Ordinary least squares linear slope of `(t_min, pack_temp_c)` over window if `len >= 3` and `(t_max - t_min) >= 10.0 s`, else `0.0`.
  - **`internal_res_mohm`:** Initialized to static `baseline_mohm = 35.0`. Updates only when timestamp-adjacent pair `(prev, curr)` satisfies `prev.charging_state == curr.charging_state`, `0.2 <= dt <= 5.0`, `|ΔI| >= 15.0`, and `ΔV * ΔI < 0`. Instantaneous `r_inst = min(300.0, max(5.0, abs(ΔV / ΔI) * 1000.0))`; EMA `new_r = 0.25 * r_inst + 0.75 * old_r`. Alert `INTERNAL_RESISTANCE_SPIKE` fires when `internal_res_mohm >= 1.6 * baseline_mohm` (`>= 56.0 mΩ`).
  - **Alert cooldown:** Track `(vehicle_id, rule_code) -> (last_severity, last_emit_epoch)`. Emit if unseen, `now - last_emit >= cooldown_sec`, or severity escalated (`WARNING -> CRITICAL`).

#### `charger_scoring.py`
- Class `ChargerRouterEngine(warmup_grace_sec: float = 3.0, refresh_sec: float = 15.0)`:
  - `update_charger(station: ChargerStatus) -> list[ChargingRecommendation]` (updates station cache; re-evaluates any currently triggered EVs whose recommended station degraded/filled up).
  - `evaluate_vehicle(telemetry: EnrichedTelemetry, now_epoch: float | None = None) -> ChargingRecommendation | None`
  - `reset() -> None`
- Exact scoring & lifecycle:
  - **Warmup gate:** Track `boot_epoch`. Before first charger message arrives and `now - boot_epoch < warmup_grace_sec`, buffer/defer EV routing.
  - **Trigger check:** `thermal_stressed = pack_temp_c >= 48.0 or temp_rate_c_per_min >= 1.5 or any(f in active_flags for f in ("THERMAL_WATCH", "THERMAL_HIGH", "THERMAL_CRITICAL", "THERMAL_VELOCITY_HIGH", "THERMAL_RUNAWAY_RISK"))`. `low_energy = soc_pct <= 25.0 or projected_range_km <= 35.0`.
  - If `charging_state == "CHARGING"`:
    - If `THERMAL_CRITICAL` or `THERMAL_RUNAWAY_RISK`: emit `status="THERMAL_ABORT_CHARGING"` advice pointing to nearest cooled/safe station.
    - Else if EV had an active recommendation previously: emit `status="CLEARED"`, `trigger_reason="RECOVERED"`, and clear active recommendation.
    - Else return `None`.
  - If `not (thermal_stressed or low_energy)`:
    - If EV had active recommendation previously and `soc_pct > 28.0` and `not thermal_stressed`: emit `status="CLEARED"`, `trigger_reason="RECOVERED"`.
    - Return `None`.
  - **Smooth cost model:**
    - `distance_km = haversine_km(ev_lat, ev_lon, st_lat, st_lon) * 1.25`
    - `eta_min = (distance_km / max(ev_speed_kmh, 25.0)) * 60.0`
    - `wait_min = (queue_count * 8.0) + (0.0 if available_ports > 0 else avg_wait_min)`
    - `grid_penalty = 10.0 if grid_load_pct > 85.0 else 0.0`
    - `thermal_penalty`: if `thermal_stressed` and not `liquid_cooled`: `12.0` if `max_kw > 100.0` else (`6.0` if `max_kw > 60.0` else `0.0`); else `0.0`.
    - `total_cost = eta_min + wait_min + grid_penalty + thermal_penalty`
    - `score = round(100.0 / (1.0 + total_cost / 30.0), 1)` (smooth, non-clamping `(0, 100]`).
    - `recommended_max_kw = min(station.max_kw, 60.0) if thermal_stressed else station.max_kw`
    - `thermal_derating_applied = thermal_stressed and (station.max_kw > 60.0)`
  - **All-offline fallback:** If zero `ONLINE` stations exist in cache, emit `status="NO_STATIONS_ONLINE"`, `degraded_wait_warning=True`. If all `ONLINE` stations have `available_ports == 0` and `queue_count >= 6`, pick best `ONLINE` station and set `degraded_wait_warning=True`.

### 4.4 Bridge HTTP & WebSocket API (`bridge/app.py :8000`)
- `GET /api/health`:
  ```json
  { "status": "ok", "transport_mode": "local", "kafka_connected": true, "msg_per_sec": 14.2, "avg_processing_ms": 1.8, "dlq_count": 0 }
  ```
- `GET /api/snapshot`:
  ```json
  {
    "vehicles": { "EV-104": { "...EnrichedTelemetry..." } },
    "chargers": { "HUB-BLR-01": { "...ChargerStatus..." } },
    "alerts": [ { "...BatteryAlert (latest 50)..." } ],
    "recommendations": { "EV-104": { "...ChargingRecommendation..." } },
    "sparklines": { "EV-104": [{ "t": "13:45:10", "soc": 22.4, "temp": 48.8, "delta_mv": 55.0, "r_mohm": 42.3 }] },
    "metrics": { "msg_per_sec": 14.2, "avg_processing_ms": 1.8, "dlq_count": 0, "kafka_connected": true }
  }
  ```
- `POST /api/sim/inject` -> Proxies to `SIMULATOR_URL/api/sim/inject` with body `{ "scenario": "thermal_spike" | "cell_imbalance" | "station_surge" | "reset", "target_id": "EV-104" }`.
- `WS /ws/stream`: Sends `{ "type": "telemetry" | "charger" | "alert" | "recommendation" | "metrics" | "reset", "payload": { ... } }`.
- Vite dev proxy (`frontend/vite.config.ts`): proxies `/api` -> `http://127.0.0.1:8000` and `/ws` -> `ws://127.0.0.1:8000` (`ws: true`).

### 4.5 Simulator Contract (`simulator/app.py :8001` & `fleet_engine.py`)
- **Seed Fleet:** 12 EVs (`EV-101`..`EV-112`) patrolling Bengaluru corridors around `[12.90–13.03, 77.52–77.68]` at `1.0 Hz` (`EV-104` starts near `soc=24%` so routing triggers naturally early; others range `35%–92%`).
- **Seed Chargers:** 8 Bengaluru hubs (`HUB-BLR-01`..`HUB-BLR-08`) emitted at `0.5 Hz` with varied `max_kw` (`50`, `60`, `120`, `150` kW), `liquid_cooled`, `available_ports`, and `queue_count`.
- **Scenario Injections:**
  - `thermal_spike` (`target_id`, default `EV-104`): injects `+2.2°C/min` heating ramp and raises current load until `pack_temp_c` crosses `48°C -> 52°C -> 60°C`, proving early `THERMAL_VELOCITY_HIGH` detection and thermal-derated charger dispatch.
  - `cell_imbalance` (`target_id`, default `EV-107`): diverges `max_cell_mv - min_cell_mv` from `25 mV` to `165 mV` and bumps voltage sag.
  - `station_surge` (`target_id`, default `HUB-BLR-01` or top recommended hub): drops `available_ports = 0`, sets `queue_count = 5`, `avg_wait_min = 24.0`, `grid_load_pct = 92.0`, forcing `charger-router` to re-route active EVs mid-trip.
  - `reset`: restores nominal seed states in simulator AND broadcasts a synthetic reset/flush event (`reset` control envelope) so `battery-guardrails`, `charger-router`, and `bridge` reset cached alert cooldowns and demo artifacts cleanly.

---

## 5. Error Handling, Concurrency & Failure Modes
1. **DLQ Isolation:** Invalid JSON or Pydantic `ValidationError` in `battery-guardrails` publishes a `DlqRecord` to `ev.telemetry.dlq`, increments `dlq_count`, logs warning, and commits offset cleanly without halting stream processing.
2. **Thread-Safe Async Bridge:** `bridge/stream_worker.py` runs `TopicConsumer` in a daemon thread pushing to bounded `asyncio.Queue(maxsize=500)` via `loop.call_soon_threadsafe`. On `QueueFull`, oldest telemetry/charger event is dropped while alerts/recommendations are prioritized. Slow WS clients timing out (`> 2.0 s` on `send_json`) are disconnected without blocking other clients.
3. **Producer Backpressure & Graceful Shutdown:** Kafka producers handle `BufferError` via `poll(0.1)` retry loop; transforms catch `SIGTERM`/`SIGINT`, invoke `producer.flush(10.0)`, commit processed offsets manually, and close cleanly.
4. **Multi-Topic Consistency (`charger-router`):** Configured for 1 partition on `chargers.status.raw` (with `cleanup.policy=compact`) or single-replica deployment in Condense, plus `warmup_grace_sec = 3.0` before scoring EVs.
5. **Map Offline Fallback:** `FleetMap.tsx` renders CartoDB Dark Matter tiles (`https://{s}.basemaps.cartocdn.com/dark_all/{z}/{x}/{y}{r}.png`) over a clean dark-grid SVG/CSS canvas background so map coordinates, vehicle pins, hubs, and routing arcs remain legible even if tile requests are blocked or offline.

---

## 6. Security & Privacy Considerations
- Synthetic IDs (`EV-101`..`EV-112`, `HUB-BLR-01`..`08`) and randomized local coordinates only; zero real VINs, PII, or physical CAN links.
- Credentials injected exclusively via ENV vars (`.env` gitignored).
- CORS restricted to `http://localhost:5173` / `http://127.0.0.1:5173` by default (`CORS_ORIGINS` ENV configurable).

---

## 7. Testing & Verification Plan
1. **`tests/test_schemas.py`:** Tests standard payloads, Condense nested starter-kit aliases (`soc`, `battery.voltage`, `battery.current`, `CAN[]`), missing cell voltages, and malformed payload DLQ validation.
2. **`tests/test_battery_math.py`:** Exact numeric checks:
   - 5-sample linear `+2.0°C/min` ramp -> `temp_rate_c_per_min` within `1.95–2.05`, triggers `THERMAL_VELOCITY_HIGH` before hitting `52°C`.
   - `160 mV` cell delta -> `CELL_IMBALANCE_CRITICAL`, `health_score <= 65`.
   - Load transition (`ΔI = +100 A`, `ΔV = -6.0 V`, same `DISCHARGING` mode) -> `R_int` updates toward `60.0 mΩ`; switching `DISCHARGING -> CHARGING` does NOT corrupt `R_int`.
   - Out-of-order late event (`> 5 s` stale) is dropped; within `5 s` is sorted before window calculation.
   - Identical `(vehicle_id, rule_code, WARNING)` suppressed within `15 s`; escalation `WARNING -> CRITICAL` emits immediately.
3. **`tests/test_charger_scoring.py`:**
   - Warmup gate defers routing until first station update.
   - Congested nearby station (`distance=2 km, queue=4, available=0`) loses to slightly farther open station (`distance=4.5 km, available=3`).
   - Thermally stressed EV (`pack_temp_c=50°C`) receives `thermal_derating_applied=True`, `recommended_max_kw=60.0`, and prefers liquid-cooled/moderate station over non-cooled `150 kW` station.
   - Mid-trip `station_surge` triggers immediate re-route to next-best station; `CHARGING` state recovery emits `CLEARED`.
4. **`tests/test_local_pipeline_e2e.py`:** Runs the real `BatteryGuardrailsTracker` + `ChargerRouterEngine` + `FleetEngine` through the local topic relay end-to-end and verifies `ev.alerts.battery` and `ev.charging.recommendations` outputs + `/api/snapshot` hydration.
5. **`tests/test_kafka_pipeline_e2e.py`:** Marked `@pytest.mark.integration`, gated on `RUN_KAFKA_E2E=1` for Docker/Condense Kafka verification.

---

## 8. Rollout & Condense Deployment Plan
1. Build and pass all unit + local E2E tests (`pytest`) and frontend TypeScript/Vite build (`npm run build`) locally.
2. Run `python scripts/bundle_ctf.py` to generate self-contained Condense CTF upload bundles under `dist/ctf/` (`battery_guardrails/` and `charger_router/` with `voltguard_core` included).
3. Deploy both Custom Transforms in the Condense workspace IDE (or connected GitHub repo) with Condense Kafka ENV vars and verify the auto-materialized pipeline canvas (`ev.telemetry.raw` -> `battery-guardrails` -> `ev.telemetry.enriched` + `chargers.status.raw` -> `charger-router` -> `ev.charging.recommendations`). Optional: attach Condense's built-in **Geofencing / Alerts** node off `ev.telemetry.enriched` for hub arrival notifications.
4. Connect `simulator/app.py` and `bridge/app.py` with `TRANSPORT_MODE=kafka` using the Condense bootstrap/SASL credentials and record the demo video showing live Condense pipeline execution + VoltGuard UI reactions.
