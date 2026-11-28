# VoltGuard — Real-Time EV Battery Guardrails & Smart Charging Intelligence

**Configure 2026 Hackathon Submission (Condense & Bosch MPS)**  
**Track:** EV Battery and Charging Intelligence  
**Repository:** `Yogesh994501/EV-battery-and-charging-intelligence`

---

## Configure 2026 Hackathon Compliance Checklist
- **Runs on Condense:** Core ingestion, stateful BMS diagnostics (`transforms/battery_guardrails`), and smart charger routing (`transforms/charger_router`) execute as **Condense Custom Transforms** over Kafka topics (`ai-alpha_ev.telemetry.raw`, `ai-alpha_chargers.status.raw`, `ai-alpha_ev.telemetry.enriched`, `ai-alpha_ev.alerts.battery`, `ai-alpha_ev.charging.recommendations`, `ai-alpha_ev.telemetry.dlq`).
- **Real-Time Streaming Only:** Zero batch/offline dependencies; telemetry processes sub-millisecond per event with sliding-window thermal velocity (`dT/dt`), cell voltage spread (`ΔV`), internal resistance (`R_int`) tracking, and mid-trip re-routing.
- **Defined Mobility Problem:** Solves delayed thermal runaway/cell degradation detection and congestion-blind EV charging dispatch for commercial EV fleets.
- **Strictly Sandboxed:** All coordinates, BMS/CAN payloads (`EV-101`..`EV-112`), and charging hubs (`HUB-BLR-01`..`08`) are synthetic Bengaluru simulations—zero physical vehicles or live infrastructure.

## Disclosures (Configure 2026 Rules)
- **Pre-built Frontends, Frameworks & Libraries:** React, Vite, TypeScript, Tailwind CSS, Leaflet (`react-leaflet`), Lucide React, FastAPI, Uvicorn, Pydantic, `httpx`, `confluent-kafka`, `nats-py`, and `pytest`.
- **AI Tools Used:** Antigravity AI coding assistant (specification design, Goldfish review, implementation, and tests) and Condense Vapr (workspace pipeline setup).
- **Originality & Build Window:** All backend streaming code, BMS anomaly math, smart charger scoring logic, and simulator were authored during the Configure 2026 48-hour build window.

---

## Architecture
1. **Ingestion (`ai-alpha_ev.telemetry.raw`, `ai-alpha_chargers.status.raw`)**: Accepts both `simulator/app.py` (with fault/surge injection) **and** Condense's official `Data Simulator` (`condense-io/condense-data-simulator/utils/evDataSimulator.js` payloads including `location.*`, `battery.state_of_charge_pct`, `cell_voltage_min/max` in Volts, and `charging.is_charging`).
2. **Condense Custom Transform 1 — `transforms/battery_guardrails` (`condense_bundles/battery_guardrails/`)**: Computes sliding-window `dT/dt` thermal velocity, cell voltage spread (`ΔV`), physical-guarded internal resistance (`R_int`), projected range, and `0–100` Health Score; routes malformed payloads to `ai-alpha_ev.telemetry.dlq`, exposes `/healthz` + `/readyz` on `:8081`, and emits `WARNING`/`CRITICAL` alerts to `ai-alpha_ev.alerts.battery`.
3. **Condense Custom Transform 2 — `transforms/charger_router` (`condense_bundles/charger_router/`)**: Consumes `ai-alpha_ev.telemetry.enriched` and `ai-alpha_chargers.status.raw` (with startup warmup gate) over Kafka (`TRANSPORT_MODE=kafka`), Condense v3 NATS JetStream (`TRANSPORT_MODE=nats`), or local relay (`TRANSPORT_MODE=local`) to rank stations by ETA, queue wait, grid load, and thermal derating (`<= 60 kW` + liquid-cooled preference), exposing `/healthz` + `/readyz` on `:8082` and emitting live dispatches and `CLEARED` / `THERMAL_ABORT_CHARGING` events to `ai-alpha_ev.charging.recommendations`.
4. **Live Command Center (`bridge/` + `frontend/`)**: FastAPI WebSocket bridge (`:8000`) + React/Vite/Leaflet dashboard (`:5173`) with live fleet map, routing arcs, BMS sparklines, alert/dispatch feeds, and one-click demo fault/surge triggers.

---

## Deploying to Condense Workspace (`AI_Alpha`)
> **PSA Reminder:** In-draft Condense applications expire after **3 hours of inactivity** (max 5 drafts)—always **Publish** your apps and delete unused drafts.

1. **Create Topics in Kafka Portal (`Topics`):**
   - `ai-alpha_ev.telemetry.raw` (`Delete`)
   - `ai-alpha_chargers.status.raw` (`1` partition, `Compact`)
   - `ai-alpha_ev.telemetry.enriched` (`Delete`)
   - `ai-alpha_ev.alerts.battery` (`Delete`)
   - `ai-alpha_ev.charging.recommendations` (`Delete`)
   - `ai-alpha_ev.telemetry.dlq` (`Delete`)
2. **Publish Self-Contained Bundles (`condense_bundles/`):**
   - Use `condense_bundles/battery_guardrails/` (`Transform`, `:8081`), `condense_bundles/charger_router/` (`Transform`, `:8082`), and `condense_bundles/voltguard_simulator/` (`Input Connector`, `:8001`).
   - Pre-built GHCR images are also published via `.github/workflows/build-condense-images.yml` (`ghcr.io/yogesh994501/voltguard-*:1.0.0`).
3. **Set Condense ENV Variables (from Kafka Portal -> Monitoring):**
   - `TRANSPORT_MODE=kafka`
   - `KAFKA_BOOTSTRAP_SERVERS=<bootstrap-host:port>`
   - `KAFKA_SECURITY_PROTOCOL=SASL_PLAINTEXT`
   - `KAFKA_SASL_MECHANISM=SCRAM-SHA-512`
   - `KAFKA_SASL_USERNAME=<your-team-username>`
   - `KAFKA_SASL_PASSWORD=<your-sasl-password>`
   - `KAFKA_CONSUMER_GROUP_PREFIX=ai-alpha_voltguard`
   - Topic variables (`TOPIC_TELEMETRY_RAW=ai-alpha_ev.telemetry.raw`, etc.)
4. **Connect Local Dashboard to Condense:**
   - Copy `.env.example` to `.env`, paste your Kafka Portal SASL credentials & `TRANSPORT_MODE=kafka`, then run `bridge/app.py`, `simulator/app.py` (for interactive fault buttons), and `frontend` (`npm run dev`).

---

## Local Verification & Quick Demo
```powershell
# 1. Run backend unit & E2E tests
python -m pytest -v

# 2. Rebuild self-contained Condense bundles (condense_bundles/ + dist/ctf/)
python scripts/bundle_ctf.py

# 3. Install frontend deps once & start full pipeline + UI
cd frontend && npm install && cd ..
./scripts/run_local_demo.ps1
```
Open `http://localhost:5173`.
