# VoltGuard — Real-Time EV Battery Guardrails & Smart Charging Intelligence

**Configure 2026 Hackathon Submission (Condense & Bosch MPS)**  
**Track:** EV Battery and Charging Intelligence  
**Repository:** `Yogesh994501/EV-battery-and-charging-intelligence`

---

## Configure 2026 Hackathon Compliance Checklist
- **Runs on Condense:** Core ingestion, stateful BMS diagnostics (`transforms/battery_guardrails`), and smart charger routing (`transforms/charger_router`) execute as **Condense Custom Transforms** over Kafka topics (`ev.telemetry.raw`, `chargers.status.raw`, `ev.telemetry.enriched`, `ev.alerts.battery`, `ev.charging.recommendations`, `ev.telemetry.dlq`).
- **Real-Time Streaming Only:** Zero batch/offline dependencies; telemetry processes sub-millisecond per event with sliding-window thermal velocity (`dT/dt`), cell voltage spread (`ΔV`), internal resistance (`R_int`) tracking, and mid-trip re-routing.
- **Defined Mobility Problem:** Solves delayed thermal runaway/cell degradation detection and congestion-blind EV charging dispatch for commercial EV fleets.
- **Strictly Sandboxed:** All coordinates, BMS/CAN payloads (`EV-101`..`EV-112`), and charging hubs (`HUB-BLR-01`..`08`) are synthetic Bengaluru simulations—zero physical vehicles or live infrastructure.

## Disclosures (Configure 2026 Rules)
- **Pre-built Frontends, Frameworks & Libraries:** React, Vite, TypeScript, Tailwind CSS, Leaflet (`react-leaflet`), Lucide React, FastAPI, Uvicorn, Pydantic, `httpx`, `confluent-kafka`, `nats-py`, and `pytest`.
- **AI Tools Used:** Antigravity AI coding assistant (specification design, Goldfish review, implementation, and tests) and Condense Vapr (workspace pipeline setup).
- **Originality & Build Window:** All backend streaming code, BMS anomaly math, smart charger scoring logic, and simulator were authored during the Configure 2026 48-hour build window.

---

## Architecture
1. **Ingestion (`ev.telemetry.raw`, `chargers.status.raw`)**: Accepts both `simulator/app.py` (with fault/surge injection) **and** Condense's official `Data Simulator` (`condense-io/condense-data-simulator/utils/evDataSimulator.js` payloads including `location.*`, `battery.state_of_charge_pct`, `cell_voltage_min/max` in Volts, and `charging.is_charging`).
2. **Condense Custom Transform 1 — `transforms/battery_guardrails`**: Computes sliding-window `dT/dt` thermal velocity, cell voltage spread (`ΔV`), physical-guarded internal resistance (`R_int`), projected range, and `0–100` Health Score; routes malformed payloads to `ev.telemetry.dlq`, exposes `/healthz` + `/readyz`, and emits `WARNING`/`CRITICAL` alerts to `ev.alerts.battery`.
3. **Condense Custom Transform 2 — `transforms/charger_router`**: Consumes `ev.telemetry.enriched` and `chargers.status.raw` (with startup warmup gate) over Kafka (`TRANSPORT_MODE=kafka`), Condense v3 NATS JetStream (`TRANSPORT_MODE=nats`), or local relay (`TRANSPORT_MODE=local`) to rank stations by ETA, queue wait, grid load, and thermal derating (`<= 60 kW` + liquid-cooled preference), emitting live dispatches and `CLEARED` / `THERMAL_ABORT_CHARGING` events to `ev.charging.recommendations`.
4. **Live Command Center (`bridge/` + `frontend/`)**: FastAPI WebSocket bridge (`:8000`) + React/Vite/Leaflet dashboard (`:5173`) with live fleet map, routing arcs, BMS sparklines, alert/dispatch feeds, and one-click demo fault/surge triggers.

---

## Deploying to Condense Workspace (`AI_Alpha`)
> **PSA Reminder:** In-draft Condense applications expire after **3 hours of inactivity**—either **publish** them or import directly from this **GitHub repository**. Also log into your **Kafka Portal** to copy your **Kafka SASL Credentials** (which differ from your Kafka Portal login).

1. **Create Topics in Condense Kafka** (or enable auto-create):
   - `ev.telemetry.raw`
   - `chargers.status.raw` (recommended `cleanup.policy=compact`, `1` partition)
   - `ev.telemetry.enriched`
   - `ev.alerts.battery`
   - `ev.charging.recommendations`
   - `ev.telemetry.dlq`
2. **Deploy Custom Transforms in Condense (`https://app.condense.io/pipelines` -> Applications):**
   - Connect `https://github.com/Yogesh994501/EV-battery-and-charging-intelligence` (or upload the self-contained bundles created by `python scripts/bundle_ctf.py` under `dist/ctf/`).
   - Deploy **`transforms/battery_guardrails`** and **`transforms/charger_router`** as **Custom Transforms** and **Publish** both so drafts are never deleted.
   - Set Condense ENV variables on each transform:
     - `TRANSPORT_MODE=kafka`
     - `KAFKA_BOOTSTRAP_SERVERS=<from Kafka Portal>`
     - `KAFKA_SECURITY_PROTOCOL=SASL_SSL`
     - `KAFKA_SASL_MECHANISM=SCRAM-SHA-256` (or `PLAIN` per Kafka Portal)
     - `KAFKA_SASL_USERNAME=<SASL username from Kafka Portal>`
     - `KAFKA_SASL_PASSWORD=<SASL password from Kafka Portal>`
3. **Connect Local Simulator & Dashboard to Condense:**
   - Copy `.env.example` to `.env`, paste your **Kafka Portal SASL credentials** & bootstrap server, set `TRANSPORT_MODE=kafka`, and run `simulator/app.py`, `bridge/app.py`, and `frontend` (`npm run dev`).

---

## Local Verification & Quick Demo (No Docker Required)
```powershell
# 1. Run backend unit & local pipeline E2E tests
python -m pytest -v

# 2. Bundle standalone Condense CTF packages (dist/ctf/)
python scripts/bundle_ctf.py

# 3. Install frontend deps once & start full local pipeline + UI (TRANSPORT_MODE=local)
cd frontend && npm install && cd ..
./scripts/run_local_demo.ps1
```
Open `http://localhost:5173`.
