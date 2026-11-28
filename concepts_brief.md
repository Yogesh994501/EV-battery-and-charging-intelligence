# Concept Brief: VoltGuard — Real-Time EV Battery Guardrails & Smart Charging Intelligence

**Hackathon:** Configure 2026 (Condense & Bosch MPS)  
**Track:** EV Battery and Charging Intelligence  
**Date:** November 28, 2026  

---

## 1. Overview
**VoltGuard** is a real-time EV fleet battery diagnostics and smart charging dispatch platform built on **Condense** (Kafka-native streaming backbone). As simulated commercial EVs stream live Battery Management System (BMS), GPS, and CAN telemetry—and charging hubs stream live port/queue/grid availability—Condense Custom Transforms detect early thermal runaway velocity, cell voltage imbalance, and internal resistance degradation in real time while dynamically routing low-SoC or thermally stressed vehicles to optimal charging stations.

---

## 2. Problem Statement & Background
Commercial EV fleets face two coupled operational hazards that cannot be solved by batch nightly analytics:
1. **Delayed BMS Anomaly Detection:** Thermal runaway and cell degradation manifest minutes before catastrophic thresholds through *rate-of-change* signals (`dT/dt` temperature velocity, cell voltage spread `ΔV`, and voltage sag under load). Nightly batch pipelines catch faults too late.
2. **Naive Charger Routing:** Standard navigation sends low-SoC EVs to the *nearest* charger regardless of live queue congestion, port power limits, grid overload, or whether a thermally stressed battery needs a derated/lower-C-rate charge rather than aggressive ultra-fast charging.

---

## 3. Critical User Journeys (CUJs)
1. **CUJ-1: Early Thermal & Cell Fault Intervention**  
   A fleet EV begins experiencing rapid pack heating (`+1.8°C/min`) or cell imbalance (`160 mV` spread) during operation. Within < 2 seconds of the telemetry tick entering Condense, the transform emits a structured alert, degrades the vehicle's Battery Health Score, and updates the live operator dashboard.
2. **CUJ-2: Dynamic Congestion- & Health-Aware Charging Dispatch**  
   An EV's SoC drops below 25% (or projected range < 35 km). Condense's routing transform evaluates nearby stations' live free ports, queue counts, grid load, and vehicle thermal status, recommending the highest-scoring station. If the recommended station unexpectedly fills up mid-trip, the next charger-status stream event automatically triggers a live re-route.
3. **CUJ-3: Live Demo Fault & Surge Simulation**  
   During evaluation/demo, an operator triggers deterministic scenario injections (Thermal Ramp, Cell Imbalance, Station Surge) and watches events flow live through Condense Kafka topics to the React map, telemetry sparklines, and alert feed.

---

## 4. Goals & Non-Goals
### In-Scope Goals
- Run core ingestion, anomaly detection, health scoring, and charger routing as **Python Custom Transforms** on **Condense** (with optional built-in Condense Geofencing/Alerts integration).
- Provide a **synthetic telemetry + charger simulator** with deterministic scenario triggers (strictly sandboxed, zero real vehicle/grid control).
- Build a **WebSocket consumer bridge + React/Vite live dashboard** displaying real-time fleet map, per-EV BMS sparklines, alert feed, and charger routing arcs.
- Support both **live Condense/Confluent Kafka (SASL/SSL)** and **local Docker Compose Kafka** for rapid testing and offline verification.
- Provide clean unit tests for anomaly math, routing scoring, and schema parsing.

### Out-of-Scope Non-Goals
- Connecting to physical CAN hardware, live OBD-II dongles, or real OCPP chargers (explicitly forbidden by hackathon sandbox rule).
- Multi-tenant authentication, RBAC, or long-term historical data warehouse analytics (PostgreSQL/TimescaleDB archival is out of scope; short bounded in-memory ring buffers suffice).
- Training heavy deep-learning LSTM/transformer models from scratch (explainable physics/statistical sliding-window heuristics are faster, deterministic, and verifiable in 48 hours).

---

## 5. 6-Lens Evaluation Swarm Summary
| Lens | Key Insight / Architectural Decision |
| :--- | :--- |
| **Contrarian / YAGNI** | Do not spin up Flink, Spark, or a full OCPP server. Condense Custom Transforms (lightweight Python Kafka workers) + a small WebSocket bridge handle all streaming math and UI updates cleanly. |
| **Cost & Resource Economics** | Keep per-vehicle sliding windows strictly bounded (e.g., last 60 samples per `vehicle_id`) so transform memory stays O(N_vehicles) (< 50 MB) regardless of stream duration. |
| **UX & Ergonomics** | Judges evaluate a 2–3 minute demo video and live code. Include one-click scenario triggers (Thermal Spike, Cell Imbalance, Charger Surge) and REST state hydration so the UI is immediately rich on first load. |
| **Migration & Compatibility** | Condense starter-kit schemas vary slightly; isolate topic names and field mapping in a single `schema_adapter.py` + environment variables so switching from local Kafka to Condense workspace requires zero core-logic changes. |
| **Observability & SRE** | Include dead-letter logging (`ev.telemetry.dlq`), malformed-payload counters, consumer lag / throughput stats on the UI status bar, and structured JSON logs. |
| **Tech Debt & Maintenance** | Separate pure domain math (`battery_math.py`, `charger_scoring.py`) from Kafka I/O wrappers so every mathematical rule is 100% unit-testable without a running broker. |

---

## 6. Proposed Architecture & Trade-Offs
- **Two Separate Condense Custom Transforms (`battery-guardrails`, `charger-router`) vs. One Monolith:**  
  *Decision:* **Two separate Custom Transforms** communicating over Kafka topics (`ev.telemetry.raw` -> `ev.telemetry.enriched` + `ev.alerts.battery` -> `ev.charging.recommendations`). This visually demonstrates Condense's **auto-materialized multi-stage pipeline canvas** and clean Kafka decoupling, which directly showcases Condense's core value proposition.
- **Bridge Layer (FastAPI/Python WebSocket Bridge) vs. Direct Browser Kafka:**  
  *Decision:* Browser clients cannot speak native Kafka TCP/SASL directly. A thin FastAPI WebSocket bridge consumes output topics, maintains an in-memory latest-state snapshot for instant page-load hydration, and fans out real-time JSON events to React over WebSockets.

---

## 7. Open Questions for Spec & Triage
1. Confirm exact JSON field names and Kafka topic names from the user's Discord Configure 2026 starter kit (`schema_adapter.py` will map them cleanly).
2. Confirm Condense authentication mode in the provisioned workspace (SASL_SSL SCRAM/PLAIN credentials vs. internal cluster plaintext inside Condense CTF).
