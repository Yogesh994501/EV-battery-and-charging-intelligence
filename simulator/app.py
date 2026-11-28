"""FastAPI EV & Charger Simulator + Local Topic Relay (port 8001)."""

from __future__ import annotations

import asyncio
import sys
import threading
from collections import deque
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Literal

from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

_SHARED = Path(__file__).resolve().parents[1] / "shared"
if _SHARED.exists() and str(_SHARED) not in sys.path:
    sys.path.insert(0, str(_SHARED))

from voltguard_core.config import load_settings  # noqa: E402
from voltguard_core.runtime import configure_json_logging  # noqa: E402
from voltguard_core.transport import TopicProducer  # noqa: E402
from fleet_engine import FleetEngine  # noqa: E402

settings = load_settings(default_healthz_port=8001, default_transport_mode="local")
logger = configure_json_logging("simulator")


class LocalTopicRelay:
    """Thread-safe in-memory topic log emulating Kafka partitions & consumer-group offsets."""

    def __init__(self, max_per_topic: int = 2000) -> None:
        self._lock = threading.Lock()
        self._max_per_topic = max_per_topic
        self._topics: dict[str, deque[dict[str, Any]]] = {}
        self._next_offset: dict[str, int] = {}
        self._group_offsets: dict[tuple[str, str], int] = {}

    def publish(self, topic: str, key: str | None, value: str) -> int:
        with self._lock:
            buf = self._topics.setdefault(topic, deque(maxlen=self._max_per_topic))
            offset = self._next_offset.get(topic, 0)
            self._next_offset[topic] = offset + 1
            buf.append({"topic": topic, "offset": offset, "key": key, "value": value})
            return offset

    def poll(
        self,
        topics: list[str],
        group: str,
        reset: str = "latest",
        earliest_topics: set[str] | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        earliest_set = earliest_topics or set()
        results: list[dict[str, Any]] = []
        with self._lock:
            for topic in topics:
                buf = self._topics.get(topic)
                if not buf:
                    if (group, topic) not in self._group_offsets:
                        self._group_offsets[(group, topic)] = 0
                    continue
                cursor_key = (group, topic)
                if cursor_key not in self._group_offsets:
                    if topic in earliest_set or reset == "earliest":
                        self._group_offsets[cursor_key] = buf[0]["offset"]
                    else:
                        self._group_offsets[cursor_key] = buf[0]["offset"]
                cursor = self._group_offsets[cursor_key]
                for item in buf:
                    if item["offset"] >= cursor:
                        results.append(item)
                        cursor = item["offset"] + 1
                        if len(results) >= limit:
                            break
                # Advance read cursor for continuous polling; commit persists explicit check.
                self._group_offsets[cursor_key] = cursor
                if len(results) >= limit:
                    break
        return results

    def commit(self, group: str, offsets: dict[str, int]) -> None:
        with self._lock:
            for topic, offset in offsets.items():
                cur = self._group_offsets.get((group, topic), 0)
                if offset > cur:
                    self._group_offsets[(group, topic)] = offset

    def reset_all(self) -> None:
        with self._lock:
            self._topics.clear()
            self._next_offset.clear()
            self._group_offsets.clear()


relay = LocalTopicRelay()
engine = FleetEngine()
_producer: TopicProducer | None = None


def _get_producer() -> TopicProducer:
    global _producer
    if _producer is None:
        _producer = TopicProducer(settings)
    return _producer


class RelayPublishRequest(BaseModel):
    topic: str
    key: str | None = None
    value: str


class RelayCommitRequest(BaseModel):
    group: str
    offsets: dict[str, int]


class InjectScenarioRequest(BaseModel):
    scenario: Literal["thermal_spike", "cell_imbalance", "station_surge", "reset"]
    target_id: str | None = None


def _emit_batch(include_chargers: bool = True) -> None:
    prod = _get_producer()
    if include_chargers:
        for ch in engine.step_chargers():
            prod.publish(settings.topic_chargers_raw, ch["station_id"], ch)
    for ev in engine.step_vehicles(dt_sec=1.0):
        prod.publish(settings.topic_telemetry_raw, ev["vehicle_id"], ev)
    prod.flush(2.0)


async def _sim_loop() -> None:
    tick = 0
    await asyncio.sleep(0.2)
    while True:
        try:
            _emit_batch(include_chargers=(tick % 2 == 0))
            tick += 1
        except Exception as exc:  # noqa: BLE001
            logger.warning("Simulator tick warning: %s", exc)
        await asyncio.sleep(1.0)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    global _producer
    _producer = TopicProducer(settings)
    task = asyncio.create_task(_sim_loop())
    logger.info("Simulator running (%s mode) on :%s", settings.transport_mode, settings.simulator_port)
    try:
        yield
    finally:
        task.cancel()
        if _producer is not None:
            _producer.close()


app = FastAPI(title="VoltGuard Simulator & Local Topic Relay", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.cors_origins,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/api/health")
@app.get("/healthz")
@app.get("/readyz")
def health() -> dict[str, Any]:
    return {"status": "ok", "transport_mode": settings.transport_mode, "vehicles": len(engine.vehicles), "chargers": len(engine.chargers)}


@app.post("/api/sim/inject")
def inject_scenario(req: InjectScenarioRequest) -> dict[str, Any]:
    try:
        affected = engine.inject(req.scenario, req.target_id)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    prod = _get_producer()
    if req.scenario == "reset":
        if settings.transport_mode == "local":
            relay.reset_all()
        ctrl = {"__voltguard_control__": "reset"}
        prod.publish(settings.topic_telemetry_raw, "control", ctrl)
        prod.publish(settings.topic_chargers_raw, "control", ctrl)
        prod.publish(settings.topic_battery_alerts, "control", ctrl)
        prod.flush(2.0)
        _emit_batch(include_chargers=True)
    else:
        _emit_batch(include_chargers=(req.scenario == "station_surge"))

    logger.info("Scenario injected: %s -> %s", req.scenario, affected)
    return {"status": "ok", "scenario": req.scenario, "target_id": affected}


@app.post("/relay/publish")
def relay_publish(req: RelayPublishRequest) -> dict[str, int]:
    offset = relay.publish(req.topic, req.key, req.value)
    return {"offset": offset}


@app.get("/relay/poll")
def relay_poll(
    topics: str = Query(...),
    group: str = Query(...),
    reset: str = Query("latest"),
    earliest_topics: str = Query(""),
    limit: int = Query(50, ge=1, le=200),
) -> dict[str, list[dict[str, Any]]]:
    topic_list = [t.strip() for t in topics.split(",") if t.strip()]
    earliest_set = {t.strip() for t in earliest_topics.split(",") if t.strip()}
    return {"records": relay.poll(topic_list, group, reset, earliest_set, limit)}


@app.post("/relay/commit")
def relay_commit(req: RelayCommitRequest) -> dict[str, str]:
    relay.commit(req.group, req.offsets)
    return {"status": "ok"}


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=settings.simulator_port)
