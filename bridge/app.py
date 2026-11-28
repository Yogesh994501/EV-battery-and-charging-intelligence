"""FastAPI WebSocket Bridge, Snapshot Store & Simulator Proxy (port 8000)."""

from __future__ import annotations

import asyncio
import sys
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import httpx
from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

_SHARED = Path(__file__).resolve().parents[1] / "shared"
if _SHARED.exists() and str(_SHARED) not in sys.path:
    sys.path.insert(0, str(_SHARED))

from voltguard_core.config import load_settings  # noqa: E402
from voltguard_core.runtime import configure_json_logging  # noqa: E402
from stream_worker import BridgeStreamState  # noqa: E402

settings = load_settings(default_healthz_port=8000, default_transport_mode="local")
logger = configure_json_logging("bridge")
stream_state = BridgeStreamState(settings)
_clients: set[WebSocket] = set()


class ProxyInjectRequest(BaseModel):
    scenario: str
    target_id: str | None = None


async def _broadcast(envelope: dict[str, Any]) -> None:
    if not _clients:
        return
    dead: list[WebSocket] = []
    for ws in list(_clients):
        try:
            await asyncio.wait_for(ws.send_json(envelope), timeout=2.0)
        except Exception:  # noqa: BLE001
            dead.append(ws)
    for ws in dead:
        _clients.discard(ws)


async def _fanout_loop() -> None:
    while True:
        envelope = await stream_state.event_queue.get()
        await _broadcast(envelope)


async def _metrics_loop() -> None:
    while True:
        await asyncio.sleep(1.0)
        await _broadcast({"type": "metrics", "payload": stream_state.metrics_snapshot()})


@asynccontextmanager
async def lifespan(_app: FastAPI):
    loop = asyncio.get_running_loop()
    stream_state.start(loop)
    fanout_task = asyncio.create_task(_fanout_loop())
    metrics_task = asyncio.create_task(_metrics_loop())
    logger.info("Bridge listening on :%s (%s mode)", settings.bridge_port, settings.transport_mode)
    try:
        yield
    finally:
        fanout_task.cancel()
        metrics_task.cancel()
        stream_state.stop()


app = FastAPI(title="VoltGuard Live WebSocket Bridge", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.cors_origins,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/api/health")
@app.get("/healthz")
@app.get("/readyz")
def get_health() -> dict[str, Any]:
    return {"status": "ok", **stream_state.metrics_snapshot()}


@app.get("/api/snapshot")
def get_snapshot() -> dict[str, Any]:
    return stream_state.full_snapshot()


@app.post("/api/sim/inject")
async def proxy_sim_inject(req: ProxyInjectRequest) -> dict[str, Any]:
    if req.scenario == "reset":
        stream_state.reset_state()
    try:
        async with httpx.AsyncClient(timeout=5.0) as client:
            resp = await client.post(f"{settings.simulator_url}/api/sim/inject", json=req.model_dump())
            if resp.status_code >= 400:
                raise HTTPException(status_code=resp.status_code, detail=resp.text)
            return resp.json()
    except httpx.HTTPError as exc:
        raise HTTPException(status_code=502, detail=f"Simulator unreachable: {exc}") from exc


@app.websocket("/ws/stream")
async def ws_stream(websocket: WebSocket) -> None:
    await websocket.accept()
    _clients.add(websocket)
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        _clients.discard(websocket)
    except Exception:  # noqa: BLE001
        _clients.discard(websocket)


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=settings.bridge_port)
