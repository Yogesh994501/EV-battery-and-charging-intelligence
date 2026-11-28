"""End-to-end local pipeline test driving Simulator -> Transforms -> Bridge snapshot."""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path
from types import ModuleType

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "shared"))

from voltguard_core.battery_math import BatteryGuardrailsTracker  # noqa: E402
from voltguard_core.charger_scoring import ChargerRouterEngine  # noqa: E402
from voltguard_core.schemas import ChargerStatus, normalize_raw_telemetry  # noqa: E402


def _load_module(module_name: str, file_path: Path, extra_dir: Path) -> ModuleType:
    sys.path.insert(0, str(extra_dir))
    spec = importlib.util.spec_from_file_location(module_name, file_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = mod
    spec.loader.exec_module(mod)
    return mod


sim_app = _load_module("voltguard_sim_app", ROOT / "simulator" / "app.py", ROOT / "simulator")
bridge_worker = _load_module("voltguard_bridge_worker", ROOT / "bridge" / "stream_worker.py", ROOT / "bridge")
bridge_app = _load_module("voltguard_bridge_app", ROOT / "bridge" / "app.py", ROOT / "bridge")


def test_local_pipeline_end_to_end_scenario_flow() -> None:
    sim_app.relay.reset_all()
    sim_app.engine.reset()
    tracker = BatteryGuardrailsTracker(cooldown_sec=0.0)
    router = ChargerRouterEngine(warmup_grace_sec=0.0)

    for ch in sim_app.engine.step_chargers():
        router.update_charger(ChargerStatus.model_validate(ch))

    sim_app.engine.inject("thermal_spike", "EV-104")
    alerts_seen = []
    recs_seen = []
    last_enriched = None
    for _ in range(5):
        for raw_ev in sim_app.engine.step_vehicles(dt_sec=3.0):
            norm = normalize_raw_telemetry(raw_ev)
            enriched, alerts = tracker.process(norm)
            if enriched.vehicle_id == "EV-104":
                last_enriched = enriched
            alerts_seen.extend(alerts)
            rec = router.evaluate_vehicle(enriched)
            if rec is not None:
                recs_seen.append(rec)

    assert last_enriched is not None
    assert any(a.vehicle_id == "EV-104" and "THERMAL" in a.rule_code for a in alerts_seen)
    ev104_recs = [r for r in recs_seen if r.vehicle_id == "EV-104"]
    assert ev104_recs
    assert ev104_recs[-1].thermal_derating_applied is True
    assert ev104_recs[-1].recommended_max_kw is not None and ev104_recs[-1].recommended_max_kw <= 60.0

    state = bridge_worker.BridgeStreamState(sim_app.settings)
    state._handle_record(
        sim_app.settings.topic_telemetry_enriched,
        json.dumps(last_enriched.model_dump(mode="json")).encode(),
    )
    state._handle_record(
        sim_app.settings.topic_battery_alerts,
        json.dumps(alerts_seen[-1].model_dump(mode="json")).encode(),
    )
    state._handle_record(
        sim_app.settings.topic_charging_recs,
        json.dumps(ev104_recs[-1].model_dump(mode="json")).encode(),
    )
    snap = state.full_snapshot()
    assert "EV-104" in snap["vehicles"]
    assert len(snap["alerts"]) >= 1
    assert "EV-104" in snap["recommendations"]

    # Exercise local relay & FastAPI route handlers directly (avoids Windows sandbox socketpair).
    pub_resp = sim_app.relay_publish(
        sim_app.RelayPublishRequest(topic="ev.telemetry.raw", key="EV-104", value='{"soc":22.4}')
    )
    assert pub_resp["offset"] == 0
    polled = sim_app.relay_poll(
        topics="ev.telemetry.raw", group="test-g", reset="earliest", earliest_topics="", limit=10
    )
    assert len(polled["records"]) == 1
    assert polled["records"][0]["key"] == "EV-104"

    health = bridge_app.get_health()
    assert health["status"] == "ok"
    assert isinstance(bridge_app.get_snapshot()["vehicles"], dict)
