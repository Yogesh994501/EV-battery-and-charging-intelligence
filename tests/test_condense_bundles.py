"""Verify generated 2-file single-module Condense bundles import and execute cleanly."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path
from types import ModuleType

ROOT = Path(__file__).resolve().parents[1]
BUNDLES = ROOT / "condense_bundles"


def _load_bundle(name: str) -> ModuleType:
    file_path = BUNDLES / name / "main.py"
    assert file_path.exists(), f"Missing bundle {file_path}"
    spec = importlib.util.spec_from_file_location(f"bundle_{name}", file_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[f"bundle_{name}"] = mod
    spec.loader.exec_module(mod)
    return mod


def test_condense_two_file_bundles_work_standalone() -> None:
    for name in ("battery_guardrails", "charger_router", "voltguard_simulator"):
        assert sorted(p.name for p in (BUNDLES / name).iterdir()) == ["Dockerfile", "main.py", "requirements.txt"]

    bg = _load_bundle("battery_guardrails")
    cr = _load_bundle("charger_router")
    sim = _load_bundle("voltguard_simulator")

    tracker = bg.BatteryGuardrailsTracker()
    router = cr.ChargerRouterEngine(warmup_grace_sec=0.0)
    eng = sim.FleetEngine()

    for ch in eng.step_chargers():
        router.update_charger(cr.ChargerStatus.model_validate(ch))

    eng.inject("thermal_spike", "EV-104")
    enriched_104 = None
    for _ in range(4):
        for raw_ev in eng.step_vehicles(dt_sec=4.0):
            norm = bg.normalize_raw_telemetry(raw_ev)
            enriched, _ = tracker.process(norm)
            if enriched.vehicle_id == "EV-104":
                enriched_104 = enriched

    assert enriched_104 is not None
    rec = router.evaluate_vehicle(cr.EnrichedTelemetry.model_validate(enriched_104.model_dump()))
    assert rec is not None and rec.thermal_derating_applied is True
