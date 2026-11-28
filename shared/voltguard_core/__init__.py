"""VoltGuard shared domain schemas, battery diagnostics, charger scoring, and transport."""

from .battery_math import BatteryGuardrailsTracker
from .charger_scoring import ChargerRouterEngine, haversine_km
from .config import VoltGuardSettings, load_settings
from .schemas import (
    BatteryAlert,
    ChargerStatus,
    ChargingRecommendation,
    DlqRecord,
    EnrichedTelemetry,
    NormalizedTelemetry,
    StationAlternative,
    normalize_raw_telemetry,
)

__all__ = [
    "BatteryAlert",
    "BatteryGuardrailsTracker",
    "ChargerRouterEngine",
    "ChargerStatus",
    "ChargingRecommendation",
    "DlqRecord",
    "EnrichedTelemetry",
    "NormalizedTelemetry",
    "StationAlternative",
    "VoltGuardSettings",
    "haversine_km",
    "load_settings",
    "normalize_raw_telemetry",
]
