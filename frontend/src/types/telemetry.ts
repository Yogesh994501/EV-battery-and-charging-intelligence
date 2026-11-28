export type HealthStatus = "HEALTHY" | "WATCH" | "WARNING" | "CRITICAL";

export interface EnrichedTelemetry {
  vehicle_id: string;
  timestamp: string;
  latitude: number;
  longitude: number;
  speed_kmh: number;
  soc_pct: number;
  charging_state: "CHARGING" | "DISCHARGING" | "IDLE";
  pack_voltage_v: number;
  pack_current_a: number;
  pack_temp_c: number;
  cell_delta_mv: number | null;
  temp_rate_c_per_min: number;
  internal_res_mohm: number;
  projected_range_km: number;
  health_score: number;
  health_status: HealthStatus;
  active_flags: string[];
  processed_at: string;
  processing_ms: number;
}

export interface ChargerStatus {
  station_id: string;
  name: string;
  timestamp: string;
  latitude: number;
  longitude: number;
  total_ports: number;
  available_ports: number;
  queue_count: number;
  max_kw: number;
  avg_wait_min: number;
  grid_load_pct: number;
  liquid_cooled: boolean;
  status: "ONLINE" | "DEGRADED" | "OFFLINE";
}

export interface BatteryAlert {
  alert_id: string;
  vehicle_id: string;
  timestamp: string;
  severity: "WARNING" | "CRITICAL";
  rule_code: string;
  title: string;
  message: string;
  metrics: Record<string, number>;
}

export interface StationAlternative {
  station_id: string;
  name: string;
  distance_km: number;
  estimated_wait_min: number;
  score: number;
  rejection_reason: string;
}

export interface ChargingRecommendation {
  recommendation_id: string;
  vehicle_id: string;
  timestamp: string;
  status: "ACTIVE" | "THERMAL_ABORT_CHARGING" | "CLEARED" | "NO_STATIONS_ONLINE";
  trigger_reason: string;
  recommended_station_id: string | null;
  recommended_station_name: string | null;
  station_lat: number | null;
  station_lon: number | null;
  distance_km: number | null;
  eta_min: number | null;
  estimated_wait_min: number | null;
  recommended_max_kw: number | null;
  thermal_derating_applied: boolean;
  degraded_wait_warning: boolean;
  score: number;
  alternatives: StationAlternative[];
}

export interface SparklinePoint {
  t: string;
  soc: number;
  temp: number;
  delta_mv: number | null;
  r_mohm: number;
}

export interface PipelineMetrics {
  msg_per_sec: number;
  avg_processing_ms: number;
  dlq_count: number;
  kafka_connected: boolean;
  transport_mode: string;
}

export interface SnapshotResponse {
  vehicles: Record<string, EnrichedTelemetry>;
  chargers: Record<string, ChargerStatus>;
  alerts: BatteryAlert[];
  recommendations: Record<string, ChargingRecommendation>;
  sparklines: Record<string, SparklinePoint[]>;
  metrics: PipelineMetrics;
}
