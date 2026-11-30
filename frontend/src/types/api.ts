export interface HealthResponse {
  status: 'healthy'
}

export interface ReadinessResponse {
  status: 'ready'
}

export interface AverageSpeedResponse {
  route_id: string
  average_speed_kmh: number
}

export interface HourlyEventsResponse {
  event_hour: string
  event_count: number
}

export interface VehicleEventResponse {
  event_id: string
  schema_version: string
  event_type: string
  vehicle_id: string
  route_id: string
  trip_id: string | null
  event_time: string
  produced_at: string
  latitude: number
  longitude: number
  speed_kmh: number
  heading_deg: number
  status: string
  source: string
}
