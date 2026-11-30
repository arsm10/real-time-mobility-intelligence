import type {
  AverageSpeedResponse,
  HealthResponse,
  HourlyEventsResponse,
  ReadinessResponse,
  VehicleEventResponse,
} from '../types/api'

const API_BASE_URL = import.meta.env.VITE_API_BASE_URL ?? ''

async function request<T>(endpoint: string): Promise<T> {
  const response = await fetch(`${API_BASE_URL}${endpoint}`, {
    headers: {
      Accept: 'application/json',
    },
  })

  if (!response.ok) {
    throw new Error(
      `API request failed: ${response.status} ${response.statusText}`,
    )
  }

  return response.json() as Promise<T>
}

export const api = {
  health: () => request<HealthResponse>('/health'),

  readiness: () => request<ReadinessResponse>('/ready'),

  averageSpeed: () =>
    request<AverageSpeedResponse[]>(
      '/api/v1/analytics/routes/average-speed',
    ),

  hourlyEvents: () =>
    request<HourlyEventsResponse[]>('/api/v1/analytics/events/hourly'),

  vehicleEvents: (vehicleId: string, limit = 100, offset = 0) =>
    request<VehicleEventResponse[]>(
      `/api/v1/analytics/vehicles/${encodeURIComponent(vehicleId)}/events?limit=${limit}&offset=${offset}`,
    ),
}
