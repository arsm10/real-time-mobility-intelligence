import { useQuery } from '@tanstack/react-query'
import { api } from '../lib/api'

export function useApiHealth() {
  return useQuery({
    queryKey: ['api', 'health'],
    queryFn: api.health,
    refetchInterval: 30_000,
  })
}

export function useApiReadiness() {
  return useQuery({
    queryKey: ['api', 'readiness'],
    queryFn: api.readiness,
    refetchInterval: 30_000,
  })
}

export function useAverageSpeed() {
  return useQuery({
    queryKey: ['analytics', 'average-speed'],
    queryFn: api.averageSpeed,
    refetchInterval: 60_000,
  })
}

export function useHourlyEvents() {
  return useQuery({
    queryKey: ['analytics', 'hourly-events'],
    queryFn: api.hourlyEvents,
    refetchInterval: 60_000,
  })
}

export function useVehicleEvents(vehicleId: string) {
  const normalizedId = vehicleId.trim()

  return useQuery({
    queryKey: ['analytics', 'vehicle-events', normalizedId],
    queryFn: () => api.vehicleEvents(normalizedId, 100, 0),
    enabled: normalizedId.length > 0,
  })
}
