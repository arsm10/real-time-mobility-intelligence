import { Activity, Gauge } from 'lucide-react'
import { AverageSpeedChart } from './AverageSpeedChart'
import { HourlyEventsChart } from './HourlyEventsChart'
import { useAverageSpeed, useHourlyEvents } from '../../hooks/useDashboardData'

export function AnalyticsOverview() {
  const speed = useAverageSpeed()
  const events = useHourlyEvents()

  const routeCount = speed.data?.length ?? 0
  const totalEvents =
    events.data?.reduce((total, item) => total + item.event_count, 0) ?? 0

  const averageSpeed =
    routeCount > 0
      ? speed.data!.reduce((total, item) => total + item.average_speed_kmh, 0) /
        routeCount
      : null

  return (
    <section className="space-y-4">
      <div>
        <h2 className="text-sm font-semibold text-white">
          Network Analytics
        </h2>
        <p className="mt-1 text-xs text-slate-500">
          Aggregated mobility performance from the analytics backend
        </p>
      </div>

      <div className="grid gap-4 sm:grid-cols-2 xl:grid-cols-3">
        <div className="rounded-xl border border-slate-800 bg-[#111a2a] p-5">
          <div className="flex items-center justify-between">
            <span className="text-xs text-slate-400">Routes reporting</span>
            <Activity size={18} className="text-cyan-400" />
          </div>
          <p className="mt-4 text-2xl font-semibold text-white">
            {speed.isLoading ? '—' : speed.isError ? 'Error' : routeCount}
          </p>
          <p className="mt-1 text-[11px] text-slate-500">
            Routes in average-speed response
          </p>
        </div>

        <div className="rounded-xl border border-slate-800 bg-[#111a2a] p-5">
          <div className="flex items-center justify-between">
            <span className="text-xs text-slate-400">Mean route speed</span>
            <Gauge size={18} className="text-indigo-400" />
          </div>
          <p className="mt-4 text-2xl font-semibold text-white">
            {speed.isLoading
              ? '—'
              : speed.isError
                ? 'Error'
                : averageSpeed === null
                  ? '—'
                  : `${averageSpeed.toFixed(1)} km/h`}
          </p>
          <p className="mt-1 text-[11px] text-slate-500">
            Arithmetic mean across returned routes
          </p>
        </div>

        <div className="rounded-xl border border-slate-800 bg-[#111a2a] p-5 sm:col-span-2 xl:col-span-1">
          <div className="flex items-center justify-between">
            <span className="text-xs text-slate-400">Events in response</span>
            <Activity size={18} className="text-violet-400" />
          </div>
          <p className="mt-4 text-2xl font-semibold text-white">
            {events.isLoading
              ? '—'
              : events.isError
                ? 'Error'
                : totalEvents.toLocaleString()}
          </p>
          <p className="mt-1 text-[11px] text-slate-500">
            Sum of returned hourly event counts
          </p>
        </div>
      </div>

      <div className="grid gap-4 xl:grid-cols-2">
        <AverageSpeedChart />
        <HourlyEventsChart />
      </div>
    </section>
  )
}
