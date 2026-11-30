import { useHourlyEvents } from '../../hooks/useDashboardData'
import {
  CartesianGrid,
  Line,
  LineChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from 'recharts'

export function HourlyEventsChart() {
  const { data, isLoading, isError, refetch, isFetching } =
    useHourlyEvents()

  const chartData = data?.map((item) => ({
    ...item,
    hour: new Date(item.event_hour).toLocaleString([], {
      month: 'short',
      day: '2-digit',
      hour: '2-digit',
      minute: '2-digit',
    }),
  }))

  return (
    <section className="rounded-xl border border-slate-800 bg-[#111a2a] p-5">
      <div className="mb-6 flex items-start justify-between">
        <div>
          <h2 className="text-sm font-semibold text-white">
            Hourly Event Volume
          </h2>
          <p className="mt-1 text-xs text-slate-500">
            Vehicle events recorded over time
          </p>
        </div>

        <span className="rounded-md border border-slate-700 px-2.5 py-1 text-[10px] text-slate-400">
          Events
        </span>
      </div>

      {isLoading ? (
        <div className="flex h-64 items-center justify-center text-sm text-slate-500">
          Loading event analytics...
        </div>
      ) : isError ? (
        <div className="flex h-64 flex-col items-center justify-center gap-3">
          <p className="text-sm text-red-400">
            Unable to load hourly events
          </p>
          <button
            type="button"
            onClick={() => refetch()}
            className="rounded-lg border border-slate-700 px-3 py-2 text-xs text-slate-300 hover:bg-slate-800"
          >
            Retry
          </button>
        </div>
      ) : !chartData?.length ? (
        <div className="flex h-64 items-center justify-center text-sm text-slate-500">
          No event analytics available
        </div>
      ) : (
        <div className="h-64 w-full">
          <ResponsiveContainer width="100%" height="100%">
            <LineChart
              data={chartData}
              margin={{ top: 8, right: 8, left: -20, bottom: 0 }}
            >
              <CartesianGrid
                stroke="#263449"
                strokeDasharray="3 3"
                vertical={false}
              />
              <XAxis
                dataKey="hour"
                tick={{ fill: '#94a3b8', fontSize: 10 }}
                axisLine={false}
                tickLine={false}
                minTickGap={35}
              />
              <YAxis
                allowDecimals={false}
                tick={{ fill: '#64748b', fontSize: 11 }}
                axisLine={false}
                tickLine={false}
              />
              <Tooltip
                contentStyle={{
                  backgroundColor: '#0d1422',
                  border: '1px solid #334155',
                  borderRadius: '8px',
                  color: '#e2e8f0',
                  fontSize: '12px',
                }}
                formatter={(value) => [
                  Number(value).toLocaleString(),
                  'Events',
                ]}
              />
              <Line
                type="monotone"
                dataKey="event_count"
                stroke="#818cf8"
                strokeWidth={2.5}
                dot={false}
                activeDot={{ r: 5, fill: '#818cf8' }}
              />
            </LineChart>
          </ResponsiveContainer>
        </div>
      )}

      {isFetching && !isLoading && (
        <p className="mt-2 text-right text-[10px] text-slate-500">
          Updating...
        </p>
      )}
    </section>
  )
}
