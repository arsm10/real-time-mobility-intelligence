import { useAverageSpeed } from '../../hooks/useDashboardData'
import {
  CartesianGrid,
  Bar,
  BarChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from 'recharts'

export function AverageSpeedChart() {
  const { data, isLoading, isError, refetch, isFetching } = useAverageSpeed()

  return (
    <section className="rounded-xl border border-slate-800 bg-[#111a2a] p-5">
      <div className="mb-6 flex items-start justify-between">
        <div>
          <h2 className="text-sm font-semibold text-white">
            Average Route Speed
          </h2>
          <p className="mt-1 text-xs text-slate-500">
            Average vehicle speed by route
          </p>
        </div>

        <span className="rounded-md border border-slate-700 px-2.5 py-1 text-[10px] text-slate-400">
          km/h
        </span>
      </div>

      {isLoading ? (
        <div className="flex h-64 items-center justify-center text-sm text-slate-500">
          Loading route analytics...
        </div>
      ) : isError ? (
        <div className="flex h-64 flex-col items-center justify-center gap-3">
          <p className="text-sm text-red-400">
            Unable to load route speed data
          </p>
          <button
            type="button"
            onClick={() => refetch()}
            className="rounded-lg border border-slate-700 px-3 py-2 text-xs text-slate-300 hover:bg-slate-800"
          >
            Retry
          </button>
        </div>
      ) : !data?.length ? (
        <div className="flex h-64 items-center justify-center text-sm text-slate-500">
          No route analytics available
        </div>
      ) : (
        <div className="h-64 w-full">
          <ResponsiveContainer width="100%" height="100%">
            <BarChart
              data={data}
              margin={{ top: 8, right: 8, left: -20, bottom: 0 }}
            >
              <CartesianGrid
                stroke="#263449"
                strokeDasharray="3 3"
                vertical={false}
              />
              <XAxis
                dataKey="route_id"
                angle={-20}
                textAnchor="end"
                height={65}
                interval={0}
                tick={{ fill: '#94a3b8', fontSize: 10 }}
                axisLine={false}
                tickLine={false}
              />
              <YAxis
                tick={{ fill: '#64748b', fontSize: 11 }}
                axisLine={false}
                tickLine={false}
                unit=" km/h"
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
                  `${Number(value).toFixed(1)} km/h`,
                  'Average speed',
                ]}
              />
              <Bar
                dataKey="average_speed_kmh"
                fill="#22d3ee"
                radius={[5, 5, 0, 0]}
                maxBarSize={48}
              />
            </BarChart>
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
