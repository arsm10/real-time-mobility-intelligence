import { Activity, Database, RefreshCw } from 'lucide-react'
import {
  useApiHealth,
  useApiReadiness,
} from '../../hooks/useDashboardData'

interface StatusCardProps {
  title: string
  description: string
  status: 'online' | 'offline' | 'checking'
  icon: typeof Activity
}

function StatusCard({
  title,
  description,
  status,
  icon: Icon,
}: StatusCardProps) {
  const statusStyles = {
    online: {
      label: 'Operational',
      indicator: 'bg-emerald-400',
      text: 'text-emerald-400',
    },
    offline: {
      label: 'Unavailable',
      indicator: 'bg-red-400',
      text: 'text-red-400',
    },
    checking: {
      label: 'Checking',
      indicator: 'bg-amber-400',
      text: 'text-amber-400',
    },
  }

  const current = statusStyles[status]

  return (
    <div className="rounded-xl border border-slate-800 bg-[#111a2a] p-5">
      <div className="flex items-start justify-between">
        <div className="flex h-10 w-10 items-center justify-center rounded-lg bg-slate-800 text-cyan-400">
          <Icon size={20} />
        </div>

        <span className={`flex items-center gap-2 text-xs font-medium ${current.text}`}>
          <span className={`h-2 w-2 rounded-full ${current.indicator}`} />
          {current.label}
        </span>
      </div>

      <h3 className="mt-5 text-sm font-medium text-slate-200">{title}</h3>
      <p className="mt-1 text-xs text-slate-500">{description}</p>
    </div>
  )
}

export function SystemStatus() {
  const health = useApiHealth()
  const readiness = useApiReadiness()

  const healthStatus = health.isLoading
    ? 'checking'
    : health.isSuccess && health.data.status === 'healthy'
      ? 'online'
      : 'offline'

  const readinessStatus = readiness.isLoading
    ? 'checking'
    : readiness.isSuccess && readiness.data.status === 'ready'
      ? 'online'
      : 'offline'

  return (
    <section>
      <div className="mb-4 flex items-center justify-between">
        <div>
          <h2 className="text-sm font-semibold text-white">System Status</h2>
          <p className="mt-1 text-xs text-slate-500">
            Live infrastructure health checks
          </p>
        </div>

        <RefreshCw
          size={15}
          className={`text-slate-500 ${
            health.isFetching || readiness.isFetching ? 'animate-spin' : ''
          }`}
        />
      </div>

      <div className="grid gap-4 sm:grid-cols-2">
        <StatusCard
          title="API Service"
          description="FastAPI application health"
          status={healthStatus}
          icon={Activity}
        />

        <StatusCard
          title="Analytics Database"
          description="ClickHouse readiness check"
          status={readinessStatus}
          icon={Database}
        />
      </div>
    </section>
  )
}
