
import {
  Activity,
  BarChart3,
  BusFront,
  Gauge,
  Map,
  Radio,
  Settings2,
} from 'lucide-react'

type Page =
  | 'overview'
  | 'live-map'
  | 'vehicles'
  | 'analytics'
  | 'events'
  | 'simulator'

interface SidebarProps {
  activePage: Page
  onNavigate: (page: Page) => void
  isOpen: boolean
}

const navigation = [
  { id: 'overview', label: 'Overview', icon: Gauge, available: true },
  { id: 'live-map', label: 'Live Map', icon: Map, available: false },
  { id: 'vehicles', label: 'Vehicles', icon: BusFront, available: false },
  { id: 'analytics', label: 'Analytics', icon: BarChart3, available: true },
  { id: 'events', label: 'Event Monitor', icon: Radio, available: false },
  { id: 'simulator', label: 'Simulator', icon: Settings2, available: false },
] as const

export function Sidebar({
  activePage,
  onNavigate,
  isOpen,
}: SidebarProps) {
  return (
    <aside
      className={`fixed inset-y-0 left-0 z-50 flex h-screen w-64 shrink-0 flex-col border-r border-slate-800 bg-[#0d1422] transition-transform duration-300 lg:sticky lg:top-0 lg:z-30 lg:translate-x-0 ${
        isOpen ? 'translate-x-0' : '-translate-x-full'
      }`}
    >
      <div className="flex h-20 shrink-0 items-center gap-3 border-b border-slate-800 px-6">
        <div className="flex h-10 w-10 items-center justify-center rounded-xl bg-cyan-400/10 text-cyan-400">
          <Activity size={23} />
        </div>
        <div>
          <p className="text-sm font-bold tracking-wide text-white">
            MOBILITY<span className="text-cyan-400"> INTEL</span>
          </p>
          <p className="text-[10px] tracking-[0.18em] text-slate-500">
            REAL-TIME PLATFORM
          </p>
        </div>
      </div>

      <div className="flex-1 overflow-y-auto px-4 pt-8">
        <p className="mb-3 px-3 text-[10px] font-semibold uppercase tracking-[0.18em] text-slate-500">
          Workspace
        </p>

        <nav className="space-y-1" aria-label="Main navigation">
          {navigation.map((item) => {
            const Icon = item.icon
            const active = activePage === item.id

            return (
              <button
                key={item.id}
                type="button"
                disabled={!item.available}
                onClick={() => onNavigate(item.id)}
                title={
                  !item.available
                    ? 'Coming in a future milestone'
                    : item.label
                }
                className={`flex w-full items-center gap-3 rounded-lg px-3 py-3 text-left text-sm transition-colors ${
                  active
                    ? 'bg-cyan-400/10 font-medium text-cyan-300'
                    : item.available
                      ? 'text-slate-400 hover:bg-slate-800/70 hover:text-white'
                      : 'cursor-not-allowed text-slate-600'
                }`}
              >
                <Icon size={18} strokeWidth={1.8} />
                <span className="flex-1">{item.label}</span>
                {!item.available && (
                  <span className="text-[9px] uppercase tracking-wider text-slate-600">
                    Soon
                  </span>
                )}
              </button>
            )
          })}
        </nav>
      </div>

      <div className="shrink-0 border-t border-slate-800 p-5">
        <div className="flex items-center gap-3">
          <div className="flex h-9 w-9 items-center justify-center rounded-lg bg-slate-800 text-xs font-semibold text-slate-300">
            RT
          </div>
          <div className="min-w-0 flex-1">
            <p className="text-xs font-medium text-slate-200">
              Mobility Platform
            </p>
            <p className="text-[10px] text-slate-500">
              Development environment
            </p>
          </div>
        </div>
      </div>
    </aside>
  )
}
