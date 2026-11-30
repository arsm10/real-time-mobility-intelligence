
import { lazy, Suspense, useState } from 'react'
import { Sidebar } from './components/layout/Sidebar'
import { Header } from './components/layout/Header'

const SystemStatus = lazy(() =>
  import('./components/dashboard/SystemStatus').then((module) => ({
    default: module.SystemStatus,
  })),
)

const AnalyticsOverview = lazy(() =>
  import('./components/dashboard/AnalyticsOverview').then((module) => ({
    default: module.AnalyticsOverview,
  })),
)

type Page =
  | 'overview'
  | 'live-map'
  | 'vehicles'
  | 'analytics'
  | 'events'
  | 'simulator'

function App() {
  const [activePage, setActivePage] = useState<Page>('overview')
  const [isSidebarOpen, setIsSidebarOpen] = useState(false)

  const pageDetails: Record<Page, { title: string; description: string }> = {
    overview: {
      title: 'Dashboard Overview',
      description: 'Real-time mobility infrastructure and network performance',
    },
    'live-map': {
      title: 'Live Map',
      description: 'Live vehicle positions and geographic exploration',
    },
    vehicles: {
      title: 'Vehicle Explorer',
      description: 'Vehicle-level event history and details',
    },
    analytics: {
      title: 'Network Analytics',
      description: 'Mobility performance and event trends',
    },
    events: {
      title: 'Event Monitor',
      description: 'Vehicle event processing and monitoring',
    },
    simulator: {
      title: 'Simulator',
      description: 'Interactive mobility event simulation',
    },
  }

  const currentPage = pageDetails[activePage]

  const handleNavigation = (page: Page) => {
    setActivePage(page)
    setIsSidebarOpen(false)
  }

  return (
    <div className="min-h-screen bg-[#090d16] text-slate-200">
      <div className="flex min-h-screen">
        {isSidebarOpen && (
          <button
            type="button"
            aria-label="Close navigation menu"
            onClick={() => setIsSidebarOpen(false)}
            className="fixed inset-0 z-40 bg-black/60 lg:hidden"
          />
        )}

        <Sidebar
          activePage={activePage}
          onNavigate={handleNavigation}
          isOpen={isSidebarOpen}
        />

        <div className="min-w-0 flex-1">
          <Header
            title={currentPage.title}
            description={currentPage.description}
            onMenuClick={() => setIsSidebarOpen(true)}
          />

          <main className="mx-auto max-w-[1600px] space-y-8 p-4 sm:p-6 lg:p-8">
            <Suspense
              fallback={
                <div className="flex min-h-64 items-center justify-center text-sm text-slate-400">
                  Loading dashboard...
                </div>
              }
            >
              {activePage === 'overview' && (
                <>
                  <SystemStatus />
                  <AnalyticsOverview />
                </>
              )}

              {activePage === 'analytics' && <AnalyticsOverview />}

              {!['overview', 'analytics'].includes(activePage) && (
                <section className="rounded-xl border border-slate-800 bg-[#111a2a] p-5 sm:p-8">
                  <h2 className="text-base font-semibold text-white">
                    Available in a future milestone
                  </h2>
                  <p className="mt-2 text-sm text-slate-400">
                    This section is part of the planned platform roadmap.
                  </p>
                </section>
              )}
            </Suspense>
          </main>
        </div>
      </div>
    </div>
  )
}

export default App
