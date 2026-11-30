
import { Menu } from 'lucide-react'

interface HeaderProps {
  title: string
  description: string
  onMenuClick: () => void
}

export function Header({
  title,
  description,
  onMenuClick,
}: HeaderProps) {
  return (
    <header className="flex min-h-20 items-center justify-between gap-3 border-b border-slate-800 bg-[#0d1422]/80 px-4 sm:px-6 lg:px-8">
      <div className="flex min-w-0 items-center gap-3">
        <button
          type="button"
          aria-label="Open navigation menu"
          title="Open navigation menu"
          onClick={onMenuClick}
          className="shrink-0 rounded-lg border border-slate-800 p-2 text-slate-400 transition-colors hover:bg-slate-800 hover:text-white lg:hidden"
        >
          <Menu size={20} />
        </button>

        <div className="min-w-0">
          <h1 className="text-lg font-semibold tracking-tight text-white sm:text-xl">
            {title}
          </h1>
          <p className="mt-1 max-w-xl text-xs text-slate-500">
            {description}
          </p>
        </div>
      </div>

      <div className="flex h-9 w-9 shrink-0 items-center justify-center rounded-full border border-cyan-400/20 bg-cyan-400/10 text-xs font-semibold text-cyan-300">
        MA
      </div>
    </header>
  )
}
