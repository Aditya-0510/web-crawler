import { NavLink } from 'react-router-dom';

import {
  CrawlIcon,
  DashboardIcon,
  JobsIcon,
  PlusIcon,
  SearchIcon,
  WorkersIcon,
} from '@/components/icons';
import { APP_NAME } from '@/config';
import { cn } from '@/utils/cn';

const NAV_ITEMS = [
  { to: '/', label: 'Dashboard', icon: DashboardIcon, end: true },
  { to: '/crawls', label: 'Crawls', icon: CrawlIcon, end: false },
  { to: '/crawls/new', label: 'New crawl', icon: PlusIcon, end: true },
  { to: '/workers', label: 'Workers', icon: WorkersIcon, end: true },
  { to: '/jobs', label: 'Jobs', icon: JobsIcon, end: true },
  { to: '/search', label: 'Search', icon: SearchIcon, end: true },
] as const;

interface SidebarProps {
  open: boolean;
  onNavigate: () => void;
}

export function Sidebar({ open, onNavigate }: SidebarProps) {
  return (
    <>
      {open && (
        <button
          type="button"
          aria-label="Close navigation"
          className="fixed inset-0 z-30 bg-black/30 lg:hidden"
          onClick={onNavigate}
        />
      )}

      <aside
        className={cn(
          'fixed inset-y-0 left-0 z-40 flex w-60 shrink-0 flex-col border-r border-line bg-surface',
          'transition-transform duration-200 lg:static lg:translate-x-0',
          open ? 'translate-x-0' : '-translate-x-full',
        )}
      >
        <div className="flex h-14 items-center gap-2.5 border-b border-line px-4">
          <span className="flex size-8 items-center justify-center rounded-lg bg-brand text-sm font-bold text-white">
            DC
          </span>
          <span className="text-sm font-semibold text-ink">{APP_NAME}</span>
        </div>

        <nav className="flex-1 space-y-1 overflow-y-auto p-3">
          {NAV_ITEMS.map(({ to, label, icon: ItemIcon, end }) => (
            <NavLink
              key={to}
              to={to}
              end={end}
              onClick={onNavigate}
              className={({ isActive }) =>
                cn(
                  'flex items-center gap-3 rounded-lg px-3 py-2 text-sm font-medium transition-colors',
                  isActive
                    ? 'bg-brand-soft text-brand'
                    : 'text-ink-muted hover:bg-surface-muted hover:text-ink',
                )
              }
            >
              <ItemIcon className="size-4.5" />
              {label}
            </NavLink>
          ))}
        </nav>

        <div className="border-t border-line p-3">
          <a
            href="/openapi.yaml"
            target="_blank"
            rel="noreferrer"
            className="block rounded-lg px-3 py-2 text-xs text-ink-muted transition-colors hover:bg-surface-muted hover:text-ink"
          >
            API specification →
          </a>
        </div>
      </aside>
    </>
  );
}
