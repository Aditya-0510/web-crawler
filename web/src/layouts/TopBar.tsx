import { useIsFetching } from '@tanstack/react-query';

import { StatusBadge } from '@/components/StatusBadge';
import { RefreshIcon } from '@/components/icons';
import { useHealth, useStats } from '@/hooks/useMetrics';
import { formatNumber } from '@/utils/format';

interface TopBarProps {
  onToggleSidebar: () => void;
}

export function TopBar({ onToggleSidebar }: TopBarProps) {
  const health = useHealth();
  const stats = useStats();
  const isFetching = useIsFetching() > 0;

  const degraded = health.isError || health.data?.status !== 'ok';
  const failedChecks = Object.entries(health.data?.checks ?? {})
    .filter(([, value]) => value !== 'ok')
    .map(([key]) => key);

  return (
    <header className="sticky top-0 z-20 flex h-14 items-center gap-3 border-b border-line bg-surface px-4">
      <button
        type="button"
        className="btn-ghost -ml-2 lg:hidden"
        onClick={onToggleSidebar}
        aria-label="Toggle navigation"
      >
        <svg viewBox="0 0 24 24" className="size-5" fill="none" stroke="currentColor" strokeWidth={1.8}>
          <path d="M4 7h16M4 12h16M4 17h16" strokeLinecap="round" />
        </svg>
      </button>

      <div className="flex flex-1 flex-wrap items-center gap-x-5 gap-y-1 text-xs text-ink-muted">
        <span className="hidden sm:inline">
          Workers{' '}
          <span className="font-semibold tabular-nums text-ink">
            {formatNumber(stats.data?.workers_alive)}
          </span>
          {stats.data ? ` / ${formatNumber(stats.data.workers_total)}` : ''}
        </span>
        <span className="hidden md:inline">
          Running crawls{' '}
          <span className="font-semibold tabular-nums text-ink">
            {formatNumber(stats.data?.running_crawls)}
          </span>
        </span>
        <span className="hidden md:inline">
          Indexed{' '}
          <span className="font-semibold tabular-nums text-ink">
            {formatNumber(stats.data?.pages_indexed)}
          </span>
        </span>
      </div>

      {isFetching && (
        <span className="flex items-center gap-1.5 text-xs text-ink-muted" aria-live="polite">
          <RefreshIcon className="size-3.5 animate-spin" />
          <span className="hidden sm:inline">Syncing</span>
        </span>
      )}

      {health.isLoading ? (
        <StatusBadge tone="idle" dot>
          Checking
        </StatusBadge>
      ) : degraded ? (
        <StatusBadge
          tone="danger"
          dot
          title={failedChecks.length ? `Unhealthy: ${failedChecks.join(', ')}` : 'API unreachable'}
        >
          Degraded
        </StatusBadge>
      ) : (
        <StatusBadge tone="ok" dot>
          Healthy
        </StatusBadge>
      )}
    </header>
  );
}
