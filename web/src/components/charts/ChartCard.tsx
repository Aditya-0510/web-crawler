import type { ReactNode } from 'react';

import { EmptyState, ErrorState, LoadingState } from '@/components/States';
import { cn } from '@/utils/cn';

interface ChartCardProps {
  title: string;
  description?: string;
  actions?: ReactNode;
  isLoading?: boolean;
  error?: unknown;
  isEmpty?: boolean;
  emptyMessage?: string;
  height?: number;
  children: ReactNode;
  className?: string;
}

/**
 * Wraps a chart with the loading, error and empty states so every panel behaves
 * the same way when Prometheus has no data yet.
 */
export function ChartCard({
  title,
  description,
  actions,
  isLoading,
  error,
  isEmpty,
  emptyMessage = 'No samples yet. Start a crawl and the chart will fill in.',
  height = 240,
  children,
  className,
}: ChartCardProps) {
  return (
    <section className={cn('card overflow-hidden', className)}>
      <header className="flex flex-wrap items-start justify-between gap-3 border-b border-line px-4 py-3">
        <div>
          <h2 className="text-sm font-semibold text-ink">{title}</h2>
          {description && <p className="mt-0.5 text-xs text-ink-muted">{description}</p>}
        </div>
        {actions}
      </header>

      <div style={{ height }} className="w-full">
        {error ? (
          <ErrorState title="Metrics unavailable" error={error} className="h-full" />
        ) : isLoading ? (
          <LoadingState rows={4} />
        ) : isEmpty ? (
          <EmptyState title="No data" description={emptyMessage} className="h-full" />
        ) : (
          <div className="h-full p-2">{children}</div>
        )}
      </div>
    </section>
  );
}
