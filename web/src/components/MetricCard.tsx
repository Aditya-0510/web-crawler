import type { ReactNode } from 'react';

import { cn } from '@/utils/cn';

interface MetricCardProps {
  label: string;
  value: ReactNode;
  /** Small text under the value, e.g. a breakdown or a rate. */
  hint?: ReactNode;
  icon?: ReactNode;
  tone?: 'default' | 'ok' | 'warn' | 'danger' | 'brand';
  loading?: boolean;
  className?: string;
}

const TONE_VALUE: Record<NonNullable<MetricCardProps['tone']>, string> = {
  default: 'text-ink',
  ok: 'text-green-600',
  warn: 'text-amber-600',
  danger: 'text-red-600',
  brand: 'text-brand',
};

export function MetricCard({
  label,
  value,
  hint,
  icon,
  tone = 'default',
  loading = false,
  className,
}: MetricCardProps) {
  return (
    <div className={cn('card p-4', className)}>
      <div className="flex items-start justify-between gap-3">
        <p className="text-xs font-medium tracking-wide text-ink-muted uppercase">{label}</p>
        {icon && <span className="text-ink-muted">{icon}</span>}
      </div>

      {loading ? (
        <div className="mt-3 h-8 w-24 animate-pulse rounded bg-surface-sunken" />
      ) : (
        <p className={cn('mt-2 text-2xl font-semibold tabular-nums', TONE_VALUE[tone])}>{value}</p>
      )}

      {hint && !loading && <p className="mt-1 text-xs text-ink-muted">{hint}</p>}
    </div>
  );
}
