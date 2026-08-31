import { cn } from '@/utils/cn';

interface Segment {
  value: number;
  className: string;
  label: string;
}

interface ProgressBarProps {
  /** Completed amount when used as a simple bar. */
  value?: number;
  total: number;
  /** Stacked segments, used to show crawled / failed / pending at once. */
  segments?: Segment[];
  label?: string;
  showPercent?: boolean;
  className?: string;
}

export function ProgressBar({
  value = 0,
  total,
  segments,
  label,
  showPercent = true,
  className,
}: ProgressBarProps) {
  const safeTotal = Math.max(total, 1);
  const parts = segments ?? [{ value, className: 'bg-brand', label: label ?? 'progress' }];
  const completed = segments ? segments.reduce((sum, s) => sum + s.value, 0) : value;
  const percent = Math.min(100, Math.round((completed / safeTotal) * 100));

  return (
    <div className={className}>
      {(label || showPercent) && (
        <div className="mb-1.5 flex items-baseline justify-between gap-2">
          {label && <span className="text-xs font-medium text-ink-muted">{label}</span>}
          {showPercent && <span className="text-xs tabular-nums text-ink-muted">{percent}%</span>}
        </div>
      )}

      <div
        className="flex h-2 w-full overflow-hidden rounded-full bg-surface-sunken"
        role="progressbar"
        aria-valuenow={percent}
        aria-valuemin={0}
        aria-valuemax={100}
        aria-label={label ?? 'progress'}
      >
        {parts.map((segment) => {
          const width = Math.min(100, (segment.value / safeTotal) * 100);
          if (width <= 0) return null;
          return (
            <div
              key={segment.label}
              title={`${segment.label}: ${segment.value}`}
              className={cn('h-full transition-[width] duration-500', segment.className)}
              style={{ width: `${width}%` }}
            />
          );
        })}
      </div>
    </div>
  );
}
