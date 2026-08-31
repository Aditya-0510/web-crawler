import type { ReactNode } from 'react';

import { cn } from '@/utils/cn';

export type StatusTone = 'ok' | 'warn' | 'danger' | 'info' | 'idle' | 'brand';

const TONE_CLASSES: Record<StatusTone, string> = {
  ok: 'bg-green-50 text-green-700 ring-green-600/20',
  warn: 'bg-amber-50 text-amber-700 ring-amber-600/20',
  danger: 'bg-red-50 text-red-700 ring-red-600/20',
  info: 'bg-cyan-50 text-cyan-700 ring-cyan-600/20',
  idle: 'bg-gray-100 text-gray-600 ring-gray-500/20',
  brand: 'bg-brand-soft text-brand ring-brand/20',
};

const DOT_CLASSES: Record<StatusTone, string> = {
  ok: 'bg-green-500',
  warn: 'bg-amber-500',
  danger: 'bg-red-500',
  info: 'bg-cyan-500',
  idle: 'bg-gray-400',
  brand: 'bg-brand',
};

interface StatusBadgeProps {
  tone: StatusTone;
  children: ReactNode;
  /** Shows a coloured dot, and pulses it for in-progress states. */
  dot?: boolean;
  pulse?: boolean;
  className?: string;
  title?: string;
}

export function StatusBadge({ tone, children, dot, pulse, className, title }: StatusBadgeProps) {
  return (
    <span
      title={title}
      className={cn(
        'inline-flex items-center gap-1.5 rounded-full px-2.5 py-0.5 text-xs font-medium ring-1 ring-inset whitespace-nowrap',
        TONE_CLASSES[tone],
        className,
      )}
    >
      {dot && (
        <span
          aria-hidden
          className={cn('size-1.5 rounded-full', DOT_CLASSES[tone], pulse && 'animate-pulse')}
        />
      )}
      {children}
    </span>
  );
}
