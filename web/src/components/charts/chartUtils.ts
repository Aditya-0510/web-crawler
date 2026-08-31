import type { MetricResult, MetricSeries } from '@/types/api';

/** Palette shared by every chart so a series keeps its colour across panels. */
export const CHART_COLORS = [
  '#2d6cdf',
  '#16a34a',
  '#d97706',
  '#dc2626',
  '#0891b2',
  '#7c3aed',
  '#db2777',
  '#65a30d',
];

export function colorAt(index: number): string {
  return CHART_COLORS[index % CHART_COLORS.length] as string;
}

/** Colours that convey meaning rather than just separating series. */
export const SEMANTIC_COLORS: Record<string, string> = {
  '2xx': '#16a34a',
  '3xx': '#0891b2',
  '4xx': '#d97706',
  '5xx': '#dc2626',
  unknown: '#6b7280',
};

export interface TimeRow {
  t: number;
  [series: string]: number;
}

/**
 * Recharts wants one object per timestamp with a key per series, while
 * Prometheus returns one array of points per series. This pivots between them.
 */
export function toTimeRows(result: MetricResult | undefined): {
  rows: TimeRow[];
  seriesNames: string[];
} {
  const series = result?.series ?? [];
  if (series.length === 0) return { rows: [], seriesNames: [] };

  const byTimestamp = new Map<number, TimeRow>();
  const seriesNames: string[] = [];

  for (const item of series) {
    const name = uniqueName(item, seriesNames);
    seriesNames.push(name);

    for (const point of item.points ?? []) {
      const row = byTimestamp.get(point.t) ?? ({ t: point.t } as TimeRow);
      row[name] = Number.isFinite(point.v) ? point.v : 0;
      byTimestamp.set(point.t, row);
    }
  }

  const rows = [...byTimestamp.values()].sort((a, b) => a.t - b.t);
  // Recharts renders gaps as breaks; zero-filling keeps the lines continuous.
  for (const row of rows) {
    for (const name of seriesNames) {
      if (row[name] === undefined) row[name] = 0;
    }
  }

  return { rows, seriesNames };
}

function uniqueName(series: MetricSeries, taken: string[]): string {
  const base = series.name || 'value';
  if (!taken.includes(base)) return base;
  let suffix = 2;
  while (taken.includes(`${base} ${suffix}`)) suffix += 1;
  return `${base} ${suffix}`;
}

export function sumInstant(result: MetricResult | undefined): number {
  return (result?.series ?? []).reduce(
    (total, item) => total + (Number.isFinite(item.value) ? item.value : 0),
    0,
  );
}

export function firstInstant(result: MetricResult | undefined): number | null {
  const first = result?.series?.[0];
  if (!first || !Number.isFinite(first.value)) return null;
  return first.value;
}
