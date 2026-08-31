import type { JobQuery } from '@/api';
import type { MetricName, SearchParams } from '@/types/api';

/**
 * Centralised query keys so invalidation stays consistent and typo-free.
 */
export const queryKeys = {
  stats: () => ['stats'] as const,
  health: () => ['health'] as const,
  domains: (limit: number) => ['domains', limit] as const,

  crawls: (limit: number, offset: number) => ['crawls', limit, offset] as const,
  crawl: (id: string) => ['crawl', id] as const,
  crawlPages: (id: string, limit: number, offset: number) =>
    ['crawl', id, 'pages', limit, offset] as const,

  jobs: (query: JobQuery) => ['jobs', query] as const,
  workers: () => ['workers'] as const,

  search: (params: SearchParams) => ['search', params] as const,

  instantMetric: (name: MetricName) => ['metric', 'instant', name] as const,
  rangeMetric: (name: MetricName, minutes: number, step: number) =>
    ['metric', 'range', name, minutes, step] as const,
} as const;
