import { useQuery } from '@tanstack/react-query';

import { getDomains, getHealth, getInstantMetric, getRangeMetric, getStats } from '@/api';
import { queryKeys } from '@/api/queryKeys';
import { config } from '@/config';
import type { MetricName } from '@/types/api';

export function useStats() {
  return useQuery({
    queryKey: queryKeys.stats(),
    queryFn: ({ signal }) => getStats(signal),
    refetchInterval: config.pollInterval.dashboard,
  });
}

export function useHealth() {
  return useQuery({
    queryKey: queryKeys.health(),
    queryFn: ({ signal }) => getHealth(signal),
    refetchInterval: 10_000,
    retry: 1,
  });
}

export function useDomains(limit = 10) {
  return useQuery({
    queryKey: queryKeys.domains(limit),
    queryFn: ({ signal }) => getDomains(limit, signal),
    refetchInterval: config.pollInterval.dashboard * 4,
  });
}

/**
 * Prometheus is an optional dependency of the UI: if it is unreachable the
 * charts show an error state while the rest of the dashboard keeps working.
 */
export function useInstantMetric(name: MetricName) {
  return useQuery({
    queryKey: queryKeys.instantMetric(name),
    queryFn: ({ signal }) => getInstantMetric(name, signal),
    refetchInterval: config.pollInterval.dashboard,
    retry: 1,
  });
}

export function useRangeMetric(name: MetricName, minutes = 30, step = 15) {
  return useQuery({
    queryKey: queryKeys.rangeMetric(name, minutes, step),
    queryFn: ({ signal }) => getRangeMetric(name, { minutes, step }, signal),
    refetchInterval: config.pollInterval.dashboard * 2,
    retry: 1,
  });
}
