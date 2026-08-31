import { keepPreviousData, useQuery } from '@tanstack/react-query';

import { getJobs, type JobQuery } from '@/api';
import { queryKeys } from '@/api/queryKeys';
import { config } from '@/config';

export function useJobs(query: JobQuery) {
  return useQuery({
    queryKey: queryKeys.jobs(query),
    queryFn: ({ signal }) => getJobs(query, signal),
    refetchInterval: config.pollInterval.jobs,
    // Keeps the table on screen while a filter change is in flight.
    placeholderData: keepPreviousData,
  });
}
