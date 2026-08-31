import { useQuery } from '@tanstack/react-query';

import { getWorkers } from '@/api';
import { queryKeys } from '@/api/queryKeys';
import { config } from '@/config';

export function useWorkers() {
  return useQuery({
    queryKey: queryKeys.workers(),
    queryFn: ({ signal }) => getWorkers(signal),
    refetchInterval: config.pollInterval.workers,
  });
}
