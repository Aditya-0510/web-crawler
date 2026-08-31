import { keepPreviousData, useQuery } from '@tanstack/react-query';

import { search } from '@/api';
import { queryKeys } from '@/api/queryKeys';
import type { SearchParams } from '@/types/api';

/**
 * Ranking, stemming and highlighting all happen in OpenSearch behind the API.
 * This hook only transports the query and renders what comes back.
 */
export function useSearch(params: SearchParams, enabled: boolean) {
  return useQuery({
    queryKey: queryKeys.search(params),
    queryFn: ({ signal }) => search(params, signal),
    enabled: enabled && params.q.trim().length > 0,
    placeholderData: keepPreviousData,
    staleTime: 30_000,
  });
}
