import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';

import { cancelCrawl, createCrawl, getCrawl, getCrawlPages, listCrawls } from '@/api';
import { queryKeys } from '@/api/queryKeys';
import { config } from '@/config';
import type { CreateCrawlRequest } from '@/types/api';

export function useCrawls(limit = 20, offset = 0) {
  return useQuery({
    queryKey: queryKeys.crawls(limit, offset),
    queryFn: ({ signal }) => listCrawls({ limit, offset }, signal),
    refetchInterval: config.pollInterval.dashboard,
  });
}

export function useCrawl(id: string | undefined) {
  return useQuery({
    queryKey: queryKeys.crawl(id ?? ''),
    queryFn: ({ signal }) => getCrawl(id as string, signal),
    enabled: Boolean(id),
    // A running crawl changes constantly; a finished one never will, so stop
    // polling once it reaches a terminal state.
    refetchInterval: (query) => {
      const status = query.state.data?.status;
      if (status === 'queued' || status === 'running') return config.pollInterval.crawlDetails;
      return false;
    },
  });
}

export function useCrawlPages(id: string | undefined, limit = 50, offset = 0) {
  return useQuery({
    queryKey: queryKeys.crawlPages(id ?? '', limit, offset),
    queryFn: ({ signal }) => getCrawlPages(id as string, { limit, offset }, signal),
    enabled: Boolean(id),
    refetchInterval: config.pollInterval.crawlDetails * 2,
  });
}

export function useCreateCrawl() {
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: (body: CreateCrawlRequest) => createCrawl(body),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ['crawls'] });
      void queryClient.invalidateQueries({ queryKey: queryKeys.stats() });
    },
  });
}

export function useCancelCrawl(id: string | undefined) {
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: () => cancelCrawl(id as string),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: queryKeys.crawl(id ?? '') });
      void queryClient.invalidateQueries({ queryKey: ['crawls'] });
      void queryClient.invalidateQueries({ queryKey: ['jobs'] });
    },
  });
}
