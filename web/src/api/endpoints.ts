/**
 * The single place where API endpoints are defined. Components never call
 * fetch() directly; they go through these functions via TanStack Query hooks.
 */
import { apiClient } from './client';
import type {
  CancelCrawlResponse,
  CrawlDetail,
  CrawlListResponse,
  CreateCrawlRequest,
  CreateCrawlResponse,
  DomainListResponse,
  Health,
  JobListResponse,
  JobState,
  MetricName,
  MetricResult,
  PageListResponse,
  SearchParams,
  SearchResponse,
  Stats,
  WorkerListResponse,
} from '@/types/api';

// ---------------------------------------------------------------- crawls ---

export function createCrawl(body: CreateCrawlRequest, signal?: AbortSignal) {
  return apiClient.post<CreateCrawlResponse>('/api/v1/crawls', body, signal);
}

export function listCrawls(params: { limit?: number; offset?: number } = {}, signal?: AbortSignal) {
  return apiClient.get<CrawlListResponse>('/api/v1/crawls', params, signal);
}

export function getCrawl(id: string, signal?: AbortSignal) {
  return apiClient.get<CrawlDetail>(`/api/v1/crawls/${encodeURIComponent(id)}`, undefined, signal);
}

export function getCrawlPages(
  id: string,
  params: { limit?: number; offset?: number } = {},
  signal?: AbortSignal,
) {
  return apiClient.get<PageListResponse>(
    `/api/v1/crawls/${encodeURIComponent(id)}/pages`,
    params,
    signal,
  );
}

export function cancelCrawl(id: string, signal?: AbortSignal) {
  return apiClient.post<CancelCrawlResponse>(
    `/api/v1/crawls/${encodeURIComponent(id)}/cancel`,
    undefined,
    signal,
  );
}

// ------------------------------------------------------------------ jobs ---

export interface JobQuery {
  state?: JobState[];
  crawlId?: string;
  domain?: string;
  q?: string;
  limit?: number;
  offset?: number;
}

export function getJobs(query: JobQuery = {}, signal?: AbortSignal) {
  return apiClient.get<JobListResponse>(
    '/api/v1/jobs',
    {
      state: query.state,
      crawl_id: query.crawlId,
      domain: query.domain,
      q: query.q,
      limit: query.limit,
      offset: query.offset,
    },
    signal,
  );
}

// --------------------------------------------------------------- workers ---

export function getWorkers(signal?: AbortSignal) {
  return apiClient.get<WorkerListResponse>('/api/v1/workers', undefined, signal);
}

// ---------------------------------------------------------------- search ---

export function search(params: SearchParams, signal?: AbortSignal) {
  return apiClient.get<SearchResponse>(
    '/api/v1/search',
    {
      q: params.q,
      page: params.page,
      page_size: params.pageSize,
      domain: params.domain,
      crawl_id: params.crawlId,
    },
    signal,
  );
}

// ------------------------------------------------------- stats & metrics ---

export function getStats(signal?: AbortSignal) {
  return apiClient.get<Stats>('/api/v1/stats', undefined, signal);
}

export function getDomains(limit = 10, signal?: AbortSignal) {
  return apiClient.get<DomainListResponse>('/api/v1/domains', { limit }, signal);
}

export function getInstantMetric(name: MetricName, signal?: AbortSignal) {
  return apiClient.get<MetricResult>('/api/v1/metrics/instant', { name }, signal);
}

export function getRangeMetric(
  name: MetricName,
  options: { minutes?: number; step?: number } = {},
  signal?: AbortSignal,
) {
  return apiClient.get<MetricResult>(
    '/api/v1/metrics/range',
    { name, minutes: options.minutes, step: options.step },
    signal,
  );
}

// A degraded stack answers 503 with a body describing which dependency is
// down; that is information to display, not an error to swallow.
export function getHealth(signal?: AbortSignal) {
  return apiClient.getTolerant<Health>('/api/v1/health', [503], signal);
}
