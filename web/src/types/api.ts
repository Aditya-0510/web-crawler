/**
 * TypeScript mirrors of the Go API response models.
 * Source of truth: internal/api/assets/openapi.yaml and internal/models.
 */

export type CrawlStatus = 'queued' | 'running' | 'completed' | 'failed' | 'cancelled';

export type WorkerStatus = 'alive' | 'stale' | 'stopped';

export type JobState =
  | 'pending'
  | 'retrying'
  | 'processing'
  | 'completed'
  | 'failed'
  | 'dead_letter'
  | 'skipped';

export interface ApiError {
  error: string;
  details?: string;
}

export interface Crawl {
  id: string;
  status: CrawlStatus;
  seed_urls: string[];
  allowed_domains?: string[];
  max_depth: number;
  max_pages: number;
  pages_discovered: number;
  pages_crawled: number;
  pages_failed: number;
  pages_indexed: number;
  error?: string;
  created_at: string;
  started_at?: string | null;
  completed_at?: string | null;
  updated_at: string;
}

export interface CrawlDetail extends Crawl {
  pages_pending: number;
  pages_crawling: number;
  pages_skipped: number;
  pages_dead_letter: number;
  active_workers: number;
}

export interface CrawlListResponse {
  crawls: Crawl[];
  limit: number;
  offset: number;
}

export interface CreateCrawlRequest {
  seed_urls: string[];
  max_depth?: number;
  max_pages?: number;
  allowed_domains?: string[];
}

export interface CreateCrawlResponse {
  crawl_id: string;
  status: CrawlStatus;
  seed_urls: string[];
  max_depth: number;
  max_pages: number;
}

export interface CancelCrawlResponse {
  crawl_id: string;
  status: string;
}

export interface Page {
  id: number;
  url_id: number;
  crawl_id: string;
  url: string;
  domain: string;
  title: string;
  description: string;
  headings: string[] | null;
  word_count: number;
  http_status: number;
  content_type: string;
  content_hash: string;
  crawled_at: string;
  indexed_at?: string | null;
}

export interface PageListResponse {
  crawl_id: string;
  pages: Page[];
  limit: number;
  offset: number;
}

export interface Job {
  id: number;
  crawl_id: string;
  url: string;
  domain: string;
  parent_url?: string;
  state: JobState;
  url_status: string;
  depth: number;
  attempts: number;
  http_status: number;
  content_type?: string;
  worker_id?: string;
  error?: string;
  discovered_at: string;
  updated_at: string;
  crawled_at?: string | null;
}

export type JobCounts = Record<JobState, number>;

export interface JobListResponse {
  jobs: Job[];
  counts: JobCounts;
  total: number;
  limit: number;
  offset: number;
}

export interface Worker {
  worker_id: string;
  status: WorkerStatus;
  hostname: string;
  current_job?: string;
  processed_jobs: number;
  failed_jobs: number;
  started_at: string;
  last_heartbeat: string;
}

export interface WorkerListResponse {
  workers: Worker[];
  alive: number;
  total: number;
}

export interface SearchResult {
  url: string;
  title: string;
  domain: string;
  snippet: string;
  score: number;
  crawl_id?: string;
  crawled_at: string;
}

export interface SearchResponse {
  query: string;
  total: number;
  page: number;
  page_size: number;
  took_ms: number;
  results: SearchResult[] | null;
}

export interface SearchParams {
  q: string;
  page?: number;
  pageSize?: number;
  domain?: string;
  crawlId?: string;
}

export interface Stats {
  total_crawls: number;
  queued_crawls: number;
  running_crawls: number;
  completed_crawls: number;
  failed_crawls: number;
  cancelled_crawls: number;
  pages_discovered: number;
  pages_pending: number;
  pages_crawling: number;
  pages_crawled: number;
  pages_failed: number;
  pages_skipped: number;
  pages_dead_letter: number;
  pages_indexed: number;
  workers_total: number;
  workers_alive: number;
  workers_stale: number;
  domains_crawled: number;
}

export interface DomainStat {
  domain: string;
  crawled: number;
  failed: number;
  total: number;
}

export interface DomainListResponse {
  domains: DomainStat[] | null;
}

export type MetricName =
  | 'crawl_throughput'
  | 'discovery_throughput'
  | 'index_throughput'
  | 'crawl_failures'
  | 'crawl_retries'
  | 'http_status_distribution'
  | 'consumer_lag'
  | 'consumer_lag_total'
  | 'search_latency'
  | 'search_latency_p95'
  | 'crawl_latency_p95'
  | 'indexing_latency_p95'
  | 'error_rate'
  | 'search_requests'
  | 'active_workers'
  | 'dedup_hits';

export type MetricUnit = 'rate' | 'count' | 'seconds' | 'ratio' | 'messages';

export interface MetricPoint {
  t: number;
  v: number;
}

export interface MetricSeries {
  name: string;
  labels?: Record<string, string>;
  value: number;
  points?: MetricPoint[];
}

export interface MetricResult {
  metric: string;
  unit: MetricUnit;
  series: MetricSeries[] | null;
}

export interface Health {
  status: 'ok' | 'degraded';
  service: string;
  checks: Record<string, string>;
  time: string;
}
