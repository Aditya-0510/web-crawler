import type { CrawlStatus, JobState, WorkerStatus } from '@/types/api';
import type { StatusTone } from '@/components/StatusBadge';

export const CRAWL_STATUS_TONE: Record<CrawlStatus, StatusTone> = {
  queued: 'info',
  running: 'brand',
  completed: 'ok',
  failed: 'danger',
  cancelled: 'idle',
};

export const CRAWL_STATUS_LABEL: Record<CrawlStatus, string> = {
  queued: 'Queued',
  running: 'Running',
  completed: 'Completed',
  failed: 'Failed',
  cancelled: 'Cancelled',
};

export const WORKER_STATUS_TONE: Record<WorkerStatus, StatusTone> = {
  alive: 'ok',
  stale: 'warn',
  stopped: 'idle',
};

export const WORKER_STATUS_LABEL: Record<WorkerStatus, string> = {
  alive: 'Healthy',
  stale: 'Unavailable',
  stopped: 'Stopped',
};

export const JOB_STATE_TONE: Record<JobState, StatusTone> = {
  pending: 'info',
  retrying: 'warn',
  processing: 'brand',
  completed: 'ok',
  failed: 'danger',
  dead_letter: 'danger',
  skipped: 'idle',
};

export const JOB_STATE_LABEL: Record<JobState, string> = {
  pending: 'Pending',
  retrying: 'Retrying',
  processing: 'Processing',
  completed: 'Completed',
  failed: 'Failed',
  dead_letter: 'Dead letter',
  skipped: 'Skipped',
};

export const JOB_STATES: JobState[] = [
  'pending',
  'processing',
  'retrying',
  'completed',
  'failed',
  'dead_letter',
  'skipped',
];

export function isCrawlActive(status: CrawlStatus): boolean {
  return status === 'queued' || status === 'running';
}
