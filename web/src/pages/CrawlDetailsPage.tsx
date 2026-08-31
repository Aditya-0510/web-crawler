import { useState } from 'react';
import type { ReactNode } from 'react';
import { Link, useParams } from 'react-router-dom';

import { ApiRequestError } from '@/api';
import { ConfirmDialog } from '@/components/ConfirmDialog';
import { DataTable, type Column } from '@/components/DataTable';
import { MetricCard } from '@/components/MetricCard';
import { PageHeader } from '@/components/PageHeader';
import { ProgressBar } from '@/components/ProgressBar';
import { SectionCard } from '@/components/SectionCard';
import { ErrorState, LoadingState } from '@/components/States';
import { StatusBadge } from '@/components/StatusBadge';
import { ExternalIcon, StopIcon } from '@/components/icons';
import {
  CRAWL_STATUS_LABEL,
  CRAWL_STATUS_TONE,
  JOB_STATE_LABEL,
  JOB_STATE_TONE,
  isCrawlActive,
} from '@/components/statusMaps';
import { useCancelCrawl, useCrawl, useCrawlPages } from '@/hooks/useCrawls';
import { useJobs } from '@/hooks/useJobs';
import type { Job, Page } from '@/types/api';
import {
  formatDateTime,
  formatDuration,
  formatNumber,
  formatRelative,
  truncateMiddle,
} from '@/utils/format';
import { safeHref } from '@/utils/sanitize';

export function CrawlDetailsPage() {
  const { id } = useParams<{ id: string }>();
  const [confirmOpen, setConfirmOpen] = useState(false);

  const crawl = useCrawl(id);
  const cancel = useCancelCrawl(id);
  const pages = useCrawlPages(id, 25, 0);
  const failedJobs = useJobs({
    crawlId: id,
    state: ['failed', 'dead_letter', 'retrying'],
    limit: 25,
  });

  if (crawl.isLoading) {
    return (
      <SectionCard title="Loading crawl" flush>
        <LoadingState rows={6} />
      </SectionCard>
    );
  }

  if (crawl.isError || !crawl.data) {
    const notFound = crawl.error instanceof ApiRequestError && crawl.error.status === 404;
    return (
      <SectionCard title="Crawl" flush>
        <ErrorState
          title={notFound ? 'Crawl not found' : 'Could not load crawl'}
          error={crawl.error ?? new Error('Unknown crawl')}
          onRetry={notFound ? undefined : () => void crawl.refetch()}
        />
      </SectionCard>
    );
  }

  const data = crawl.data;
  const active = isCrawlActive(data.status);
  const counts = failedJobs.data?.counts;

  return (
    <>
      <PageHeader
        title="Crawl details"
        description={
          <span className="font-mono text-xs break-all">{data.id}</span>
        }
        actions={
          <>
            <Link to="/crawls" className="btn-secondary">
              All crawls
            </Link>
            <Link to={`/jobs?crawl_id=${encodeURIComponent(data.id)}`} className="btn-secondary">
              View jobs
            </Link>
            {active && (
              <button type="button" className="btn-danger" onClick={() => setConfirmOpen(true)}>
                <StopIcon className="size-4" />
                Cancel crawl
              </button>
            )}
          </>
        }
      />

      {cancel.isError && (
        <div className="mb-4 rounded-lg border border-red-200 bg-red-50 px-3 py-2.5 text-sm text-red-700">
          {cancel.error instanceof ApiRequestError ? cancel.error.message : 'Could not cancel the crawl'}
        </div>
      )}

      <div className="grid grid-cols-1 gap-3 lg:grid-cols-3">
        <SectionCard title="Overview" className="lg:col-span-2">
          <dl className="grid grid-cols-2 gap-x-6 gap-y-4 sm:grid-cols-3">
            <Field label="Status">
              <StatusBadge
                tone={CRAWL_STATUS_TONE[data.status]}
                dot
                pulse={data.status === 'running'}
              >
                {CRAWL_STATUS_LABEL[data.status]}
              </StatusBadge>
            </Field>
            <Field label="Started">{formatDateTime(data.started_at)}</Field>
            <Field label="Elapsed">
              {formatDuration(data.started_at ?? data.created_at, data.completed_at)}
            </Field>
            <Field label="Active workers">
              <span className="tabular-nums">{formatNumber(data.active_workers)}</span>
            </Field>
            <Field label="Depth limit">{data.max_depth}</Field>
            <Field label="Page budget">{formatNumber(data.max_pages)}</Field>
            <Field label="Created">{formatDateTime(data.created_at)}</Field>
            <Field label="Completed">{formatDateTime(data.completed_at)}</Field>
            <Field label="Allowed domains">
              {data.allowed_domains?.length ? data.allowed_domains.join(', ') : 'Any'}
            </Field>
          </dl>

          <div className="mt-5">
            <p className="label">Seed URLs</p>
            <ul className="space-y-1">
              {data.seed_urls.map((seed) => (
                <li key={seed} className="font-mono text-xs break-all text-ink-muted">
                  {seed}
                </li>
              ))}
            </ul>
          </div>

          {data.error && (
            <div className="mt-5 rounded-lg border border-amber-200 bg-amber-50 px-3 py-2 text-sm text-amber-800">
              {data.error}
            </div>
          )}
        </SectionCard>

        <SectionCard title="Progress">
          <ProgressBar
            total={Math.max(data.pages_discovered, 1)}
            segments={[
              { value: data.pages_crawled, className: 'bg-green-500', label: 'crawled' },
              { value: data.pages_failed, className: 'bg-red-500', label: 'failed' },
              { value: data.pages_skipped, className: 'bg-gray-400', label: 'skipped' },
              { value: data.pages_crawling, className: 'bg-brand', label: 'in flight' },
            ]}
            label={`${formatNumber(data.pages_crawled)} of ${formatNumber(data.pages_discovered)} discovered`}
          />

          <dl className="mt-5 space-y-2.5 text-sm">
            <Row label="Discovered" value={formatNumber(data.pages_discovered)} />
            <Row label="Crawled" value={formatNumber(data.pages_crawled)} tone="text-green-600" />
            <Row label="Indexed" value={formatNumber(data.pages_indexed)} tone="text-green-600" />
            <Row label="In flight" value={formatNumber(data.pages_crawling)} />
            <Row label="Pending" value={formatNumber(data.pages_pending)} />
            <Row label="Failed" value={formatNumber(data.pages_failed)} tone="text-red-600" />
            <Row label="Dead-lettered" value={formatNumber(data.pages_dead_letter)} tone="text-red-600" />
            <Row label="Skipped" value={formatNumber(data.pages_skipped)} />
          </dl>
        </SectionCard>
      </div>

      <div className="mt-3 grid grid-cols-2 gap-3 lg:grid-cols-4">
        <MetricCard label="Retrying" value={formatNumber(counts?.retrying)} loading={failedJobs.isLoading} tone={counts?.retrying ? 'warn' : 'default'} />
        <MetricCard label="Failed" value={formatNumber(counts?.failed)} loading={failedJobs.isLoading} tone={counts?.failed ? 'danger' : 'default'} />
        <MetricCard label="Dead letter" value={formatNumber(counts?.dead_letter)} loading={failedJobs.isLoading} tone={counts?.dead_letter ? 'danger' : 'default'} />
        <MetricCard label="Processing" value={formatNumber(counts?.processing)} loading={failedJobs.isLoading} tone="brand" />
      </div>

      <SectionCard
        title="Failed and retrying URLs"
        description="Attempt counts and the last error reported by a worker"
        className="mt-3"
        flush
      >
        <DataTable<Job>
          columns={failedJobColumns}
          rows={failedJobs.data?.jobs}
          rowKey={(job) => job.id}
          isLoading={failedJobs.isLoading}
          error={failedJobs.error}
          onRetry={() => void failedJobs.refetch()}
          emptyTitle="No failures"
          emptyDescription="Every URL in this crawl has been processed without exhausting its retries."
        />
      </SectionCard>

      <SectionCard
        title="Crawled pages"
        description="Content extracted and handed to the indexer"
        className="mt-3"
        flush
        actions={
          <Link
            to={`/search?crawl_id=${encodeURIComponent(data.id)}`}
            className="text-xs font-medium text-brand hover:underline"
          >
            Search this crawl
          </Link>
        }
      >
        <DataTable<Page>
          columns={pageColumns}
          rows={pages.data?.pages}
          rowKey={(page) => page.id}
          isLoading={pages.isLoading}
          error={pages.error}
          onRetry={() => void pages.refetch()}
          emptyTitle="No pages yet"
          emptyDescription="Pages appear here as workers finish fetching and extracting them."
        />
      </SectionCard>

      <ConfirmDialog
        open={confirmOpen}
        title="Cancel this crawl?"
        description={
          <>
            Workers stop picking up URLs for this crawl immediately. Pages already crawled and
            indexed are kept. This cannot be undone.
          </>
        }
        confirmLabel="Cancel crawl"
        cancelLabel="Keep running"
        destructive
        busy={cancel.isPending}
        onCancel={() => setConfirmOpen(false)}
        onConfirm={() => {
          cancel.mutate(undefined, { onSettled: () => setConfirmOpen(false) });
        }}
      />
    </>
  );
}

function Field({ label, children }: { label: string; children: ReactNode }) {
  return (
    <div>
      <dt className="text-xs font-medium tracking-wide text-ink-muted uppercase">{label}</dt>
      <dd className="mt-1 text-sm text-ink">{children}</dd>
    </div>
  );
}

function Row({ label, value, tone }: { label: string; value: string; tone?: string }) {
  return (
    <div className="flex items-center justify-between gap-4">
      <dt className="text-ink-muted">{label}</dt>
      <dd className={`font-medium tabular-nums ${tone ?? 'text-ink'}`}>{value}</dd>
    </div>
  );
}

const failedJobColumns: Column<Job>[] = [
  {
    key: 'url',
    header: 'URL',
    render: (job) => (
      <span className="font-mono text-xs break-all">{truncateMiddle(job.url, 80)}</span>
    ),
  },
  {
    key: 'state',
    header: 'State',
    render: (job) => (
      <StatusBadge tone={JOB_STATE_TONE[job.state]}>{JOB_STATE_LABEL[job.state]}</StatusBadge>
    ),
  },
  {
    key: 'attempts',
    header: 'Attempts',
    className: 'tabular-nums',
    render: (job) => job.attempts,
  },
  {
    key: 'http',
    header: 'HTTP',
    className: 'tabular-nums',
    render: (job) => (job.http_status > 0 ? job.http_status : '—'),
  },
  {
    key: 'worker',
    header: 'Worker',
    render: (job) => <span className="font-mono text-xs text-ink-muted">{job.worker_id || '—'}</span>,
  },
  {
    key: 'error',
    header: 'Last error',
    render: (job) => (
      <span className="text-xs break-words text-ink-muted">{job.error || '—'}</span>
    ),
  },
  {
    key: 'updated',
    header: 'Updated',
    render: (job) => <span className="text-xs text-ink-muted">{formatRelative(job.updated_at)}</span>,
  },
];

const pageColumns: Column<Page>[] = [
  {
    key: 'title',
    header: 'Page',
    render: (page) => {
      const href = safeHref(page.url);
      return (
        <div>
          <p className="text-sm font-medium text-ink">{page.title || '(untitled)'}</p>
          {href ? (
            <a
              href={href}
              target="_blank"
              rel="noopener noreferrer nofollow"
              className="mt-0.5 inline-flex items-center gap-1 font-mono text-xs text-brand hover:underline"
            >
              {truncateMiddle(page.url, 64)}
              <ExternalIcon className="size-3" />
            </a>
          ) : (
            <span className="font-mono text-xs text-ink-muted">{page.url}</span>
          )}
        </div>
      );
    },
  },
  {
    key: 'words',
    header: 'Words',
    className: 'tabular-nums',
    render: (page) => formatNumber(page.word_count),
  },
  {
    key: 'status',
    header: 'HTTP',
    className: 'tabular-nums',
    render: (page) => page.http_status,
  },
  {
    key: 'indexed',
    header: 'Indexed',
    render: (page) =>
      page.indexed_at ? (
        <StatusBadge tone="ok" dot>
          Indexed
        </StatusBadge>
      ) : (
        <StatusBadge tone="idle" dot>
          Queued
        </StatusBadge>
      ),
  },
  {
    key: 'crawled',
    header: 'Crawled',
    render: (page) => <span className="text-xs text-ink-muted">{formatRelative(page.crawled_at)}</span>,
  },
];
