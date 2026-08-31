import { useMemo, useState } from 'react';
import { Link, useSearchParams } from 'react-router-dom';

import { DataTable, type Column } from '@/components/DataTable';
import { PageHeader } from '@/components/PageHeader';
import { Pagination } from '@/components/Pagination';
import { SectionCard } from '@/components/SectionCard';
import { StatusBadge } from '@/components/StatusBadge';
import { JOB_STATES, JOB_STATE_LABEL, JOB_STATE_TONE } from '@/components/statusMaps';
import { useDebouncedValue } from '@/hooks/useDebouncedValue';
import { useJobs } from '@/hooks/useJobs';
import type { Job, JobState } from '@/types/api';
import { cn } from '@/utils/cn';
import { formatDateTime, formatNumber, formatRelative, shortId, truncateMiddle } from '@/utils/format';

const PAGE_SIZE = 25;

export function JobsPage() {
  const [searchParams, setSearchParams] = useSearchParams();
  const crawlId = searchParams.get('crawl_id') ?? undefined;

  const [selectedStates, setSelectedStates] = useState<JobState[]>([]);
  const [search, setSearch] = useState('');
  const [page, setPage] = useState(1);

  const debouncedSearch = useDebouncedValue(search);

  const query = useMemo(
    () => ({
      crawlId,
      state: selectedStates.length > 0 ? selectedStates : undefined,
      q: debouncedSearch || undefined,
      limit: PAGE_SIZE,
      offset: (page - 1) * PAGE_SIZE,
    }),
    [crawlId, selectedStates, debouncedSearch, page],
  );

  const { data, isLoading, error, refetch } = useJobs(query);
  const counts = data?.counts;

  function toggleState(state: JobState) {
    setPage(1);
    setSelectedStates((current) =>
      current.includes(state) ? current.filter((item) => item !== state) : [...current, state],
    );
  }

  return (
    <>
      <PageHeader
        title="Jobs"
        description={
          crawlId ? (
            <span>
              Filtered to crawl <span className="font-mono text-xs">{shortId(crawlId, 12)}</span>
            </span>
          ) : (
            'Every URL the crawler has seen, with its current processing state.'
          )
        }
        actions={
          crawlId && (
            <>
              <Link to={`/crawls/${crawlId}`} className="btn-secondary">
                Crawl details
              </Link>
              <button
                type="button"
                className="btn-secondary"
                onClick={() => {
                  searchParams.delete('crawl_id');
                  setSearchParams(searchParams);
                  setPage(1);
                }}
              >
                Clear crawl filter
              </button>
            </>
          )
        }
      />

      <div className="grid grid-cols-2 gap-2 sm:grid-cols-4 lg:grid-cols-7">
        {JOB_STATES.map((state) => {
          const selected = selectedStates.includes(state);
          return (
            <button
              key={state}
              type="button"
              onClick={() => toggleState(state)}
              aria-pressed={selected}
              className={cn(
                'card px-3 py-2.5 text-left transition-colors',
                selected ? 'border-brand ring-1 ring-brand' : 'hover:bg-surface-muted',
              )}
            >
              <p className="text-xs font-medium text-ink-muted">{JOB_STATE_LABEL[state]}</p>
              <p className="mt-1 text-lg font-semibold tabular-nums text-ink">
                {formatNumber(counts?.[state])}
              </p>
            </button>
          );
        })}
      </div>

      <SectionCard
        title="Job queue"
        description={
          selectedStates.length > 0
            ? `Filtered by ${selectedStates.map((state) => JOB_STATE_LABEL[state]).join(', ')}`
            : 'All states'
        }
        className="mt-3"
        flush
        actions={
          <input
            type="search"
            className="input w-56"
            placeholder="Filter by URL…"
            value={search}
            onChange={(event) => {
              setSearch(event.target.value);
              setPage(1);
            }}
            aria-label="Filter jobs by URL"
          />
        }
      >
        <DataTable<Job>
          columns={columns}
          rows={data?.jobs}
          rowKey={(job) => job.id}
          isLoading={isLoading}
          error={error}
          onRetry={() => void refetch()}
          emptyTitle="No jobs match these filters"
          emptyDescription="Clear a filter, or submit a crawl to generate work."
        />
        <Pagination
          page={page}
          pageSize={PAGE_SIZE}
          total={data?.total ?? 0}
          onPageChange={setPage}
          itemLabel="jobs"
        />
      </SectionCard>
    </>
  );
}

const columns: Column<Job>[] = [
  {
    key: 'id',
    header: 'Job',
    render: (job) => <span className="font-mono text-xs tabular-nums text-ink-muted">#{job.id}</span>,
  },
  {
    key: 'url',
    header: 'URL',
    render: (job) => (
      <div>
        <p className="font-mono text-xs break-all text-ink">{truncateMiddle(job.url, 78)}</p>
        <p className="mt-0.5 text-xs text-ink-muted">
          {job.domain} · depth {job.depth}
        </p>
      </div>
    ),
  },
  {
    key: 'crawl',
    header: 'Crawl',
    render: (job) => (
      <Link to={`/crawls/${job.crawl_id}`} className="font-mono text-xs text-brand hover:underline">
        {shortId(job.crawl_id)}
      </Link>
    ),
  },
  {
    key: 'worker',
    header: 'Worker',
    render: (job) => (
      <span className="font-mono text-xs text-ink-muted">{job.worker_id || '—'}</span>
    ),
  },
  {
    key: 'state',
    header: 'Status',
    render: (job) => (
      <StatusBadge tone={JOB_STATE_TONE[job.state]} dot pulse={job.state === 'processing'}>
        {JOB_STATE_LABEL[job.state]}
      </StatusBadge>
    ),
  },
  {
    key: 'attempts',
    header: 'Attempts',
    className: 'tabular-nums',
    render: (job) => (
      <span className={job.attempts > 1 ? 'text-amber-600' : undefined}>{job.attempts}</span>
    ),
  },
  {
    key: 'http',
    header: 'HTTP',
    className: 'tabular-nums',
    render: (job) => (job.http_status > 0 ? job.http_status : '—'),
  },
  {
    key: 'timestamps',
    header: 'Timestamps',
    render: (job) => (
      <div className="text-xs text-ink-muted">
        <p title={formatDateTime(job.discovered_at)}>found {formatRelative(job.discovered_at)}</p>
        <p title={formatDateTime(job.updated_at)}>updated {formatRelative(job.updated_at)}</p>
      </div>
    ),
  },
  {
    key: 'error',
    header: 'Error',
    render: (job) =>
      job.error ? (
        <span className="text-xs break-words text-red-600" title={job.error}>
          {truncateMiddle(job.error, 90)}
        </span>
      ) : (
        <span className="text-xs text-ink-muted">—</span>
      ),
  },
];
