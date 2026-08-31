import { useState } from 'react';
import { Link } from 'react-router-dom';

import { DataTable, type Column } from '@/components/DataTable';
import { PageHeader } from '@/components/PageHeader';
import { Pagination } from '@/components/Pagination';
import { ProgressBar } from '@/components/ProgressBar';
import { SectionCard } from '@/components/SectionCard';
import { StatusBadge } from '@/components/StatusBadge';
import { CRAWL_STATUS_LABEL, CRAWL_STATUS_TONE } from '@/components/statusMaps';
import { useCrawls } from '@/hooks/useCrawls';
import type { Crawl } from '@/types/api';
import { formatDateTime, formatDuration, formatNumber, shortId, truncateMiddle } from '@/utils/format';

const PAGE_SIZE = 20;

export function CrawlsPage() {
  const [page, setPage] = useState(1);
  const { data, isLoading, error, refetch } = useCrawls(PAGE_SIZE, (page - 1) * PAGE_SIZE);

  const crawls = data?.crawls ?? [];
  // The list endpoint is offset based and does not report a grand total, so
  // pagination is driven by whether a full page came back.
  const estimatedTotal = (page - 1) * PAGE_SIZE + crawls.length + (crawls.length === PAGE_SIZE ? 1 : 0);

  return (
    <>
      <PageHeader
        title="Crawls"
        description="Every crawl submitted to the cluster, newest first."
        actions={
          <Link to="/crawls/new" className="btn-primary">
            New crawl
          </Link>
        }
      />

      <SectionCard title="All crawls" flush>
        <DataTable<Crawl>
          columns={columns}
          rows={crawls}
          rowKey={(crawl) => crawl.id}
          isLoading={isLoading}
          error={error}
          onRetry={() => void refetch()}
          emptyTitle="No crawls yet"
          emptyDescription="Submit a seed URL and the crawler fleet will start working on it."
          emptyAction={
            <Link to="/crawls/new" className="btn-primary">
              Create a crawl
            </Link>
          }
        />
        {crawls.length > 0 && (
          <Pagination
            page={page}
            pageSize={PAGE_SIZE}
            total={estimatedTotal}
            onPageChange={setPage}
            itemLabel="crawls"
          />
        )}
      </SectionCard>
    </>
  );
}

const columns: Column<Crawl>[] = [
  {
    key: 'id',
    header: 'Crawl',
    render: (crawl) => (
      <div>
        <Link to={`/crawls/${crawl.id}`} className="font-mono text-xs text-brand hover:underline">
          {shortId(crawl.id, 12)}
        </Link>
        <p className="mt-0.5 text-xs text-ink-muted">
          {truncateMiddle(crawl.seed_urls[0] ?? '—', 48)}
          {crawl.seed_urls.length > 1 && ` +${crawl.seed_urls.length - 1}`}
        </p>
      </div>
    ),
  },
  {
    key: 'status',
    header: 'Status',
    render: (crawl) => (
      <StatusBadge tone={CRAWL_STATUS_TONE[crawl.status]} dot pulse={crawl.status === 'running'}>
        {CRAWL_STATUS_LABEL[crawl.status]}
      </StatusBadge>
    ),
  },
  {
    key: 'progress',
    header: 'Progress',
    className: 'w-56',
    render: (crawl) => (
      <ProgressBar
        total={Math.max(crawl.pages_discovered, 1)}
        segments={[
          { value: crawl.pages_crawled, className: 'bg-green-500', label: 'crawled' },
          { value: crawl.pages_failed, className: 'bg-red-500', label: 'failed' },
        ]}
        label={`${formatNumber(crawl.pages_crawled)} / ${formatNumber(crawl.pages_discovered)}`}
      />
    ),
  },
  {
    key: 'indexed',
    header: 'Indexed',
    className: 'tabular-nums',
    render: (crawl) => formatNumber(crawl.pages_indexed),
  },
  {
    key: 'limits',
    header: 'Limits',
    render: (crawl) => (
      <span className="text-xs text-ink-muted">
        depth {crawl.max_depth} · {formatNumber(crawl.max_pages)} pages
      </span>
    ),
  },
  {
    key: 'elapsed',
    header: 'Elapsed',
    render: (crawl) => (
      <span className="text-xs tabular-nums text-ink-muted">
        {formatDuration(crawl.started_at ?? crawl.created_at, crawl.completed_at)}
      </span>
    ),
  },
  {
    key: 'created',
    header: 'Created',
    render: (crawl) => <span className="text-xs text-ink-muted">{formatDateTime(crawl.created_at)}</span>,
  },
];
