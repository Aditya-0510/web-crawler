import { useMemo, useState } from 'react';
import { Link } from 'react-router-dom';

import { MetricCard } from '@/components/MetricCard';
import { PageHeader } from '@/components/PageHeader';
import { SectionCard } from '@/components/SectionCard';
import { StatusBadge } from '@/components/StatusBadge';
import { DataTable, type Column } from '@/components/DataTable';
import { CategoryBarChart } from '@/components/charts/CategoryBarChart';
import { ChartCard } from '@/components/charts/ChartCard';
import { DistributionChart } from '@/components/charts/DistributionChart';
import { TimeSeriesChart } from '@/components/charts/TimeSeriesChart';
import { firstInstant, sumInstant, toTimeRows } from '@/components/charts/chartUtils';
import { CRAWL_STATUS_LABEL, CRAWL_STATUS_TONE } from '@/components/statusMaps';
import { AlertIcon, CrawlIcon, IndexIcon, LagIcon, PagesIcon, WorkersIcon } from '@/components/icons';
import { useCrawls } from '@/hooks/useCrawls';
import { useDomains, useInstantMetric, useRangeMetric, useStats } from '@/hooks/useMetrics';
import type { Crawl } from '@/types/api';
import {
  formatCompact,
  formatDateTime,
  formatNumber,
  formatPercent,
  formatRate,
  formatSeconds,
  shortId,
} from '@/utils/format';

const RANGE_OPTIONS = [
  { label: '15m', minutes: 15, step: 15 },
  { label: '1h', minutes: 60, step: 30 },
  { label: '6h', minutes: 360, step: 120 },
  { label: '24h', minutes: 1440, step: 300 },
] as const;

export function DashboardPage() {
  const [rangeIndex, setRangeIndex] = useState(1);
  const range = RANGE_OPTIONS[rangeIndex]!;

  const stats = useStats();
  const crawls = useCrawls(5, 0);
  const domains = useDomains(8);

  const crawlThroughput = useRangeMetric('crawl_throughput', range.minutes, range.step);
  const indexThroughput = useRangeMetric('index_throughput', range.minutes, range.step);
  const failures = useRangeMetric('crawl_failures', range.minutes, range.step);
  const statusMix = useInstantMetric('http_status_distribution');
  const consumerLag = useInstantMetric('consumer_lag');
  const searchLatency = useInstantMetric('search_latency_p95');
  const errorRate = useInstantMetric('error_rate');

  const crawlSeries = useMemo(() => toTimeRows(crawlThroughput.data), [crawlThroughput.data]);
  const indexSeries = useMemo(() => toTimeRows(indexThroughput.data), [indexThroughput.data]);
  const failureSeries = useMemo(() => toTimeRows(failures.data), [failures.data]);

  const statusSlices = useMemo(
    () =>
      (statusMix.data?.series ?? [])
        .filter((series) => series.value > 0)
        .map((series) => ({ name: series.name, value: series.value })),
    [statusMix.data],
  );

  const lagTotal = sumInstant(consumerLag.data);
  const latencyP95 = firstInstant(searchLatency.data);
  const errorRatio = firstInstant(errorRate.data);

  const domainRows = useMemo(
    () =>
      (domains.data?.domains ?? []).map((domain) => ({
        domain: domain.domain,
        crawled: domain.crawled,
        failed: domain.failed,
      })),
    [domains.data],
  );

  const rangeSelector = (
    <div className="flex rounded-lg border border-line p-0.5">
      {RANGE_OPTIONS.map((option, index) => (
        <button
          key={option.label}
          type="button"
          onClick={() => setRangeIndex(index)}
          className={
            index === rangeIndex
              ? 'rounded-md bg-brand-soft px-2.5 py-1 text-xs font-medium text-brand'
              : 'rounded-md px-2.5 py-1 text-xs font-medium text-ink-muted hover:text-ink'
          }
        >
          {option.label}
        </button>
      ))}
    </div>
  );

  return (
    <>
      <PageHeader
        title="Dashboard"
        description="Live view of crawling, indexing and search across the whole cluster."
        actions={
          <Link to="/crawls/new" className="btn-primary">
            New crawl
          </Link>
        }
      />

      <div className="grid grid-cols-2 gap-3 lg:grid-cols-4">
        <MetricCard
          label="Total crawls"
          value={formatNumber(stats.data?.total_crawls)}
          hint={`${formatNumber(stats.data?.completed_crawls)} completed · ${formatNumber(stats.data?.failed_crawls)} failed`}
          icon={<CrawlIcon className="size-4" />}
          loading={stats.isLoading}
        />
        <MetricCard
          label="Active crawls"
          value={formatNumber((stats.data?.running_crawls ?? 0) + (stats.data?.queued_crawls ?? 0))}
          hint={`${formatNumber(stats.data?.running_crawls)} running · ${formatNumber(stats.data?.queued_crawls)} queued`}
          tone={stats.data?.running_crawls ? 'brand' : 'default'}
          icon={<CrawlIcon className="size-4" />}
          loading={stats.isLoading}
        />
        <MetricCard
          label="Pages discovered"
          value={formatCompact(stats.data?.pages_discovered)}
          hint={`${formatNumber(stats.data?.pages_pending)} pending · ${formatNumber(stats.data?.domains_crawled)} domains`}
          icon={<PagesIcon className="size-4" />}
          loading={stats.isLoading}
        />
        <MetricCard
          label="Pages crawled"
          value={formatCompact(stats.data?.pages_crawled)}
          hint={`${formatNumber(stats.data?.pages_crawling)} in flight`}
          tone="ok"
          icon={<PagesIcon className="size-4" />}
          loading={stats.isLoading}
        />
        <MetricCard
          label="Pages indexed"
          value={formatCompact(stats.data?.pages_indexed)}
          hint="Searchable in OpenSearch"
          tone="ok"
          icon={<IndexIcon className="size-4" />}
          loading={stats.isLoading}
        />
        <MetricCard
          label="Failed pages"
          value={formatCompact(stats.data?.pages_failed)}
          hint={`${formatNumber(stats.data?.pages_dead_letter)} dead-lettered`}
          tone={stats.data?.pages_failed ? 'danger' : 'default'}
          icon={<AlertIcon className="size-4" />}
          loading={stats.isLoading}
        />
        <MetricCard
          label="Active workers"
          value={formatNumber(stats.data?.workers_alive)}
          hint={`${formatNumber(stats.data?.workers_stale)} unavailable of ${formatNumber(stats.data?.workers_total)}`}
          tone={stats.data && stats.data.workers_alive === 0 ? 'warn' : 'default'}
          icon={<WorkersIcon className="size-4" />}
          loading={stats.isLoading}
        />
        <MetricCard
          label="Kafka consumer lag"
          value={consumerLag.isError ? 'n/a' : formatCompact(lagTotal)}
          hint={
            consumerLag.isError
              ? 'Prometheus unreachable'
              : `${consumerLag.data?.series?.length ?? 0} topic(s)`
          }
          tone={lagTotal > 1000 ? 'warn' : 'default'}
          icon={<LagIcon className="size-4" />}
          loading={consumerLag.isLoading}
        />
      </div>

      <div className="mt-3 grid grid-cols-1 gap-3 sm:grid-cols-3">
        <MetricCard
          label="Crawl throughput"
          value={formatRate(latestValue(crawlSeries.rows, crawlSeries.seriesNames))}
          hint="Pages per second, 1m rate"
          loading={crawlThroughput.isLoading}
        />
        <MetricCard
          label="Indexing throughput"
          value={formatRate(latestValue(indexSeries.rows, indexSeries.seriesNames))}
          hint="Documents per second, 1m rate"
          loading={indexThroughput.isLoading}
        />
        <MetricCard
          label="Search latency (p95)"
          value={searchLatency.isError ? 'n/a' : formatSeconds(latencyP95 ?? undefined)}
          hint={`Error rate ${errorRate.isError ? 'n/a' : formatPercent(errorRatio ?? 0)}`}
          tone={errorRatio && errorRatio > 0.25 ? 'danger' : 'default'}
          loading={searchLatency.isLoading}
        />
      </div>

      <div className="mt-4 flex justify-end">{rangeSelector}</div>

      <div className="mt-2 grid grid-cols-1 gap-3 xl:grid-cols-2">
        <ChartCard
          title="Crawl throughput"
          description={`Pages crawled per second over the last ${range.label}`}
          isLoading={crawlThroughput.isLoading}
          error={crawlThroughput.error}
          isEmpty={crawlSeries.rows.length === 0}
        >
          <TimeSeriesChart
            rows={crawlSeries.rows}
            seriesNames={crawlSeries.seriesNames}
            valueFormatter={(value) => value.toFixed(2)}
          />
        </ChartCard>

        <ChartCard
          title="Indexing throughput"
          description={`Documents written to OpenSearch per second over the last ${range.label}`}
          isLoading={indexThroughput.isLoading}
          error={indexThroughput.error}
          isEmpty={indexSeries.rows.length === 0}
        >
          <TimeSeriesChart
            rows={indexSeries.rows}
            seriesNames={indexSeries.seriesNames}
            valueFormatter={(value) => value.toFixed(2)}
            colors={{ 'docs/s': '#16a34a' }}
          />
        </ChartCard>

        <ChartCard
          title="Crawl failures"
          description="Failures per second, broken down by reason"
          isLoading={failures.isLoading}
          error={failures.error}
          isEmpty={failureSeries.rows.length === 0}
          emptyMessage="No crawl failures recorded in this window."
        >
          <TimeSeriesChart
            rows={failureSeries.rows}
            seriesNames={failureSeries.seriesNames}
            variant="line"
            valueFormatter={(value) => value.toFixed(3)}
          />
        </ChartCard>

        <ChartCard
          title="HTTP status distribution"
          description="Responses received by the crawler, by status class"
          isLoading={statusMix.isLoading}
          error={statusMix.error}
          isEmpty={statusSlices.length === 0}
          emptyMessage="No HTTP responses recorded yet."
        >
          <DistributionChart data={statusSlices} semantic />
        </ChartCard>
      </div>

      <div className="mt-3 grid grid-cols-1 gap-3 xl:grid-cols-2">
        <ChartCard
          title="Busiest domains"
          description="Crawled versus failed URLs per domain"
          isLoading={domains.isLoading}
          error={domains.error}
          isEmpty={domainRows.length === 0}
          emptyMessage="No domains crawled yet."
          height={280}
        >
          <CategoryBarChart
            data={domainRows}
            categoryKey="domain"
            series={['crawled', 'failed']}
            stacked
            layout="vertical"
            colors={{ crawled: '#16a34a', failed: '#dc2626' }}
          />
        </ChartCard>

        <SectionCard
          title="Recent crawls"
          description="The five most recently submitted crawls"
          actions={
            <Link to="/crawls" className="text-xs font-medium text-brand hover:underline">
              View all
            </Link>
          }
          flush
        >
          <DataTable<Crawl>
            columns={recentCrawlColumns}
            rows={crawls.data?.crawls}
            rowKey={(crawl) => crawl.id}
            isLoading={crawls.isLoading}
            error={crawls.error}
            onRetry={() => void crawls.refetch()}
            emptyTitle="No crawls yet"
            emptyDescription="Submit a seed URL to start crawling."
            emptyAction={
              <Link to="/crawls/new" className="btn-primary">
                Create a crawl
              </Link>
            }
          />
        </SectionCard>
      </div>
    </>
  );
}

const recentCrawlColumns: Column<Crawl>[] = [
  {
    key: 'id',
    header: 'Crawl',
    render: (crawl) => (
      <Link to={`/crawls/${crawl.id}`} className="font-mono text-xs text-brand hover:underline">
        {shortId(crawl.id)}
      </Link>
    ),
  },
  {
    key: 'seed',
    header: 'Seed',
    render: (crawl) => (
      <span className="text-xs text-ink-muted">{crawl.seed_urls[0] ?? '—'}</span>
    ),
  },
  {
    key: 'status',
    header: 'Status',
    render: (crawl) => (
      <StatusBadge
        tone={CRAWL_STATUS_TONE[crawl.status]}
        dot
        pulse={crawl.status === 'running'}
      >
        {CRAWL_STATUS_LABEL[crawl.status]}
      </StatusBadge>
    ),
  },
  {
    key: 'progress',
    header: 'Crawled',
    className: 'tabular-nums',
    render: (crawl) => formatNumber(crawl.pages_crawled),
  },
  {
    key: 'created',
    header: 'Created',
    render: (crawl) => <span className="text-xs text-ink-muted">{formatDateTime(crawl.created_at)}</span>,
  },
];

/** Latest sample across all series, used for the "current rate" cards. */
function latestValue(rows: Array<Record<string, number>>, seriesNames: string[]): number {
  const last = rows.at(-1);
  if (!last) return 0;
  return seriesNames.reduce((total, name) => total + (last[name] ?? 0), 0);
}
