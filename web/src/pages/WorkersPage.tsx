import { DataTable, type Column } from '@/components/DataTable';
import { MetricCard } from '@/components/MetricCard';
import { PageHeader } from '@/components/PageHeader';
import { ProgressBar } from '@/components/ProgressBar';
import { SectionCard } from '@/components/SectionCard';
import { StatusBadge } from '@/components/StatusBadge';
import { RefreshIcon } from '@/components/icons';
import { WORKER_STATUS_LABEL, WORKER_STATUS_TONE } from '@/components/statusMaps';
import { useWorkers } from '@/hooks/useWorkers';
import type { Worker } from '@/types/api';
import {
  formatDateTime,
  formatDuration,
  formatNumber,
  formatPercent,
  formatRate,
  formatRelative,
  successRate,
  truncateMiddle,
} from '@/utils/format';

/** Heartbeats older than this mean the worker is not reporting any more. */
const HEARTBEAT_STALE_SECONDS = 45;

export function WorkersPage() {
  const { data, isLoading, error, refetch, isFetching } = useWorkers();

  const workers = data?.workers ?? [];
  const alive = data?.alive ?? 0;
  const totalProcessed = workers.reduce((sum, worker) => sum + worker.processed_jobs, 0);
  const totalFailed = workers.reduce((sum, worker) => sum + worker.failed_jobs, 0);
  const fleetSuccess = successRate(totalProcessed, totalFailed);

  return (
    <>
      <PageHeader
        title="Workers"
        description="Every crawler worker that has registered a heartbeat with the cluster."
        actions={
          <button
            type="button"
            className="btn-secondary"
            onClick={() => void refetch()}
            disabled={isFetching}
          >
            <RefreshIcon className={isFetching ? 'size-4 animate-spin' : 'size-4'} />
            Refresh
          </button>
        }
      />

      <div className="grid grid-cols-2 gap-3 lg:grid-cols-4">
        <MetricCard
          label="Healthy workers"
          value={formatNumber(alive)}
          hint={`${formatNumber(data?.total)} registered`}
          tone={alive === 0 ? 'warn' : 'ok'}
          loading={isLoading}
        />
        <MetricCard
          label="Unavailable"
          value={formatNumber((data?.total ?? 0) - alive)}
          hint="No recent heartbeat"
          tone={(data?.total ?? 0) - alive > 0 ? 'danger' : 'default'}
          loading={isLoading}
        />
        <MetricCard
          label="Jobs processed"
          value={formatNumber(totalProcessed)}
          hint="Since each worker started"
          loading={isLoading}
        />
        <MetricCard
          label="Fleet success rate"
          value={fleetSuccess === null ? '—' : formatPercent(fleetSuccess)}
          hint={`${formatNumber(totalFailed)} failed jobs`}
          tone={fleetSuccess !== null && fleetSuccess < 0.9 ? 'warn' : 'ok'}
          loading={isLoading}
        />
      </div>

      <SectionCard title="Worker fleet" className="mt-3" flush>
        <DataTable<Worker>
          columns={columns}
          rows={workers}
          rowKey={(worker) => worker.worker_id}
          isLoading={isLoading}
          error={error}
          onRetry={() => void refetch()}
          emptyTitle="No workers registered"
          emptyDescription="Start the stack with docker compose up and workers will appear here within a few seconds."
        />
      </SectionCard>
    </>
  );
}

/** A worker is only healthy if it says so *and* its heartbeat is recent. */
function isHealthy(worker: Worker): boolean {
  if (worker.status !== 'alive') return false;
  const age = (Date.now() - new Date(worker.last_heartbeat).getTime()) / 1000;
  return Number.isFinite(age) && age <= HEARTBEAT_STALE_SECONDS;
}

/** Jobs per second since the worker started. */
function throughput(worker: Worker): number {
  const seconds = (Date.now() - new Date(worker.started_at).getTime()) / 1000;
  if (!Number.isFinite(seconds) || seconds <= 0) return 0;
  return worker.processed_jobs / seconds;
}

const columns: Column<Worker>[] = [
  {
    key: 'id',
    header: 'Worker',
    render: (worker) => (
      <div>
        <p className="font-mono text-xs font-medium text-ink">{worker.worker_id}</p>
        <p className="mt-0.5 text-xs text-ink-muted">
          {worker.hostname || 'unknown host'} · up {formatDuration(worker.started_at)}
        </p>
      </div>
    ),
  },
  {
    key: 'status',
    header: 'Status',
    render: (worker) => {
      const healthy = isHealthy(worker);
      return (
        <StatusBadge
          tone={healthy ? 'ok' : WORKER_STATUS_TONE[worker.status]}
          dot
          pulse={healthy}
          title={`Reported ${worker.status}, last heartbeat ${formatDateTime(worker.last_heartbeat)}`}
        >
          {healthy ? 'Healthy' : WORKER_STATUS_LABEL[worker.status]}
        </StatusBadge>
      );
    },
  },
  {
    key: 'job',
    header: 'Current job',
    render: (worker) =>
      worker.current_job ? (
        <span className="font-mono text-xs break-all text-ink-muted">
          {truncateMiddle(worker.current_job, 56)}
        </span>
      ) : (
        <span className="text-xs text-ink-muted">idle</span>
      ),
  },
  {
    key: 'processed',
    header: 'Processed',
    className: 'tabular-nums',
    render: (worker) => formatNumber(worker.processed_jobs),
  },
  {
    key: 'failed',
    header: 'Failed',
    className: 'tabular-nums',
    render: (worker) => (
      <span className={worker.failed_jobs > 0 ? 'text-red-600' : undefined}>
        {formatNumber(worker.failed_jobs)}
      </span>
    ),
  },
  {
    key: 'success',
    header: 'Success rate',
    className: 'w-40',
    render: (worker) => {
      const rate = successRate(worker.processed_jobs, worker.failed_jobs);
      if (rate === null) return <span className="text-xs text-ink-muted">no jobs yet</span>;
      return (
        <ProgressBar
          total={worker.processed_jobs + worker.failed_jobs}
          segments={[
            { value: worker.processed_jobs, className: 'bg-green-500', label: 'processed' },
            { value: worker.failed_jobs, className: 'bg-red-500', label: 'failed' },
          ]}
          label={formatPercent(rate)}
          showPercent={false}
        />
      );
    },
  },
  {
    key: 'throughput',
    header: 'Throughput',
    className: 'tabular-nums',
    render: (worker) => formatRate(throughput(worker), '/s'),
  },
  {
    key: 'heartbeat',
    header: 'Last heartbeat',
    render: (worker) => (
      <span className="text-xs text-ink-muted" title={formatDateTime(worker.last_heartbeat)}>
        {formatRelative(worker.last_heartbeat)}
      </span>
    ),
  },
];
