import { useEffect, useState } from 'react';
import { useSearchParams } from 'react-router-dom';

import { Pagination } from '@/components/Pagination';
import { EmptyState, ErrorState, LoadingState, Spinner } from '@/components/States';
import { ExternalIcon, SearchIcon } from '@/components/icons';
import { useDomains } from '@/hooks/useMetrics';
import { useSearch } from '@/hooks/useSearch';
import { APP_NAME } from '@/config';
import { formatNumber } from '@/utils/format';
import { highlightToHtml, safeHref } from '@/utils/sanitize';

const PAGE_SIZE = 10;

export function SearchPage() {
  const [searchParams, setSearchParams] = useSearchParams();

  const queryParam = searchParams.get('q') ?? '';
  const domainParam = searchParams.get('domain') ?? '';
  const crawlParam = searchParams.get('crawl_id') ?? '';
  const pageParam = Math.max(1, Number(searchParams.get('page') ?? '1') || 1);

  const [input, setInput] = useState(queryParam);
  useEffect(() => setInput(queryParam), [queryParam]);

  const domains = useDomains(25);
  const { data, isLoading, isFetching, error, refetch } = useSearch(
    {
      q: queryParam,
      page: pageParam,
      pageSize: PAGE_SIZE,
      domain: domainParam || undefined,
      crawlId: crawlParam || undefined,
    },
    queryParam.trim().length > 0,
  );

  function updateParams(changes: Record<string, string | undefined>) {
    const next = new URLSearchParams(searchParams);
    for (const [key, value] of Object.entries(changes)) {
      if (value === undefined || value === '') next.delete(key);
      else next.set(key, value);
    }
    setSearchParams(next);
  }

  const results = data?.results ?? [];
  const hasQuery = queryParam.trim().length > 0;

  return (
    <div className="mx-auto max-w-3xl">
      <div className="pt-4 pb-2 text-center">
        <h1 className="text-2xl font-semibold tracking-tight text-ink">{APP_NAME} Search</h1>
        <p className="mt-1 text-sm text-ink-muted">
          Full-text search over every page the crawler has indexed.
        </p>
      </div>

      <form
        className="mt-5 flex gap-2"
        onSubmit={(event) => {
          event.preventDefault();
          updateParams({ q: input.trim(), page: undefined });
        }}
      >
        <div className="relative flex-1">
          <SearchIcon className="pointer-events-none absolute top-1/2 left-3 size-4 -translate-y-1/2 text-ink-muted" />
          <input
            type="search"
            className="input py-3 pl-9 text-base"
            placeholder="Search the crawled web…"
            value={input}
            onChange={(event) => setInput(event.target.value)}
            aria-label="Search query"
            autoFocus
          />
        </div>
        <button type="submit" className="btn-primary px-6 py-3">
          Search
        </button>
      </form>

      <div className="mt-3 flex flex-wrap items-center gap-2">
        <select
          className="input w-auto py-1.5 text-xs"
          value={domainParam}
          onChange={(event) => updateParams({ domain: event.target.value, page: undefined })}
          aria-label="Filter by domain"
        >
          <option value="">All domains</option>
          {(domains.data?.domains ?? []).map((domain) => (
            <option key={domain.domain} value={domain.domain}>
              {domain.domain}
            </option>
          ))}
        </select>

        {crawlParam && (
          <button
            type="button"
            className="btn-ghost text-xs"
            onClick={() => updateParams({ crawl_id: undefined, page: undefined })}
          >
            Clear crawl filter ✕
          </button>
        )}

        {isFetching && !isLoading && (
          <span className="flex items-center gap-1.5 text-xs text-ink-muted">
            <Spinner className="size-3" />
            Updating
          </span>
        )}
      </div>

      <div className="mt-5">
        {!hasQuery ? (
          <EmptyState
            title="Type a query to search"
            description="Results are ranked by OpenSearch relevance, with matched terms highlighted."
            icon={<SearchIcon className="size-8" />}
          />
        ) : error ? (
          <ErrorState title="Search failed" error={error} onRetry={() => void refetch()} />
        ) : isLoading ? (
          <LoadingState rows={6} />
        ) : results.length === 0 ? (
          <EmptyState
            title="No results"
            description={
              <>
                Nothing indexed matches <span className="font-medium">“{queryParam}”</span>. Try a
                broader query, or check that a crawl has finished indexing.
              </>
            }
          />
        ) : (
          <>
            <p className="mb-3 text-sm text-ink-muted">
              About <span className="font-medium text-ink">{formatNumber(data?.total ?? 0)}</span>{' '}
              results
              {data?.took_ms !== undefined && ` (${data.took_ms} ms)`}
            </p>

            <ol className="space-y-4">
              {results.map((result) => {
                const href = safeHref(result.url);
                return (
                  <li key={result.url} className="card p-4">
                    <div className="flex items-start justify-between gap-3">
                      {href ? (
                        <a
                          href={href}
                          target="_blank"
                          rel="noopener noreferrer nofollow"
                          className="text-base font-medium text-brand hover:underline"
                          // Highlight markup is escaped first; only <mark> survives.
                          dangerouslySetInnerHTML={{
                            __html: highlightToHtml(result.title) || '(untitled)',
                          }}
                        />
                      ) : (
                        <span className="text-base font-medium text-ink">
                          {result.title || '(untitled)'}
                        </span>
                      )}
                      <span className="shrink-0 text-xs tabular-nums text-ink-muted">
                        {result.score.toFixed(2)}
                      </span>
                    </div>

                    <p className="mt-0.5 flex items-center gap-1 text-xs break-all text-green-700">
                      {result.url}
                      {href && <ExternalIcon className="size-3 shrink-0" />}
                    </p>

                    <p
                      className="mt-2 text-sm text-ink"
                      dangerouslySetInnerHTML={{ __html: highlightToHtml(result.snippet) }}
                    />

                    <p className="mt-2 text-xs text-ink-muted">{result.domain}</p>
                  </li>
                );
              })}
            </ol>

            <Pagination
              page={pageParam}
              pageSize={PAGE_SIZE}
              total={data?.total ?? 0}
              onPageChange={(next) => updateParams({ page: String(next) })}
              itemLabel="results"
            />
          </>
        )}
      </div>
    </div>
  );
}
