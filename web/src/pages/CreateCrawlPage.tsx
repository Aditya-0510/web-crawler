import { useState } from 'react';
import type { FormEvent } from 'react';
import { Link, useNavigate } from 'react-router-dom';

import { PageHeader } from '@/components/PageHeader';
import { SectionCard } from '@/components/SectionCard';
import { Spinner } from '@/components/States';
import { useCreateCrawl } from '@/hooks/useCrawls';
import { ApiRequestError } from '@/api';

const MAX_SEEDS = 20;
const MAX_DOMAINS = 20;

interface FieldErrors {
  seeds?: string;
  depth?: string;
  pages?: string;
  domains?: string;
}

export function CreateCrawlPage() {
  const navigate = useNavigate();
  const createCrawl = useCreateCrawl();

  const [seedText, setSeedText] = useState('');
  const [maxDepth, setMaxDepth] = useState('2');
  const [maxPages, setMaxPages] = useState('100');
  const [domainText, setDomainText] = useState('');
  const [errors, setErrors] = useState<FieldErrors>({});

  function handleSubmit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();

    const seeds = splitList(seedText);
    const domains = splitList(domainText);
    const depth = Number(maxDepth);
    const pages = Number(maxPages);

    const nextErrors: FieldErrors = {};
    if (seeds.length === 0) {
      nextErrors.seeds = 'Enter at least one seed URL.';
    } else if (seeds.length > MAX_SEEDS) {
      nextErrors.seeds = `At most ${MAX_SEEDS} seed URLs are allowed.`;
    } else {
      const invalid = seeds.find((seed) => !isHttpUrl(seed));
      if (invalid) nextErrors.seeds = `"${invalid}" is not a valid http or https URL.`;
    }

    if (!Number.isInteger(depth) || depth < 0 || depth > 10) {
      nextErrors.depth = 'Depth must be a whole number between 0 and 10.';
    }
    if (!Number.isInteger(pages) || pages < 1 || pages > 100_000) {
      nextErrors.pages = 'Max pages must be between 1 and 100000.';
    }
    if (domains.length > MAX_DOMAINS) {
      nextErrors.domains = `At most ${MAX_DOMAINS} domains are allowed.`;
    }

    setErrors(nextErrors);
    if (Object.keys(nextErrors).length > 0) return;

    createCrawl.mutate(
      {
        seed_urls: seeds,
        max_depth: depth,
        max_pages: pages,
        ...(domains.length > 0 ? { allowed_domains: domains } : {}),
      },
      {
        onSuccess: (response) => navigate(`/crawls/${response.crawl_id}`),
      },
    );
  }

  const submitError = createCrawl.error;

  return (
    <>
      <PageHeader
        title="New crawl"
        description="Submit seed URLs and the limits the crawler must respect."
        actions={
          <Link to="/crawls" className="btn-secondary">
            Back to crawls
          </Link>
        }
      />

      <div className="grid grid-cols-1 gap-4 lg:grid-cols-3">
        <form onSubmit={handleSubmit} className="lg:col-span-2">
          <SectionCard title="Crawl configuration">
            <div className="space-y-5">
              <div>
                <label htmlFor="seeds" className="label">
                  Seed URLs <span className="text-danger">*</span>
                </label>
                <textarea
                  id="seeds"
                  className="input min-h-28 font-mono text-xs"
                  placeholder={'https://example.com\nhttp://test-site/'}
                  value={seedText}
                  onChange={(event) => setSeedText(event.target.value)}
                  aria-invalid={Boolean(errors.seeds)}
                  aria-describedby="seeds-hint"
                />
                <p id="seeds-hint" className="hint">
                  One URL per line (or comma separated). Only http and https are accepted, up to{' '}
                  {MAX_SEEDS} seeds.
                </p>
                {errors.seeds && <p className="mt-1 text-xs text-danger">{errors.seeds}</p>}
              </div>

              <div className="grid grid-cols-1 gap-4 sm:grid-cols-2">
                <div>
                  <label htmlFor="depth" className="label">
                    Maximum depth
                  </label>
                  <input
                    id="depth"
                    type="number"
                    min={0}
                    max={10}
                    className="input"
                    value={maxDepth}
                    onChange={(event) => setMaxDepth(event.target.value)}
                    aria-invalid={Boolean(errors.depth)}
                  />
                  <p className="hint">0 crawls only the seeds; 2 follows links two hops deep.</p>
                  {errors.depth && <p className="mt-1 text-xs text-danger">{errors.depth}</p>}
                </div>

                <div>
                  <label htmlFor="pages" className="label">
                    Maximum pages
                  </label>
                  <input
                    id="pages"
                    type="number"
                    min={1}
                    max={100000}
                    className="input"
                    value={maxPages}
                    onChange={(event) => setMaxPages(event.target.value)}
                    aria-invalid={Boolean(errors.pages)}
                  />
                  <p className="hint">Hard budget enforced across every worker.</p>
                  {errors.pages && <p className="mt-1 text-xs text-danger">{errors.pages}</p>}
                </div>
              </div>

              <div>
                <label htmlFor="domains" className="label">
                  Allowed domains
                </label>
                <input
                  id="domains"
                  className="input font-mono text-xs"
                  placeholder="example.com, docs.example.com"
                  value={domainText}
                  onChange={(event) => setDomainText(event.target.value)}
                  aria-invalid={Boolean(errors.domains)}
                />
                <p className="hint">
                  Optional. When set, only these domains and their subdomains are crawled.
                </p>
                {errors.domains && <p className="mt-1 text-xs text-danger">{errors.domains}</p>}
              </div>

              {submitError && (
                <div className="rounded-lg border border-red-200 bg-red-50 px-3 py-2.5 text-sm text-red-700">
                  <p className="font-medium">
                    {submitError instanceof ApiRequestError
                      ? submitError.message
                      : 'Could not create the crawl'}
                  </p>
                  {submitError instanceof ApiRequestError && submitError.details && (
                    <p className="mt-0.5 text-xs">{submitError.details}</p>
                  )}
                </div>
              )}

              <div className="flex items-center gap-3">
                <button type="submit" className="btn-primary" disabled={createCrawl.isPending}>
                  {createCrawl.isPending && <Spinner />}
                  Start crawl
                </button>
                <button
                  type="button"
                  className="btn-secondary"
                  onClick={() => {
                    setSeedText('');
                    setDomainText('');
                    setMaxDepth('2');
                    setMaxPages('100');
                    setErrors({});
                    createCrawl.reset();
                  }}
                  disabled={createCrawl.isPending}
                >
                  Reset
                </button>
              </div>
            </div>
          </SectionCard>
        </form>

        <SectionCard title="How a crawl runs" className="h-fit">
          <ol className="space-y-3 text-sm text-ink-muted">
            {[
              'The API validates the seeds and records the crawl as queued.',
              'The scheduler publishes the seeds to Kafka and marks the crawl running.',
              'Workers claim URLs, respect robots.txt and the per-domain rate limit, then fetch and extract.',
              'Discovered links are deduplicated in Redis and fed back into Kafka.',
              'The indexer writes extracted pages to OpenSearch, making them searchable.',
            ].map((step, index) => (
              <li key={step} className="flex gap-3">
                <span className="flex size-5 shrink-0 items-center justify-center rounded-full bg-brand-soft text-[11px] font-semibold text-brand">
                  {index + 1}
                </span>
                <span>{step}</span>
              </li>
            ))}
          </ol>
        </SectionCard>
      </div>
    </>
  );
}

function splitList(value: string): string[] {
  return value
    .split(/[\n,]/)
    .map((item) => item.trim())
    .filter(Boolean);
}

function isHttpUrl(value: string): boolean {
  try {
    const url = new URL(value);
    return url.protocol === 'http:' || url.protocol === 'https:';
  } catch {
    return false;
  }
}
