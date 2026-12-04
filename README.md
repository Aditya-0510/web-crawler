# Distributed Web Crawler & Search Engine

[![CI](https://github.com/Aditya-0510/web-crawler/actions/workflows/ci.yml/badge.svg)](https://github.com/Aditya-0510/web-crawler/actions/workflows/ci.yml)

A production-style application that crawls the web with a horizontally scalable fleet of
workers, indexes what it finds, and serves ranked full-text search over the
result.

It is built around real distributed-systems mechanics rather than a
single-process simulation: Kafka distributes crawl jobs across a consumer group,
Redis provides atomic cross-worker deduplication and a shared per-domain rate
limit, PostgreSQL is the durable source of truth, and OpenSearch does the
ranking. Every service is stateless and can be scaled independently.

## Quick start

```bash
git clone https://github.com/Aditya-0510/web-crawler.git && cd web-crawler
docker compose up --build
```

Once `curl -s http://localhost:8080/api/v1/health` reports `"status": "ok"`
(roughly 60–90 seconds), open **<http://localhost:3001>**, submit
`http://test-site/` as a seed URL, and search the results.

Full walkthrough: [Running locally](#running-locally).

---

## Table of contents

- [Quick start](#quick-start)
- [Architecture](#architecture)
- [Data flow](#data-flow)
- [Tech stack and why](#tech-stack-and-why)
- [Components](#components)
- [Web UI](#web-ui)
- [Kafka topics](#kafka-topics)
- [Database schema](#database-schema)
- [Running locally](#running-locally)
  - [Prerequisites](#prerequisites)
  - [Troubleshooting](#troubleshooting)
- [Scaling workers](#scaling-workers)
- [API examples](#api-examples)
- [Search examples](#search-examples)
- [Configuration](#configuration)
- [Observability](#observability)
- [Testing](#testing)
- [Architecture decisions](#architecture-decisions)
- [Limitations](#limitations)
- [Project layout](#project-layout)

---

## Architecture

```
                              ┌──────────────────────┐
                              │   Web UI (React)     │
                              │  nginx + /api proxy  │
                              └──────────┬───────────┘
                                         │
                              ┌──────────────────────┐
                              │      Go REST API     │
                              │  crawls, jobs, stats │
                              └──────────┬───────────┘
                                         │
                        ┌────────────────┴────────────────┐
                        │ crawl-jobs                      │ HTTP proxy
                        ▼                                 ▼
               ┌──────────────────┐              ┌──────────────────┐
               │ Crawl Scheduler  │              │  Search Service  │
               │ lifecycle owner  │              │  query + rank    │
               └────────┬─────────┘              └────────┬─────────┘
                        │ seed URLs                       │
                        ▼                                 ▼
                  ┌───────────┐                    ┌────────────┐
                  │   Kafka   │◄───────────────┐   │ OpenSearch │
                  │crawl-urls │                │   └────────────┘
                  └─────┬─────┘                │         ▲
                        │  consumer group      │         │
          ┌─────────────┼─────────────┐        │         │
          ▼             ▼             ▼        │         │
      Worker 1      Worker 2      Worker N     │         │
          │             │             │        │         │
          └─────────────┼─────────────┘        │         │
                        │                      │         │
        ┌───────────────┼──────────────┐       │         │
        ▼               ▼              ▼       │         │
  ┌───────────┐  ┌─────────────┐  ┌──────────────────┐   │
  │   Redis   │  │ PostgreSQL  │  │      Kafka       │   │
  │  dedup    │  │  crawls     │  │  index-pages ────┼───┼──┐
  │  budget   │  │  urls       │  │  crawl-results ──┘   │  │
  │ ratelimit │  │  pages      │  │  crawl-dead-letter   │  │
  │  robots   │  │  workers    │  └──────────────────┘   │  │
  └───────────┘  └─────────────┘                         │  │
                                                         │  ▼
                                                  ┌─────────────┐
                                                  │   Indexer   │
                                                  │ bulk writer │
                                                  └─────────────┘

  Prometheus scrapes /metrics on every service ──► Grafana dashboards
```

Newly discovered URLs are published back onto `crawl-urls`, which is what makes
the crawl expand breadth-first across the worker fleet.

---

## Data flow

```
User submits seed URL
        ↓
API validates the URL, persists the crawl (QUEUED), publishes to crawl-jobs
        ↓
Scheduler moves the crawl to RUNNING and publishes seed URLs to crawl-urls
        ↓
Kafka distributes URLs across the crawler-workers consumer group
        ↓
Worker: cancellation check → backoff gate → validate + normalize
        ↓
Worker: robots.txt check → shared per-domain rate limit
        ↓
Worker: fetch (size / timeout / redirect / content-type limits)
        ↓
Worker: extract title, description, headings, text, links, content hash
        ↓
Page persisted to PostgreSQL (upsert, keyed by URL)
        ↓
Links normalized → atomically claimed in Redis (dedup + page budget)
        ↓
New URLs published back to crawl-urls, page published to index-pages
        ↓
Result published to crawl-results; scheduler updates counters
        ↓
Indexer consumes index-pages in batches → OpenSearch bulk write
        ↓
User searches → Search API → OpenSearch → ranked, highlighted results
```

Failure paths: transient errors are retried with exponential backoff and jitter;
after `CRAWLER_MAX_RETRIES` the URL goes to `crawl-dead-letter`. Permanent
errors (bad scheme, unsupported content type, oversized response, blocked host)
skip retries entirely.

---

## Tech stack and why

| Technology | Role | Why this one |
|---|---|---|
| **Go** | All five services | Cheap goroutines suit an IO-bound crawler, static binaries make tiny containers, and `context` gives clean cancellation for graceful shutdown. |
| **Apache Kafka** | Job and event distribution | A partitioned, durable log. Consumer groups give work distribution *and* automatic rebalancing when workers appear or die, with replay after a crash. A plain queue would not survive a restart with offsets intact. |
| **PostgreSQL** | Durable metadata | Crawl/URL/page state must outlive Redis eviction. Unique constraints (`crawl_id, normalized_url`) enforce deduplication durably, which is what makes duplicate Kafka delivery harmless. |
| **Redis** | Distributed short-lived state | Sub-millisecond atomic operations. `SET NX` and Lua scripts give a race-free URL claim and a shared token bucket; doing this in PostgreSQL would put a hot row in the path of every fetch. |
| **OpenSearch** | Search index | Inverted index, analyzers, BM25 relevance and highlighting out of the box. `LIKE '%term%'` cannot rank, stem or highlight. |
| **goquery** | HTML parsing | Mature, spec-compliant tokenizer (`golang.org/x/net/html`) that survives real-world broken markup. |
| **Prometheus + Grafana** | Observability | Pull-based scraping suits ephemeral, scaled workers; Docker DNS service discovery finds new replicas automatically. |
| **React + TypeScript + Vite** | Web UI | Type-safe mirrors of the Go response models catch API drift at compile time; Vite keeps the build fast and the bundle small. |
| **TanStack Query** | UI data layer | Caching, polling, request cancellation and invalidation for a dashboard where almost everything is live. |
| **Tailwind CSS + Recharts** | UI styling and charts | Utility styling keeps the CSS surface tiny; Recharts renders the metric series without a charting service. |
| **Docker Compose** | Local environment | One command brings up seven pieces of infrastructure plus six services, with health checks and startup ordering. |

---

## Components

**API** (`cmd/api`, port 8080) — Validates and accepts crawl requests, exposes
crawl status/pages/workers/health, serves the search UI and the OpenAPI spec,
and proxies `/api/v1/search` to the search service so clients need one host. It
also owns schema migrations (guarded by a PostgreSQL advisory lock).

**Scheduler** (`cmd/scheduler`) — Owns the crawl state machine. Consumes
`crawl-jobs` to start and cancel crawls, consumes `crawl-results` to keep
statistics current, and runs a reconciler every 5s that recomputes counters,
completes drained crawls, republishes jobs abandoned by dead workers and URLs of
stalled crawls whose messages were lost, and ages out stale worker heartbeats.

**Crawler workers** (`cmd/crawler-worker`) — The scalable tier. Each process runs
`CRAWLER_CONCURRENCY` independent Kafka readers in the shared
`crawler-workers` group. Per URL: cancellation check, normalization, robots.txt,
rate limit, fetch, extract, persist, publish links and indexing work. Heartbeats
to PostgreSQL every 10s.

**Redis** — Atomic URL claims, per-crawl page budget,
cancellation flags, per-domain token buckets, robots.txt cache.

**PostgreSQL** — `crawls`, `urls`, `pages`, `workers`. The durable source of
truth and the durable half of deduplication.

**Indexer** (`cmd/indexer`) — Consumes `index-pages` in batches (size or time
triggered), transforms to OpenSearch documents with a deterministic `_id`, bulk
writes, then marks pages indexed in PostgreSQL.

**Search service** (`cmd/search`, port 8082) — Builds the OpenSearch query
(title boosting, filters, highlighting, pagination) and maps hits to the API
response. Read-only; it never touches Kafka or PostgreSQL.

**Prometheus / Grafana** (9090 / 3000) — Scrape all `/metrics` endpoints; the
worker job uses DNS service discovery so scaled replicas are picked up
automatically.

**test-site** (nginx, port 8090) — Five cross-linked pages plus a
robots-disallowed page, so demos and tests never depend on the public internet.

**Web UI** (`web/`, port 3001) — React dashboard and search interface. See below.

---

## Web UI

A React + TypeScript single-page app served by nginx, which also reverse-proxies
`/api` to the Go API. The browser therefore only ever talks to one origin, there
is no CORS to configure, and no API host is baked into the bundle.

Open <http://localhost:3001> after `docker compose up --build`.

| Page | What it shows |
|---|---|
| **Dashboard** | Total/active crawls, pages discovered, crawled, indexed and failed, active workers, Kafka consumer lag, crawl and indexing throughput, search latency and error rate. Charts for crawl throughput, indexing throughput, HTTP status distribution, failures by reason and busiest domains. |
| **Crawls** | Every crawl with live progress bars, limits and elapsed time. |
| **New crawl** | Form for seed URLs, max depth, max pages and allowed domains; redirects to the crawl on submit. |
| **Crawl details** | Status, start/elapsed time, progress breakdown, active workers, failed URLs with retry counts and last error, crawled pages, and a cancel button with a confirmation dialog. Polls while the crawl is running and stops when it reaches a terminal state. |
| **Workers** | Each worker's id, health, current job, jobs processed/failed, success rate, throughput and heartbeat age. A worker counts as healthy only if it reports `alive` *and* its heartbeat is recent. |
| **Jobs** | Pending, processing, retrying, completed, failed, dead-letter and skipped jobs with URL, crawl, worker, attempts, timestamps and error message. Filterable by state, crawl and URL substring. |
| **Search** | A lightweight search-engine interface: query box, result count, ranked results with highlighted snippets and relevance scores, domain filtering and pagination. |

### How the UI gets its data

The UI reads only from the Go API — there is no backend-for-frontend and no
mocked data anywhere in the app:

- Counters come from `GET /api/v1/stats`, derived from PostgreSQL.
- Job and worker tables come from `GET /api/v1/jobs` and `GET /api/v1/workers`.
- Charts come from `GET /api/v1/metrics/range|instant`, which the API answers by
  querying Prometheus. Only an **allow-listed** set of queries can be run: the UI
  selects a metric by name and never sends PromQL, so a client cannot craft an
  expensive or hostile expression.
- Search goes to `GET /api/v1/search`, which the API proxies to the search
  service. Ranking stays entirely in OpenSearch.

If Prometheus is unavailable the charts show an error state and the rest of the
dashboard keeps working, because every number that matters is derived from
PostgreSQL.


### Configuring the API base URL

The base URL is never hardcoded. It is resolved in this order:

1. `window.__APP_CONFIG__.apiBaseUrl` — written by the container entrypoint from
   the `API_BASE_URL` environment variable.
2. `VITE_API_BASE_URL` — baked in at build time.
3. Empty, meaning same origin, which nginx (production) and the Vite dev server
   both proxy to the API.

Leave `UI_API_BASE_URL` empty in Compose unless the UI is hosted separately from
the API.

### Running the UI on its own

```bash
cd web
npm install
npm run dev        # http://localhost:5173, proxies /api to localhost:8080
npm run build      # type-check and produce dist/
npm run typecheck
```

Or from the repository root: `make ui-install`, `make ui-dev`, `make ui-build`.

### Safety

Snippets and titles come from crawled pages, so they are untrusted. The UI
escapes every string and then restores only the `<mark>` tags produced by the
OpenSearch highlighter. Result links are scheme-checked and carry
`rel="noopener noreferrer nofollow"`.

---

## Kafka topics

| Topic | Produced by | Consumed by | Purpose |
|---|---|---|---|
| `crawl-jobs` | API | Scheduler | Start/cancel commands for a crawl. |
| `crawl-urls` | Scheduler, workers | Workers (`crawler-workers` group) | The crawl frontier. Workers publish discovered links back here. |
| `crawl-results` | Workers | Scheduler | Per-URL outcome, used for counters and completion detection. |
| `index-pages` | Workers | Indexer (`page-indexers` group) | Extracted pages awaiting indexing. |
| `crawl-dead-letter` | Workers | Operators | URLs that failed permanently or exhausted retries. |

`crawl-urls`, `crawl-results` and `index-pages` get `KAFKA_TOPIC_PARTITIONS`
(default 12) partitions — the partition count is the ceiling on consumer
parallelism, so it must be at least `replicas × CRAWLER_CONCURRENCY`. Messages
are keyed by normalized URL, which spreads work evenly and keeps retries of the
same URL on one partition.

Example `crawl-urls` message:

```json
{
  "crawl_id": "8f14e45f-ceea-467a-9b7c-2f0a6f6d1b23",
  "url": "https://example.com/about",
  "normalized_url": "https://example.com/about",
  "domain": "example.com",
  "parent_url": "https://example.com/",
  "depth": 1,
  "max_depth": 2,
  "max_pages": 100,
  "allowed_domains": ["example.com"],
  "attempt": 0,
  "not_before": "2024-05-01T12:00:04Z",
  "created_at": "2024-05-01T12:00:00Z"
}
```

---

## Database schema

```
crawls
  id UUID PK                     status TEXT (queued|running|completed|failed|cancelled)
  seed_urls TEXT[]               allowed_domains TEXT[]
  max_depth INT                  max_pages INT
  pages_discovered/crawled/failed/indexed INT
  error TEXT
  created_at / started_at / completed_at / updated_at TIMESTAMPTZ

urls
  id BIGSERIAL PK                crawl_id UUID FK → crawls
  url TEXT                       normalized_url TEXT
  domain TEXT                    parent_url TEXT
  status TEXT (pending|crawling|crawled|failed|skipped|dead_letter)
  depth INT                      http_status INT     content_type TEXT
  retry_count INT                last_error TEXT
  discovered_at / crawled_at / updated_at TIMESTAMPTZ
  UNIQUE (crawl_id, normalized_url)          ← durable deduplication
  INDEX (crawl_id, status), (domain), partial (status, updated_at) for stale jobs

pages
  id BIGSERIAL PK                url_id BIGINT FK → urls    crawl_id UUID FK → crawls
  url / normalized_url / domain TEXT
  title / description TEXT       headings TEXT[]
  text_content TEXT              word_count INT
  http_status INT                content_type TEXT
  content_hash TEXT              crawled_at / indexed_at TIMESTAMPTZ
  UNIQUE (url_id)                            ← re-crawls update in place
  INDEX (crawl_id), (content_hash), (domain)

workers
  id TEXT PK                     status TEXT (alive|stale|stopped)
  hostname / current_job TEXT
  processed_jobs / failed_jobs BIGINT
  started_at / last_heartbeat TIMESTAMPTZ
```

Migrations live in `migrations/`, are embedded in the binary and applied by the
API at start-up under an advisory lock.

---

## Running locally

### Prerequisites

| Tool | Version | Needed for |
|---|---|---|
| Docker Engine + Compose v2 | 24+ / `docker compose` | Running the whole stack. This is the only hard requirement. |
| Go | 1.24+ | Running unit/integration/E2E tests or building binaries outside Docker |
| Node.js + npm | 22+ | Developing the UI outside Docker |
| `curl` and `jq` | any | The example commands below (optional) |

Resources: about **4 GB of free RAM** and 5 GB of disk. OpenSearch is the hungry
one; if Docker Desktop is capped at 2 GB the OpenSearch container will be killed
on start-up.

Ports used on the host: `3000`, `3001`, `5432`, `6379`, `8080`, `8082`, `8090`,
`9090`, `9200`, `29092`. Make sure none of them are already taken.

---

### Step 1 — Get the code

```bash
git clone <this-repo>
cd web-crawler
```

### Step 2 — (Optional) create a .env file

Every default in `.env.example` already works with Docker Compose, so this step
is only needed if you want to change something.

```bash
cp .env.example .env
```

```powershell
# Windows PowerShell
Copy-Item .env.example .env
```

### Step 3 — Start everything

```bash
docker compose up --build
```

This builds six images (five Go services + the UI) and starts them alongside
Kafka, PostgreSQL, Redis, OpenSearch, Prometheus, Grafana and the bundled test
site. Add `-d` to run detached.

To start with more crawler workers straight away:

```bash
docker compose up --build --scale crawler-worker=5
```

**First run takes a few minutes** (Go module downloads, npm install, OpenSearch
bootstrap). Subsequent starts take about 60–90 seconds.

### Step 4 — Wait until the stack is healthy

```bash
docker compose ps
```

Wait until `api`, `scheduler`, `crawler-worker`, `indexer`, `search` and `ui` all
report `healthy`/`running`. Then confirm the API agrees:

```bash
curl -s http://localhost:8080/api/v1/health | jq
```

```json
{
  "status": "ok",
  "service": "api",
  "checks": {
    "postgres": "ok",
    "redis": "ok",
    "kafka": "ok",
    "search_service": "ok",
    "prometheus": "ok"
  }
}
```

`"status": "ok"` means you are ready. If it says `degraded`, the failing
dependency is named in `checks` — see [Troubleshooting](#troubleshooting).

### Step 5 — Open the UI

<http://localhost:3001>

| Service | URL |
|---|---|
| **Web UI** | **http://localhost:3001** |
| REST API | http://localhost:8080/api/v1 |
| OpenAPI spec | http://localhost:8080/openapi.yaml |
| Search service | http://localhost:8082/api/v1/search |
| Test site (crawl target) | http://localhost:8090 |
| Prometheus | http://localhost:9090 |
| Grafana | http://localhost:3000 (anonymous viewer, admin/admin) |
| OpenSearch | http://localhost:9200 |

### Step 6 — Run your first crawl

**From the UI:** go to **New crawl**, enter `http://test-site/` as the seed URL,
set depth `2` and max pages `25`, then submit. You are redirected to the crawl
details page, which polls until the crawl completes.

> Use `http://test-site/` (the container hostname), not `http://localhost:8090`.
> The *workers* do the fetching, and inside the Docker network the site is
> reachable as `test-site`.

**From the command line:**

```bash
curl -X POST http://localhost:8080/api/v1/crawls \
  -H 'Content-Type: application/json' \
  -d '{"seed_urls":["http://test-site/"],"max_depth":2,"max_pages":25}'
```

```powershell
# Windows PowerShell
curl.exe -X POST http://localhost:8080/api/v1/crawls `
  -H "Content-Type: application/json" `
  -d '{\"seed_urls\":[\"http://test-site/\"],\"max_depth\":2,\"max_pages\":25}'
```

Watch it progress (substitute the `crawl_id` from the response):

```bash
curl -s http://localhost:8080/api/v1/crawls/<crawl_id> | jq
```

### Step 7 — Search what was crawled

Indexing is asynchronous, so give it a few seconds after the crawl completes.

```bash
curl -s 'http://localhost:8080/api/v1/search?q=distributed+systems' | jq
```

Or use the **Search** page in the UI.

### Step 8 — Stop the stack

```bash
docker compose stop          # stop containers, keep data
docker compose down          # stop and remove containers, keep volumes
docker compose down -v       # stop and delete all data (fresh start next time)
```

---

### Shortcut: the Makefile

If you have `make`, every step above has a target:

```bash
make docker-up WORKERS=5   # build and start detached with 5 crawler workers
make health                # check the API health endpoint
make demo                  # crawl the bundled test site, then search it
make logs                  # follow logs from all services
make logs-workers          # follow crawler worker logs only
make ps                    # container status
make scale WORKERS=8       # change the worker count on a running stack
make docker-down           # stop and delete volumes
```

Run `make help` for the full list.

---

### Running services outside Docker (development)

Useful when iterating on one service. Start the infrastructure in Docker and run
the Go service on the host:

```bash
# 1. Infrastructure only
docker compose up -d kafka postgres redis opensearch prometheus test-site

# 2. Point the service at the host-exposed ports and run it
export KAFKA_BROKERS=localhost:29092
export POSTGRES_URL="postgres://crawler:crawler@localhost:5432/crawler?sslmode=disable"
export REDIS_URL=redis://localhost:6379/0
export OPENSEARCH_URL=http://localhost:9200
export PROMETHEUS_URL=http://localhost:9090
export CRAWLER_ALLOW_PRIVATE_HOSTS=true

go run ./cmd/api          # then ./cmd/scheduler, ./cmd/crawler-worker, ...
```

```powershell
# Windows PowerShell equivalents
$env:KAFKA_BROKERS = "localhost:29092"
$env:POSTGRES_URL  = "postgres://crawler:crawler@localhost:5432/crawler?sslmode=disable"
$env:REDIS_URL     = "redis://localhost:6379/0"
$env:OPENSEARCH_URL = "http://localhost:9200"
$env:PROMETHEUS_URL = "http://localhost:9090"
$env:CRAWLER_ALLOW_PRIVATE_HOSTS = "true"

go run ./cmd/api
```

Note the broker port is `29092` from the host and `9092` from inside the Docker
network — Kafka advertises a separate listener for each.

For the UI:

```bash
cd web
npm install
npm run dev     # http://localhost:5173, proxies /api to localhost:8080
```

---

### Troubleshooting

| Symptom | Cause and fix |
|---|---|
| `health` reports `"opensearch"` or the search service as failing | OpenSearch was killed for lack of memory. Give Docker at least 4 GB, or lower `OPENSEARCH_JAVA_OPTS` in `docker-compose.yml`. |
| Services restart in a loop at start-up | They are waiting for Kafka or PostgreSQL. Check with `docker compose logs kafka postgres`. They retry automatically; give it a minute. |
| `port is already allocated` | Another process owns one of the ports listed above. Stop it, or change the host port in `docker-compose.yml`. |
| Crawl stays `queued` | The scheduler is not running or cannot reach Kafka: `docker compose logs scheduler`. |
| Crawl completes with 0 pages crawled | The seed URL is not reachable from inside the network. Use `http://test-site/`, not `localhost`. |
| Pages crawled but search returns nothing | Indexing is asynchronous; wait a few seconds. If it persists, check `docker compose logs indexer`. |
| Dashboard charts show "Metrics unavailable" | Prometheus is down or still starting. Counters keep working because they come from PostgreSQL. |
| Crawling a public site is refused | `CRAWLER_ALLOW_PRIVATE_HOSTS` only affects private ranges. Check `docker compose logs crawler-worker` for a robots.txt or rate-limit message. |
| Everything is in a strange state | `docker compose down -v && docker compose up --build` for a clean slate. |


---

## Scaling workers

```bash
docker compose up --build --scale crawler-worker=5
```

or, on a running stack:

```bash
make scale WORKERS=8
```

What actually happens:

1. Each replica joins the `crawler-workers` consumer group and is assigned a
   disjoint subset of the 12 `crawl-urls` partitions — no URL is processed twice
   because two workers are running.
2. Deduplication state lives in Redis, so all replicas share one view of what
   has already been claimed.
3. The per-domain token bucket is also in Redis: five workers hitting
   `example.com` share the same `CRAWLER_RATE_LIMIT` budget rather than
   multiplying it by five.
4. PostgreSQL stays consistent because every write is an idempotent upsert
   guarded by a unique constraint.

Throughput scales until you hit the partition count, the per-domain rate limit,
or PostgreSQL write capacity — whichever comes first.

Verify the fleet:

```bash
curl -s http://localhost:8080/api/v1/workers | jq '.alive, [.workers[].worker_id]'
```

---

## API examples

Submit a crawl:

```bash
curl -X POST http://localhost:8080/api/v1/crawls \
  -H 'Content-Type: application/json' \
  -d '{
        "seed_urls": ["http://test-site/"],
        "max_depth": 2,
        "max_pages": 50
      }'
```

```json
{
  "crawl_id": "3f7b1c0e-9b3a-4f0d-8a21-4d2a1f6e5c77",
  "status": "queued",
  "seed_urls": ["http://test-site/"],
  "max_depth": 2,
  "max_pages": 50
}
```

Restrict a crawl to specific domains:

```bash
curl -X POST http://localhost:8080/api/v1/crawls \
  -H 'Content-Type: application/json' \
  -d '{
        "seed_urls": ["https://example.com"],
        "max_depth": 3,
        "max_pages": 1000,
        "allowed_domains": ["example.com"]
      }'
```

Check progress:

```bash
curl -s http://localhost:8080/api/v1/crawls/3f7b1c0e-9b3a-4f0d-8a21-4d2a1f6e5c77 | jq
```

```json
{
  "id": "3f7b1c0e-9b3a-4f0d-8a21-4d2a1f6e5c77",
  "status": "running",
  "pages_discovered": 250,
  "pages_crawled": 150,
  "pages_failed": 12,
  "pages_indexed": 140,
  "pages_pending": 88,
  "pages_crawling": 4
}
```

List crawled pages, cancel, list workers, health:

```bash
curl -s "http://localhost:8080/api/v1/crawls/$ID/pages?limit=20" | jq '.pages[].url'
curl -X POST "http://localhost:8080/api/v1/crawls/$ID/cancel"
curl -s http://localhost:8080/api/v1/workers | jq
curl -s http://localhost:8080/api/v1/health | jq
```

Full specification: [`web/openapi.yaml`](web/openapi.yaml), also served at
`/openapi.yaml`.

---

## Search examples

```bash
curl -s 'http://localhost:8080/api/v1/search?q=distributed+systems' | jq
```

```json
{
  "query": "distributed systems",
  "total": 42,
  "page": 1,
  "page_size": 10,
  "took_ms": 7,
  "results": [
    {
      "url": "http://test-site/about",
      "title": "About Acme Robotics",
      "domain": "test-site",
      "snippet": "…founded by a group of <mark>distributed</mark> <mark>systems</mark> engineers…",
      "score": 4.83,
      "crawled_at": "2024-05-01T12:00:31Z"
    }
  ]
}
```

```bash
# pagination
curl -s 'http://localhost:8080/api/v1/search?q=robots&page=2&page_size=5'

# restrict to one domain
curl -s 'http://localhost:8080/api/v1/search?q=warehouse&domain=test-site'

# restrict to one crawl
curl -s "http://localhost:8080/api/v1/search?q=warehouse&crawl_id=$ID"
```

Ranking is OpenSearch BM25 over a `multi_match` with field boosts
(`title^4`, `headings^2`, `description^1.5`, `content`), English stemming and
stop-words, plus `<mark>` highlighting. The UI escapes all crawled text and
re-allows only those `<mark>` tags.

---

## Configuration

Nothing about the infrastructure is hardcoded; see [`.env.example`](.env.example)
for the full list. The knobs that matter most:

| Variable | Default | Meaning |
|---|---|---|
| `KAFKA_BROKERS` | `localhost:9092` | Broker list. |
| `POSTGRES_URL` / `REDIS_URL` / `OPENSEARCH_URL` | localhost | Dependency endpoints. |
| `KAFKA_TOPIC_PARTITIONS` | `12` | Upper bound on crawl parallelism. |
| `CRAWLER_CONCURRENCY` | `4` | Kafka readers per worker process. |
| `CRAWLER_RATE_LIMIT` / `_BURST` | `2` / `4` | Requests per second per domain, fleet-wide. |
| `CRAWLER_MAX_DEPTH` / `_MAX_PAGES` | `3` / `500` | Defaults when the request omits them. |
| `CRAWLER_MAX_RETRIES` | `3` | Attempts before the dead-letter topic. |
| `CRAWLER_MAX_RESPONSE_SIZE` | `2 MiB` | Hard download cap. |
| `CRAWLER_RESPECT_ROBOTS` | `true` | robots.txt enforcement. |
| `CRAWLER_ALLOW_PRIVATE_HOSTS` | `false` | SSRF guard. Compose sets `true` so the bundled test site is reachable. |
| `REDIS_DEDUP_TTL` | `168h` | How long a URL claim is remembered. |
| `INDEXER_BATCH_SIZE` / `_FLUSH_INTERVAL` | `50` / `2s` | Bulk indexing behaviour. |

---

## Observability

**Structured JSON logs** on stdout, with `timestamp`, `level`, `service`,
`instance_id` and, where relevant, `worker_id`, `crawl_id`, `url`,
`request_id`:

```json
{"timestamp":"2024-05-01T12:00:31Z","level":"INFO","service":"crawler-worker",
 "instance_id":"crawler-worker-7c2f","worker_id":"crawler-worker-7c2f",
 "crawl_id":"3f7b1c0e","url":"http://test-site/about","http_status":200,
 "word_count":184,"links_enqueued":3,"msg":"page crawled successfully"}
```

**Prometheus metrics** on `:9100/metrics` for every service:

- Crawler — `pages_crawled_total`, `pages_failed_total{reason}`,
  `pages_skipped_total{reason}`, `crawl_latency_seconds`,
  `http_requests_total{status_class}`, `http_request_errors_total{reason}`,
  `urls_discovered_total`, `dedup_hits_total`, `crawl_retries_total`,
  `crawl_dead_letter_total`, `robots_blocked_total`, `rate_limit_requeues_total`
- Kafka — `messages_processed_total`, `messages_failed_total`,
  `messages_published_total`, `consumer_lag{topic,group,partition}`
- Workers — `active_workers`, `worker_jobs_processed_total`,
  `worker_jobs_failed_total`, `worker_heartbeat_age_seconds`
- Indexer — `pages_indexed_total`, `indexing_errors_total`,
  `indexing_latency_seconds`, `indexing_skipped_total`
- Search — `search_requests_total`, `search_latency_seconds`,
  `search_errors_total`
- API — `api_requests_total{method,route,status}`,
  `api_request_duration_seconds`

**Grafana** auto-provisions the *Distributed Crawler Overview* dashboard
(crawl throughput, failures by reason, Kafka lag, active workers, indexing
throughput and latency, search latency).

---

## Testing

```bash
make test-unit          # fast, no infrastructure needed
make test-integration   # requires the docker stack
make test-e2e           # requires the docker stack
make test-all
make cover
```

Without `make`, the equivalent commands are:

```bash
# Unit tests: no infrastructure required
go test -race -count=1 ./...

# Integration and end-to-end tests: start the stack first
docker compose up --build -d
go test -race -count=1 -tags=integration -timeout 10m ./tests/integration/...
go test -count=1 -tags=e2e -timeout 15m -v ./tests/e2e/...

# Frontend
cd web && npm install && npm run build
```

> On Windows, `-race` needs a C toolchain (for example MinGW-w64). Without one,
> drop the flag: `go test -count=1 ./...`.

The integration and E2E tests read their endpoints from the environment and
default to the ports Compose publishes (`localhost:29092` for Kafka,
`localhost:5432`, `localhost:6379`, `localhost:9200`, `localhost:8080`). Set
`API_URL` or `TEST_SITE_URL` to point the E2E test somewhere else. Any component
that is unreachable causes its tests to skip rather than fail, unless
`INTEGRATION_REQUIRE_INFRA=1` is set, in which case they fail.

> If another PostgreSQL is already listening on `localhost:5432` (common on
> Windows), the integration tests reach it instead of the Compose database and
> fail authentication. Stop that service or point `POSTGRES_URL` elsewhere.

**Continuous integration** ([`.github/workflows/ci.yml`](.github/workflows/ci.yml))
runs on every push and pull request:

| Job | What it checks |
|---|---|
| Go | `gofmt`, `go vet` (including the tagged suites), build, unit tests with `-race` and coverage |
| Lint | `golangci-lint` with the standard linters ([`.golangci.yml`](.golangci.yml)) |
| Web UI | `npm ci`, TypeScript typecheck, production build |
| Full stack | `docker compose up --build --wait`, then the integration suite (failing, not skipping, if infrastructure is missing) and the end-to-end suite; container logs are dumped on failure |

**Unit tests** (`-race`, no external dependencies): URL normalization and
idempotency, URL validation and SSRF host rules, domain allow-lists,
deduplication key derivation, robots.txt parsing/caching/user-agent groups,
retry classification and exponential backoff with jitter, HTML extraction
(script/style stripping, block separation, link resolution and dedup,
meta-robots, control-character sanitisation), content hashing, crawl state
machine, search query construction, configuration loading, and fetcher limits
(content type, response size, redirect cap, SSRF guard) against `httptest`.

**Integration tests** (`-tags=integration`) run against the real
infrastructure and cover Kafka → worker round trips, worker → PostgreSQL
idempotent upserts, abandoned-job reclamation, worker → Redis atomic
deduplication under 25 concurrent claimers, page-budget enforcement, shared
rate limiting across two limiter instances, and indexer → OpenSearch bulk
write + search + idempotent re-index.

**End-to-end test** (`-tags=e2e`) drives only public interfaces: submit a crawl
of the bundled nginx test site, wait for completion, assert the linked pages
were discovered and the robots-disallowed page was not, wait for indexing, then
search and assert ranked results with scores and highlights. It also covers
input validation, cancellation, worker registration and metrics exposure. The
crawl target is local, so the test never touches the public internet.

Full sequence from a clean checkout:

```bash
make docker-up          # or: docker compose up --build -d
make health             # wait until this reports "status": "ok"
make test-integration
make test-e2e
```

---

## Architecture decisions

**Why Kafka, and not a Redis list or a database queue?**
Consumer groups give work distribution, automatic partition rebalancing when a
worker joins or dies, and durable offsets so a crash replays instead of losing
work. The frontier is also naturally recursive — workers publish discovered
links back to the same topic they consume from — and a partitioned log handles
that fan-out without a coordinator.

**Why Redis if PostgreSQL is the source of truth?**
Deduplication and rate limiting sit on the hot path of every fetch. Doing them
in PostgreSQL means a contended row per crawl and per domain. Redis gives an
atomic claim in well under a millisecond. Redis state is treated as expendable:
if it is flushed, the unique constraint on `urls (crawl_id, normalized_url)`
still prevents duplicate work.

**How deduplication works.**
A single Lua script does two things atomically: check-and-set the dedup key
(`dedup:{crawl_id}:{sha256(normalized_url)[:16]}`, TTL `REDIS_DEDUP_TTL`) and
increment the crawl's page budget. It returns *granted*, *duplicate* or
*budget exhausted*. Twenty-five workers racing on the same URL produce exactly
one winner (covered by an integration test). If publishing to Kafka afterwards
fails, the claim and the budget slot are released so a retry re-discovers the
link instead of losing it.

**How rate limiting works.**
A per-domain token bucket lives in a Redis hash and is refilled lazily inside a
Lua script, so refill-and-consume is one atomic step. Because the bucket is
shared, five workers hitting one domain share one budget instead of getting
five. A worker waits up to `CRAWLER_RATE_MAX_WAIT` for a token; if the domain is
still saturated it republishes the URL to Kafka and moves on to another domain
rather than blocking its partition. `Crawl-delay` from robots.txt overrides the
configured rate for that domain.

**How retries work.**
Failures are classified first: unsupported content types, oversized responses,
bad schemes, blocked hosts and `NXDOMAIN` are permanent and never retried.
Timeouts, connection errors and 408/429/500/502/503/504 are transient. Retries
use exponential backoff (1s, 2s, 4s, 8s…, capped) with full jitter so a fleet
does not synchronise on a struggling origin. Kafka has no delayed delivery, so
the message carries a `not_before` timestamp: short waits are slept inline, long
ones are republished. After `CRAWLER_MAX_RETRIES` the URL is written to
`crawl-dead-letter` and marked `dead_letter` in PostgreSQL.

**How worker failures are handled.**
Workers heartbeat to PostgreSQL every 10s. Before fetching, a worker claims the
URL with a conditional `pending → crawling` update, so if it dies mid-job the
row stays in `crawling`. The scheduler's reconciler finds URLs stuck in
`crawling` for more than two minutes, resets them to `pending` and republishes
them. Recovery is driven by durable state, not by anything held in a worker's
memory. Kafka offsets are not committed until a message has been handled, so an
abrupt exit replays rather than drops. Workers with a stale heartbeat are
marked `stale` and drop out of `active_workers`.

**How lost messages are recovered.**
A consumer retries a failing handler three times, then commits the offset
anyway so one poison message cannot stall a partition. During an
infrastructure outage that can drop a URL whose row is already `pending` in
PostgreSQL. The same happens if a publish fails after its row was written. The
reconciler therefore watches for *stalled* crawls: a running crawl in which no
URL has changed state for two minutes (or twice `CRAWLER_RETRY_MAX_DELAY`,
whichever is longer) cannot be waiting on anything, so its remaining `pending`
URLs are republished. A bare `pending` row is not treated as lost on its own,
because its message may just be queued behind a backlog.

**Why duplicate deliveries are harmless.**
Recovery can republish a URL whose original message is still queued, and Kafka
can redeliver after a crash. Workers therefore only crawl a URL if they win the
conditional `pending → crawling` claim (a worker may re-claim a URL it already
holds, so a handler retry is not mistaken for a duplicate). Any other delivery
of a URL that is in flight or finished is dropped. Requeues for rate limiting,
including robots.txt `Crawl-delay`, put the row back to `pending` first, so the
reconciler never mistakes a requeued URL for an abandoned one.

**Why separate the crawler and the indexer?**
They have different failure modes and different throughput. If OpenSearch is
slow or restarting, crawling should not stop — the backlog simply accumulates on
`index-pages` and drains later. It also lets the indexer batch writes
(`_bulk`), which OpenSearch strongly prefers, without holding up any fetch.

**Why OpenSearch rather than SQL search?**
Ranking, stemming, stop-words, field boosting, highlighting and pagination over
scored results. A SQL `LIKE` scan gives none of these and cannot rank.

**How idempotency is achieved.**
Kafka is at-least-once, so every operation is designed to be replay-safe:
`urls` upserts on `(crawl_id, normalized_url)`, `pages` upserts on `url_id`,
OpenSearch document ids are `sha256(normalized_url)` so a re-index overwrites
instead of duplicating, crawl state transitions are conditional on the current
status, and crawl counters are *derived* from PostgreSQL rather than accumulated
from messages so duplicates cannot inflate them. Content hashes prevent
re-indexing unchanged pages entirely.

**How a crawl knows it is finished.**
When PostgreSQL has no `pending` or `crawling` URLs for it. That single
condition is sufficient because of two ordering rules. Every URL row is written
as `pending` *before* its Kafka message is published, and a worker persists a
page's children *before* marking the page itself `crawled`. Outstanding work is
therefore always visible in the database, and duplicate or lost messages cannot
corrupt the check the way a separately maintained counter could. The check is
an `EXISTS` probe on the `(crawl_id, status)` index, so its cost does not grow
with crawl size. The full per-status count runs once, when the crawl finishes,
and dashboard counters are refreshed by the reconciler rather than on every
result message.

**Why the API owns migrations.**
One service applying migrations under a PostgreSQL advisory lock avoids a race
between concurrently starting replicas, and avoids a separate migration
container in the startup ordering.

**URL normalization rules** (documented in full in `internal/urlutil`): lowercase
scheme and host, drop the default port, drop the fragment, resolve dot segments,
normalize an empty path to `/` and strip trailing slashes elsewhere, canonicalise
percent-encoding, strip credentials, sort query parameters and remove only
well-known tracking parameters (`utm_*`, `fbclid`, `gclid`, …). Query parameters
are deliberately kept, because `?id=1` and `?id=2` are different resources.
Paths are not lowercased, because most servers treat them as case-sensitive.

---

## Security and safety

- Only `http` and `https` are accepted; every other scheme is rejected at parse
  time.
- SSRF protection is enforced twice: on the hostname and again on the resolved
  IP inside the dialer, which defeats DNS rebinding. Loopback, RFC1918,
  link-local, CGNAT and cloud-metadata ranges are blocked unless
  `CRAWLER_ALLOW_PRIVATE_HOSTS=true` (Compose enables it only so the bundled
  test site is reachable).
- Response size, request timeout and redirect count are all capped; redirect
  targets are re-validated at every hop.
- Only HTML content types are downloaded and parsed; nothing is ever executed.
- Extracted text is stripped of control characters and NUL bytes before it
  reaches PostgreSQL.
- The UI HTML-escapes all crawled content and restores only the `<mark>` tags
  produced by the highlighter; result links are scheme-checked and carry
  `rel="noopener noreferrer nofollow"`.
- Request bodies are size-limited and reject unknown fields; crawl requests are
  bounded (≤20 seeds, depth ≤10, pages ≤100000).
- Containers run as a non-root user from a minimal Alpine base.
- The crawler identifies itself with a configurable User-Agent and honours
  robots.txt including `Crawl-delay`.

---

## Graceful shutdown

Every service handles `SIGINT`/`SIGTERM`. Workers stop fetching new messages,
finish the in-flight message using a context detached from the cancellation,
commit its offset, then close Kafka readers, the PostgreSQL pool and the Redis
pool before exiting. HTTP servers drain with `Shutdown` under
`SHUTDOWN_TIMEOUT`. Offsets are never committed for work that was not completed.

---

## Limitations

This is an MVP. It deliberately does not attempt:

- **No JavaScript rendering.** Pages are fetched with an HTTP client, not a
  headless browser, so SPA content is invisible.
- **No sitemap.xml discovery** — links are found only by parsing anchors.
- **Single-node infrastructure.** Kafka runs one broker, OpenSearch one node
  with `number_of_replicas: 0`. Fine for a laptop, not for durability.
- **No authentication or rate limiting on the public API.** Anyone who can reach
  it can submit crawls.
- **No re-crawl scheduling.** A crawl runs once; there is no freshness policy,
  change-detection loop or crawl budget across runs.
- **Politeness is per-hostname, not per-IP or per-registrable-domain.** Many
  subdomains behind one server can still exceed a polite total rate.
- **No IDNA/punycode folding** in normalization; internationalised domains are
  compared as written.
- **Content deduplication is per URL, not per content hash.** Two URLs with
  identical content are indexed as two documents (the hash is stored, and used
  to skip re-indexing the same URL).
- **No distributed tracing.** Logs carry correlation ids, but there is no
  OpenTelemetry span propagation.
- **Dead-letter messages are not automatically reprocessed**; the topic is for
  inspection.
- **The search UI is intentionally minimal** — the effort went into the backend
- **The UI has no authentication and no dark mode**, and its dashboard charts
  depend on Prometheus being reachable

---

## Project layout

```
.
├── cmd/
│   ├── api/                REST API
│   ├── scheduler/          crawl lifecycle owner
│   ├── crawler-worker/     the scalable crawl tier
│   ├── indexer/            Kafka → OpenSearch
│   └── search/             query service
├── internal/
│   ├── api/                HTTP handlers, request validation, embedded OpenAPI
│   ├── bootstrap/          shared start-up: config, signals, topics
│   ├── cache/              Redis: dedup claim, budget, cancellation, robots cache
│   ├── config/             environment-driven configuration
│   ├── crawler/            fetcher, extractor, retry policy, worker loop
│   ├── httpx/              JSON helpers, middleware, graceful serving
│   ├── indexer/            batching indexer service
│   ├── logging/            structured JSON logging
│   ├── messaging/          Kafka producer, consumer groups, batch consumer
│   ├── metrics/            Prometheus instrumentation
│   ├── models/             domain entities + Kafka message contracts
│   ├── promapi/            allow-listed Prometheus query client
│   ├── ratelimit/          distributed token bucket
│   ├── robots/             robots.txt fetching, parsing, caching
│   ├── scheduler/          job handling, completion, reconciliation
│   ├── search/             search HTTP service
│   ├── searchindex/        OpenSearch client, mappings, query builder
│   ├── store/              PostgreSQL persistence, stats, migrations runner
│   └── urlutil/            normalization, validation, SSRF rules
├── migrations/             embedded SQL schema
├── deployments/
│   ├── prometheus/         scrape configuration
│   └── grafana/            datasource + dashboard provisioning
├── tests/
│   ├── integration/        component tests against real infrastructure
│   └── e2e/                full pipeline acceptance test
├── test-site/              deterministic nginx crawl target
├── web/                    React + TypeScript UI (own Dockerfile and nginx)
├── Dockerfile              multi-stage, one image per Go service
├── docker-compose.yml
├── Makefile
└── .env.example
```

---

## License

MIT — see [LICENSE](LICENSE)