/**
 * Resolves the API base URL.
 *
 * Priority:
 *  1. window.__APP_CONFIG__.apiBaseUrl  — injected at container start-up
 *  2. VITE_API_BASE_URL                 — baked in at build time
 *  3. '' (same origin)                  — nginx / the Vite dev server proxies /api
 *
 * The URL is never hardcoded in a component.
 */

declare global {
  interface Window {
    __APP_CONFIG__?: { apiBaseUrl?: string };
  }
}

function resolveApiBaseUrl(): string {
  const runtime = window.__APP_CONFIG__?.apiBaseUrl?.trim();
  if (runtime) return runtime.replace(/\/+$/, '');

  const buildTime = import.meta.env.VITE_API_BASE_URL?.trim();
  if (buildTime) return buildTime.replace(/\/+$/, '');

  return '';
}

export const config = {
  apiBaseUrl: resolveApiBaseUrl(),
  /** How often live views re-fetch, in milliseconds. */
  pollInterval: {
    dashboard: 5_000,
    crawlDetails: 3_000,
    workers: 5_000,
    jobs: 5_000,
  },
} as const;

export const APP_NAME = 'Distributed Crawler';
