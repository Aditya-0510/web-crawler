import { config } from '@/config';
import type { ApiError } from '@/types/api';

/** Error thrown for any non-2xx API response. */
export class ApiRequestError extends Error {
  readonly status: number;
  readonly details?: string;

  constructor(message: string, status: number, details?: string) {
    super(message);
    this.name = 'ApiRequestError';
    this.status = status;
    this.details = details;
  }
}

export type QueryValue = string | number | boolean | undefined | null | string[];

function buildUrl(path: string, params?: Record<string, QueryValue>): string {
  const search = new URLSearchParams();

  for (const [key, value] of Object.entries(params ?? {})) {
    if (value === undefined || value === null || value === '') continue;
    if (Array.isArray(value)) {
      for (const item of value) {
        if (item !== '') search.append(key, item);
      }
      continue;
    }
    search.set(key, String(value));
  }

  const query = search.toString();
  return `${config.apiBaseUrl}${path}${query ? `?${query}` : ''}`;
}

interface RequestOptions {
  params?: Record<string, QueryValue>;
  body?: unknown;
  signal?: AbortSignal;
  /** Statuses whose JSON body should be returned instead of throwing. */
  acceptStatuses?: number[];
}

async function request<T>(method: string, path: string, options: RequestOptions = {}): Promise<T> {
  const init: RequestInit = {
    method,
    headers: { Accept: 'application/json' },
    signal: options.signal,
  };

  if (options.body !== undefined) {
    init.headers = { ...init.headers, 'Content-Type': 'application/json' };
    init.body = JSON.stringify(options.body);
  }

  let response: Response;
  try {
    response = await fetch(buildUrl(path, options.params), init);
  } catch (cause) {
    if (cause instanceof DOMException && cause.name === 'AbortError') throw cause;
    throw new ApiRequestError(
      'Cannot reach the API. Is the backend running?',
      0,
      cause instanceof Error ? cause.message : undefined,
    );
  }

  if (response.status === 204) {
    return undefined as T;
  }

  const text = await response.text();
  let payload: unknown = null;
  if (text) {
    try {
      payload = JSON.parse(text);
    } catch {
      payload = null;
    }
  }

  if (!response.ok && !options.acceptStatuses?.includes(response.status)) {
    const apiError = payload as ApiError | null;
    throw new ApiRequestError(
      apiError?.error ?? `Request failed with status ${response.status}`,
      response.status,
      apiError?.details,
    );
  }

  return payload as T;
}

export const apiClient = {
  get: <T>(path: string, params?: Record<string, QueryValue>, signal?: AbortSignal) =>
    request<T>('GET', path, { params, signal }),
  post: <T>(path: string, body?: unknown, signal?: AbortSignal) =>
    request<T>('POST', path, { body, signal }),
  /** GET that treats the listed statuses as successful responses. */
  getTolerant: <T>(path: string, acceptStatuses: number[], signal?: AbortSignal) =>
    request<T>('GET', path, { acceptStatuses, signal }),
};
