/**
 * Search snippets and titles come from crawled pages, so they are untrusted.
 * OpenSearch wraps matched terms in <mark>. Everything is escaped first and
 * only those tags are restored, which makes highlighting safe to render.
 */
const ESCAPE_MAP: Record<string, string> = {
  '&': '&amp;',
  '<': '&lt;',
  '>': '&gt;',
  '"': '&quot;',
  "'": '&#39;',
};

export function escapeHtml(value: string): string {
  return value.replace(/[&<>"']/g, (char) => ESCAPE_MAP[char] ?? char);
}

export function highlightToHtml(value: string | undefined | null): string {
  if (!value) return '';
  return escapeHtml(value)
    .replaceAll('&lt;mark&gt;', '<mark>')
    .replaceAll('&lt;/mark&gt;', '</mark>');
}

/** Returns the URL only if it is a safe http(s) link. */
export function safeHref(raw: string): string | null {
  try {
    const url = new URL(raw);
    return url.protocol === 'http:' || url.protocol === 'https:' ? url.href : null;
  } catch {
    return null;
  }
}
