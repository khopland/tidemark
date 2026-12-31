import { clsx, type ClassValue } from 'clsx';
import { twMerge } from 'tailwind-merge';

export function cn(...inputs: ClassValue[]) {
  return twMerge(clsx(inputs));
}

const NUMBERS = new Intl.NumberFormat('en-US');

export function formatNumber(n: number | null | undefined): string {
  return n == null || Number.isNaN(n) ? '—' : NUMBERS.format(n);
}

/** Entries a second: `0`, `0.4`, `12.5` or `1,240`. */
export function formatRate(perSecond: number): string {
  return NUMBERS.format(Number(perSecond.toFixed(perSecond >= 100 ? 0 : 1)));
}

export function formatDurationMs(ms: number | null | undefined): string {
  if (ms == null) return '—';
  if (ms < 1000) return `${ms} ms`;
  const s = Math.round(ms / 1000);
  if (s < 60) return `${s} s`;
  const m = Math.floor(s / 60);
  if (m < 60) return s % 60 > 0 ? `${m} min ${s % 60} s` : `${m} min`;
  const h = Math.floor(m / 60);
  return m % 60 > 0 ? `${h} h ${m % 60} min` : `${h} h`;
}

/** How long ago something was, or how long it is until then. */
export function formatRelativeTime(iso: string | null | undefined, now = Date.now()): string {
  if (!iso) return '—';
  const at = new Date(iso).getTime();
  if (Number.isNaN(at)) return iso;
  const seconds = Math.round((at - now) / 1000);
  const abs = Math.abs(seconds);
  if (abs < 5) return 'just now';
  const text =
    abs < 60 ? `${abs}s` : abs < 3600 ? `${Math.floor(abs / 60)}m` : abs < 86400 ? `${Math.floor(abs / 3600)}h` : `${Math.floor(abs / 86400)}d`;
  return seconds < 0 ? `${text} ago` : `in ${text}`;
}

export function formatTimestamp(iso: string | null | undefined): string {
  if (!iso) return '';
  const date = new Date(iso);
  return Number.isNaN(date.getTime()) ? iso : date.toISOString().replace('T', ' ').replace(/\.\d+Z$/, ' UTC');
}

/** `1 entry`, `2 entries`. */
export function count(n: number, one: string, many = `${one}s`): string {
  return `${formatNumber(n)} ${n === 1 ? one : many}`;
}

/** An error without the package of its exception, or without the exception if that only says that a handler gave up on an entry. */
export function shortError(error: string): string {
  return error
    .replace(/^(?:[a-z_][\w]*\.)+(?=[A-Z])/, '')
    .replace(/^FeedPoller\$DeadLetterOutcomeException: /, '');
}

/** Indents JSON and leaves every value as it was written: parsing it would change numbers over 2^53. Other text stays as it is. */
export function formatEntry(raw: string): string {
  try {
    const parsed: unknown = JSON.parse(raw);
    if (typeof parsed !== 'object' || parsed === null) return raw;
  } catch {
    return raw;
  }
  let out = '';
  let depth = 0;
  const newLine = () => '\n' + '  '.repeat(depth);
  for (const [token] of raw.matchAll(/"(?:[^"\\]|\\.)*"|\{\s*\}|\[\s*\]|[{}[\],:]|[^\s{}[\],:"]+/g)) {
    if (token === '{' || token === '[') {
      depth++;
      out += token + newLine();
    } else if (token === '}' || token === ']') {
      depth--;
      out += newLine() + token;
    } else if (token === ',') {
      out += token + newLine();
    } else if (token === ':') {
      out += ': ';
    } else {
      out += token.startsWith('{') ? '{}' : token.startsWith('[') ? '[]' : token;
    }
  }
  return out;
}
