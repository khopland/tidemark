import type {
  ActionResult,
  DeadLetter,
  HistoryEntry,
  Overview,
  Params,
  ParkedKey,
  PeekPage,
  Replay,
  ShadowDiff,
} from './types';

/** So many dead letters, parked keys and the like are asked for. */
export const MOST_ISSUES = 100;

/**
 * Where Studio is mounted, whether or not it was opened with a slash at the end. The application decides that and Studio isn't
 * told, so every request has to start with this.
 */
export function basePath(pathname = window.location.pathname): string {
  return pathname.replace(/\/(index\.html)?$/, '');
}

function url(path: string, params: Params = {}): string {
  const query = new URLSearchParams();
  for (const [key, value] of Object.entries(params)) {
    if (value !== undefined && value !== '') query.set(key, value);
  }
  return `${basePath()}/api${path}${query.size > 0 ? `?${query}` : ''}`;
}

async function request<T>(method: 'GET' | 'POST', path: string, params?: Params): Promise<T> {
  const response = await fetch(url(path, params), { method, headers: { Accept: 'application/json' } });
  // An application that has logged you out often sends its login page, and with status 200
  if (!response.headers.get('Content-Type')?.includes('json')) {
    throw new Error(
      response.ok || response.status === 401 || response.status === 403
        ? 'The application did not let this through. Reload the page to log in again.'
        : `The application answered ${response.status}`,
    );
  }
  const body = (await response.json()) as T & { error?: string | null };
  if (!response.ok) throw new Error(body.error || `The application answered ${response.status}`);
  return body;
}

const of = (feed: string, what: string) => `/feeds/${encodeURIComponent(feed)}/${what}`;
const limit = String(MOST_ISSUES);

export const api = {
  overview: () => request<Overview>('GET', '/overview'),
  deadLetters: (feed: string) => request<DeadLetter[]>('GET', of(feed, 'dead-letters'), { limit }),
  parkedKeys: (feed: string) => request<ParkedKey[]>('GET', of(feed, 'parked-keys'), { limit }),
  shadowDiffs: (feed: string) => request<ShadowDiff[]>('GET', of(feed, 'shadow-diffs'), { limit }),
  replays: (feed: string) => request<Replay[]>('GET', of(feed, 'replays')),
  history: (feed: string) => request<HistoryEntry[]>('GET', of(feed, 'history'), { limit }),
  peek: (feed: string, params: Params) => request<PeekPage>('GET', of(feed, 'peek'), params),
  act: (feed: string, action: string, params?: Params) => request<ActionResult>('POST', of(feed, action), params),
};
