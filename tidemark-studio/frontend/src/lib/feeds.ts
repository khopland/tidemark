import type { Feed, Partition } from '@/api/types';

export type FeedState = 'ACTIVE' | 'FAILING' | 'PAUSED' | 'PARTLY PAUSED' | 'COMPLETED' | 'WAITING';

export function partitionState(p: Partition): FeedState {
  if (p.completed) return 'COMPLETED';
  if (p.paused) return 'PAUSED';
  return p.failingSince ? 'FAILING' : 'ACTIVE';
}

/** What matters most about a feed. One that is paused as a whole isn't read, so it doesn't fail either. */
export function feedState(f: Feed): FeedState {
  if (f.paused) return 'PAUSED';
  const states = f.partitions.map(partitionState);
  if (states.length === 0) return 'WAITING';
  if (states.includes('FAILING')) return 'FAILING';
  if (states.every((s) => s === 'COMPLETED')) return 'COMPLETED';
  const open = states.filter((s) => s !== 'COMPLETED');
  if (open.every((s) => s === 'PAUSED')) return 'PAUSED';
  return open.includes('PAUSED') ? 'PARTLY PAUSED' : 'ACTIVE';
}

export function ingested(f: Feed): number {
  return f.partitions.reduce((sum, p) => sum + p.ingested, 0);
}

/** How far behind the feed is, as far as its source can tell, or null if it can't for any partition. */
export function lag(f: Feed): number | null {
  const known = f.partitions.map((p) => p.lag).filter((l) => l != null);
  return known.length === 0 ? null : known.reduce((sum, l) => sum + l, 0);
}

export function lastMoved(f: Feed): string | null {
  return latest(f.partitions.map((p) => p.lastMovedAt));
}

function latest(times: (string | null)[]): string | null {
  return times.reduce<string | null>((max, t) => (t && (!max || Date.parse(t) > Date.parse(max)) ? t : max), null);
}

/** How much of what the shadow has read agreed with the baseline, or null if it has read nothing. Never 100 % with a difference. */
export function agreement(f: Feed): string | null {
  const total = ingested(f);
  if (total === 0) return null;
  const share = Math.max(0, 1 - f.shadowDiffs / total);
  return f.shadowDiffs === 0 ? '100%' : `${(Math.floor(share * 10_000) / 100).toFixed(2)}%`;
}
