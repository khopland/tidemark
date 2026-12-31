import type { Overview } from '@/api/types';
import { ingested, lag } from './feeds';

/** The feeds as they were at one refresh. */
export interface Sample {
  at: number;
  feeds: Record<string, { ingested: number; lag: number | null }>;
}

export interface Point {
  at: number;
  value: number;
}

/** Five minutes at the default refresh, and more at a slower one. */
export const MOST_SAMPLES = 100;

/**
 * What the feeds looked like at each refresh since Studio was opened, oldest first. The server only knows how they are now, so
 * the browser remembers the rest.
 */
export function addSample(earlier: Sample[] | undefined, overview: Overview): Sample[] {
  const samples = earlier ?? [];
  if (!overview.at) return samples;
  const at = Date.parse(overview.at);
  if (at <= (samples.at(-1)?.at ?? 0)) return samples;
  const feeds = Object.fromEntries(overview.feeds.map((f) => [f.name, { ingested: ingested(f), lag: lag(f) }]));
  return [...samples, { at, feeds }].slice(-MOST_SAMPLES);
}

/** Entries a second between the samples, of one feed or of all. */
export function rates(samples: Sample[], feed?: string): Point[] {
  return samples.slice(1).map((sample, i) => {
    const before = samples[i];
    let entries = 0;
    for (const name of feed ? [feed] : Object.keys(sample.feeds)) {
      const now = sample.feeds[name];
      const then = before.feeds[name];
      // Less than before if the feed was reset
      if (now && then) entries += Math.max(0, now.ingested - then.ingested);
    }
    return { at: sample.at, value: (entries * 1000) / (sample.at - before.at) };
  });
}

/** How far behind one feed was, or all together, where that is known. */
export function lags(samples: Sample[], feed?: string): Point[] {
  return samples.flatMap((sample) => {
    const of = feed ? [sample.feeds[feed]] : Object.values(sample.feeds);
    const known = of.map((f) => f?.lag).filter((l) => l != null);
    return known.length === 0 ? [] : [{ at: sample.at, value: known.reduce((sum, l) => sum + l, 0) }];
  });
}
