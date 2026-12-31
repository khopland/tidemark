import type { Overview, Partition } from '@/api/types';
import { feed, partition } from '@/test-feeds';
import { agreement, feedState, lag } from './feeds';
import { lineage } from './lineage';
import { addSample, lags, MOST_SAMPLES, rates, type Sample } from './trend';
import { formatEntry, formatRelativeTime, shortError } from './utils';

const failing = partition({ failingSince: '2026-12-31T10:00:00Z', failures: 1 });
const paused = partition({ paused: true, partitionPaused: true });
const completed = partition({ completed: true });

describe('the state of a feed', () => {
  it('is what matters most about it', () => {
    expect(feedState(feed())).toBe('ACTIVE');
    expect(feedState(feed({ partitions: [partition(), failing, paused] }))).toBe('FAILING');
    expect(feedState(feed({ partitions: [partition(), paused] }))).toBe('PARTLY PAUSED');
    expect(feedState(feed({ partitions: [completed, paused] }))).toBe('PAUSED');
    expect(feedState(feed({ partitions: [completed, partition()] }))).toBe('ACTIVE');
    expect(feedState(feed({ partitions: [completed] }))).toBe('COMPLETED');
    expect(feedState(feed({ partitions: [] }))).toBe('WAITING');
  });

  it('is paused when all of it is, even if it failed before', () => {
    expect(feedState(feed({ paused: true, partitions: [{ ...failing, paused: true }] }))).toBe('PAUSED');
  });
});

it('knows the lag of the partitions that tell it', () => {
  expect(lag(feed({ partitions: [partition({ lag: 2 }), partition({ lag: null })] }))).toBe(2);
  expect(lag(feed({ partitions: [partition({ lag: null })] }))).toBeNull();
});

it('never rounds a shadow with differences up to the same', () => {
  const shadow = (ingested: number, shadowDiffs: number) => agreement(feed({ shadowDiffs, partitions: [partition({ ingested })] }));
  expect(shadow(1_000_000, 1)).toBe('99.99%');
  expect(shadow(100, 0)).toBe('100%');
  expect(shadow(0, 0)).toBeNull();
});

describe('the trend', () => {
  const at = (seconds: number, ingested: number, of: Partial<Partition> = {}) =>
    ({ at: new Date(seconds * 1000).toISOString(), feeds: [feed({ partitions: [partition({ ingested, ...of })] })] }) as Overview;
  const samples = (...overviews: Overview[]) => overviews.reduce<Sample[]>(addSample, []);

  it('is the entries between two refreshes, however far apart', () => {
    expect(rates(samples(at(0.001, 10), at(2.001, 30), at(12.001, 80))).map((p) => p.value)).toEqual([10, 5]);
  });

  it('does not go below zero when a feed is reset', () => {
    expect(rates(samples(at(1, 100), at(2, 5))).map((p) => p.value)).toEqual([0]);
  });

  it('leaves out a lag that is not known, and the same overview twice', () => {
    const all = samples(at(1, 0, { lag: 4 }), at(1, 0, { lag: 4 }), at(2, 0, { lag: null }), at(3, 0, { lag: 6 }));
    expect(all).toHaveLength(3);
    expect(lags(all, 'orders').map((p) => p.value)).toEqual([4, 6]);
  });

  it('forgets the oldest', () => {
    expect(samples(...Array.from({ length: MOST_SAMPLES + 5 }, (_, i) => at(i + 1, i)))).toHaveLength(MOST_SAMPLES);
  });
});

describe('the lineage', () => {
  it('puts a feed to the right of all that it reads from', () => {
    const { nodes, edges } = lineage([
      feed({ name: 'orders' }),
      feed({ name: 'payments', upstreams: ['orders'] }),
      feed({ name: 'inventory', upstreams: ['orders'] }),
      feed({ name: 'shipments', upstreams: ['payments', 'inventory'] }),
      feed({ name: 'alone' }),
    ]);
    const x = (name: string) => nodes.find((n) => n.id === name)!.position.x;
    expect(edges).toHaveLength(4);
    expect(nodes).toHaveLength(4);
    expect(x('payments')).toBe(x('inventory'));
    expect(x('orders')).toBeLessThan(x('payments'));
    expect(x('payments')).toBeLessThan(x('shipments'));
  });

  it('shows a baseline that is no feed here, and survives a circle', () => {
    const { nodes } = lineage([feed({ name: 'v2', shadowOf: 'legacy', upstreams: ['legacy'] }), feed({ name: 'a', upstreams: ['a'] })]);
    expect(nodes.find((n) => n.id === 'legacy')!.data.feed).toBeUndefined();
    expect(nodes.map((n) => n.id)).toContain('a');
  });
});

describe('text', () => {
  it('leaves out packages, and an exception that says nothing', () => {
    expect(shortError('java.lang.IllegalStateException: no')).toBe('IllegalStateException: no');
    expect(shortError('io.github.khopland.tidemark.FeedPoller$DeadLetterOutcomeException: refused')).toBe('refused');
    expect(shortError('connect to db.example.com failed')).toBe('connect to db.example.com failed');
  });

  it('indents JSON without changing its numbers', () => {
    expect(formatEntry('{"id":9007199254740993,"tags":[],"a":{"b":"x, {y}"}}')).toBe(
      '{\n  "id": 9007199254740993,\n  "tags": [],\n  "a": {\n    "b": "x, {y}"\n  }\n}',
    );
    expect(formatEntry('JdbcRow[cursor=1]')).toBe('JdbcRow[cursor=1]');
  });

  it('tells times before and after now', () => {
    const now = Date.parse('2026-12-31T12:00:00Z');
    expect(formatRelativeTime('2026-12-31T11:58:30Z', now)).toBe('1m ago');
    expect(formatRelativeTime('2026-12-31T14:00:00Z', now)).toBe('in 2h');
    expect(formatRelativeTime(null, now)).toBe('—');
  });
});
