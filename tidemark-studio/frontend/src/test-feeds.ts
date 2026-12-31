import type { Feed, Partition } from '@/api/types';

export function partition(of: Partial<Partition> = {}): Partition {
  return {
    name: '0', paused: false, partitionPaused: false, ingested: 0, rejected: 0, failures: 0, lag: 0, cursor: null, lastError: null,
    failingSince: null, lastPolledAt: null, lastMovedAt: null, completed: false, completedAt: null, pausedAt: null, pausedReason: null,
    pausedBy: null, ...of,
  };
}

export function feed(of: Partial<Feed> = {}): Feed {
  return {
    name: 'orders', paused: false, source: null, deduplicated: false, pollIntervalMs: 1000, poisonPolicy: 'HALT', direction: 'FORWARD',
    priority: 'NORMAL', commitLanes: 1, effectivePageSize: 500, deadLetters: 0, shadowOf: null, shadowDiffs: 0, upstreams: [],
    partitions: [partition()], pausedAt: null, pausedReason: null, pausedBy: null, ...of,
  };
}
