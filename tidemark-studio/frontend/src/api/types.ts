/** What {@code TidemarkStudio} answers. Times are ISO 8601. */

export interface Overview {
  health: 'UP' | 'DEGRADED' | 'DOWN' | 'STOPPED';
  running: boolean;
  schema: string;
  /** The clock of the database, or null when the feeds don't run. */
  at: string | null;
  /** Why the database couldn't be asked. */
  error: string | null;
  problems: Problem[];
  feeds: Feed[];
}

export interface Problem {
  feed: string;
  partition: string | null;
  kind: 'FAILING' | 'PAUSED';
  effect: 'IGNORE' | 'DEGRADED' | 'DOWN';
  since: string;
  detail: string | null;
}

export interface Pause {
  pausedAt: string | null;
  pausedReason: string | null;
  pausedBy: string | null;
}

export interface Feed extends Pause {
  name: string;
  paused: boolean;
  source: string | null;
  deduplicated: boolean;
  pollIntervalMs: number | null;
  poisonPolicy: string | null;
  direction: string;
  priority: string;
  commitLanes: number;
  effectivePageSize: number;
  deadLetters: number;
  shadowOf: string | null;
  shadowDiffs: number;
  upstreams: string[];
  partitions: Partition[];
}

export interface Partition extends Pause {
  name: string;
  /** It is paused, or its whole feed is. */
  paused: boolean;
  /** It is paused on its own. */
  partitionPaused: boolean;
  ingested: number;
  rejected: number;
  failures: number;
  /** Null when the source can't tell. */
  lag: number | null;
  cursor: string | null;
  lastError: string | null;
  failingSince: string | null;
  lastPolledAt: string | null;
  lastMovedAt: string | null;
  completed: boolean;
  completedAt: string | null;
}

export interface DeadLetter {
  id: number;
  partition: string;
  cursor: string | null;
  retryable: boolean;
  error: string;
  failedAt: string;
}

export interface ParkedKey {
  id: number;
  partition: string;
  shardKey: string;
  cursor: string | null;
  attempts: number;
  error: string;
  parkedAt: string;
  nextRetryAt: string;
}

export interface ShadowDiff {
  id: number;
  baseline: string;
  partition: string;
  cursor: string | null;
  baselineHash: string;
  shadowHash: string;
  detail: string | null;
  detectedAt: string;
}

export interface Replay {
  id: string;
  partition: string;
  state: 'RUNNING' | 'COMPLETED' | 'CANCELLED';
  from: string;
  to: string;
  cursor: string;
  replayed: number;
  createdAt: string;
  finishedAt: string | null;
}

export interface HistoryEntry {
  id: number;
  partition: string | null;
  action: string;
  detail: string | null;
  occurredAt: string;
}

export interface PeekPage {
  partition: string;
  from: string;
  next: string;
  more: boolean;
  entries: string[];
}

export type Params = Record<string, string | undefined>;

export interface ActionResult {
  ok: boolean;
  retried?: number | boolean;
  discarded?: number;
  cleared?: number;
}
