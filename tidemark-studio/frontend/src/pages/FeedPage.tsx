import { Link, useNavigate } from '@tanstack/react-router';
import { ArrowLeft, FastForward, PauseCircle, RefreshCw, XCircle } from 'lucide-react';
import type { ReactNode } from 'react';
import { api } from '@/api/client';
import type { Feed } from '@/api/types';
import { agreement, feedState, ingested, lag } from '@/lib/feeds';
import { useAction, useOfFeed, useOverview, useTrend } from '@/lib/queries';
import { lags, rates } from '@/lib/trend';
import { count, formatDurationMs, formatNumber, formatRate } from '@/lib/utils';
import { Button } from '@/components/ui/button';
import { Card } from '@/components/ui/card';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { ActionDialog } from '@/components/studio/ActionDialog';
import { Ago, Empty, ErrorText, Loaded, PageTitle } from '@/components/studio/bits';
import { PauseButton } from '@/components/studio/PauseButton';
import { StatusBadge } from '@/components/studio/StatusBadge';
import { TrendCard } from '@/components/studio/TrendCard';
import { DeadLetters } from './feed/DeadLetters';
import { History } from './feed/History';
import { ParkedKeys } from './feed/ParkedKeys';
import { Partitions } from './feed/Partitions';
import { Peek } from './feed/Peek';
import { PositionTab } from './feed/PositionTab';
import { Replays } from './feed/Replays';
import { Shadow } from './feed/Shadow';

const TABS = ['partitions', 'dead-letters', 'parked', 'shadow', 'peek', 'replays', 'history', 'position'] as const;

/** So many failing partitions are shown at the top. A source that is gone fails them all. */
const MOST_FAILING = 3;

export type Tab = (typeof TABS)[number];

export function isTab(value: unknown): value is Tab {
  return TABS.includes(value as Tab);
}

export function FeedPage({ name, tab }: { name: string; tab: Tab }) {
  const query = useOverview();
  return (
    <Loaded query={query}>
      {({ feeds }) => {
        const feed = feeds.find((f) => f.name === name);
        return feed ? (
          <FeedDetails feed={feed} tab={tab} />
        ) : (
          <Empty>
            There is no feed <span className="font-mono">{name}</span> here.{' '}
            <Link to="/feeds" className="text-primary hover:underline">
              See those there are
            </Link>
          </Empty>
        );
      }}
    </Loaded>
  );
}

function FeedDetails({ feed, tab }: { feed: Feed; tab: Tab }) {
  const navigate = useNavigate();
  const action = useAction();
  const samples = useTrend();
  // Not part of the overview, and too important to only show in a tab
  const parked = useOfFeed(feed.name, 'parked-keys', api.parkedKeys);

  const tabs: { tab: Tab; label: string; badge?: ReactNode; content: ReactNode }[] = [
    { tab: 'partitions', label: 'Partitions', badge: feed.partitions.length, content: <Partitions feed={feed} /> },
    { tab: 'dead-letters', label: 'Dead letters', badge: feed.deadLetters, content: <DeadLetters feed={feed} /> },
    { tab: 'parked', label: 'Parked keys', badge: parked.data?.length, content: <ParkedKeys feed={feed.name} query={parked} /> },
    ...(feed.shadowOf ? [{ tab: 'shadow' as const, label: 'Shadow', badge: feed.shadowDiffs, content: <Shadow feed={feed} baseline={feed.shadowOf} /> }] : []),
    { tab: 'peek', label: 'Peek', content: <Peek feed={feed} /> },
    { tab: 'replays', label: 'Replays', content: <Replays feed={feed.name} /> },
    { tab: 'history', label: 'History', content: <History feed={feed.name} /> },
    { tab: 'position', label: 'Position', content: <PositionTab feed={feed} /> },
  ];
  const failing = feed.partitions.filter((p) => p.failingSince && !p.paused && !p.completed);

  return (
    <>
      <Link to="/feeds" className="inline-flex items-center gap-1 text-xs text-muted-foreground hover:text-foreground">
        <ArrowLeft className="h-3 w-3" />
        Feeds
      </Link>
      <PageTitle
        title={
          <span className="flex flex-wrap items-center gap-2.5">
            <span className="font-mono wrap-anywhere">{feed.name}</span>
            <StatusBadge state={feedState(feed)} />
          </span>
        }
        actions={
          <>
            <Button
              variant="outline"
              size="sm"
              disabled={action.isPending || feed.paused}
              onClick={() => action.mutate({ feed: feed.name, action: 'poll', done: () => `${feed.name} is being read` })}
            >
              <RefreshCw className="h-3.5 w-3.5" />
              Poll now
            </Button>
            <PauseButton feed={feed.name} paused={feed.paused} variant={feed.paused ? 'default' : 'outline'} />
          </>
        }
      >
        {feed.source}
      </PageTitle>

      {feed.paused && (
        <Card className="flex items-start gap-3 border-l-4 border-l-purple-500 p-3.5 text-xs">
          <PauseCircle className="h-4 w-4 shrink-0 text-purple-500" />
          <p className="wrap-anywhere">
            Paused <Ago at={feed.pausedAt} />
            {feed.pausedBy && ` by ${feed.pausedBy}`}
            {feed.pausedReason && `: ${feed.pausedReason}`}
          </p>
        </Card>
      )}
      {failing.slice(0, MOST_FAILING).map((p) => (
        <Card key={p.name} className="flex flex-wrap items-start gap-3 border-l-4 border-l-red-500 p-3.5">
          <XCircle className="h-4 w-4 shrink-0 text-red-500" />
          <div className="min-w-0 flex-1 space-y-1 text-xs">
            <p>
              Partition <span className="font-mono font-medium">{p.name}</span> has failed {p.failures === 1 ? 'once' : `${formatNumber(p.failures)} times in a row`}. It
              began <Ago at={p.failingSince} />, and it tries again by itself.
            </p>
            {p.lastError && <ErrorText error={p.lastError} />}
          </div>
          <ActionDialog
            title="Skip the entry that fails?"
            description={`The next entry of ${feed.name} that fails, on any partition, becomes a dead letter, and the feed reads on. If it is the source that fails, there is nothing to skip.`}
            confirm="Skip it"
            onConfirm={() =>
              action.mutate({ feed: feed.name, action: 'skip-failing', params: { count: '1' }, done: () => 'The next entry that fails is skipped' })
            }
          >
            <Button variant="outline" size="sm" disabled={action.isPending}>
              <FastForward className="h-3.5 w-3.5" />
              Skip entry
            </Button>
          </ActionDialog>
        </Card>
      ))}

      {failing.length > MOST_FAILING && (
        <p className="text-xs text-muted-foreground">{count(failing.length - MOST_FAILING, 'more partition')} failing, listed below.</p>
      )}

      <Facts feed={feed} />

      <div className="grid gap-4 lg:grid-cols-2">
        <TrendCard
          title="Entries per second"
          description="Since you opened Studio"
          points={rates(samples, feed.name)}
          format={(v) => `${formatRate(v)}/s`}
          color="var(--trend-rate)"
        />
        <TrendCard
          title="Lag"
          description="Entries it has yet to read"
          points={lags(samples, feed.name)}
          format={formatNumber}
          color="var(--trend-lag)"
        />
      </div>

      <Tabs
        value={tabs.some((t) => t.tab === tab) ? tab : 'partitions'}
        onValueChange={(next) =>
          void navigate({ to: '/feeds/$name', params: { name: feed.name }, search: { tab: next as Tab }, replace: true, resetScroll: false })
        }
      >
        <div className="overflow-x-auto">
          <TabsList>
            {tabs.map(({ tab: value, label, badge }) => (
              <TabsTrigger key={value} value={value}>
                {label}
                {badge ? <span className="ml-1.5 font-mono text-[10px] tabular-nums opacity-70">{badge}</span> : null}
              </TabsTrigger>
            ))}
          </TabsList>
        </div>
        {tabs.map(({ tab: value, content }) => (
          <TabsContent key={value} value={value}>
            {content}
          </TabsContent>
        ))}
      </Tabs>
    </>
  );
}

function Facts({ feed }: { feed: Feed }) {
  const links = (names: string[]) =>
    names.map((name, i) => (
      <span key={name}>
        {i > 0 && ', '}
        <Link to="/feeds/$name" params={{ name }} className="hover:text-primary hover:underline">
          {name}
        </Link>
      </span>
    ));
  const facts: [string, ReactNode][] = [
    ['Ingested', formatNumber(ingested(feed))],
    ['Lag', formatNumber(lag(feed))],
    ['Direction', feed.direction.toLowerCase().replaceAll('_', ' ')],
    ['Priority', feed.priority.toLowerCase()],
    ['Page size', formatNumber(feed.effectivePageSize)],
    ['Polls every', formatDurationMs(feed.pollIntervalMs)],
    ['A bad entry', feed.poisonPolicy === 'DEAD_LETTER' ? 'becomes a dead letter' : feed.poisonPolicy === 'HALT' ? 'halts the partition' : '—'],
    ['Deduplicates', feed.deduplicated ? 'yes' : 'no'],
  ];
  if (feed.commitLanes > 1) facts.push(['Commit lanes', feed.commitLanes]);
  if (feed.shadowOf) facts.push(['Agrees with baseline', agreement(feed) ?? '—']);
  if (feed.upstreams.length > 0) facts.push(['Reads from', links(feed.upstreams)]);
  return (
    <Card className="flex flex-wrap gap-x-8 gap-y-3 p-4">
      {facts.map(([label, value]) => (
        <div key={label}>
          <div className="text-[11px] text-muted-foreground">{label}</div>
          <div className="font-mono text-xs font-medium tabular-nums">{value}</div>
        </div>
      ))}
    </Card>
  );
}
