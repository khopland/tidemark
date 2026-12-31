import { Link } from '@tanstack/react-router';
import { AlertTriangle, CheckCircle2, Hourglass, Inbox, Layers, Zap } from 'lucide-react';
import { feedState, ingested, lag } from '@/lib/feeds';
import { useOverview, useTrend } from '@/lib/queries';
import { lags, rates } from '@/lib/trend';
import { count, formatNumber, formatRate } from '@/lib/utils';
import { Button } from '@/components/ui/button';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '@/components/ui/card';
import { Empty, Loaded, PageTitle } from '@/components/studio/bits';
import { FeedTable } from '@/components/studio/FeedTable';
import { MetricCard } from '@/components/studio/MetricCard';
import { ProblemCard } from '@/components/studio/ProblemCard';
import { TrendCard } from '@/components/studio/TrendCard';

const MOST_PROBLEMS = 5;

const TILE = 'rounded-lg transition-opacity hover:opacity-80';

export function OverviewPage() {
  const query = useOverview();
  const samples = useTrend();
  const rate = rates(samples);
  const behind = lags(samples);

  return (
    <>
      <PageTitle title="Overview">How fast the feeds are read, how far behind they are, and what needs you.</PageTitle>
      <Loaded query={query}>
        {({ feeds, problems }) => {
          const states = feeds.map(feedState);
          const failing = states.filter((s) => s === 'FAILING').length;
          const paused = states.filter((s) => s === 'PAUSED' || s === 'PARTLY PAUSED').length;
          const deadLetters = feeds.reduce((sum, f) => sum + f.deadLetters, 0);
          const knownLags = feeds.map(lag).filter((l) => l != null);
          return (
            <>
              <div className="grid grid-cols-2 gap-3 lg:grid-cols-5">
                <Link to="/feeds" className={TILE}>
                  <MetricCard
                    label="Feeds"
                    value={formatNumber(feeds.length)}
                    note={paused > 0 ? `${paused} paused` : count(feeds.reduce((sum, f) => sum + f.partitions.length, 0), 'partition')}
                    accent="teal"
                    icon={Layers}
                  />
                </Link>
                <MetricCard
                  label="Entries / s"
                  value={rate.length > 0 ? formatRate(rate.at(-1)!.value) : '—'}
                  note={`${formatNumber(feeds.reduce((sum, f) => sum + ingested(f), 0))} ingested in all`}
                  accent="sky"
                  icon={Zap}
                />
                <MetricCard
                  label="Lag"
                  value={formatNumber(knownLags.length > 0 ? knownLags.reduce((sum, l) => sum + l, 0) : null)}
                  note={knownLags.length < feeds.length ? `Not known for ${count(feeds.length - knownLags.length, 'feed')}` : 'Entries not read yet'}
                  accent="amber"
                  icon={Hourglass}
                />
                <Link to="/feeds" search={{ show: 'dead-letters' }} className={TILE}>
                  <MetricCard
                    label="Dead letters"
                    value={formatNumber(deadLetters)}
                    note={deadLetters > 0 ? 'Passed by, to retry or discard' : 'None'}
                    accent={deadLetters > 0 ? 'red' : 'quiet'}
                    icon={Inbox}
                  />
                </Link>
                <Link to="/feeds" search={{ show: 'failing' }} className={TILE}>
                  <MetricCard
                    label="Failing feeds"
                    value={formatNumber(failing)}
                    note={failing > 0 ? 'Stopped at an error, and trying again' : 'None'}
                    accent={failing > 0 ? 'red' : 'quiet'}
                    icon={AlertTriangle}
                  />
                </Link>
              </div>

              <div className="grid gap-4 lg:grid-cols-2">
                <TrendCard
                  title="Entries per second"
                  description="All feeds, since you opened Studio"
                  points={rate}
                  format={(v) => `${formatRate(v)}/s`}
                  color="var(--trend-rate)"
                />
                <TrendCard
                  title="Lag"
                  description="Entries that all feeds have yet to read"
                  points={behind}
                  format={formatNumber}
                  color="var(--trend-lag)"
                />
              </div>

              <div className="grid items-start gap-4 xl:grid-cols-3">
                <Card className="overflow-hidden xl:col-span-2">
                  <CardHeader className="flex-row items-center justify-between space-y-0">
                    <CardTitle>Feeds</CardTitle>
                    <Button asChild variant="ghost" size="sm">
                      <Link to="/feeds">See all</Link>
                    </Button>
                  </CardHeader>
                  {feeds.length > 0 ? (
                    <FeedTable feeds={feeds} />
                  ) : (
                    <CardContent>
                      <Empty>This application has no feeds, or they have not been started.</Empty>
                    </CardContent>
                  )}
                </Card>

                <Card>
                  <CardHeader className="flex-row items-center justify-between space-y-0">
                    <div className="space-y-1">
                      <CardTitle>Needs attention</CardTitle>
                      <CardDescription>What fails or is paused</CardDescription>
                    </div>
                    {problems.length > MOST_PROBLEMS && (
                      <Button asChild variant="ghost" size="sm">
                        <Link to="/health">All {problems.length}</Link>
                      </Button>
                    )}
                  </CardHeader>
                  <CardContent className="space-y-2">
                    {problems.length === 0 ? (
                      <Empty>
                        <CheckCircle2 className="mx-auto mb-2 h-5 w-5 text-emerald-500" />
                        Nothing fails, and nothing is paused.
                      </Empty>
                    ) : (
                      problems
                        .slice(0, MOST_PROBLEMS)
                        .map((p) => <ProblemCard key={`${p.feed}/${p.partition}/${p.kind}`} problem={p} className="shadow-none" />)
                    )}
                  </CardContent>
                </Card>
              </div>
            </>
          );
        }}
      </Loaded>
    </>
  );
}
