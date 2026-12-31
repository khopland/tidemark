import { CheckCircle2 } from 'lucide-react';
import type { Overview } from '@/api/types';
import { useOverview } from '@/lib/queries';
import { Card } from '@/components/ui/card';
import { Loaded, PageTitle } from '@/components/studio/bits';
import { ProblemCard } from '@/components/studio/ProblemCard';
import { StatusBadge } from '@/components/studio/StatusBadge';

const MEANINGS: Record<Overview['health'], string> = {
  UP: 'The feeds are fine, or what is wrong may go on for longer before it counts.',
  DEGRADED: 'Something is wrong that the options of its feed call a degradation.',
  DOWN: 'Something is wrong that takes the application down, by the options of its feed.',
  STOPPED: 'The feeds do not run on this node.',
};

const WORST_FIRST = { DOWN: 0, DEGRADED: 1, IGNORE: 2 };

export function HealthPage() {
  const query = useOverview();
  return (
    <div className="mx-auto max-w-4xl space-y-4">
      <PageTitle title="Health">What feeds.health() says, and so what a health check of the application sees. The worst comes first.</PageTitle>
      <Loaded query={query}>
        {({ health, problems, error }) => (
          <>
            <Card className="flex items-center gap-3 p-4">
              <StatusBadge state={health} />
              <p className="text-xs">{error ? 'The database could not be asked.' : MEANINGS[health]}</p>
            </Card>
            {problems.length === 0 && !error && health !== 'STOPPED' && (
              <Card className="flex items-center gap-3 p-4 text-xs">
                <CheckCircle2 className="h-4 w-4 shrink-0 text-emerald-500" />
                Nothing fails, and nothing is paused.
              </Card>
            )}
            {problems
              .toSorted((a, b) => WORST_FIRST[a.effect] - WORST_FIRST[b.effect] || Date.parse(a.since) - Date.parse(b.since))
              .map((p) => (
                <ProblemCard key={`${p.feed}/${p.partition}/${p.kind}`} problem={p} />
              ))}
          </>
        )}
      </Loaded>
    </div>
  );
}
