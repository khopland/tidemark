import { Link } from '@tanstack/react-router';
import type { Problem } from '@/api/types';
import { cn } from '@/lib/utils';
import { Card } from '@/components/ui/card';
import { Ago, ErrorText } from './bits';
import { StatusBadge, stripeOf } from './StatusBadge';

const EFFECTS = {
  DOWN: 'Takes the health down',
  DEGRADED: 'Degrades the health',
  IGNORE: 'Does not affect the health',
};

export function ProblemCard({ problem, className }: { problem: Problem; className?: string }) {
  const { feed, partition, kind, detail, effect, since } = problem;
  return (
    <Card className={cn('space-y-2 border-l-4 p-3.5', stripeOf(kind), className)}>
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex items-center gap-2">
          <Link to="/feeds/$name" params={{ name: feed }} className="font-mono text-xs font-semibold hover:text-primary hover:underline">
            {feed}
            {partition != null && <span className="font-normal text-muted-foreground">/{partition}</span>}
          </Link>
          <StatusBadge state={kind} />
        </div>
        <span className="text-[11px] text-muted-foreground">
          began <Ago at={since} />
        </span>
      </div>
      {detail && (kind === 'FAILING' ? <ErrorText error={detail} className="line-clamp-3" /> : <p className="text-xs wrap-anywhere">{detail}</p>)}
      <p className="text-[11px] text-muted-foreground">{EFFECTS[effect]}</p>
    </Card>
  );
}
