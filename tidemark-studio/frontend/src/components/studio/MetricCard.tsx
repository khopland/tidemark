import type { LucideIcon } from 'lucide-react';
import { Card } from '@/components/ui/card';
import { cn } from '@/lib/utils';

const ACCENTS = {
  teal: ['bg-teal-500', 'text-teal-500'],
  sky: ['bg-sky-500', 'text-sky-500'],
  amber: ['bg-amber-500', 'text-amber-500'],
  red: ['bg-red-500', 'text-red-500'],
  purple: ['bg-purple-500', 'text-purple-500'],
  /** For a problem that there is none of. */
  quiet: ['bg-border', 'text-muted-foreground'],
} as const;

export function MetricCard({
  label,
  value,
  note,
  accent,
  icon: Icon,
}: {
  label: string;
  value: string;
  note?: string;
  accent: keyof typeof ACCENTS;
  icon: LucideIcon;
}) {
  const [bar, tint] = ACCENTS[accent];
  return (
    <Card className="relative h-full overflow-hidden p-3.5">
      <div className={cn('absolute inset-x-0 top-0 h-0.5', bar)} />
      <div className="flex items-center justify-between text-[11px] font-medium uppercase tracking-wider text-muted-foreground">
        <span>{label}</span>
        <Icon className={cn('h-3.5 w-3.5', tint)} />
      </div>
      <div className="mt-1.5 font-mono text-2xl font-semibold tracking-tight tabular-nums">{value}</div>
      <div className="mt-0.5 min-h-4 text-[11px] text-muted-foreground">{note}</div>
    </Card>
  );
}
