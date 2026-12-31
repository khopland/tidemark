import { Badge, type BadgeProps } from '@/components/ui/badge';
import { cn } from '@/lib/utils';

const STATES: Record<string, { variant: BadgeProps['variant']; dot: string; stripe: string }> = {
  ACTIVE: { variant: 'running', dot: 'bg-emerald-500', stripe: 'border-l-emerald-500' },
  UP: { variant: 'running', dot: 'bg-emerald-500', stripe: 'border-l-emerald-500' },
  RUNNING: { variant: 'ready', dot: 'bg-sky-500 animate-pulse', stripe: 'border-l-sky-500' },
  WAITING: { variant: 'canceled', dot: 'bg-zinc-400', stripe: 'border-l-zinc-400' },
  FAILING: { variant: 'failed', dot: 'bg-red-500', stripe: 'border-l-red-500' },
  DOWN: { variant: 'failed', dot: 'bg-red-500', stripe: 'border-l-red-500' },
  DEGRADED: { variant: 'retry', dot: 'bg-amber-500', stripe: 'border-l-amber-500' },
  PAUSED: { variant: 'paused', dot: 'bg-purple-500', stripe: 'border-l-purple-500' },
  'PARTLY PAUSED': { variant: 'paused', dot: 'bg-purple-500', stripe: 'border-l-purple-500' },
  COMPLETED: { variant: 'done', dot: 'bg-teal-500', stripe: 'border-l-teal-500' },
  CANCELLED: { variant: 'canceled', dot: 'bg-zinc-400', stripe: 'border-l-zinc-400' },
  STOPPED: { variant: 'canceled', dot: 'bg-zinc-400', stripe: 'border-l-zinc-400' },
};

const UNKNOWN = { variant: 'outline', dot: 'bg-muted-foreground', stripe: 'border-l-border' } as const;

/** The color of a state, for the left side of a box. */
export function stripeOf(state: string): string {
  return (STATES[state] ?? UNKNOWN).stripe;
}

export function StatusBadge({ state, className }: { state: string; className?: string }) {
  const { variant, dot } = STATES[state] ?? UNKNOWN;
  return (
    <Badge variant={variant} className={cn('whitespace-nowrap font-mono text-[10px]', className)}>
      <span className={cn('h-1.5 w-1.5 rounded-full', dot)} />
      {state}
    </Badge>
  );
}
