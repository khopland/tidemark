import { Pause, Play } from 'lucide-react';
import { useAction } from '@/lib/queries';
import { Button, type ButtonProps } from '@/components/ui/button';
import { ActionDialog } from './ActionDialog';

/** Pauses or resumes a feed, or one of its partitions. */
export function PauseButton({
  feed,
  partition,
  paused,
  variant = 'ghost',
}: {
  feed: string;
  partition?: string;
  paused: boolean;
  variant?: ButtonProps['variant'];
}) {
  const action = useAction();
  const what = partition === undefined ? feed : `${feed}/${partition}`;
  if (paused) {
    return (
      <Button
        variant={variant}
        size="sm"
        disabled={action.isPending}
        onClick={() => action.mutate({ feed, action: 'resume', params: { partition }, done: () => `Resumed ${what}` })}
      >
        <Play className="h-3.5 w-3.5" />
        Resume
      </Button>
    );
  }
  return (
    <ActionDialog
      title={`Pause ${what}?`}
      description="No node reads it until somebody resumes it. It then goes on from where it was."
      confirm="Pause"
      input={{ label: 'Reason (optional)', placeholder: 'Shown to others, such as: maintenance until 14:00' }}
      onConfirm={(reason) =>
        action.mutate({ feed, action: 'pause', params: { partition, reason }, done: () => `Paused ${what}` })
      }
    >
      <Button variant={variant} size="sm" disabled={action.isPending}>
        <Pause className="h-3.5 w-3.5" />
        Pause
      </Button>
    </ActionDialog>
  );
}
