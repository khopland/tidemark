import { Trash2 } from 'lucide-react';
import { MOST_ISSUES } from '@/api/client';
import type { ParkedKey } from '@/api/types';
import { useAction } from '@/lib/queries';
import { count } from '@/lib/utils';
import { Button } from '@/components/ui/button';
import { Card } from '@/components/ui/card';
import { ActionDialog } from '@/components/studio/ActionDialog';
import { Ago, Empty, ErrorText, Loaded } from '@/components/studio/bits';

export function ParkedKeys({ feed, query }: { feed: string; query: { data: ParkedKey[] | undefined; error: Error | null } }) {
  const action = useAction();
  return (
    <Loaded query={query}>
      {(parked) =>
        parked.length === 0 ? (
          <Empty>
            No parked keys. With <code className="font-mono">onKeyError(PARK_KEY)</code>, the entries of a key that fails wait here while the
            others go on.
          </Empty>
        ) : (
          <div className="space-y-2">
            <p className="text-xs text-muted-foreground">
              Entries that wait for their key to work again, while other keys go on. They are tried again by themselves
              {parked.length === MOST_ISSUES && `. The oldest ${MOST_ISSUES}`}
            </p>
            {parked.map((entry) => (
              <Card key={entry.id} className="flex flex-wrap items-start justify-between gap-3 p-3.5">
                <div className="min-w-0 flex-1 basis-80 space-y-1.5">
                  <p className="text-[11px] text-muted-foreground">
                    <span className="font-mono font-medium text-foreground wrap-anywhere">{entry.shardKey}</span> · partition{' '}
                    <span className="font-mono">{entry.partition}</span> · {count(entry.attempts, 'attempt')} · parked <Ago at={entry.parkedAt} /> ·
                    next try <Ago at={entry.nextRetryAt} />
                  </p>
                  <ErrorText error={entry.error} />
                </div>
                <ActionDialog
                  title={`Discard what is parked for ${entry.shardKey}?`}
                  description="All of its parked entries go away without having been handled, and new ones are handled at once."
                  confirm="Discard"
                  destructive
                  onConfirm={() =>
                    action.mutate({
                      feed,
                      action: 'discard-parked-key',
                      params: { key: entry.shardKey },
                      done: ({ discarded }) => `Discarded ${count(discarded ?? 0, 'entry', 'entries')} of ${entry.shardKey}`,
                    })
                  }
                >
                  <Button variant="ghost" size="sm" className="text-red-600 dark:text-red-400" disabled={action.isPending}>
                    <Trash2 className="h-3.5 w-3.5" />
                    Discard key
                  </Button>
                </ActionDialog>
              </Card>
            ))}
          </div>
        )
      }
    </Loaded>
  );
}
