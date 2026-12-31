import { RotateCcw, Trash2 } from 'lucide-react';
import { api, MOST_ISSUES } from '@/api/client';
import type { Feed } from '@/api/types';
import { useAction, useOfFeed } from '@/lib/queries';
import { count, formatNumber } from '@/lib/utils';
import { Button } from '@/components/ui/button';
import { Card } from '@/components/ui/card';
import { ActionDialog } from '@/components/studio/ActionDialog';
import { Ago, Empty, ErrorText, Loaded } from '@/components/studio/bits';

export function DeadLetters({ feed }: { feed: Feed }) {
  const query = useOfFeed(feed.name, 'dead-letters', api.deadLetters);
  const action = useAction();
  return (
    <Loaded query={query}>
      {(letters) =>
        letters.length === 0 ? (
          <Empty>No dead letters. An entry that was passed by because it failed would be listed here, for 90 days.</Empty>
        ) : (
          <div className="space-y-2">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <p className="text-xs text-muted-foreground">
                Entries that failed and were passed by
                {letters.length === MOST_ISSUES && feed.deadLetters > MOST_ISSUES && `. The latest ${MOST_ISSUES} of ${formatNumber(feed.deadLetters)}`}
              </p>
              <Button
                size="sm"
                disabled={action.isPending || !letters.some((l) => l.retryable)}
                onClick={() =>
                  action.mutate({
                    feed: feed.name,
                    action: 'retry-dead-letters',
                    done: ({ retried }) =>
                      retried ? `Handled ${count(Number(retried), 'dead letter')}` : { warning: 'None could be handled. They have their new errors' },
                  })
                }
              >
                <RotateCcw className="h-3.5 w-3.5" />
                Retry all
              </Button>
            </div>
            {letters.map((letter) => (
              <Card key={letter.id} className="flex flex-wrap items-start justify-between gap-3 p-3.5">
                <div className="min-w-0 flex-1 basis-80 space-y-1.5">
                  <p className="text-[11px] text-muted-foreground">
                    <span className="font-mono font-medium text-foreground">#{letter.id}</span> · partition{' '}
                    <span className="font-mono">{letter.partition}</span>
                    {letter.cursor != null && (
                      <>
                        {' '}
                        · cursor <span className="font-mono wrap-anywhere">{letter.cursor}</span>
                      </>
                    )}{' '}
                    · <Ago at={letter.failedAt} />
                  </p>
                  <ErrorText error={letter.error} />
                </div>
                <div className="flex gap-1">
                  <Button
                    variant="outline"
                    size="sm"
                    disabled={action.isPending || !letter.retryable}
                    title={letter.retryable ? undefined : 'The source can’t be asked for this entry again'}
                    onClick={() =>
                      action.mutate({
                        feed: feed.name,
                        action: `retry-dead-letter/${letter.id}`,
                        done: ({ retried }) => (retried ? `Handled dead letter #${letter.id}` : { warning: `Dead letter #${letter.id} was already gone` }),
                      })
                    }
                  >
                    <RotateCcw className="h-3.5 w-3.5" />
                    Retry
                  </Button>
                  <ActionDialog
                    title={`Discard dead letter #${letter.id}?`}
                    description="Its entry has not been handled, and nothing will tell of it anymore."
                    confirm="Discard"
                    destructive
                    onConfirm={() =>
                      action.mutate({ feed: feed.name, action: `discard-dead-letter/${letter.id}`, done: () => `Discarded dead letter #${letter.id}` })
                    }
                  >
                    <Button variant="ghost" size="sm" className="text-red-600 dark:text-red-400" disabled={action.isPending}>
                      <Trash2 className="h-3.5 w-3.5" />
                      Discard
                    </Button>
                  </ActionDialog>
                </div>
              </Card>
            ))}
          </div>
        )
      }
    </Loaded>
  );
}
