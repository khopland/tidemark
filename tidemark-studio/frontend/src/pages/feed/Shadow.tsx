import { ArrowUpCircle } from 'lucide-react';
import { api } from '@/api/client';
import type { Feed } from '@/api/types';
import { agreement, ingested } from '@/lib/feeds';
import { useAction, useOfFeed } from '@/lib/queries';
import { count } from '@/lib/utils';
import { Button } from '@/components/ui/button';
import { Card } from '@/components/ui/card';
import { ActionDialog } from '@/components/studio/ActionDialog';
import { Ago, Empty, Loaded } from '@/components/studio/bits';

export function Shadow({ feed, baseline }: { feed: Feed; baseline: string }) {
  const query = useOfFeed(feed.name, 'shadow-diffs', api.shadowDiffs);
  const action = useAction();
  return (
    <div className="space-y-2">
      <Card className="flex flex-wrap items-center justify-between gap-3 p-4">
        <div>
          <p className="text-sm font-medium">
            {agreement(feed) ?? 'Nothing yet'} {agreement(feed) && 'the same'} as <span className="font-mono">{baseline}</span>
          </p>
          <p className="text-xs text-muted-foreground">
            {feed.shadowDiffs >= 1000 ? '1,000 or more differences' : count(feed.shadowDiffs, 'difference')} in{' '}
            {count(ingested(feed), 'entry', 'entries')}
          </p>
        </div>
        <ActionDialog
          title={`Promote ${feed.name}?`}
          description={
            <>
              From now on it writes for real, on every node. If <span className="font-mono">{baseline}</span> is a feed of this application, it is
              paused.
            </>
          }
          confirm="Promote"
          onConfirm={() => action.mutate({ feed: feed.name, action: 'promote', params: { baseline }, done: () => `Promoted ${feed.name}` })}
        >
          <Button size="sm" disabled={action.isPending}>
            <ArrowUpCircle className="h-3.5 w-3.5" />
            Promote
          </Button>
        </ActionDialog>
      </Card>
      <Loaded query={query}>
        {(diffs) =>
          diffs.length === 0 ? (
            <Empty>No differences recorded.</Empty>
          ) : (
            diffs.map((diff) => (
              <Card key={diff.id} className="space-y-2 p-3.5">
                <p className="text-[11px] text-muted-foreground">
                  partition <span className="font-mono">{diff.partition}</span>
                  {diff.cursor != null && (
                    <>
                      {' '}
                      · cursor <span className="font-mono wrap-anywhere">{diff.cursor}</span>
                    </>
                  )}{' '}
                  · <Ago at={diff.detectedAt} />
                </p>
                <dl className="grid grid-cols-[auto_1fr] gap-x-4 gap-y-1 font-mono text-[11px]">
                  <dt className="text-muted-foreground">{diff.baseline}</dt>
                  <dd className="wrap-anywhere">{diff.baselineHash}</dd>
                  <dt className="text-muted-foreground">{feed.name}</dt>
                  <dd className="text-amber-700 wrap-anywhere dark:text-amber-300">{diff.shadowHash}</dd>
                </dl>
                {diff.detail && <p className="text-[11px] text-muted-foreground wrap-anywhere">{diff.detail}</p>}
              </Card>
            ))
          )
        }
      </Loaded>
    </div>
  );
}
