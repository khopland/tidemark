import * as React from 'react';
import type { Feed } from '@/api/types';
import { useAction } from '@/lib/queries';
import { count } from '@/lib/utils';
import { Button } from '@/components/ui/button';
import { Card } from '@/components/ui/card';
import { Input } from '@/components/ui/input';
import { ActionDialog } from '@/components/studio/ActionDialog';
import { Select } from '@/components/studio/bits';

/** Moves a feed. Everything here makes it handle entries again, or never. */
export function PositionTab({ feed }: { feed: Feed }) {
  const action = useAction();
  const [partition, setPartition] = React.useState('');
  const [cursor, setCursor] = React.useState('');
  const single = feed.partitions.length === 1;
  const what = partition ? `${feed.name}/${partition}` : single ? feed.name : `all partitions of ${feed.name}`;

  const seek = (position: string, where: string) =>
    action.mutate({ feed: feed.name, action: 'seek', params: { partition, position }, done: () => `Moved ${what} to ${where}` });

  return (
    <Card className="divide-y divide-border">
      {!single && (
        <Row title="What to move" text="Each partition has a cursor of its own.">
          <Select aria-label="What to move" value={partition} onChange={(e) => setPartition(e.target.value)}>
            <option value="">All partitions</option>
            {feed.partitions.map((p) => (
              <option key={p.name} value={p.name}>
                {p.name}
              </option>
            ))}
          </Select>
        </Row>
      )}
      <Row title="To the beginning" text="Reads everything the source still has. Forgets the dead letters and which entries were seen, so all are handled again.">
        <ActionDialog
          title={`Move ${what} to the beginning?`}
          description="Every entry that the source still has is handled again. The dead letters are forgotten."
          confirm="Move to the beginning"
          destructive
          onConfirm={() => seek('BEGINNING', 'the beginning')}
        >
          <Button variant="outline" size="sm" disabled={action.isPending}>
            Move to the beginning
          </Button>
        </ActionDialog>
      </Row>
      <Row title="To the latest" text="Goes on with what comes from now on.">
        <ActionDialog
          title={`Move ${what} to the latest?`}
          description="Entries that it has not read yet are never handled."
          confirm="Move to the latest"
          destructive
          onConfirm={() => seek('LATEST', 'the latest')}
        >
          <Button variant="outline" size="sm" disabled={action.isPending}>
            Move to the latest
          </Button>
        </ActionDialog>
      </Row>
      <Row
        title="To a cursor"
        text={single || partition ? 'Goes on with the entry after it. Peek shows the cursors.' : 'Choose a partition first, since a cursor belongs to one.'}
      >
        <Input
          aria-label="Cursor"
          placeholder="Cursor"
          value={cursor}
          onChange={(e) => setCursor(e.target.value)}
          disabled={!single && !partition}
          className="w-44 font-mono text-xs"
        />
        <ActionDialog
          title={`Move ${what} to ${cursor.trim()}?`}
          description="If that is further on, the entries in between are never handled. If it is further back, they are read again."
          confirm="Move"
          destructive
          onConfirm={() => seek(cursor.trim(), cursor.trim())}
        >
          <Button variant="outline" size="sm" disabled={action.isPending || !cursor.trim() || (!single && !partition)}>
            Move
          </Button>
        </ActionDialog>
      </Row>
      {feed.deduplicated && (
        <Row title="Forget which entries were seen" text="Entries that are read again, such as after a move back, are then handled again. The feed stays where it is.">
          <ActionDialog
            title={`Forget which entries ${feed.name} has seen?`}
            description="An entry that the source gives twice is then handled twice."
            confirm="Forget them"
            destructive
            onConfirm={() =>
              action.mutate({ feed: feed.name, action: 'clear-dedup', done: ({ cleared }) => `Forgot ${count(cleared ?? 0, 'entry', 'entries')}` })
            }
          >
            <Button variant="outline" size="sm" disabled={action.isPending}>
              Forget
            </Button>
          </ActionDialog>
        </Row>
      )}
      <Row title="Reset" text="Starts over as if it were new: forgets everything, runs the reset of the handler, and resumes what is paused.">
        <ActionDialog
          title={`Reset ${what}?`}
          description="It starts over as if it were new. What its handler does on a reset is done too, such as emptying a table. Anything paused is resumed."
          confirm="Reset"
          destructive
          onConfirm={() => action.mutate({ feed: feed.name, action: 'reset', params: { partition }, done: () => `Reset ${what}` })}
        >
          <Button variant="destructive" size="sm" disabled={action.isPending}>
            Reset
          </Button>
        </ActionDialog>
      </Row>
    </Card>
  );
}

function Row({ title, text, children }: { title: string; text: string; children: React.ReactNode }) {
  return (
    <div className="flex flex-wrap items-center justify-between gap-3 p-4">
      <div className="min-w-0 flex-1 basis-72">
        <p className="text-xs font-medium">{title}</p>
        <p className="text-xs text-muted-foreground">{text}</p>
      </div>
      <div className="flex items-center gap-2">{children}</div>
    </div>
  );
}
