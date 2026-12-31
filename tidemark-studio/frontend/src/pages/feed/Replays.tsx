import { api } from '@/api/client';
import { useOfFeed } from '@/lib/queries';
import { formatNumber } from '@/lib/utils';
import { Card } from '@/components/ui/card';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table';
import { Ago, Empty, Loaded } from '@/components/studio/bits';
import { StatusBadge } from '@/components/studio/StatusBadge';

export function Replays({ feed }: { feed: string }) {
  const query = useOfFeed(feed, 'replays', api.replays);
  return (
    <Loaded query={query}>
      {(replays) =>
        replays.length === 0 ? (
          <Empty>
            No replays in the last 30 days. Start one with <code className="font-mono">feeds.feed(...).replay(from, to)</code>.
          </Empty>
        ) : (
          <Card className="overflow-hidden">
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>Partition</TableHead>
                  <TableHead>Status</TableHead>
                  <TableHead>From</TableHead>
                  <TableHead>To</TableHead>
                  <TableHead>Now at</TableHead>
                  <TableHead className="text-right">Replayed</TableHead>
                  <TableHead>Started</TableHead>
                  <TableHead>Ended</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {replays.map((r) => (
                  <TableRow key={r.id} title={r.id}>
                    <TableCell className="font-mono font-medium">{r.partition}</TableCell>
                    <TableCell>
                      <StatusBadge state={r.state} />
                    </TableCell>
                    {[r.from, r.to, r.cursor].map((cursor, i) => (
                      <TableCell key={i} className="max-w-40 truncate font-mono text-[11px]" title={cursor}>
                        {cursor}
                      </TableCell>
                    ))}
                    <TableCell className="text-right font-mono tabular-nums">{formatNumber(r.replayed)}</TableCell>
                    <TableCell className="text-muted-foreground">
                      <Ago at={r.createdAt} />
                    </TableCell>
                    <TableCell className="text-muted-foreground">
                      <Ago at={r.finishedAt} />
                    </TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          </Card>
        )
      }
    </Loaded>
  );
}
