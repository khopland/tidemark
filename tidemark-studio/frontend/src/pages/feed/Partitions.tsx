import type { Feed } from '@/api/types';
import { partitionState } from '@/lib/feeds';
import { formatNumber } from '@/lib/utils';
import { Card } from '@/components/ui/card';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table';
import { Ago, Empty } from '@/components/studio/bits';
import { PauseButton } from '@/components/studio/PauseButton';
import { StatusBadge } from '@/components/studio/StatusBadge';

const NUMBER = 'text-right font-mono tabular-nums';

export function Partitions({ feed }: { feed: Feed }) {
  if (feed.partitions.length === 0) return <Empty>No partitions yet. They show up once the source has told of them.</Empty>;
  return (
    <Card className="overflow-hidden">
      <Table>
        <TableHeader>
          <TableRow>
            <TableHead>Partition</TableHead>
            <TableHead>Status</TableHead>
            <TableHead className="text-right">Ingested</TableHead>
            <TableHead className="text-right">Rejected</TableHead>
            <TableHead className="text-right">Lag</TableHead>
            <TableHead>Cursor</TableHead>
            <TableHead>Last polled</TableHead>
            <TableHead>Last moved</TableHead>
            <TableHead className="text-right">Control</TableHead>
          </TableRow>
        </TableHeader>
        <TableBody>
          {feed.partitions.map((p) => (
            <TableRow key={p.name}>
              <TableCell className="font-mono font-medium">{p.name}</TableCell>
              <TableCell>
                <StatusBadge state={partitionState(p)} />
                {p.partitionPaused && (p.pausedReason || p.pausedBy) && (
                  <div className="mt-1 max-w-64 text-[11px] text-muted-foreground wrap-anywhere">
                    {[p.pausedBy, p.pausedReason].filter(Boolean).join(': ')}
                  </div>
                )}
              </TableCell>
              <TableCell className={NUMBER}>{formatNumber(p.ingested)}</TableCell>
              <TableCell className={NUMBER}>{formatNumber(p.rejected)}</TableCell>
              <TableCell className={NUMBER}>{formatNumber(p.lag)}</TableCell>
              <TableCell className="max-w-56 truncate font-mono text-[11px]" title={p.cursor ?? undefined}>
                {p.cursor ?? '—'}
              </TableCell>
              <TableCell className="text-muted-foreground">
                <Ago at={p.lastPolledAt} />
              </TableCell>
              <TableCell className="text-muted-foreground">
                <Ago at={p.lastMovedAt} />
              </TableCell>
              <TableCell className="py-1 text-right">
                {!p.completed && <PauseButton feed={feed.name} partition={p.name} paused={p.partitionPaused} />}
              </TableCell>
            </TableRow>
          ))}
        </TableBody>
      </Table>
    </Card>
  );
}
