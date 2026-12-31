import { Link } from '@tanstack/react-router';
import type { Feed } from '@/api/types';
import { feedState, ingested, lag, lastMoved } from '@/lib/feeds';
import { cn, formatNumber } from '@/lib/utils';
import { Badge } from '@/components/ui/badge';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table';
import { Ago } from './bits';
import { PauseButton } from './PauseButton';
import { StatusBadge } from './StatusBadge';

const NUMBER = 'text-right font-mono tabular-nums';

/** @param detailed with everything that is known of a feed, for a page of its own */
export function FeedTable({ feeds, detailed = false }: { feeds: Feed[]; detailed?: boolean }) {
  return (
    <Table>
      <TableHeader>
        <TableRow>
          <TableHead>Feed</TableHead>
          <TableHead>Status</TableHead>
          {detailed && <TableHead>Source</TableHead>}
          {detailed && <TableHead className="text-right">Partitions</TableHead>}
          <TableHead className="text-right">Ingested</TableHead>
          <TableHead className="text-right">Lag</TableHead>
          <TableHead className="text-right">Dead letters</TableHead>
          <TableHead>Last moved</TableHead>
          <TableHead className="text-right">Control</TableHead>
        </TableRow>
      </TableHeader>
      <TableBody>
        {feeds.map((feed) => (
          <TableRow key={feed.name}>
            <TableCell className="whitespace-nowrap">
              <Link
                to="/feeds/$name"
                params={{ name: feed.name }}
                className="font-mono font-medium text-foreground hover:text-primary hover:underline"
              >
                {feed.name}
              </Link>
              {feed.shadowOf && (
                <Badge variant="outline" className="ml-2 px-1.5 py-0 text-[10px] text-muted-foreground" title={`Compared with ${feed.shadowOf}`}>
                  shadow
                </Badge>
              )}
            </TableCell>
            <TableCell>
              <StatusBadge state={feedState(feed)} />
            </TableCell>
            {detailed && (
              <TableCell className="max-w-72 truncate text-muted-foreground" title={feed.source ?? undefined}>
                {feed.source ?? '—'}
              </TableCell>
            )}
            {detailed && <TableCell className={NUMBER}>{feed.partitions.length}</TableCell>}
            <TableCell className={NUMBER}>{formatNumber(ingested(feed))}</TableCell>
            <TableCell className={NUMBER}>{formatNumber(lag(feed))}</TableCell>
            <TableCell className={cn(NUMBER, feed.deadLetters > 0 ? 'text-red-600 dark:text-red-400' : 'text-muted-foreground')}>
              {feed.deadLetters > 0 ? (
                <Link to="/feeds/$name" params={{ name: feed.name }} search={{ tab: 'dead-letters' }} className="hover:underline">
                  {formatNumber(feed.deadLetters)}
                </Link>
              ) : (
                0
              )}
            </TableCell>
            <TableCell className="text-muted-foreground">
              <Ago at={lastMoved(feed)} />
            </TableCell>
            <TableCell className="py-1 text-right">
              <PauseButton feed={feed.name} paused={feed.paused} />
            </TableCell>
          </TableRow>
        ))}
      </TableBody>
    </Table>
  );
}
