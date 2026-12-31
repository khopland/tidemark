import { api } from '@/api/client';
import { useOfFeed } from '@/lib/queries';
import { Card } from '@/components/ui/card';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table';
import { Ago, Empty, Loaded } from '@/components/studio/bits';

/** `RETRY_DEAD_LETTER` as `Retry dead letter`. */
function words(action: string): string {
  const text = action.toLowerCase().replaceAll('_', ' ');
  return text.charAt(0).toUpperCase() + text.slice(1);
}

export function History({ feed }: { feed: string }) {
  const query = useOfFeed(feed, 'history', api.history);
  return (
    <Loaded query={query}>
      {(entries) =>
        entries.length === 0 ? (
          <Empty>Nobody has paused, moved or replayed this feed.</Empty>
        ) : (
          <Card className="overflow-hidden">
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>When</TableHead>
                  <TableHead>What</TableHead>
                  <TableHead>Partition</TableHead>
                  <TableHead>Detail</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {entries.map((entry) => (
                  <TableRow key={entry.id}>
                    <TableCell className="text-muted-foreground">
                      <Ago at={entry.occurredAt} />
                    </TableCell>
                    <TableCell className="whitespace-nowrap font-medium">{words(entry.action)}</TableCell>
                    <TableCell className="font-mono">{entry.partition ?? 'all'}</TableCell>
                    <TableCell className="text-muted-foreground wrap-anywhere">{entry.detail ?? '—'}</TableCell>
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
