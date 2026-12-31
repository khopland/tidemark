import * as React from 'react';
import { useQuery } from '@tanstack/react-query';
import { ArrowRight, Eye } from 'lucide-react';
import { api } from '@/api/client';
import type { Feed, Params } from '@/api/types';
import { count } from '@/lib/utils';
import { Button } from '@/components/ui/button';
import { Card } from '@/components/ui/card';
import { Input } from '@/components/ui/input';
import { Code, Empty, Loaded, Select } from '@/components/studio/bits';

export function Peek({ feed }: { feed: Feed }) {
  const [partition, setPartition] = React.useState(feed.partitions[0]?.name ?? '');
  const [from, setFrom] = React.useState('CURRENT');
  const [cursor, setCursor] = React.useState('');
  const [asked, setAsked] = React.useState<Params | null>(null);

  // It asks the source each time, so only when told to
  const query = useQuery({
    queryKey: ['peek', feed.name, asked],
    queryFn: () => api.peek(feed.name, asked!),
    enabled: asked != null,
    gcTime: 0,
    retry: false,
  });

  return (
    <div className="space-y-3">
      <Card className="p-4">
        <form
          className="flex flex-wrap items-end gap-3"
          onSubmit={(e) => {
            e.preventDefault();
            const next = { partition, cursor: from === 'cursor' ? cursor.trim() : from, limit: '10' };
            if (JSON.stringify(next) === JSON.stringify(asked)) void query.refetch();
            else setAsked(next);
          }}
        >
          {feed.partitions.length > 1 && (
            <Field label="Partition">
              <Select value={partition} onChange={(e) => setPartition(e.target.value)}>
                {feed.partitions.map((p) => (
                  <option key={p.name}>{p.name}</option>
                ))}
              </Select>
            </Field>
          )}
          <Field label="From">
            <Select value={from} onChange={(e) => setFrom(e.target.value)}>
              <option value="CURRENT">Where the feed is</option>
              <option value="BEGINNING">The beginning</option>
              <option value="LATEST">The latest</option>
              <option value="cursor">A cursor</option>
            </Select>
          </Field>
          {from === 'cursor' && (
            <Field label="Cursor">
              <Input value={cursor} onChange={(e) => setCursor(e.target.value)} required className="w-56 font-mono text-xs" />
            </Field>
          )}
          <Button type="submit" disabled={query.isFetching}>
            <Eye className="h-3.5 w-3.5" />
            Peek
          </Button>
          <p className="basis-full text-[11px] text-muted-foreground">Reads up to 10 entries from the source without handling them. The feed stays where it is.</p>
        </form>
      </Card>
      {asked && (
        <Loaded query={query}>
          {(page) =>
            page.entries.length === 0 ? (
              <Empty>
                No entries from <span className="font-mono">{page.from}</span> on.
              </Empty>
            ) : (
              <div className="space-y-2">
                <div className="flex flex-wrap items-center justify-between gap-2 text-xs text-muted-foreground">
                  <span className="wrap-anywhere">
                    {count(page.entries.length, 'entry', 'entries')} from <span className="font-mono">{page.from}</span> to{' '}
                    <span className="font-mono">{page.next}</span>
                  </span>
                </div>
                {page.entries.map((entry, i) => (
                  <Code key={i}>{entry}</Code>
                ))}
                {page.more && from !== 'LATEST' && (
                  <Button variant="outline" size="sm" onClick={() => setAsked({ ...asked, cursor: page.next })}>
                    Go on from {page.next}
                    <ArrowRight className="h-3.5 w-3.5" />
                  </Button>
                )}
              </div>
            )
          }
        </Loaded>
      )}
    </div>
  );
}

function Field({ label, children }: { label: string; children: React.ReactNode }) {
  return (
    <label className="grid gap-1 text-[11px] font-medium text-muted-foreground">
      {label}
      {children}
    </label>
  );
}
