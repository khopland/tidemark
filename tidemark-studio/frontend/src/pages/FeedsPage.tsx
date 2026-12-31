import * as React from 'react';
import { Link } from '@tanstack/react-router';
import { Search } from 'lucide-react';
import type { Feed } from '@/api/types';
import { feedState } from '@/lib/feeds';
import { useOverview } from '@/lib/queries';
import { Card, CardContent } from '@/components/ui/card';
import { Input } from '@/components/ui/input';
import { Empty, Loaded, PageTitle } from '@/components/studio/bits';
import { FeedTable } from '@/components/studio/FeedTable';

const FILTERS = {
  all: { label: 'All', matches: () => true },
  failing: { label: 'Failing', matches: (f: Feed) => feedState(f) === 'FAILING' },
  paused: { label: 'Paused', matches: (f: Feed) => f.paused || f.partitions.some((p) => p.partitionPaused) },
  'dead-letters': { label: 'Dead letters', matches: (f: Feed) => f.deadLetters > 0 },
  shadows: { label: 'Shadows', matches: (f: Feed) => f.shadowOf != null },
};

export type Filter = keyof typeof FILTERS;

export function isFilter(value: unknown): value is Filter {
  return typeof value === 'string' && Object.hasOwn(FILTERS, value);
}

export function FeedsPage({ show }: { show: Filter }) {
  const query = useOverview();
  const [text, setText] = React.useState('');
  const wanted = text.trim().toLowerCase();

  return (
    <>
      <PageTitle title="Feeds">Every feed of this application, on all nodes. Open one to see its partitions, entries and history.</PageTitle>
      <Loaded query={query}>
        {({ feeds }) => {
          const shown = feeds.filter((f) => FILTERS[show].matches(f) && f.name.toLowerCase().includes(wanted));
          return (
            <>
              <div className="flex flex-wrap items-center justify-between gap-3">
                <div className="flex flex-wrap gap-0.5 rounded-md bg-muted p-0.5">
                  {Object.entries(FILTERS).map(([key, { label, matches }]) => (
                    <Link
                      key={key}
                      to="/feeds"
                      search={key === 'all' ? {} : { show: key as Filter }}
                      data-active={key === show}
                      className="rounded-sm px-2.5 py-1 text-xs font-medium text-muted-foreground hover:text-foreground data-[active=true]:bg-card data-[active=true]:text-foreground data-[active=true]:shadow-2xs"
                    >
                      {label} <span className="ml-0.5 font-mono text-[10px] tabular-nums opacity-70">{feeds.filter(matches).length}</span>
                    </Link>
                  ))}
                </div>
                <div className="relative w-64 max-sm:w-full">
                  <Search className="pointer-events-none absolute left-2.5 top-2 h-3.5 w-3.5 text-muted-foreground" />
                  <Input
                    value={text}
                    onChange={(e) => setText(e.target.value)}
                    placeholder="Filter by name..."
                    aria-label="Filter by name"
                    className="pl-8 text-xs"
                  />
                </div>
              </div>
              <Card className="overflow-hidden">
                {shown.length > 0 ? (
                  <FeedTable feeds={shown} detailed />
                ) : (
                  <CardContent className="pt-4">
                    <Empty>{feeds.length === 0 ? 'There are no feeds here.' : 'No feed matches.'}</Empty>
                  </CardContent>
                )}
              </Card>
            </>
          );
        }}
      </Loaded>
    </>
  );
}
