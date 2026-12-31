import { useOverview } from '@/lib/queries';
import { Empty, Loaded, PageTitle } from '@/components/studio/bits';
import { FeedGraph } from '@/components/studio/FeedGraph';

export function LineagePage() {
  const query = useOverview();
  return (
    <>
      <PageTitle title="Lineage">Which feeds read what others write. Click on a feed to open it.</PageTitle>
      <Loaded query={query}>
        {({ feeds }) => {
          const alone = feeds.filter((f) => f.upstreams.length === 0 && !feeds.some((other) => other.upstreams.includes(f.name)));
          return alone.length === feeds.length ? (
            <Empty>
              No feed says what it reads from. Those that read a published feed do so by themselves, and others with{' '}
              <code className="font-mono">upstream(...)</code>.
            </Empty>
          ) : (
            <>
              <FeedGraph feeds={feeds} className="h-[calc(100vh-13rem)] min-h-96" />
              {alone.length > 0 && (
                <p className="text-xs text-muted-foreground">
                  Not shown, since nothing connects them: <span className="font-mono">{alone.map((f) => f.name).join(', ')}</span>
                </p>
              )}
            </>
          );
        }}
      </Loaded>
    </>
  );
}
