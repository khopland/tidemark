import { Command } from 'cmdk';
import { useNavigate } from '@tanstack/react-router';
import { Activity, Layers, Search, Stethoscope, Waypoints } from 'lucide-react';
import { useAppContext } from '@/lib/app-context';
import { feedState } from '@/lib/feeds';
import { useOverview } from '@/lib/queries';
import { Dialog, DialogContent, DialogTitle } from '@/components/ui/dialog';
import { StatusBadge } from './StatusBadge';

const ITEM = 'flex cursor-pointer items-center gap-2 rounded-md px-2.5 py-2 aria-selected:bg-accent';
const GROUP = '[&_[cmdk-group-heading]]:px-2.5 [&_[cmdk-group-heading]]:py-1.5 [&_[cmdk-group-heading]]:text-[11px] [&_[cmdk-group-heading]]:text-muted-foreground';

const PAGES = [
  { to: '/', label: 'Overview', icon: Activity },
  { to: '/health', label: 'Health', icon: Stethoscope },
  { to: '/feeds', label: 'Feeds', icon: Layers },
  { to: '/lineage', label: 'Lineage', icon: Waypoints },
] as const;

export function CommandPalette() {
  const { commandOpen, setCommandOpen } = useAppContext();
  const navigate = useNavigate();
  const { data: overview } = useOverview();
  const feeds = overview?.feeds ?? [];

  return (
    <Dialog open={commandOpen} onOpenChange={setCommandOpen}>
      <DialogContent className="top-1/3 max-w-xl overflow-hidden p-0" aria-describedby={undefined}>
        <DialogTitle className="sr-only">Go to a feed or page</DialogTitle>
        <Command>
          <div className="flex items-center border-b border-border px-3">
            <Search className="mr-2 h-4 w-4 shrink-0 text-muted-foreground" />
            <Command.Input
              placeholder="Go to a feed or page..."
              className="h-11 w-full bg-transparent text-sm outline-none placeholder:text-muted-foreground"
            />
          </div>
          <Command.List className="max-h-80 overflow-y-auto p-2 text-xs">
            <Command.Empty className="py-6 text-center text-muted-foreground">Nothing by that name.</Command.Empty>
            <Command.Group heading="Pages" className={GROUP}>
              {PAGES.map(({ to, label, icon: Icon }) => (
                <Command.Item
                  key={to}
                  value={`page ${label}`}
                  className={ITEM}
                  onSelect={() => {
                    setCommandOpen(false);
                    void navigate({ to });
                  }}
                >
                  <Icon className="h-3.5 w-3.5 text-muted-foreground" />
                  {label}
                </Command.Item>
              ))}
            </Command.Group>
            {feeds.length > 0 && (
              <Command.Group heading="Feeds" className={GROUP}>
                {feeds.map((feed) => (
                  <Command.Item
                    key={feed.name}
                    value={`feed ${feed.name}`}
                    className={ITEM}
                    onSelect={() => {
                      setCommandOpen(false);
                      void navigate({ to: '/feeds/$name', params: { name: feed.name } });
                    }}
                  >
                    <span className="flex-1 font-mono">{feed.name}</span>
                    <StatusBadge state={feedState(feed)} />
                  </Command.Item>
                ))}
              </Command.Group>
            )}
          </Command.List>
        </Command>
      </DialogContent>
    </Dialog>
  );
}
