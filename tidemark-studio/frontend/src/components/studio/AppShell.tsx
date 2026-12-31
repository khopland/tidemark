import * as React from 'react';
import { Link } from '@tanstack/react-router';
import { useIsFetching, useQueryClient } from '@tanstack/react-query';
import { Activity, Layers, Moon, RefreshCw, Search, Stethoscope, Sun, Waypoints, type LucideIcon } from 'lucide-react';
import { useAppContext } from '@/lib/app-context';
import { useOverview } from '@/lib/queries';
import { cn } from '@/lib/utils';
import { Button } from '@/components/ui/button';
import { Card } from '@/components/ui/card';
import { Select } from './bits';
import { CommandPalette } from './CommandPalette';
import { StatusBadge } from './StatusBadge';

function Logo() {
  return (
    <svg
      viewBox="0 0 24 24"
      fill="none"
      stroke="currentColor"
      strokeWidth="2.2"
      strokeLinecap="round"
      strokeLinejoin="round"
      className="h-5 w-5 shrink-0 text-primary"
      aria-hidden
    >
      <path d="M2 6h14" />
      <path d="M20 6h2" />
      <path d="M2 13c2.5-2.5 4.5-2.5 7 0s4.5 2.5 7 0 3.5-2.3 6 0" />
      <path d="M2 19c2.5-2.5 4.5-2.5 7 0s4.5 2.5 7 0 3.5-2.3 6 0" />
    </svg>
  );
}

function NavItem({ to, label, icon: Icon, badge, bad = false }: { to: string; label: string; icon: LucideIcon; badge?: number; bad?: boolean }) {
  return (
    <Link
      to={to}
      activeOptions={{ exact: to === '/', includeSearch: false }}
      className="group flex items-center gap-2.5 whitespace-nowrap rounded-md px-2.5 py-1.5 text-xs font-medium text-sidebar-foreground/75 transition-colors hover:bg-accent/60 hover:text-sidebar-foreground data-[status=active]:bg-accent data-[status=active]:text-accent-foreground"
    >
      <Icon className="h-4 w-4 text-muted-foreground group-data-[status=active]:text-primary" />
      <span className="flex-1">{label}</span>
      {badge ? (
        <span
          className={cn(
            'rounded px-1.5 py-0.5 font-mono text-[10px] tabular-nums',
            bad ? 'bg-red-500/15 text-red-600 dark:text-red-400' : 'bg-muted text-muted-foreground',
          )}
        >
          {badge}
        </span>
      ) : null}
    </Link>
  );
}

export function AppShell({ children }: { children: React.ReactNode }) {
  const { theme, setTheme, refresh, setRefresh, setCommandOpen } = useAppContext();
  const client = useQueryClient();
  const fetching = useIsFetching() > 0;
  const { data: overview, error } = useOverview();

  return (
    <div className="flex min-h-screen bg-background text-foreground max-md:flex-col">
      <aside className="flex shrink-0 border-sidebar-border bg-sidebar max-md:items-center max-md:overflow-x-auto max-md:border-b md:sticky md:top-0 md:h-screen md:w-56 md:flex-col md:border-r">
        <div className="flex h-13 items-center gap-2.5 px-4 md:border-b md:border-sidebar-border">
          <Logo />
          <span className="text-sm font-semibold tracking-tight max-md:sr-only">Tidemark Studio</span>
        </div>
        <nav className="flex gap-0.5 md:flex-1 md:flex-col md:overflow-y-auto md:p-2.5">
          <NavItem to="/" label="Overview" icon={Activity} />
          <NavItem
            to="/health"
            label="Health"
            icon={Stethoscope}
            badge={overview?.problems.length}
            bad={overview?.problems.some((p) => p.kind === 'FAILING')}
          />
          <NavItem to="/feeds" label="Feeds" icon={Layers} badge={overview?.feeds.length} />
          <NavItem to="/lineage" label="Lineage" icon={Waypoints} />
        </nav>
        <div className="flex items-center justify-between gap-2 border-sidebar-border p-3 text-[11px] text-muted-foreground max-md:hidden md:border-t">
          <span className="truncate" title="The schema of the feed tables">
            Schema <span className="font-mono text-foreground">{overview?.schema ?? '…'}</span>
          </span>
          {overview && <StatusBadge state={overview.health} />}
        </div>
      </aside>

      <div className="flex min-w-0 flex-1 flex-col">
        <header className="sticky top-0 z-20 flex h-13 items-center justify-between gap-3 border-b border-border bg-background/90 px-5 backdrop-blur max-md:px-4">
          <button
            type="button"
            onClick={() => setCommandOpen(true)}
            className="flex h-8 w-72 min-w-0 cursor-pointer items-center justify-between rounded-md border border-border bg-card px-2.5 text-xs text-muted-foreground transition-colors hover:border-primary/40 hover:text-foreground"
          >
            <span className="flex items-center gap-2 truncate">
              <Search className="h-3.5 w-3.5 shrink-0" />
              Go to a feed or page...
            </span>
            <kbd className="rounded border border-border bg-muted px-1.5 py-0.5 font-mono text-[10px] max-md:hidden">⌘K</kbd>
          </button>
          <div className="flex items-center gap-2">
            <Select aria-label="How often to refresh" value={String(refresh)} onChange={(e) => setRefresh(Number(e.target.value) || false)}>
              <option value="3000">Live: 3s</option>
              <option value="10000">Live: 10s</option>
              <option value="30000">Live: 30s</option>
              <option value="false">Paused</option>
            </Select>
            <Button variant="outline" size="icon" onClick={() => void client.invalidateQueries()} title="Refresh now">
              <RefreshCw className={cn('h-3.5 w-3.5', fetching && 'animate-spin')} />
            </Button>
            <Button
              variant="outline"
              size="icon"
              onClick={() => setTheme(theme === 'dark' ? 'light' : 'dark')}
              title={theme === 'dark' ? 'Light theme' : 'Dark theme'}
            >
              {theme === 'dark' ? <Sun className="h-3.5 w-3.5" /> : <Moon className="h-3.5 w-3.5" />}
            </Button>
          </div>
        </header>

        <main className="flex-1 space-y-4 p-5 max-md:p-4">
          {error && (
            <Card role="alert" className="border-red-500/40 p-3.5 text-xs">
              <strong className="font-semibold">Studio got no answer{overview ? ', and shows what it knew before' : ''}.</strong> {error.message}
            </Card>
          )}
          {overview?.error && (
            <Card role="alert" className="border-red-500/40 p-3.5 text-xs">
              <strong className="font-semibold">The database could not be asked.</strong> {overview.error}
            </Card>
          )}
          {overview && !overview.running && (
            <Card role="status" className="p-3.5 text-xs">
              <strong className="font-semibold">The feeds are not running on this node.</strong> They have not been started, or are closed.
            </Card>
          )}
          {children}
        </main>
      </div>

      <CommandPalette />
    </div>
  );
}
