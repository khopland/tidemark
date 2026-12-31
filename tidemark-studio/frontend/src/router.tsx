import { createHashHistory, createRootRoute, createRoute, createRouter, Outlet } from '@tanstack/react-router';
import { AppShell } from '@/components/studio/AppShell';
import { FeedPage, isTab, type Tab } from '@/pages/FeedPage';
import { FeedsPage, isFilter, type Filter } from '@/pages/FeedsPage';
import { HealthPage } from '@/pages/HealthPage';
import { LineagePage } from '@/pages/LineagePage';
import { OverviewPage } from '@/pages/OverviewPage';

const rootRoute = createRootRoute({
  component: () => (
    <AppShell>
      <Outlet />
    </AppShell>
  ),
});

const overviewRoute = createRoute({ getParentRoute: () => rootRoute, path: '/', component: OverviewPage });
const healthRoute = createRoute({ getParentRoute: () => rootRoute, path: '/health', component: HealthPage });
const lineageRoute = createRoute({ getParentRoute: () => rootRoute, path: '/lineage', component: LineagePage });

const feedsRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: '/feeds',
  validateSearch: (search): { show?: Filter } => (isFilter(search.show) ? { show: search.show } : {}),
  component: function Feeds() {
    return <FeedsPage show={feedsRoute.useSearch().show ?? 'all'} />;
  },
});

const feedRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: '/feeds/$name',
  validateSearch: (search): { tab?: Tab } => (isTab(search.tab) ? { tab: search.tab } : {}),
  component: function Feed() {
    const { name } = feedRoute.useParams();
    // With a key, or what was typed for one feed would stay for the next
    return <FeedPage key={name} name={name} tab={feedRoute.useSearch().tab ?? 'partitions'} />;
  },
});

const routeTree = rootRoute.addChildren([overviewRoute, healthRoute, lineageRoute, feedsRoute, feedRoute]);

export function createStudioRouter() {
  return createRouter({
    routeTree,
    // After a #, since the server only knows the page itself
    history: createHashHistory(),
    defaultNotFoundComponent: OverviewPage,
  });
}

declare module '@tanstack/react-router' {
  interface Register {
    router: ReturnType<typeof createStudioRouter>;
  }
}
