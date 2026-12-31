import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { RouterProvider } from '@tanstack/react-router';
import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react';
import { AppProvider } from '@/lib/app-context';
import { feed, partition } from '@/test-feeds';
import { createStudioRouter } from '@/router';

const EVIL = '<img src=x onerror="alert(1)">';

const overview = {
  health: 'DOWN', running: true, schema: 'tidemark', at: '2026-12-31T12:00:00Z', error: null,
  problems: [{ feed: 'orders', partition: 'eu', kind: 'FAILING', effect: 'DOWN', since: '2026-12-31T11:00:00Z', detail: EVIL }],
  feeds: [
    feed({ partitions: [partition({ name: 'eu', failingSince: '2026-12-31T11:00:00Z', failures: 3, lastError: EVIL }), partition({ name: 'us' })] }),
    feed({ name: 'payments', deadLetters: 1 }),
  ],
};
const letters = [{ id: 7, partition: '0', cursor: '42', retryable: true, error: EVIL, failedAt: '2026-12-31T11:00:00Z' }];

const requests: string[] = [];

function open(hash: string) {
  window.location.hash = hash;
  render(
    <QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}>
      <AppProvider>
        <RouterProvider router={createStudioRouter()} />
      </AppProvider>
    </QueryClientProvider>,
  );
}

beforeEach(() => {
  requests.length = 0;
  vi.stubGlobal('ResizeObserver', class { observe() {} unobserve() {} disconnect() {} });
  window.scrollTo = () => {};
  vi.stubGlobal('fetch', async (url: string, { method }: RequestInit) => {
    if (method === 'POST') requests.push(url);
    const body = method === 'POST' ? { ok: true, retried: true } : url.endsWith('/overview') ? overview : url.includes('/dead-letters') ? letters : [];
    return new Response(JSON.stringify(body), { headers: { 'Content-Type': 'application/json' } });
  });
});
afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});

it('shows what the feeds say as text', async () => {
  open('#/');
  expect((await screen.findAllByText(EVIL)).length).toBeGreaterThan(0);
  expect(document.querySelector('img')).toBeNull();
});

it('pauses one partition, and says why', async () => {
  open('#/feeds/orders');
  const [, eu] = await screen.findAllByRole('button', { name: 'Pause' });
  fireEvent.click(eu);
  fireEvent.change(await screen.findByLabelText('Reason (optional)'), { target: { value: 'maintenance' } });
  fireEvent.submit(document.querySelector('[role=dialog] form')!);
  await waitFor(() => expect(requests).toEqual(['/api/feeds/orders/pause?partition=eu&reason=maintenance']));
});

it('retries a dead letter at once, and asks before it discards one', async () => {
  open('#/feeds/payments?tab=dead-letters');
  fireEvent.click(await screen.findByRole('button', { name: 'Retry' }));
  await waitFor(() => expect(requests).toEqual(['/api/feeds/payments/retry-dead-letter/7']));
  fireEvent.click(await screen.findByRole('button', { name: 'Discard' }));
  await screen.findByRole('dialog');
  expect(requests).toHaveLength(1);
});

it('asks for a partition before it moves one of several to a cursor', async () => {
  open('#/feeds/orders?tab=position');
  expect(await screen.findByLabelText('Cursor')).toBeDisabled();
  fireEvent.change(screen.getByLabelText('What to move'), { target: { value: 'us' } });
  expect(screen.getByLabelText('Cursor')).toBeEnabled();
});
