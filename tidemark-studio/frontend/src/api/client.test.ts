import { api, basePath } from './client';

function answer(body: string, init: ResponseInit = {}) {
  const fetch = vi.fn(async () => new Response(body, { headers: { 'Content-Type': 'application/json; charset=utf-8' }, ...init }));
  vi.stubGlobal('fetch', fetch);
  return fetch;
}

afterEach(() => {
  vi.unstubAllGlobals();
  window.history.replaceState(null, '', '/');
});

it('finds where Studio is mounted, with and without a slash at the end', () => {
  for (const opened of ['/ops/studio', '/ops/studio/', '/ops/studio/index.html']) {
    expect(basePath(opened)).toBe('/ops/studio');
  }
  expect(basePath('/')).toBe('');
});

it('sends every request to where Studio is mounted', async () => {
  window.history.replaceState(null, '', '/ops/studio');
  const fetch = answer('{"ok":true}');
  await api.act('a/b c', 'pause', { reason: 'x & y', partition: undefined });
  expect(fetch).toHaveBeenCalledWith('/ops/studio/api/feeds/a%2Fb%20c/pause?reason=x+%26+y', expect.objectContaining({ method: 'POST' }));
});

it('gives the error of the server', async () => {
  answer('{"error":"No such feed"}', { status: 404 });
  await expect(api.replays('gone')).rejects.toThrow('No such feed');
});

it('does not take a login page for an answer', async () => {
  answer('<html>Log in</html>', { headers: { 'Content-Type': 'text/html' } });
  await expect(api.overview()).rejects.toThrow('Reload the page to log in again');
});
