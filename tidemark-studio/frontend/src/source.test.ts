/**
 * Errors, cursors, keys and entries come from the feeds, and so from anybody. React escapes them, as long as nobody goes around it,
 * and an address made of one could still be a script.
 */
const sources = import.meta.glob<string>(['./**/*.{ts,tsx}', '!./**/*.test.*'], { query: '?raw', import: 'default', eager: true });

it('nothing goes around the escaping of React', () => {
  expect(Object.keys(sources).length).toBeGreaterThan(20);
  for (const [file, source] of Object.entries(sources)) {
    expect(source, file).not.toMatch(/dangerouslySetInnerHTML|innerHTML|outerHTML|insertAdjacentHTML|srcDoc|\beval\(|new Function/);
    expect(source, file).not.toMatch(/\b(href|src)=\{|window\.open|location\s*=/);
  }
});

it('only the client sends requests, since it knows where Studio is mounted', () => {
  for (const [file, source] of Object.entries(sources)) {
    if (file !== './api/client.ts') expect(source, file).not.toMatch(/\bfetch\(|XMLHttpRequest|EventSource/);
  }
});
