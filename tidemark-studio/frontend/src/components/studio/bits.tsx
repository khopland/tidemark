import * as React from 'react';
import { cn, formatEntry, formatRelativeTime, formatTimestamp, shortError } from '@/lib/utils';

export function PageTitle({ title, children, actions }: { title: React.ReactNode; children: React.ReactNode; actions?: React.ReactNode }) {
  return (
    <div className="flex flex-wrap items-start justify-between gap-3">
      <div className="min-w-0">
        <h1 className="text-lg font-semibold tracking-tight">{title}</h1>
        <div className="text-xs text-muted-foreground">{children}</div>
      </div>
      {actions && <div className="flex flex-wrap items-center gap-2">{actions}</div>}
    </div>
  );
}

export function Empty({ children }: { children: React.ReactNode }) {
  return (
    <div className="rounded-md border border-dashed border-border px-4 py-8 text-center text-xs text-muted-foreground">{children}</div>
  );
}

/** What a request gave, or that it is under way, or why it failed. */
export function Loaded<T>({
  query,
  children,
}: {
  query: { data: T | undefined; error: Error | null };
  children: (data: NonNullable<T>) => React.ReactNode;
}) {
  if (query.data != null) return children(query.data);
  if (query.error) return <ErrorText error={query.error.message} />;
  return <Empty>Loading...</Empty>;
}

export function ErrorText({ error, className }: { error: string; className?: string }) {
  return (
    <p title={error} className={cn('font-mono text-[11px] leading-relaxed text-red-600 wrap-anywhere dark:text-red-400', className)}>
      {shortError(error)}
    </p>
  );
}

export function Ago({ at, className }: { at: string | null; className?: string }) {
  return (
    <time dateTime={at ?? undefined} title={formatTimestamp(at)} className={cn('whitespace-nowrap', className)}>
      {formatRelativeTime(at)}
    </time>
  );
}

export function Code({ children }: { children: string }) {
  return (
    <pre className="overflow-x-auto rounded-md border border-border bg-muted/40 p-3 font-mono text-[11px] leading-relaxed">
      {formatEntry(children)}
    </pre>
  );
}

export function Select({ className, ...props }: React.SelectHTMLAttributes<HTMLSelectElement>) {
  return (
    <select
      className={cn(
        'h-8 cursor-pointer rounded-md border border-border bg-card px-2 text-xs text-foreground outline-none focus:ring-2 focus:ring-ring',
        className,
      )}
      {...props}
    />
  );
}
