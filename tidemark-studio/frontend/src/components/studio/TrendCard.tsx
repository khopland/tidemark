import * as React from 'react';
import type { Point } from '@/lib/trend';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '@/components/ui/card';

const WIDTH = 420;
const HEIGHT = 84;
const PAD = 6;

export function TrendCard({
  title,
  description,
  points,
  format,
  color,
}: {
  title: string;
  description: string;
  points: Point[];
  format: (value: number) => string;
  color: string;
}) {
  const [hovered, setHovered] = React.useState<number | null>(null);
  const shown = (hovered != null ? points[hovered] : undefined) ?? points.at(-1);
  return (
    <Card>
      <CardHeader className="flex-row items-start justify-between gap-4 space-y-0">
        <div className="space-y-1">
          <CardTitle>{title}</CardTitle>
          <CardDescription>{description}</CardDescription>
        </div>
        <div className="text-right font-mono tabular-nums">
          <div className="text-sm font-semibold">{shown ? format(shown.value) : '—'}</div>
          <div className="text-[11px] text-muted-foreground">
            {hovered != null && shown ? new Date(shown.at).toLocaleTimeString() : 'now'}
          </div>
        </div>
      </CardHeader>
      <CardContent>
        {points.length < 2 ? (
          <div
            className="flex items-center justify-center rounded-md border border-dashed border-border text-xs text-muted-foreground"
            style={{ height: HEIGHT }}
          >
            Waiting for the next refreshes
          </div>
        ) : (
          <Chart points={points} color={color} format={format} hovered={hovered} onHover={setHovered} label={title} />
        )}
      </CardContent>
    </Card>
  );
}

function Chart({
  points,
  color,
  format,
  hovered,
  onHover,
  label,
}: {
  points: Point[];
  color: string;
  format: (value: number) => string;
  hovered: number | null;
  onHover: (index: number | null) => void;
  label: string;
}) {
  const gradient = React.useId();
  const top = Math.max(...points.map((p) => p.value), 1);
  const x = (i: number) => (i / (points.length - 1)) * WIDTH;
  const y = (value: number) => HEIGHT - PAD - (value / top) * (HEIGHT - PAD * 2);
  const line = points.map((p, i) => `${i === 0 ? 'M' : 'L'}${x(i).toFixed(1)},${y(p.value).toFixed(1)}`).join(' ');
  const marked = hovered != null && hovered < points.length ? hovered : points.length - 1;

  return (
    <div
      className="relative"
      onPointerMove={(e) => {
        const box = e.currentTarget.getBoundingClientRect();
        onHover(Math.min(points.length - 1, Math.max(0, Math.round(((e.clientX - box.left) / box.width) * (points.length - 1)))));
      }}
      onPointerLeave={() => onHover(null)}
    >
      <span className="pointer-events-none absolute left-0 top-0 rounded bg-card/80 pr-1 font-mono text-[10px] text-muted-foreground">
        {format(top)}
      </span>
      {/* Stretched to the width of the card, so round marks are drawn outside of it */}
      <svg
        viewBox={`0 0 ${WIDTH} ${HEIGHT}`}
        preserveAspectRatio="none"
        className="block w-full"
        style={{ height: HEIGHT }}
        role="img"
        aria-label={label}
      >
        <defs>
          <linearGradient id={gradient} x1="0" y1="0" x2="0" y2="1">
            <stop offset="0%" stopColor={color} stopOpacity="0.28" />
            <stop offset="100%" stopColor={color} stopOpacity="0.01" />
          </linearGradient>
        </defs>
        <line x1="0" x2={WIDTH} y1={y(0)} y2={y(0)} stroke="var(--border)" vectorEffect="non-scaling-stroke" />
        <line x1="0" x2={WIDTH} y1={y(top)} y2={y(top)} stroke="var(--border)" strokeDasharray="2 4" vectorEffect="non-scaling-stroke" />
        <path d={`${line} L${WIDTH},${y(0)} L0,${y(0)} Z`} fill={`url(#${gradient})`} />
        <path d={line} fill="none" stroke={color} strokeWidth="2" strokeLinejoin="round" vectorEffect="non-scaling-stroke" />
        {hovered != null && (
          <line x1={x(marked)} x2={x(marked)} y1="0" y2={HEIGHT} stroke="var(--muted-foreground)" vectorEffect="non-scaling-stroke" />
        )}
      </svg>
      <span
        className="pointer-events-none absolute h-2 w-2 -translate-x-1/2 -translate-y-1/2 rounded-full ring-2 ring-card"
        style={{ left: `${(x(marked) / WIDTH) * 100}%`, top: y(points[marked].value), background: color }}
      />
    </div>
  );
}
