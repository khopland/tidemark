import * as React from 'react';
import { useNavigate } from '@tanstack/react-router';
import { Background, Controls, Handle, MarkerType, Position, ReactFlow, type Node, type NodeProps } from '@xyflow/react';
import type { Feed } from '@/api/types';
import { feedState, lag } from '@/lib/feeds';
import { lineage, NODE_HEIGHT, NODE_WIDTH, type FeedNodeData } from '@/lib/lineage';
import { cn, formatNumber } from '@/lib/utils';
import { StatusBadge, stripeOf } from './StatusBadge';

const HANDLE = '!h-2 !w-2 !border-border !bg-muted-foreground';

function FeedNode({ data: { name, feed } }: NodeProps<Node<FeedNodeData>>) {
  const state = feed && feedState(feed);
  return (
    <div
      style={{ width: NODE_WIDTH, height: NODE_HEIGHT }}
      className={cn(
        'flex flex-col justify-center gap-2 rounded-md border border-l-4 border-border bg-card px-3 shadow-xs',
        state ? cn('cursor-pointer hover:bg-accent', stripeOf(state)) : 'cursor-default border-dashed',
      )}
    >
      <Handle type="target" position={Position.Left} className={HANDLE} />
      <div className="truncate font-mono text-xs font-semibold" title={name}>
        {name}
      </div>
      <div className="flex items-center justify-between font-mono text-[10px] text-muted-foreground">
        {feed && state ? (
          <>
            <StatusBadge state={state} className="px-1.5 py-0 text-[9px]" />
            <span>
              {feed.deadLetters > 0 ? <span className="text-red-500">{formatNumber(feed.deadLetters)} dead</span> : `lag ${formatNumber(lag(feed))}`}
            </span>
          </>
        ) : (
          'Not a feed of this application'
        )}
      </div>
      <Handle type="source" position={Position.Right} className={HANDLE} />
    </div>
  );
}

const nodeTypes = { feed: FeedNode };

export function FeedGraph({ feeds, className }: { feeds: Feed[]; className?: string }) {
  const navigate = useNavigate();
  const { nodes, edges } = React.useMemo(() => lineage(feeds), [feeds]);
  return (
    <div className={cn('overflow-hidden rounded-lg border border-border bg-muted/20', className)}>
      <ReactFlow
        // Fitted to the view when it is mounted, so again when there are other feeds
        key={nodes.map((n) => n.id).join()}
        nodes={nodes}
        edges={edges}
        nodeTypes={nodeTypes}
        defaultEdgeOptions={{
          markerEnd: { type: MarkerType.ArrowClosed },
          labelBgStyle: { fill: 'var(--card)' },
          labelStyle: { fill: 'var(--muted-foreground)', fontSize: 10 },
        }}
        fitView
        fitViewOptions={{ padding: 0.15, maxZoom: 1 }}
        minZoom={0.2}
        maxZoom={1.5}
        nodesDraggable={false}
        nodesConnectable={false}
        onNodeClick={(_event, { data }) => {
          if (data.feed) void navigate({ to: '/feeds/$name', params: { name: data.name } });
        }}
      >
        <Background gap={18} size={1} color="var(--border)" />
        <Controls showInteractive={false} />
      </ReactFlow>
    </div>
  );
}
