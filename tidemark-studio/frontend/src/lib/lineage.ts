import dagre from '@dagrejs/dagre';
import { Position, type Edge, type Node } from '@xyflow/react';
import type { Feed } from '@/api/types';

export const NODE_WIDTH = 220;
export const NODE_HEIGHT = 76;

export interface FeedNodeData extends Record<string, unknown> {
  name: string;
  /** Absent if it is no feed of this application, such as the old system that a shadow is compared with. */
  feed?: Feed;
}

/** The feeds that read from another, and those that are read from. Each is to the right of everything that it reads from. */
export function lineage(feeds: Feed[]): { nodes: Node<FeedNodeData>[]; edges: Edge[] } {
  const byName = new Map(feeds.map((f) => [f.name, f]));
  const edges: Edge[] = feeds.flatMap((f) =>
    f.upstreams.map((upstream) => ({
      id: JSON.stringify([upstream, f.name]),
      source: upstream,
      target: f.name,
      ...(f.shadowOf === upstream ? { label: 'shadow', style: { strokeDasharray: '5 4' } } : {}),
    })),
  );
  const names = [...new Set(edges.flatMap((e) => [e.source, e.target]))];

  const graph = new dagre.graphlib.Graph();
  graph.setGraph({ rankdir: 'LR', nodesep: 28, ranksep: 90 });
  graph.setDefaultEdgeLabel(() => ({}));
  names.forEach((name) => graph.setNode(name, { width: NODE_WIDTH, height: NODE_HEIGHT }));
  edges.forEach((e) => graph.setEdge(e.source, e.target));
  dagre.layout(graph);

  return {
    nodes: names.map((name) => {
      const { x, y } = graph.node(name);
      return {
        id: name,
        type: 'feed',
        // Dagre gives the middle, and React Flow wants the corner
        position: { x: x - NODE_WIDTH / 2, y: y - NODE_HEIGHT / 2 },
        sourcePosition: Position.Right,
        targetPosition: Position.Left,
        data: { name, feed: byName.get(name) },
      };
    }),
    edges,
  };
}
