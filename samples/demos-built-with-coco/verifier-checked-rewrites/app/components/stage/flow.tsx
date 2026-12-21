// Live flow diagram: the demo's real objects as nodes on a grid. Nodes in `active` glow and the
// edges between active nodes animate, so the diagram shows where the current step's data moves.
// Every edge carries an arrowhead at the receiving end, so direction never depends on the animation:
// [from, to] flows one way; [a, b, 'both'] is a request/response link with arrowheads at both ends.
import { useId } from 'react';

export type FlowNode = { id: string; label: string; sub: string; kind: 'table' | 'ai' | 'logic' | 'app'; col: number; row: number; short?: string };
export type FlowEdge = [string, string] | [string, string, 'both'];

// Idle edges sit on the panel color, so they need more contrast than --stage-line to stay legible.
const IDLE = '#3a4150', IDLE_HEAD = '#6b7389';

const KIND: Record<FlowNode['kind'], string> = { table: '#8a92a6', ai: 'var(--accent-stage)', logic: '#5eead4', app: '#c4b5fd' };

export function Flow({ nodes, edges, active = [], compact = false }: {
  nodes: FlowNode[]; edges: FlowEdge[]; active?: string[]; compact?: boolean;
}) {
  const W = compact ? 118 : 190, H = compact ? 46 : 74, GX = compact ? 26 : 64, GY = compact ? 30 : 56;
  const cols = Math.max(...nodes.map((n) => n.col)) + 1, rows = Math.max(...nodes.map((n) => n.row)) + 1;
  const width = cols * W + (cols - 1) * GX, height = rows * H + (rows - 1) * GY;
  const at = (n: FlowNode) => ({ x: n.col * (W + GX), y: n.row * (H + GY) });
  const by = Object.fromEntries(nodes.map((n) => [n.id, n]));
  const on = new Set(active);
  // Lanes: in each gap between rows, every source whose edges turn sideways gets its own horizontal
  // track, so unrelated edges never merge into one line. Edges from the same source share a track (a fan-out).
  const lane = new Map<string, { k: number; n: number }>();
  const byGap = new Map<number, string[]>();
  for (const [a, b] of edges) {
    if (by[a].row === by[b].row || by[a].col === by[b].col) continue;
    const g = Math.min(by[a].row, by[b].row), list = byGap.get(g) ?? [];
    if (!list.includes(a)) list.push(a);
    byGap.set(g, list);
  }
  for (const [g, list] of byGap) list.sort((p, q) => by[p].col - by[q].col).forEach((s, k) => lane.set(`${g}:${s}`, { k, n: list.length }));
  const uid = useId().replace(/:/g, '');
  // Arrowheads are solid with a dark outline, and every line stops PAD short of its node so the head
  // sits in clear space instead of on the node's border and glow.
  const A = compact ? 10 : 14, PAD = compact ? 3 : 5;
  const head = (id: string, color: string) => (
    <marker id={id} viewBox="0 0 10 10" refX="10" refY="5" markerWidth={A} markerHeight={A} markerUnits="userSpaceOnUse" orient="auto-start-reverse">
      <path d="M0,0 L10,5 L0,10 L2.5,5 z" fill={color} stroke="var(--stage-panel, #11141a)" strokeWidth="1" strokeLinejoin="round" />
    </marker>
  );
  return (
    <div className="relative" style={{ width: '100%', aspectRatio: `${width} / ${height}` }} data-testid="flow">
      <svg viewBox={`0 0 ${width} ${height}`} className="absolute inset-0 h-full w-full" aria-hidden>
        <defs>{head(`${uid}-live`, 'var(--accent-stage)')}{head(`${uid}-idle`, IDLE_HEAD)}</defs>
        {edges.map(([a, b, mode]) => {
          const p = at(by[a]), q = at(by[b]);
          const both = mode === 'both';
          const sameRow = by[a].row === by[b].row;
          // Leave and enter on the facing sides, whichever way the edge runs.
          const right = q.x >= p.x, down = q.y >= p.y;
          const sx = right ? 1 : -1, sy = down ? 1 : -1;
          const x1 = sameRow ? (right ? p.x + W : p.x) + sx * (both ? PAD : 0) : p.x + W / 2;
          const y1 = sameRow ? p.y + H / 2 : (down ? p.y + H : p.y) + sy * (both ? PAD : 0);
          const x2 = sameRow ? (right ? q.x : q.x + W) - sx * PAD : q.x + W / 2;
          const y2 = sameRow ? q.y + H / 2 : (down ? q.y : q.y + H) - sy * PAD;
          const live = on.has(a) && on.has(b);
          const m = `url(#${uid}-${live ? 'live' : 'idle'})`;
          // Between rows, route as an elbow with rounded corners: down, across in the gutter, down. The last
          // leg is straight, so the arrowhead always points squarely into the node instead of at a slant.
          const gap = Math.min(by[a].row, by[b].row), top = gap * (H + GY) + H, L = lane.get(`${gap}:${a}`);
          // Keep tracks clear of the arrowhead at the far end: they spread over the gap minus the head.
          const lo = top + 6, hi = top + GY - A - PAD - 4;
          const my = L ? (L.n === 1 ? (lo + hi) / 2 : lo + ((hi - lo) * L.k) / (L.n - 1)) : (y1 + y2) / 2, dx = x2 - x1, r = Math.min(8, Math.abs(dx) / 2, Math.abs(my - y1), Math.abs(y2 - my));
          const hx = Math.sign(dx);
          const d = sameRow ? `M${x1},${y1} L${x2},${y2}`
            : dx === 0 ? `M${x1},${y1} L${x2},${y2}`
            : `M${x1},${y1} L${x1},${my - sy * r} Q${x1},${my} ${x1 + hx * r},${my} L${x2 - hx * r},${my} Q${x2},${my} ${x2},${my + sy * r} L${x2},${y2}`;
          // A dark halo under each line keeps crossings readable; the visible line and its heads draw on top.
          return (
            <g key={a + b}>
              <path d={d} fill="none" stroke="var(--stage-panel, #11141a)" strokeWidth={live ? 7 : 5} strokeLinecap="round" />
              <path d={d} fill="none" strokeWidth={live ? 2.5 : 1.75} data-dir={both ? 'both' : 'one'}
                stroke={live ? 'var(--accent-stage)' : IDLE} markerEnd={m} markerStart={both ? m : undefined}
                className={live ? (both ? 'flow-live-both' : 'flow-live') : ''} />
            </g>
          );
        })}
      </svg>
      {nodes.map((n) => {
        const p = at(n), lit = on.has(n.id);
        return (
          <div key={n.id} className={`absolute flex flex-col justify-center rounded-xl border transition-all duration-300 ${compact ? 'px-1 text-center' : 'px-3'} ${lit ? 'stage-glow' : ''}`}
            style={{ left: `${(p.x / width) * 100}%`, top: `${(p.y / height) * 100}%`, width: `${(W / width) * 100}%`, height: `${(H / height) * 100}%`,
              background: lit ? 'color-mix(in oklab, var(--accent-stage) 12%, var(--stage-raise))' : 'var(--stage-raise)',
              borderColor: lit ? undefined : 'var(--stage-line)', opacity: active.length && !lit ? 0.55 : 1 }}>
            <div className={`truncate font-mono font-bold ${compact ? 'text-[8px] tracking-tight' : 'text-[12.5px]'}`} style={{ color: KIND[n.kind] }}>{compact ? n.short ?? n.label : n.label}</div>
            {!compact && <div className="truncate text-[11.5px] stage-dim">{n.sub}</div>}
          </div>
        );
      })}
    </div>
  );
}
