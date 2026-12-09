export type Span = { SEQ: number; SPAN_KIND: string; NAME: string; STATUS: string; LATENCY_MS: number };

/** SVG span waterfall: one bar per span, offset by the spans before it. */
export function Waterfall({ spans }: { spans: Span[] }) {
  const total = spans.reduce((a, s) => a + Number(s.LATENCY_MS), 0) || 1;
  let t = 0;
  const W = 520, H = 26;
  return (
    <svg data-testid="waterfall" viewBox={`0 0 ${W + 150} ${spans.length * H + 10}`} width="100%" height={spans.length * H + 10} style={{ display: "block", minHeight: spans.length * H + 10 }}>
      {spans.map((s, i) => {
        const x = 150 + (t / total) * W, w = Math.max(3, (Number(s.LATENCY_MS) / total) * W);
        t += Number(s.LATENCY_MS);
        const fill = s.STATUS === 'error' ? '#e11d48' : s.SPAN_KIND === 'llm' ? '#6d5bd0' : '#0f9d76';
        return (
          <g key={i} data-testid="span-bar">
            <text x={0} y={i * H + 18} fontSize={13} fill="currentColor">{s.NAME}</text>
            <rect x={x} y={i * H + 5} width={w} height={18} rx={3} fill={fill} />
            <text x={Math.min(x + w + 4, W + 110)} y={i * H + 18} fontSize={11} fill="currentColor">{Number(s.LATENCY_MS)} ms</text>
          </g>
        );
      })}
    </svg>
  );
}
