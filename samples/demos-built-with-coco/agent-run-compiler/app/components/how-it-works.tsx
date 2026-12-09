const BOXES = [
  { name: 'REFUND_REQUESTS', feature: 'Table · 40 synthetic requests' },
  { name: 'AI_COMPLETE agent', feature: 'AI_COMPLETE structured output · ~4 s per run' },
  { name: 'COMPILED_WORKFLOWS', feature: 'One AI_COMPLETE compile → typed spec' },
  { name: 'APPLY_COMPILED_WORKFLOW', feature: 'SQL UDF · milliseconds, no model' },
  { name: 'PARITY_SCOREBOARD', feature: 'Dynamic table · accuracy, parity, break-even' },
];
export function HowItWorks() {
  return (
    <div data-testid="how-it-works">
      <svg viewBox="0 0 1000 170" className="w-full" role="img" aria-label="Data flow">
        {BOXES.map((b, i) => {
          const x = 10 + i * 198;
          return (
            <g key={b.name}>
              <rect x={x} y={30} width={178} height={100} rx={12} className="hiw-box" />
              <text x={x + 89} y={70} textAnchor="middle" className="hiw-name">{b.name}</text>
              <foreignObject x={x + 8} y={80} width={162} height={48}><div className="hiw-feat">{b.feature}</div></foreignObject>
              {i < BOXES.length - 1 && <path d={`M${x + 180} 80 L${x + 196} 80`} className="hiw-arrow" markerEnd="url(#arr)" />}
            </g>
          );
        })}
        <defs><marker id="arr" markerWidth="8" markerHeight="8" refX="6" refY="4" orient="auto"><path d="M0,0 L8,4 L0,8 z" className="hiw-head" /></marker></defs>
      </svg>
      <p className="text-sm text-muted-foreground mt-2">Run the agent a few times, compile its decisions once into a typed spec, then let plain SQL do every repeat.</p>
    </div>
  );
}
