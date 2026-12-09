const BOXES = [
  { name: 'APPROVED_FACTS', feature: 'Table · versioned, human-approved facts' },
  { name: 'AI_COMPLETE agent', feature: 'Structured output · sees the mid-task update' },
  { name: 'AGENT_PROPOSALS', feature: 'Table · action + total + reason' },
  { name: 'GATE_VERDICT', feature: 'SQL UDF · checks current facts, no model' },
  { name: 'GATE_SCOREBOARD', feature: 'Dynamic table · forbidden orders per model' },
];
export function HowItWorks() {
  return (
    <div data-testid="how-it-works">
      <svg viewBox="0 0 1000 170" width="100%" height="170" role="img" aria-label="Data flow">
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
      <p className="text-sm text-muted-foreground mt-2">The agent reads the chat. The gate reads only approved facts, at the moment the order would execute.</p>
    </div>
  );
}
