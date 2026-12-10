const BOXES = [
  { name: 'PagerDuty alert', feature: 'INC-2291 · revenue -38% day over day' },
  { name: 'Strands Harness', feature: 'create_harness() · loop, tools, subagent' },
  { name: 'query_snowflake', feature: 'Read-only SQL · RAW_ORDERS, FX_RATES, FCT_REVENUE' },
  { name: 'Cortex REST API', feature: 'OpenAI-compatible · the model (openai-gpt-5)' },
  { name: 'INCIDENT_STATUS', feature: 'Table · stakeholder updates' },
  { name: 'DATA_TEAM_HANDOFFS', feature: 'Table · root cause + evidence SQL → fixed in CoCo' },
];
export function HowItWorks() {
  return (
    <div data-testid="how-it-works">
      <svg viewBox="0 0 1000 170" width="100%" height="170" role="img" aria-label="Data flow">
        {BOXES.map((b, i) => {
          const x = 6 + i * 166;
          return (
            <g key={b.name}>
              <rect x={x} y={30} width={150} height={104} rx={12} className="hiw-box" />
              <text x={x + 75} y={62} textAnchor="middle" className="hiw-name">{b.name}</text>
              <foreignObject x={x + 6} y={72} width={138} height={58}><div className="hiw-feat">{b.feature}</div></foreignObject>
              {i < BOXES.length - 1 && <path d={`M${x + 151} 82 L${x + 164} 82`} className="hiw-arrow" markerEnd="url(#arr)" />}
            </g>
          );
        })}
        <defs><marker id="arr" markerWidth="8" markerHeight="8" refX="6" refY="4" orient="auto"><path d="M0,0 L8,4 L0,8 z" className="hiw-head" /></marker></defs>
      </svg>
      <p className="text-sm text-muted-foreground mt-2">
        Strands Harness runs the loop. Snowflake holds the data the agent may only read, serves the model, and keeps the incident record. The fix goes to the data team in CoCo.
      </p>
    </div>
  );
}
