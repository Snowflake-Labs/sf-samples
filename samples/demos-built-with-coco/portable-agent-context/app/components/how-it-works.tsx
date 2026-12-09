const boxes = [
  { x: 10, y: 20, t: 'Shared context pack', s: 'CONTEXT_ITEM', f: 'table + AI_EMBED vectors' },
  { x: 10, y: 130, t: 'Revocation', s: 'CONTEXT_ACCESS', f: 'row access policy' },
  { x: 10, y: 240, t: 'Governed metric', s: 'REVENUE_METRICS', f: 'semantic view' },
  { x: 330, y: 130, t: 'One agent turn', s: 'ASK_AGENT', f: 'SQL procedure + AI_COMPLETE' },
  { x: 650, y: 60, t: 'Sales copilot', s: 'claude-haiku-4-5', f: 'agent profile' },
  { x: 650, y: 200, t: 'Finance analyst', s: 'openai-gpt-5-mini', f: 'agent profile' },
];
export function HowItWorks() {
  return (
    <svg data-testid="how-it-works" viewBox="0 0 900 320" className="w-full">
      <defs><marker id="a" markerWidth="8" markerHeight="8" refX="7" refY="4" orient="auto"><path d="M0,0 L8,4 L0,8 z" fill="#6d5bd0" /></marker></defs>
      {[[250, 55, 330, 160], [250, 165, 330, 165], [250, 275, 330, 175], [570, 160, 650, 95], [570, 170, 650, 235]].map(([a, b, c, d], i) => (
        <line key={i} x1={a} y1={b} x2={c} y2={d} stroke="#6d5bd0" strokeWidth="2" markerEnd="url(#a)" />
      ))}
      {boxes.map((b) => (
        <g key={b.s}>
          <rect x={b.x} y={b.y} width="240" height="70" rx="10" fill="var(--card)" stroke="#6d5bd0" strokeWidth="1.5" />
          <text x={b.x + 12} y={b.y + 22} fontSize="14" fontWeight="600" fill="currentColor">{b.t}</text>
          <text x={b.x + 12} y={b.y + 42} fontSize="13" fontFamily="var(--font-mono)" fill="#6d5bd0">{b.s}</text>
          <text x={b.x + 12} y={b.y + 60} fontSize="12" fill="currentColor" opacity="0.7">{b.f}</text>
        </g>
      ))}
    </svg>
  );
}
