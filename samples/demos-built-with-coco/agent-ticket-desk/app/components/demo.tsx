'use client';
import { useState } from 'react';

export const BUILT_WITH = [
  { name: 'AI_CLASSIFY (queue triage)', url: 'https://docs.snowflake.com/en/sql-reference/functions/ai_classify' },
  { name: 'AI_EMBED (report fingerprints)', url: 'https://docs.snowflake.com/en/sql-reference/functions/ai_embed' },
  { name: 'VECTOR_COSINE_SIMILARITY (merge policy)', url: 'https://docs.snowflake.com/en/sql-reference/functions/vector_cosine_similarity' },
  { name: 'SQL stored procedure (one claim per ticket)', url: 'https://docs.snowflake.com/en/developer-guide/snowflake-scripting/index' },
  { name: 'Dynamic table (ticket board)', url: 'https://docs.snowflake.com/en/user-guide/dynamic-tables/best-practices' },
];

export function CodePanel({ sql, label = 'Show me the code' }: { sql?: string; label?: string }) {
  const [open, setOpen] = useState(false);
  if (!sql) return null;
  return (
    <div data-testid="code-panel" className="mt-3">
      <button data-testid="code-toggle" onClick={() => setOpen(!open)} className="text-sm font-medium text-primary underline-offset-2 hover:underline">
        {open ? 'Hide the code' : label}
      </button>
      {open && (
        <pre data-testid="code-body" className="mt-2 overflow-x-auto rounded-md bg-[#1e1b2e] p-3 font-mono text-[12px] leading-5 text-[#e8e6f3]">
          {highlight(sql)}
        </pre>
      )}
    </div>
  );
}

const KW = /\b(SELECT|FROM|WHERE|AND|ORDER BY|GROUP BY|AS|TRUE|INSERT|INTO|IFF|COUNT|SUM|MIN|DISTINCT|DYNAMIC TABLE|CREATE|LEFT JOIN|JOIN|ON)\b/g;
function highlight(sql: string) {
  return sql.split('\n').map((line, i) => {
    const parts = line.split(/('(?:[^']|'')*')/g);
    return (
      <div key={i}>
        {parts.map((p, j) =>
          p.startsWith("'") ? <span key={j} className="text-[#f3c77a]">{p}</span> :
          <span key={j} dangerouslySetInnerHTML={{ __html: p.replace(/</g, '&lt;').replace(KW, '<span style="color:#b9a6ff;font-weight:600">$1</span>').replace(/\b(AI_EMBED|AI_CLASSIFY|VECTOR_COSINE_SIMILARITY|CLAIM_NEXT_TICKET)\b/g, '<span style="color:#7fe0c0;font-weight:600">$1</span>') }} />)}
      </div>
    );
  });
}

const BOXES = [
  { x: 10, t: 'AGENT_REPORT', s: '27 reports filed by 4 agents' },
  { x: 200, t: 'REPORT_TRIAGE', s: 'AI_CLASSIFY into 4 queues' },
  { x: 390, t: 'REPORT_FINGERPRINT', s: 'AI_EMBED arctic-embed-l-v2.0' },
  { x: 580, t: 'TICKET', s: 'MERGE_AT: cosine >= 0.60, same queue' },
  { x: 770, t: 'CLAIM_NEXT_TICKET', s: 'UPDATE ... WHERE status = OPEN; TICKET_BOARD dynamic table' },
];
export function HowItWorks() {
  return (
    <div data-testid="how-it-works">
      <svg viewBox="0 0 960 150" className="w-full" role="img" aria-label="How it works">
        {BOXES.map((b, i) => (
          <g key={b.t}>
            <rect x={b.x} y={20} width={170} height={90} rx={10} fill={i === 1 || i === 2 ? '#efeafd' : '#f6f7f9'} stroke="#6d5bd0" strokeWidth={1.5} />
            <text x={b.x + 85} y={52} textAnchor="middle" fontSize={12} fontWeight={700} fill="#1e222a" fontFamily="JetBrains Mono Variable, monospace">{b.t}</text>
            <foreignObject x={b.x + 8} y={62} width={154} height={46}>
              <div style={{ fontSize: 11, color: '#5f6776', textAlign: 'center', lineHeight: '14px' }}>{b.s}</div>
            </foreignObject>
            {i < BOXES.length - 1 && <path d={`M${b.x + 172} 65 L${b.x + 196} 65`} stroke="#6d5bd0" strokeWidth={2} markerEnd="url(#a)" />}
          </g>
        ))}
        <defs><marker id="a" markerWidth="8" markerHeight="8" refX="6" refY="4" orient="auto"><path d="M0,0 L8,4 L0,8 z" fill="#6d5bd0" /></marker></defs>
        <text x={480} y={138} textAnchor="middle" fontSize={12} fill="#5f6776">All in schema COCO_DEMOS.AGENT_TICKET_DESK, read by this local Next.js UI</text>
      </svg>
      <p className="mt-1 text-sm text-muted-foreground">Two AI calls per report (a label and a fingerprint); merging and claiming are plain SQL.</p>
    </div>
  );
}
