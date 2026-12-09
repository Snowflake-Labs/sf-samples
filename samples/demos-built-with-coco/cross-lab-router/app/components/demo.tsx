'use client';
import { useState } from 'react';

export const BUILT_WITH = [
  { name: 'AI_CLASSIFY (router v1)', url: 'https://docs.snowflake.com/en/sql-reference/functions/ai_classify' },
  { name: 'AI_COMPLETE structured outputs (lean router)', url: 'https://docs.snowflake.com/en/sql-reference/functions/ai_complete-structured-outputs' },
  { name: 'AI_COMPLETE show_details (real tokens)', url: 'https://docs.snowflake.com/en/sql-reference/functions/ai_complete-single-string' },
  { name: 'CORTEX_AI_FUNCTIONS_USAGE_HISTORY (billed credits)', url: 'https://docs.snowflake.com/en/user-guide/snowflake-cortex/ai-func-cost-management' },
  { name: 'Dynamic table (scoreboard)', url: 'https://docs.snowflake.com/en/user-guide/dynamic-tables/best-practices' },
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
          <span key={j} dangerouslySetInnerHTML={{ __html: p.replace(/</g, '&lt;').replace(KW, '<span style="color:#b9a6ff;font-weight:600">$1</span>').replace(/\b(AI_COMPLETE|AI_CLASSIFY)\b/g, '<span style="color:#7fe0c0;font-weight:600">$1</span>') }} />)}
      </div>
    );
  });
}

const BOXES = [
  { x: 10, t: 'ROUTING_REQUEST', s: '32 tasks, 4 types, exact answers' },
  { x: 200, t: 'Router', s: 'AI_CLASSIFY or AI_COMPLETE gpt-5-nano label' },
  { x: 390, t: 'ROUTE_POLICY', s: 'type -> gpt-5-nano / haiku-4-5 / sonnet-4-5' },
  { x: 580, t: 'ATTEMPT', s: 'AI_COMPLETE show_details, GRADE_ANSWER UDF' },
  { x: 770, t: 'ARM_SCOREBOARD', s: 'dynamic table + CORTEX_AI_FUNCTIONS_USAGE_HISTORY by query id' },
];
export function HowItWorks() {
  return (
    <div data-testid="how-it-works">
      <svg viewBox="0 0 960 150" className="w-full" role="img" aria-label="How it works">
        {BOXES.map((b, i) => (
          <g key={b.t}>
            <rect x={b.x} y={20} width={170} height={90} rx={10} fill={i === 1 ? '#efeafd' : '#f6f7f9'} stroke="#6d5bd0" strokeWidth={1.5} />
            <text x={b.x + 85} y={52} textAnchor="middle" fontSize={13} fontWeight={700} fill="#1e222a" fontFamily="JetBrains Mono Variable, monospace">{b.t}</text>
            <foreignObject x={b.x + 8} y={62} width={154} height={46}>
              <div style={{ fontSize: 11, color: '#5f6776', textAlign: 'center', lineHeight: '14px' }}>{b.s}</div>
            </foreignObject>
            {i < BOXES.length - 1 && <path d={`M${b.x + 172} 65 L${b.x + 196} 65`} stroke="#6d5bd0" strokeWidth={2} markerEnd="url(#a)" />}
          </g>
        ))}
        <defs><marker id="a" markerWidth="8" markerHeight="8" refX="6" refY="4" orient="auto"><path d="M0,0 L8,4 L0,8 z" fill="#6d5bd0" /></marker></defs>
        <text x={480} y={138} textAnchor="middle" fontSize={12} fill="#5f6776">All in schema COCO_DEMOS.CROSS_LAB_ROUTER, read by this local Next.js UI</text>
      </svg>
      <p className="mt-1 text-sm text-muted-foreground">One label call picks the model; one AI_COMPLETE per model answers; the bill comes from usage history by query id, router included.</p>
    </div>
  );
}
