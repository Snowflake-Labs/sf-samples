'use client';
import { useState } from 'react';

const BOX = [
  { x: 10, t: 'BANK_LINE', s: 'table · bank feed' },
  { x: 185, t: 'AI_CLASSIFY', s: 'Cortex AI function' },
  { x: 360, t: 'GL_PROPOSAL', s: 'table · PROPOSED' },
  { x: 535, t: 'REVIEW_PROPOSAL', s: 'SQL procedure · owner' },
  { x: 710, t: 'GL_ENTRY', s: 'table · posted only' },
  { x: 885, t: 'TRIAL_BALANCE', s: 'dynamic table' },
];

export function HowItWorks() {
  return (
    <div data-testid="how-it-works" className="rounded-xl border bg-card p-4">
      <svg viewBox="0 0 1060 150" className="w-full">
        {BOX.map((b, i) => (
          <g key={b.t}>
            <rect x={b.x} y={30} width={160} height={70} rx={10} fill={i === 1 ? '#6d5bd0' : i === 3 ? '#e8a33d' : 'transparent'} stroke="#6d5bd0" strokeWidth={2} />
            <text x={b.x + 80} y={60} textAnchor="middle" fontSize={14} fontWeight={700} fill={i === 1 ? '#fff' : 'currentColor'} fontFamily="JetBrains Mono Variable, monospace">{b.t}</text>
            <text x={b.x + 80} y={82} textAnchor="middle" fontSize={12} fill={i === 1 ? '#fff' : 'currentColor'} opacity={0.8}>{b.s}</text>
            {i < BOX.length - 1 && <path d={`M${b.x + 162} 65 L${b.x + 183} 65`} stroke="#6d5bd0" strokeWidth={2} markerEnd="url(#a)" />}
          </g>
        ))}
        <text x={530} y={128} textAnchor="middle" fontSize={13} fill="currentColor">AUDIT_EVENT logs every step · V_UNAPPROVED_POSTINGS must stay empty</text>
        <defs><marker id="a" markerWidth="8" markerHeight="8" refX="6" refY="4" orient="auto"><path d="M0,0 L8,4 L0,8 z" fill="#6d5bd0" /></marker></defs>
      </svg>
      <p className="mt-2 text-center text-sm text-muted-foreground">One INSERT…SELECT with AI_CLASSIFY writes proposals; only an owner&apos;s CALL turns one into a ledger entry.</p>
    </div>
  );
}

export function CodePanel({ sql }: { sql?: string }) {
  const [open, setOpen] = useState(true);
  if (!sql) return '';
  return (
    <div className="code-panel mt-3 rounded-lg border bg-muted/40">
      <button data-testid="code-toggle" className="w-full px-3 py-1.5 text-left text-xs font-semibold" onClick={() => setOpen(!open)}>{open ? '▾' : '▸'} Show me the code</button>
      {open && <pre data-testid="code" className="overflow-x-auto px-3 pb-3 font-mono text-xs leading-relaxed whitespace-pre-wrap">{sql}</pre>}
    </div>
  );
}
