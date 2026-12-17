import type React from 'react';

/** The SQL or code that just ran, with bound values filled in. Renders nothing without SQL. */
export function CodePanel({ sql, title = 'Show me the code' }: { sql?: string; title?: string }) {
  if (!sql) return null;
  return (
    <div className="code-panel mt-3 rounded-md border bg-muted">
      <div className="border-b px-3 py-1.5 text-xs font-medium text-muted-foreground">{title}</div>
      <pre className="overflow-x-auto p-3 font-mono text-xs leading-relaxed whitespace-pre-wrap">{sql}</pre>
    </div>
  );
}

type Box = { x: number; y: number; w: number; title: string; sub: string; kind: 'data' | 'logic' | 'ai' | 'app' };
const FILL: Record<Box['kind'], string> = { data: 'var(--muted)', logic: 'color-mix(in srgb, var(--chart-4) 14%, var(--card))', ai: 'color-mix(in srgb, var(--brand) 16%, var(--card))', app: 'color-mix(in srgb, var(--chart-3) 16%, var(--card))' };

const BOXES: Box[] = [
  { x: 10, y: 20, w: 200, title: 'RUN_STEP', sub: '30 failed runs x 7 steps', kind: 'data' },
  { x: 250, y: 20, w: 200, title: 'RUN_TRANSCRIPT', sub: 'view: numbered steps (LISTAGG)', kind: 'logic' },
  { x: 490, y: 20, w: 230, title: 'FIND_FAILURE_STEP_SMALL / _LARGE', sub: 'AI_COMPLETE, JSON schema', kind: 'ai' },
  { x: 490, y: 130, w: 230, title: 'claude-haiku-4-5 · claude-opus-4-5', sub: 'step, kind, reason + tokens', kind: 'ai' },
  { x: 250, y: 130, w: 200, title: 'STEP_VERDICT', sub: 'RUN_JUDGES: 90 verdicts', kind: 'data' },
  { x: 10, y: 130, w: 200, title: 'JUDGE_SCOREBOARD', sub: 'dynamic table: graded in SQL', kind: 'logic' },
];

function Arrow({ d, label }: { d: string; label?: string }) {
  return (
    <g>
      <path d={d} fill="none" stroke="var(--chart-axis)" strokeWidth={1.5} markerEnd="url(#arrow)" />
      {label ? <text className="fill-muted-foreground text-[10px]">{label}</text> : null}
    </g>
  );
}

/** Architecture: trace rows to transcript to judge UDFs to verdicts to scoreboard. */
export function HowItWorks() {
  return (
    <div className="space-y-3">
      <svg viewBox="0 0 730 210" className="w-full" role="img" aria-label="How the failure step finder works">
        <defs>
          <marker id="arrow" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
            <path d="M0,0 L10,5 L0,10 z" fill="var(--chart-axis)" />
          </marker>
        </defs>
        {BOXES.map((b) => (
          <g key={b.title}>
            <rect x={b.x} y={b.y} width={b.w} height={58} rx={8} fill={FILL[b.kind]} stroke="var(--border)" />
            <text x={b.x + 12} y={b.y + 24} className="fill-foreground text-[13px] font-semibold">{b.title}</text>
            <text x={b.x + 12} y={b.y + 43} className="fill-muted-foreground text-[11px]">{b.sub}</text>
          </g>
        ))}
        <Arrow d="M210,49 L248,49" />
        <Arrow d="M450,49 L488,49" />
        <Arrow d="M605,80 L605,128" />
        <Arrow d="M488,159 L452,159" />
        <Arrow d="M250,159 L212,159" />
      </svg>
      <ul className="grid gap-1 text-sm text-muted-foreground md:grid-cols-2">
        <li><b className="text-foreground">The trace is a table:</b> every user message, tool call and tool result is a row in RUN_STEP; the RUN_TRANSCRIPT view numbers them.</li>
        <li><b className="text-foreground">One call per run:</b> a SQL UDF wraps AI_COMPLETE with a TYPE OBJECT(step, kind, reason) schema and show_details for real token counts.</li>
        <li><b className="text-foreground">Root cause, not symptom:</b> the prompt asks for the FIRST step where the agent went wrong; the last step is where it only showed up.</li>
        <li><b className="text-foreground">Graded in plain SQL:</b> the JUDGE_SCOREBOARD dynamic table compares each verdict with the labeled step, no model in the grader.</li>
      </ul>
    </div>
  );
}

export function Pill({ children, tone }: { children: React.ReactNode; tone: 'allow' | 'block' | 'run' | 'muted' }) {
  const cls = {
    allow: 'bg-[color-mix(in_srgb,var(--success)_14%,transparent)] text-[var(--success)]',
    block: 'bg-[color-mix(in_srgb,var(--destructive)_14%,transparent)] text-[var(--destructive)]',
    run: 'bg-[color-mix(in_srgb,var(--warning)_16%,transparent)] text-[var(--warning)]',
    muted: 'bg-muted text-muted-foreground',
  }[tone];
  return <span className={`inline-flex items-center rounded-full px-2.5 py-0.5 text-xs font-semibold ${cls}`}>{children}</span>;
}
