'use client';
import { useCallback, useEffect, useMemo, useState } from 'react';
import { KEYS, MAX_PER_QUESTION, type Key, type Rule } from '@/lib/domain';

type Score = { APPROACH: string; CORRECT: number; TOTAL: number; MISSED: number; FALSE_ALARMS: number; AI_CALLS: number; ELAPSED_S: number };
type Ticket = { TICKET_ID: string; CUSTOMER_TIER: string; BODY: string; GOLD: string; PER_QUESTION: string; BATCHED: string; PROMPT_TOKENS: number; COMPLETION_TOKENS: number; QUEUE: string; RULE_ID: string | null };
type Board = { scoreboard: Score[]; tickets: Ticket[]; rules: Rule[]; sql: { scoreboard: string; tickets: string } };
type TryResult = { mode: string; decisions: Record<string, boolean>; queue: string; ruleId: string | null; aiCalls: number; tokens: { prompt: number; completion: number } | null; ms: number; sql: string };

const DOCS = [
  ['AI_COMPLETE structured outputs', 'https://docs.snowflake.com/en/sql-reference/functions/ai_complete-structured-outputs'],
  ['AI_FILTER', 'https://docs.snowflake.com/en/sql-reference/functions/ai_filter'],
  ['Dynamic tables', 'https://docs.snowflake.com/en/user-guide/dynamic-tables/best-practices'],
];

export function CodePanel({ title, sql }: { title: string; sql: string }) {
  const [open, setOpen] = useState(false);
  return (
    <div className="mt-3" data-testid="code-panel">
      <button className="text-xs font-medium text-[var(--brand)] underline" onClick={() => setOpen(!open)} data-testid="code-toggle">{open ? 'Hide the code' : 'Show me the code'}</button>
      {open && (<div className="mt-2 rounded-lg bg-zinc-950 p-3 text-zinc-100"><div className="mb-1 text-[11px] uppercase tracking-wide text-zinc-400">{title}</div>
        <pre className="max-h-80 overflow-auto font-mono text-[12px] leading-relaxed whitespace-pre-wrap" data-testid="code-sql">{sql}</pre></div>)}
    </div>
  );
}

export function HowItWorks() {
  const boxes: [string, string, string][] = [
    ['TICKETS', 'table: 24 tickets + 8 questions', '#f4f4f5'],
    ['AI_FILTER', '1 call per question: 192', '#efeafd'],
    ['AI_COMPLETE', '1 call per ticket, 8 booleans: 24', '#efeafd'],
    ['POLICY_RULES', 'table: question → queue, by priority', '#f4f4f5'],
    ['ROUTED_TICKETS', 'dynamic table: first matching rule', '#e8f7ee'],
    ['DECISION_SCOREBOARD', 'view: graded vs gold in SQL', '#e8f7ee'],
  ];
  return (
    <section className="rounded-xl border bg-white p-5 dark:bg-zinc-900" data-testid="how-it-works">
      <h2 className="text-lg font-semibold">How it works</h2>
      <p className="mt-1 text-sm text-zinc-500">One AI_COMPLETE call with a JSON schema returns all 8 decisions; a rules table plus a dynamic table turns decisions into a queue, with no model in the loop.</p>
      <svg viewBox="0 0 1200 150" className="mt-4 w-full" role="img" aria-label="architecture">
        {boxes.map(([name, sub, fill], i) => (
          <g key={name} transform={`translate(${i * 200 + 4},20)`}>
            <rect width="180" height="96" rx="12" fill={fill} stroke={fill === '#efeafd' ? '#6d5bd0' : fill === '#e8f7ee' ? '#22a06b' : '#d4d4d8'} strokeWidth="2" />
            <text x="90" y="38" textAnchor="middle" fontFamily="JetBrains Mono Variable, monospace" fontSize={name.length > 15 ? 12 : 14} fontWeight="700" fill="#18181b">{name}</text>
            <foreignObject x="8" y="48" width="164" height="46"><div style={{ fontSize: 12, textAlign: 'center', color: '#52525b', lineHeight: 1.25 }}>{sub}</div></foreignObject>
            {i < boxes.length - 1 && <path d="M181 48 L198 48" stroke="#a1a1aa" strokeWidth="2" markerEnd="url(#arr)" />}
          </g>
        ))}
        <defs><marker id="arr" markerWidth="8" markerHeight="8" refX="6" refY="4" orient="auto"><path d="M0,0 L8,4 L0,8 z" fill="#a1a1aa" /></marker></defs>
      </svg>
    </section>
  );
}

function Stat({ label, value, tone, testId }: { label: string; value: string; tone?: 'bad' | 'good'; testId?: string }) {
  const c = tone === 'bad' ? 'text-rose-600' : tone === 'good' ? 'text-emerald-600' : 'text-zinc-900 dark:text-zinc-50';
  return (<div className="rounded-xl border bg-white p-4 dark:bg-zinc-900" data-testid={testId}><div className={`text-3xl font-bold tabular-nums ${c}`}>{value}</div><div className="mt-1 text-sm text-zinc-500">{label}</div></div>);
}
const j = (s: string) => (s ? (JSON.parse(s) as Record<string, boolean>) : {});
// Snowflake returns NUMBER columns as strings through the driver.
const num = (s: Score): Score => ({ ...s, CORRECT: Number(s.CORRECT), TOTAL: Number(s.TOTAL), MISSED: Number(s.MISSED), FALSE_ALARMS: Number(s.FALSE_ALARMS), AI_CALLS: Number(s.AI_CALLS), ELAPSED_S: Number(s.ELAPSED_S) });

export default function Demo() {
  const [data, setData] = useState<Board | null>(null);
  const [err, setErr] = useState('');
  const [open, setOpen] = useState<string | null>(null);
  const [policyBusy, setPolicyBusy] = useState(false);
  const [policySql, setPolicySql] = useState('');
  const [text, setText] = useState('My account was hacked last night and you charged me twice. Refund it or I call my lawyer.');
  const [mode, setMode] = useState<'batched' | 'per_question'>('batched');
  const [keys, setKeys] = useState<Key[]>(['refund', 'legal', 'security', 'billing_error']);
  const [busy, setBusy] = useState(false);
  const [tried, setTried] = useState<TryResult | null>(null);
  const [tryErr, setTryErr] = useState('');

  const load = useCallback(() => fetch('/api/board').then((r) => r.json()).then((x) => (x.error ? setErr(x.error) : setData(x))).catch(() => setErr('Could not load.')), []);
  useEffect(() => { load(); }, [load]);

  const queues = useMemo(() => { const m: Record<string, number> = {}; (data?.tickets ?? []).forEach((t) => (m[t.QUEUE] = (m[t.QUEUE] ?? 0) + 1)); return Object.entries(m).sort((a, b) => b[1] - a[1]); }, [data]);
  const tokens = useMemo(() => (data?.tickets ?? []).reduce((a, t) => a + Number(t.PROMPT_TOKENS) + Number(t.COMPLETION_TOKENS), 0), [data]);

  async function toggle(r: Rule | null) {
    setPolicyBusy(true);
    const x = await (await fetch('/api/policy', { method: 'POST', body: JSON.stringify(r ? { ruleId: r.RULE_ID, enabled: !r.ENABLED } : { reset: true }) })).json();
    if (x.sql) setPolicySql(x.sql); await load(); setPolicyBusy(false);
  }
  async function run() {
    setBusy(true); setTried(null); setTryErr('');
    try { const x = await (await fetch('/api/try', { method: 'POST', body: JSON.stringify({ text, mode, keys }) })).json(); if (x.error) setTryErr(x.error); else setTried(x); }
    catch { setTryErr('The AI call failed. Try again.'); } finally { setBusy(false); }
  }

  if (err) return <div className="p-8 text-rose-600">{err}</div>;
  if (!data) return <div className="p-8 text-zinc-500" data-testid="loading">Loading stored decisions…</div>;
  const pq = num(data.scoreboard.find((s) => s.APPROACH === 'per_question')!); const bt = num(data.scoreboard.find((s) => s.APPROACH === 'batched')!);
  const detail = data.tickets.find((t) => t.TICKET_ID === open);

  return (
    <main className="mx-auto max-w-6xl space-y-6 p-6">
      <header>
        <div className="text-xs font-semibold uppercase tracking-widest text-[var(--brand)]">Batched Decisions</div>
        <h1 className="mt-1 text-3xl font-bold" data-testid="headline-text">8 routing decisions per call: {bt.AI_CALLS} model calls instead of {pq.AI_CALLS}.</h1>
        <p className="mt-2 text-zinc-500">24 support tickets, 8 yes/no questions each. Ask one question per call, or all eight in one structured call, then grade both against hand-written answers.</p>
      </header>

      <section className="grid gap-4 md:grid-cols-2" data-testid="headline">
        {[pq, bt].map((s) => (
          <div key={s.APPROACH} className="rounded-xl border bg-white p-5 dark:bg-zinc-900" data-testid={`approach-${s.APPROACH}`}>
            <div className="font-mono text-sm font-semibold">{s.APPROACH === 'batched' ? 'AI_COMPLETE · 8 questions per call' : 'AI_FILTER · 1 question per call'}</div>
            <div className="mt-3 grid grid-cols-3 gap-3">
              <Stat label="model calls" value={String(s.AI_CALLS)} tone={s.APPROACH === 'batched' ? 'good' : undefined} />
              <Stat label="decisions correct" value={`${s.CORRECT}/${s.TOTAL}`} />
              <Stat label="missed · false alarms" value={`${s.MISSED} · ${s.FALSE_ALARMS}`} tone={s.MISSED + s.FALSE_ALARMS > 4 ? 'bad' : undefined} />
            </div>
            <div className="mt-2 text-xs text-zinc-500">wall clock for the whole batch: {s.ELAPSED_S}s{s.APPROACH === 'batched' ? ` · ${tokens.toLocaleString()} tokens (from show_details)` : ''}</div>
          </div>
        ))}
      </section>
      <CodePanel title="DECISION_SCOREBOARD" sql={data.sql.scoreboard} />

      <section className="rounded-xl border bg-white p-5 dark:bg-zinc-900" data-testid="grid">
        <h2 className="text-lg font-semibold">Every decision, both ways</h2>
        <p className="text-sm text-zinc-500">Each cell: per-question / batched. Red means it disagrees with the gold answer. Click a ticket for the detail.</p>
        <div className="mt-3 overflow-x-auto">
          <table className="w-full text-xs">
            <thead><tr className="text-left text-zinc-500"><th className="py-1">Ticket</th>{KEYS.map((k) => <th key={k} className="font-mono font-normal">{k}</th>)}<th>Queue</th></tr></thead>
            <tbody>{data.tickets.map((t) => { const g = j(t.GOLD), p = j(t.PER_QUESTION), b = j(t.BATCHED);
              return (<tr key={t.TICKET_ID} className={`cursor-pointer border-t hover:bg-zinc-50 dark:hover:bg-zinc-800 ${open === t.TICKET_ID ? 'bg-violet-50 dark:bg-violet-950' : ''}`} onClick={() => setOpen(t.TICKET_ID)} data-testid={`row-${t.TICKET_ID}`}>
                <td className="py-1 font-mono">{t.TICKET_ID}</td>
                {KEYS.map((k) => (<td key={k} className="font-mono"><span className={p[k] !== g[k] ? 'font-bold text-rose-600' : g[k] ? 'text-emerald-700' : 'text-zinc-300'}>{p[k] ? 'Y' : '·'}</span> / <span className={b[k] !== g[k] ? 'font-bold text-rose-600' : g[k] ? 'text-emerald-700' : 'text-zinc-300'}>{b[k] ? 'Y' : '·'}</span></td>))}
                <td className="font-mono">{t.QUEUE}</td></tr>); })}</tbody>
          </table>
        </div>
        {detail && (() => { const g = j(detail.GOLD), p = j(detail.PER_QUESTION), b = j(detail.BATCHED); return (
          <div className="mt-4 rounded-lg border p-4" data-testid="detail">
            <div className="flex justify-between"><div className="font-mono text-sm font-semibold">{detail.TICKET_ID} · {detail.CUSTOMER_TIER} · routed to {detail.QUEUE}{detail.RULE_ID ? ` by ${detail.RULE_ID}` : ''}</div><button className="text-xs underline" onClick={() => setOpen(null)}>close</button></div>
            <p className="mt-2 text-base">“{detail.BODY}”</p>
            <table className="mt-3 text-sm"><thead><tr className="text-left text-zinc-500"><th className="pr-6">Question</th><th className="pr-6">Gold</th><th className="pr-6">AI_FILTER</th><th>AI_COMPLETE batch</th></tr></thead>
              <tbody>{KEYS.map((k) => (<tr key={k}><td className="pr-6 font-mono">{k}</td><td>{String(g[k])}</td><td className={p[k] !== g[k] ? 'font-bold text-rose-600' : ''}>{String(p[k])}</td><td className={b[k] !== g[k] ? 'font-bold text-rose-600' : ''}>{String(b[k])}</td></tr>))}</tbody></table>
            <div className="mt-2 text-xs text-zinc-500">batched call: {detail.PROMPT_TOKENS} prompt + {detail.COMPLETION_TOKENS} completion tokens</div>
          </div>); })()}
      </section>

      <section className="rounded-xl border bg-white p-5 dark:bg-zinc-900" data-testid="policy">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <h2 className="text-lg font-semibold">What-if: change the policy, not the prompt</h2>
          <button className="text-xs underline" disabled={policyBusy} onClick={() => toggle(null)} data-testid="policy-reset">reset rules</button>
        </div>
        <p className="text-sm text-zinc-500">Decisions are stored rows. Turning a rule off re-routes every ticket through the dynamic table with 0 model calls.</p>
        <div className="mt-3 grid gap-4 md:grid-cols-2">
          <div className="space-y-1">{data.rules.map((r) => (
            <label key={r.RULE_ID} className="flex items-center gap-3 text-sm"><input type="checkbox" checked={r.ENABLED} disabled={policyBusy} onChange={() => toggle(r)} data-testid={`rule-${r.RULE_ID}`} className="h-4 w-4 accent-[var(--brand)]" />
              <span className="font-mono">{r.PRIORITY}. if {r.QUESTION_KEY} → {r.QUEUE}</span></label>))}</div>
          <div data-testid="queues">{policyBusy && <div className="text-sm text-zinc-500" data-testid="policy-progress">UPDATE POLICY_RULES → REFRESH ROUTED_TICKETS…</div>}
            {queues.map(([q, n]) => (<div key={q} className="mb-1 flex items-center gap-2 text-sm"><span className="w-28 font-mono">{q}</span><div className="h-4 rounded bg-[var(--brand)]" style={{ width: `${n * 14}px` }} /><span className="tabular-nums">{n}</span></div>))}
            <div className="mt-2 text-xs text-zinc-500">model calls for this re-route: 0</div></div>
        </div>
        {policySql && <CodePanel title="what just ran" sql={policySql} />}
      </section>

      <section className="rounded-xl border bg-white p-5 dark:bg-zinc-900" data-testid="try">
        <h2 className="text-lg font-semibold">Try it: your own ticket</h2>
        <p className="text-sm text-zinc-500">Batched: 1 AI_COMPLETE call answers all 8. Per-question: one AI_FILTER per picked question (up to {MAX_PER_QUESTION}).</p>
        <textarea data-testid="ticket" maxLength={4000} value={text} onChange={(e) => setText(e.target.value)} className="mt-3 h-20 w-full rounded-md border p-2 text-sm" />
        <div className="mt-2 flex flex-wrap items-center gap-3">
          <div className="inline-flex rounded-lg border p-1">{(['batched', 'per_question'] as const).map((m) => (
            <button key={m} data-testid={`mode-${m}`} onClick={() => setMode(m)} className={`rounded-md px-3 py-1.5 text-sm font-medium ${mode === m ? 'bg-[var(--brand)] text-white' : 'text-zinc-600'}`}>{m === 'batched' ? 'Batched (1 call)' : 'Per question'}</button>))}</div>
          {mode === 'per_question' && KEYS.map((k) => (<label key={k} className="flex items-center gap-1 font-mono text-xs"><input type="checkbox" checked={keys.includes(k)} onChange={() => setKeys(keys.includes(k) ? keys.filter((x) => x !== k) : keys.length < MAX_PER_QUESTION ? [...keys, k] : keys)} />{k}</label>))}
          <button data-testid="run" disabled={busy} onClick={run} className="rounded-md bg-[var(--brand)] px-4 py-1.5 text-sm font-semibold text-white disabled:opacity-60">{busy ? 'Deciding…' : 'Decide + route'}</button>
        </div>
        {busy && <div className="mt-2 text-sm text-zinc-500" data-testid="progress">{mode === 'batched' ? '1 · AI_COMPLETE answers 8 questions → 2 · policy rules pick a queue' : `1 · ${keys.length} AI_FILTER calls → 2 · policy rules pick a queue`}</div>}
        {tryErr && <div className="mt-2 text-sm text-rose-600">{tryErr}</div>}
        {tried && (
          <div className="mt-4" data-testid="try-result">
            <div className="flex flex-wrap gap-2">{Object.entries(tried.decisions).map(([k, v]) => (<span key={k} className={`rounded-full border px-3 py-1 font-mono text-sm ${v ? 'border-violet-400 bg-violet-50 text-violet-800 dark:bg-violet-950 dark:text-violet-200' : 'text-zinc-400'}`}>{k}: {v ? 'yes' : 'no'}</span>))}</div>
            <div className="mt-3 grid grid-cols-3 gap-3">
              <Stat label="routed to" value={tried.queue} tone="good" testId="try-queue" />
              <Stat label="model calls" value={String(tried.aiCalls)} />
              <Stat label={tried.tokens ? `${tried.tokens.prompt}+${tried.tokens.completion} tokens` : 'latency'} value={`${(tried.ms / 1000).toFixed(1)}s`} />
            </div>
            <CodePanel title="live statement" sql={tried.sql} />
          </div>
        )}
      </section>

      <HowItWorks />

      <footer className="flex flex-wrap items-center gap-2 pb-8 text-sm" data-testid="built-with">
        <span className="text-zinc-500">Built with</span>
        {DOCS.map(([l, u]) => <a key={l} href={u} target="_blank" rel="noreferrer" className="rounded-full border px-3 py-1 hover:bg-zinc-50">{l}</a>)}
        <span className="text-zinc-500">· 24 tickets · 192 graded decisions · 7 SQL + 11 app tests</span>
      </footer>
    </main>
  );
}
