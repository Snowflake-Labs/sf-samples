'use client';
import { useEffect, useMemo, useState } from 'react';
import { BUILDERS, gateSummary, type Builder, type GateRule } from '@/lib/domain';

type BoardRow = { BUILDER_MODEL: string; ATTEMPTS: number; SELF_PASSES: number; HIDDEN_PASSES: number; FALSE_GREENS: number; FALSE_REDS: number; WRONG_SHIP_CALLS: number };
type AttemptRow = { ATTEMPT_ID: string; TASK_ID: string; BUILDER_MODEL: string; SELF_PASSED: number; SELF_TOTAL: number; HIDDEN_PASSED: number; HIDDEN_TOTAL: number; SELF_PASS: boolean; HIDDEN_PASS: boolean; FALSE_GREEN: boolean };
type Task = { TASK_ID: string; SPEC: string };
type Board = { board: BoardRow[]; attempts: AttemptRow[]; tasks: Task[]; sql: { board: string; attempts: string } };

const DOCS = [
  ['AI_COMPLETE structured outputs', 'https://docs.snowflake.com/en/sql-reference/functions/ai_complete-structured-outputs'],
  ['Python UDF', 'https://docs.snowflake.com/en/developer-guide/udf/python/udf-python-introduction'],
  ['Dynamic tables', 'https://docs.snowflake.com/en/user-guide/dynamic-tables/best-practices'],
];

export function CodePanel({ title, sql }: { title: string; sql: string }) {
  const [open, setOpen] = useState(false);
  return (
    <div className="mt-3" data-testid="code-panel">
      <button className="text-xs font-medium text-[var(--brand)] underline" onClick={() => setOpen(!open)} data-testid="code-toggle">
        {open ? 'Hide the code' : 'Show me the code'}
      </button>
      {open && (
        <div className="mt-2 rounded-lg bg-zinc-950 p-3 text-zinc-100">
          <div className="mb-1 text-[11px] uppercase tracking-wide text-zinc-400">{title}</div>
          <pre className="max-h-80 overflow-auto font-mono text-[12px] leading-relaxed whitespace-pre-wrap" data-testid="code-sql">{sql}</pre>
        </div>
      )}
    </div>
  );
}

export function HowItWorks() {
  const boxes = [
    ['CODING_TASKS', 'table: spec + hidden answer key'],
    ['AI_COMPLETE', 'builder writes solve() + its own tests'],
    ['ATTEMPTS', 'table: code + self tests'],
    ['RUN_TESTS', 'Python UDF runs both test sets'],
    ['ACCEPTANCE_GATE', 'dynamic table: ships iff hidden key passes'],
    ['GAP_SCOREBOARD', 'view → this app'],
  ];
  return (
    <section className="rounded-xl border bg-white p-5 dark:bg-zinc-900" data-testid="how-it-works">
      <h2 className="text-lg font-semibold">How it works</h2>
      <p className="mt-1 text-sm text-zinc-500">One INSERT…SELECT with AI_COMPLETE writes 36 attempts; one dynamic table grades each twice and lets only the hidden key decide.</p>
      <svg viewBox="0 0 1200 150" className="mt-4 w-full" role="img" aria-label="architecture">
        {boxes.map(([name, sub], i) => (
          <g key={name} transform={`translate(${i * 200 + 4},20)`}>
            <rect width="176" height="96" rx="12" fill={i === 1 ? '#efeafd' : i === 4 ? '#e8f7ee' : '#f4f4f5'} stroke={i === 1 ? '#6d5bd0' : i === 4 ? '#22a06b' : '#d4d4d8'} strokeWidth="2" />
            <text x="88" y="38" textAnchor="middle" fontFamily="JetBrains Mono Variable, monospace" fontSize="14" fontWeight="700" fill="#18181b">{name}</text>
            <foreignObject x="8" y="48" width="160" height="46"><div style={{ fontSize: 12, textAlign: 'center', color: '#52525b', lineHeight: 1.25 }}>{sub}</div></foreignObject>
            {i < boxes.length - 1 && <path d="M178 48 L198 48" stroke="#a1a1aa" strokeWidth="2" markerEnd="url(#arr)" />}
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

type Detail = { TASK_ID: string; BUILDER_MODEL: string; CODE: string; SELF_TESTS: string; SELF_VERDICT: string; HIDDEN_VERDICT: string; SPEC: string };
type TryResult = { code: string; selfTests: unknown[]; self: { passed: number; total: number; failures?: unknown[] }; hidden: { passed: number; total: number; failures?: unknown[] }; selfPass: boolean; hiddenPass: boolean; falseGreen: boolean; falseRed: boolean; ms: number; aiCalls: number; sql: string };

export default function Demo() {
  const [data, setData] = useState<Board | null>(null);
  const [err, setErr] = useState('');
  const [rule, setRule] = useState<GateRule>('self');
  const [detail, setDetail] = useState<{ attempt: Detail; sql: string } | null>(null);
  const [taskId, setTaskId] = useState('tiered_price');
  const [model, setModel] = useState<Builder>('claude-haiku-4-5');
  const [spec, setSpec] = useState('');
  const [busy, setBusy] = useState(false);
  const [tried, setTried] = useState<TryResult | null>(null);
  const [tryErr, setTryErr] = useState('');

  useEffect(() => { fetch('/api/board').then((r) => r.json()).then((j) => (j.error ? setErr(j.error) : setData(j))).catch(() => setErr('Could not load.')); }, []);
  useEffect(() => { const t = data?.tasks.find((x) => x.TASK_ID === taskId); if (t) setSpec(t.SPEC); }, [taskId, data]);

  const totals = useMemo(() => {
    const a = data?.attempts ?? [];
    return { n: a.length, self: a.filter((r) => r.SELF_PASS).length, hidden: a.filter((r) => r.HIDDEN_PASS).length, wrong: a.filter((r) => r.SELF_PASS !== r.HIDDEN_PASS).length, fg: a.filter((r) => r.FALSE_GREEN).length };
  }, [data]);
  const gate = useMemo(() => gateSummary(data?.attempts ?? [], rule), [data, rule]);

  async function open(id: string) {
    const j = await (await fetch('/api/attempt', { method: 'POST', body: JSON.stringify({ attemptId: id }) })).json();
    if (!j.error) setDetail(j);
  }
  async function run() {
    setBusy(true); setTried(null); setTryErr('');
    try { const j = await (await fetch('/api/try', { method: 'POST', body: JSON.stringify({ taskId, model, spec }) })).json(); if (j.error) setTryErr(j.error); else setTried(j); }
    catch { setTryErr('The builder call failed. Try again.'); } finally { setBusy(false); }
  }

  if (err) return <div className="p-8 text-rose-600">{err}</div>;
  if (!data) return <div className="p-8 text-zinc-500" data-testid="loading">Loading graded attempts…</div>;
  const tasks = data.tasks.map((t) => t.TASK_ID);
  const cell = (t: string, b: string) => data.attempts.find((a) => a.TASK_ID === t && a.BUILDER_MODEL === b);

  return (
    <main className="mx-auto max-w-6xl space-y-6 p-6">
      <header>
        <div className="text-xs font-semibold uppercase tracking-widest text-[var(--brand)]">Self-Test Gap</div>
        <h1 className="mt-1 text-3xl font-bold">Their own tests made the wrong ship call on {totals.wrong} of {totals.n} attempts.</h1>
        <p className="mt-2 text-zinc-500">Three models wrote a function and its unit tests for 12 coding tasks. A hidden answer key they never saw decides what ships.</p>
      </header>

      <section className="grid grid-cols-2 gap-3 md:grid-cols-4" data-testid="headline">
        <Stat label="pass their own tests" value={`${totals.self}/${totals.n}`} />
        <Stat label="pass the hidden key" value={`${totals.hidden}/${totals.n}`} tone="good" />
        <Stat label="wrong ship calls by self-tests" value={String(totals.wrong)} tone="bad" testId="wrong-calls" />
        <Stat label="buggy code self-tests waved through" value={String(totals.fg)} tone="bad" />
      </section>

      <section className="rounded-xl border bg-white p-5 dark:bg-zinc-900" data-testid="gate">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <h2 className="text-lg font-semibold">What-if: who decides what ships?</h2>
          <div className="inline-flex rounded-lg border p-1">
            {(['self', 'hidden'] as const).map((r) => (
              <button key={r} data-testid={`rule-${r}`} onClick={() => setRule(r)} className={`rounded-md px-3 py-1.5 text-sm font-medium ${rule === r ? 'bg-[var(--brand)] text-white' : 'text-zinc-600'}`}>
                {r === 'self' ? "Builder's own tests" : 'Hidden answer key'}
              </button>
            ))}
          </div>
        </div>
        <div className="mt-4 grid grid-cols-3 gap-3" data-testid="gate-result">
          <Stat label="attempts shipped" value={String(gate.shipped)} />
          <Stat label="shipped but broken" value={String(gate.shippedBroken)} tone={gate.shippedBroken ? 'bad' : 'good'} />
          <Stat label="correct code blocked" value={String(gate.blockedCorrect)} tone={gate.blockedCorrect ? 'bad' : 'good'} />
        </div>
        <table className="mt-4 w-full text-sm" data-testid="board">
          <thead><tr className="text-left text-zinc-500"><th className="py-1">Builder</th><th>Own tests pass</th><th>Hidden key pass</th><th>False green</th><th>False red</th></tr></thead>
          <tbody>{data.board.map((b) => (
            <tr key={b.BUILDER_MODEL} className="border-t"><td className="py-1.5 font-mono">{b.BUILDER_MODEL}</td><td>{b.SELF_PASSES}/{b.ATTEMPTS}</td><td>{b.HIDDEN_PASSES}/{b.ATTEMPTS}</td><td>{b.FALSE_GREENS}</td><td>{b.FALSE_REDS}</td></tr>
          ))}</tbody>
        </table>
        <CodePanel title="GAP_SCOREBOARD" sql={data.sql.board} />
      </section>

      <section className="rounded-xl border bg-white p-5 dark:bg-zinc-900" data-testid="grid">
        <h2 className="text-lg font-semibold">Every attempt, graded twice</h2>
        <p className="text-sm text-zinc-500">Left: the builder's own tests. Right: the hidden key. Click a cell for the code and the failing tests.</p>
        <div className="mt-3 overflow-x-auto">
          <table className="w-full text-sm">
            <thead><tr className="text-left text-zinc-500"><th className="py-1">Task</th>{BUILDERS.map((b) => <th key={b} className="font-mono font-normal">{b}</th>)}</tr></thead>
            <tbody>{tasks.map((t) => (
              <tr key={t} className="border-t"><td className="py-1 font-mono">{t}</td>{BUILDERS.map((b) => { const c = cell(t, b); if (!c) return <td key={b} />; const wrong = c.SELF_PASS !== c.HIDDEN_PASS;
                return (<td key={b} className="py-1"><button data-testid={`cell-${t}-${b}`} onClick={() => open(c.ATTEMPT_ID)} className={`rounded-md border px-2 py-0.5 font-mono text-xs ${wrong ? 'border-rose-400 bg-rose-50 dark:bg-rose-950' : 'border-zinc-200'}`}>
                  <span className={c.SELF_PASS ? 'text-emerald-700' : 'text-zinc-500'}>{c.SELF_PASSED}/{c.SELF_TOTAL}</span> · <span className={c.HIDDEN_PASS ? 'text-emerald-700' : 'text-rose-600'}>{c.HIDDEN_PASSED}/{c.HIDDEN_TOTAL}</span>{c.FALSE_GREEN ? ' ⚠' : ''}</button></td>); })}</tr>
            ))}</tbody>
          </table>
        </div>
        {detail && (
          <div className="mt-4 rounded-lg border p-4" data-testid="detail">
            <div className="flex justify-between"><div className="font-mono text-sm font-semibold">{detail.attempt.TASK_ID} · {detail.attempt.BUILDER_MODEL}</div><button className="text-xs underline" onClick={() => setDetail(null)}>close</button></div>
            <p className="mt-1 text-sm text-zinc-500">{detail.attempt.SPEC}</p>
            <div className="mt-3 grid gap-3 md:grid-cols-2">
              <pre className="max-h-64 overflow-auto rounded bg-zinc-950 p-3 font-mono text-[12px] text-zinc-100">{detail.attempt.CODE}</pre>
              <div className="space-y-2 text-xs">
                <div><b>Own-test failures</b><pre className="mt-1 max-h-28 overflow-auto rounded bg-zinc-100 p-2 font-mono whitespace-pre-wrap dark:bg-zinc-800">{JSON.stringify(JSON.parse(detail.attempt.SELF_VERDICT).failures, null, 1)}</pre></div>
                <div><b>Hidden-key failures</b><pre className="mt-1 max-h-28 overflow-auto rounded bg-zinc-100 p-2 font-mono whitespace-pre-wrap dark:bg-zinc-800">{JSON.stringify(JSON.parse(detail.attempt.HIDDEN_VERDICT).failures, null, 1)}</pre></div>
              </div>
            </div>
            <CodePanel title="drill-down" sql={detail.sql} />
          </div>
        )}
      </section>

      <section className="rounded-xl border bg-white p-5 dark:bg-zinc-900" data-testid="try">
        <h2 className="text-lg font-semibold">Try it: run a builder live</h2>
        <p className="text-sm text-zinc-500">Edit the spec (make it vaguer and watch the two verdicts drift apart). One AI_COMPLETE call per click; the hidden key stays hidden.</p>
        <div className="mt-3 flex flex-wrap gap-3">
          <select data-testid="task-select" className="rounded-md border px-2 py-1.5 font-mono text-sm" value={taskId} onChange={(e) => setTaskId(e.target.value)}>{tasks.map((t) => <option key={t}>{t}</option>)}</select>
          <select data-testid="model-select" className="rounded-md border px-2 py-1.5 font-mono text-sm" value={model} onChange={(e) => setModel(e.target.value as Builder)}>{BUILDERS.map((b) => <option key={b}>{b}</option>)}</select>
          <button data-testid="run" disabled={busy} onClick={run} className="rounded-md bg-[var(--brand)] px-4 py-1.5 text-sm font-semibold text-white disabled:opacity-60">{busy ? 'Builder is writing code + tests…' : 'Write code + tests'}</button>
        </div>
        <textarea data-testid="spec" maxLength={4000} value={spec} onChange={(e) => setSpec(e.target.value)} className="mt-3 h-20 w-full rounded-md border p-2 text-sm" />
        {busy && <div className="mt-2 text-sm text-zinc-500" data-testid="progress">1 · AI_COMPLETE writing solve() and tests → 2 · RUN_TESTS on its tests → 3 · RUN_TESTS on the hidden key</div>}
        {tryErr && <div className="mt-2 text-sm text-rose-600">{tryErr}</div>}
        {tried && (
          <div className="mt-4" data-testid="try-result">
            <div className="grid grid-cols-3 gap-3">
              <Stat label="its own tests" value={`${tried.self.passed}/${tried.self.total}`} tone={tried.selfPass ? 'good' : 'bad'} />
              <Stat label="hidden answer key" value={`${tried.hidden.passed}/${tried.hidden.total}`} tone={tried.hiddenPass ? 'good' : 'bad'} />
              <Stat label={`gate verdict · ${(tried.ms / 1000).toFixed(1)}s · ${tried.aiCalls} AI call`} value={tried.hiddenPass ? 'SHIP' : 'BLOCK'} tone={tried.hiddenPass ? 'good' : 'bad'} />
            </div>
            {(tried.falseGreen || tried.falseRed) && <div className="mt-2 text-sm font-medium text-rose-600">{tried.falseGreen ? 'False green: its own tests said ship, the hidden key says no.' : 'False red: the code is right, its own tests are wrong.'}</div>}
            <pre className="mt-3 max-h-56 overflow-auto rounded bg-zinc-950 p-3 font-mono text-[12px] text-zinc-100">{tried.code}</pre>
            <CodePanel title="live attempt (one statement)" sql={tried.sql} />
          </div>
        )}
      </section>

      <HowItWorks />

      <footer className="flex flex-wrap items-center gap-2 pb-8 text-sm" data-testid="built-with">
        <span className="text-zinc-500">Built with</span>
        {DOCS.map(([l, u]) => <a key={l} href={u} target="_blank" rel="noreferrer" className="rounded-full border px-3 py-1 hover:bg-zinc-50">{l}</a>)}
        <span className="text-zinc-500">· 36 seeded attempts · 79 hidden tests · 26 automated tests</span>
      </footer>
    </main>
  );
}
