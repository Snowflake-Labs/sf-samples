'use client';

import { CodePanel } from '@/components/code-panel';
import { HowItWorks } from '@/components/how-it-works';
import { Waterfall, type Span } from '@/components/waterfall';
import { useCallback, useEffect, useState } from 'react';
import { Bar, BarChart, CartesianGrid, Legend, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts';

type Pattern = { PATTERN_ID: string; TITLE: string; MATCHED_RUNS: number; OTHER_RUNS: number; MATCHED_REOPENED: number; OTHER_REOPENED: number; REOPEN_RATE_MATCHED: number; REOPEN_RATE_OTHER: number; LIFT: number; CSAT_MATCHED: number; CSAT_OTHER: number };
type Run = { RUN_ID: number; CUSTOMER_MSG: string; FINAL_REPLY: string; LABEL: string; REOPENED_7D: boolean; CSAT: number; SPANS: number; TOTAL_MS: number };

const BUILT_WITH = [
  { label: 'AI_CLASSIFY', href: 'https://docs.snowflake.com/en/sql-reference/functions/ai_classify' },
  { label: 'Dynamic tables', href: 'https://docs.snowflake.com/en/user-guide/dynamic-tables/best-practices' },
  { label: 'VARIANT semi-structured data', href: 'https://docs.snowflake.com/en/user-guide/semistructured-intro' },
  { label: 'SQL stored procedures', href: 'https://docs.snowflake.com/en/developer-guide/stored-procedure/stored-procedures-snowflake-scripting' },
];
const TOUR = [
  'Every agent run is a trace of spans stored as rows, joined to what happened to the ticket.',
  'Click the worst pattern: refunds issued before any order lookup.',
  'Open a reopened run to see its span waterfall: no lookup_order step.',
  'Paste any agent reply: AI_CLASSIFY labels what it actually did, live.',
  'Emit 10 new runs: the dynamic table refreshes the scoreboard.',
];
const pct = (n: number) => `${Math.round(Number(n) * 100)}%`;

export default function Page() {
  const [tab, setTab] = useState<'explore' | 'how'>('explore');
  const [patterns, setPatterns] = useState<Pattern[]>([]);
  const [counts, setCounts] = useState<{ RUNS: number; SPANS: number } | null>(null);
  const [patSql, setPatSql] = useState('');
  const [pattern, setPattern] = useState('REFUND_WITHOUT_LOOKUP');
  const [runs, setRuns] = useState<Run[]>([]);
  const [runsSql, setRunsSql] = useState('');
  const [runsMs, setRunsMs] = useState(0);
  const [sel, setSel] = useState<Run | null>(null);
  const [spans, setSpans] = useState<Span[]>([]);
  const [traceSql, setTraceSql] = useState('');
  const [code, setCode] = useState<string | null>(null);
  const [reply, setReply] = useState('Refund of $84 sent to your card. Sorry for the trouble!');
  const [busy, setBusy] = useState<string | null>(null);
  const [cls, setCls] = useState<{ label: string; ms: number; sql: string } | null>(null);
  const [aiCalls, setAiCalls] = useState(0);
  const [actSql, setActSql] = useState('');
  const [note, setNote] = useState('');
  const [err, setErr] = useState('');
  const [step, setStep] = useState(0);

  const loadPatterns = useCallback(() => fetch('/api/patterns').then((r) => r.json()).then((j) => { setPatterns(j.rows ?? []); setCounts(j.counts ?? null); setPatSql(j.sql ?? ''); }), []);
  useEffect(() => { loadPatterns(); }, [loadPatterns]);
  useEffect(() => {
    fetch(`/api/runs?pattern=${pattern}`).then((r) => r.json()).then((j) => { setRuns(j.rows ?? []); setRunsSql(j.sql ?? ''); setRunsMs(j.ms ?? 0); });
  }, [pattern, counts]);

  async function openRun(r: Run) {
    setSel(r);
    const j = await fetch(`/api/trace?run=${r.RUN_ID}`).then((x) => x.json());
    setSpans(j.rows ?? []); setTraceSql(j.sql ?? '');
  }
  async function classify() {
    setBusy('classify'); setErr(''); setCls(null);
    try {
      const r = await fetch('/api/classify', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ reply }) });
      const j = await r.json(); if (!r.ok) throw new Error(j.error);
      setCls(j); setAiCalls((n) => n + j.aiCalls);
    } catch (e) { setErr(e instanceof Error ? e.message : 'Failed'); } finally { setBusy(null); }
  }
  async function act(path: 'emit' | 'reset') {
    setBusy(path); setErr(''); setNote('');
    try {
      const before = counts?.RUNS;
      const r = await fetch(`/api/${path}`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ n: 10 }) });
      const j = await r.json(); if (!r.ok) throw new Error(j.error);
      setActSql(j.sql); await loadPatterns();
      setNote(path === 'emit' ? `Emitted 10 runs (${before} before). Dynamic table refreshed in ${j.ms} ms.` : 'Reset to the 120 seed runs.');
    } catch (e) { setErr(e instanceof Error ? e.message : 'Failed'); } finally { setBusy(null); }
  }
  function tourGo(i: number) {
    setStep(i); setTab('explore');
    if (i === 1) setPattern('REFUND_WITHOUT_LOOKUP');
    if (i === 2) { const r = runs.find((x) => x.REOPENED_7D) ?? runs[0]; if (r) openRun(r); }
    if (i === 3) document.getElementById('try')?.scrollIntoView();
    if (i === 4) document.getElementById('actions')?.scrollIntoView();
  }

  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  const pickBar = (d: any) => { const id = d?.payload?.id; if (id) { setPattern(id); setSel(null); } };
  const cur = patterns.find((p) => p.PATTERN_ID === pattern);
  const top = patterns[0];
  return (
    <main className="mx-auto max-w-6xl p-6 space-y-5">
      <header className="flex items-center justify-between">
        <div>
          <h1 className="text-2xl font-semibold">Trace Outcomes</h1>
          <p className="text-sm text-muted-foreground">Support-agent traces stored as rows, joined to what happened to each ticket. Which agent behavior gets tickets reopened?</p>
        </div>
        <div className="flex gap-2">
          {(['explore', 'how'] as const).map((t) => (
            <button key={t} data-testid={`tab-${t}`} onClick={() => setTab(t)} className={`rounded-md px-3 py-1.5 text-sm border ${tab === t ? 'bg-[var(--brand)] text-white' : ''}`}>{t === 'explore' ? 'Explore' : 'How it works'}</button>
          ))}
        </div>
      </header>

      <div className="flex flex-wrap items-center gap-2 rounded-lg border p-2 text-sm">
        <span className="font-medium">Guided tour</span>
        {TOUR.map((_, i) => (
          <button key={i} data-testid={`tour-${i}`} onClick={() => tourGo(i)} className={`rounded-full px-2.5 py-0.5 border ${step === i ? 'bg-[var(--brand)] text-white' : ''}`}>{i + 1}</button>
        ))}
        <span className="text-muted-foreground">{TOUR[step]}</span>
      </div>

      {tab === 'how' ? (
        <section className="space-y-4 rounded-xl border p-5">
          <HowItWorks />
          <CodePanel title="Span patterns (view RUN_SHAPE)" sql={`SELECT run_id,\n  BOOLOR_AGG(name = 'refund_api' AND status = 'ok')\n    AND NOT BOOLOR_AGG(name = 'lookup_order') AS refund_without_lookup,\n  COUNT_IF(status = 'error') >= 2 AS tool_retries_2plus\nFROM TRACE_SPAN GROUP BY run_id`} />
          <CodePanel title="Scoreboard (dynamic table PATTERN_OUTCOME, TARGET_LAG = 1 minute)" sql={`SELECT pattern_id,\n  DIV0(COUNT_IF(matched AND reopened_7d), COUNT_IF(matched))         AS reopen_rate_matched,\n  DIV0(COUNT_IF(NOT matched AND reopened_7d), COUNT_IF(NOT matched)) AS reopen_rate_other\nFROM RUN_SHAPE JOIN TICKET_OUTCOME USING (ticket_id) ...`} />
          <CodePanel title="Labeling every reply (one INSERT...SELECT)" sql={`INSERT INTO REPLY_LABEL (run_id, label)\nSELECT run_id, AI_CLASSIFY(final_reply, ['resolved with refund','answered from help article',\n  'escalated to human','asked customer for info']):labels[0]::STRING\nFROM AGENT_RUN`} />
        </section>
      ) : (
        <>
          <section className="grid grid-cols-4 gap-3" data-testid="kpis">
            {[
              ['Agent runs', counts?.RUNS, 'traced, joined to tickets'],
              ['Spans stored', counts?.SPANS, 'rows in TRACE_SPAN'],
              ['Worst pattern', top ? pct(top.REOPEN_RATE_MATCHED) : '-', top ? `reopened: ${top.TITLE.toLowerCase()}` : ''],
              ['Everything else', top ? pct(top.REOPEN_RATE_OTHER) : '-', 'reopened otherwise'],
            ].map(([k, v, s]) => (
              <div key={String(k)} className="rounded-xl border p-4">
                <div className="text-xs text-muted-foreground">{k}</div>
                <div className="text-3xl font-semibold" data-testid={`kpi-${String(k).split(' ')[0].toLowerCase()}`}>{v ?? '-'}</div>
                <div className="text-xs text-muted-foreground">{s}</div>
              </div>
            ))}
          </section>

          <section className="grid grid-cols-5 gap-4">
            <div className="col-span-3 rounded-xl border p-4">
              <div className="flex items-center justify-between">
                <div className="text-sm font-medium">Reopen rate by span pattern (click a bar)</div>
                <button className="text-xs underline" data-testid="code-patterns" onClick={() => setCode(code === 'pat' ? null : 'pat')}>Show me the code</button>
              </div>
              <div className="h-60">
                <ResponsiveContainer width="100%" height="100%">
                  <BarChart data={patterns.map((p) => ({ id: p.PATTERN_ID, name: p.TITLE.replace('Refund issued before any order lookup', 'Refund, no lookup').replace('2+ failed tool calls (retries)', '2+ tool retries').replace('Answered with help-article search', 'Help-article search').replace('Run took longer than 6 s', 'Slow run (>6 s)'), 'With pattern': Math.round(p.REOPEN_RATE_MATCHED * 100), 'Without': Math.round(p.REOPEN_RATE_OTHER * 100) }))}>
                    <CartesianGrid strokeDasharray="3 3" />
                    <XAxis dataKey="name" tick={{ fontSize: 11 }} interval={0} />
                    <YAxis unit="%" />
                    <Tooltip />
                    <Legend />
                    <Bar dataKey="With pattern" fill="#e11d48" cursor="pointer" onClick={pickBar} />
                    <Bar dataKey="Without" fill="#94a3b8" cursor="pointer" onClick={pickBar} />
                  </BarChart>
                </ResponsiveContainer>
              </div>
              <div className="mt-1 flex flex-wrap gap-1">
                {patterns.map((p) => (
                  <button key={p.PATTERN_ID} data-testid={`pat-${p.PATTERN_ID}`} onClick={() => { setPattern(p.PATTERN_ID); setSel(null); }} className={`rounded-full border px-2 py-0.5 text-xs ${pattern === p.PATTERN_ID ? 'bg-[var(--brand)] text-white' : ''}`}>{p.TITLE}</button>
                ))}
              </div>
              {cur && <div className="mt-2 text-sm" data-testid="pattern-summary"><b>{cur.TITLE}</b>: {cur.MATCHED_REOPENED}/{cur.MATCHED_RUNS} reopened ({pct(cur.REOPEN_RATE_MATCHED)}) vs {cur.OTHER_REOPENED}/{cur.OTHER_RUNS} ({pct(cur.REOPEN_RATE_OTHER)}) without. CSAT {cur.CSAT_MATCHED} vs {cur.CSAT_OTHER}.</div>}
              {code === 'pat' && <div className="mt-2"><CodePanel title="Query that just ran" sql={patSql} /></div>}
            </div>

            <div className="col-span-2 space-y-4">
              <div id="try" className="rounded-xl border p-4 space-y-2">
                <div className="flex items-center justify-between">
                  <div className="text-sm font-medium">Try it: what did this reply do?</div>
                  <button className="text-xs underline" onClick={() => setCode(code === 'try' ? null : 'try')}>Show me the code</button>
                </div>
                <textarea data-testid="try-reply" maxLength={4000} rows={3} value={reply} onChange={(e) => setReply(e.target.value)} className="w-full rounded border px-2 py-1 text-sm" />
                <button data-testid="try-run" disabled={!!busy} onClick={classify} className="w-full rounded-md bg-[var(--brand)] py-2 text-sm text-white disabled:opacity-60">{busy === 'classify' ? 'Calling AI_CLASSIFY...' : 'Label with AI_CLASSIFY'}</button>
                {cls && <div data-testid="try-result" className="rounded-lg border p-2 text-sm"><span className="rounded bg-violet-100 px-2 py-0.5 font-semibold text-violet-800">{cls.label}</span> <span className="text-xs text-muted-foreground">1 AI call, {cls.ms} ms. Session: {aiCalls} AI calls.</span></div>}
                {code === 'try' && cls && <CodePanel title="Statement that just ran" sql={cls.sql} />}
              </div>
              <div id="actions" className="rounded-xl border p-4 space-y-2">
                <div className="text-sm font-medium">New traffic</div>
                <div className="flex gap-2">
                  <button data-testid="emit" disabled={!!busy} onClick={() => act('emit')} className="flex-1 rounded-md border py-2 text-sm disabled:opacity-60">{busy === 'emit' ? 'Emitting + refreshing...' : 'Emit 10 new runs'}</button>
                  <button data-testid="reset" disabled={!!busy} onClick={() => act('reset')} className="rounded-md border px-3 py-2 text-sm disabled:opacity-60">Reset</button>
                </div>
                {note && <div data-testid="action-note" className="text-xs text-emerald-700">{note}</div>}
                {actSql && <CodePanel title="Statement that just ran" sql={actSql} />}
              </div>
              {err && <div className="text-sm text-rose-600">{err}</div>}
            </div>
          </section>

          <section className="grid grid-cols-5 gap-4">
            <div className="col-span-3 rounded-xl border p-2 max-h-96 overflow-auto">
              <div className="flex items-center justify-between px-1 text-xs text-muted-foreground">
                <span>{runs.length} runs match, loaded in {runsMs} ms</span>
                <button className="underline" onClick={() => setCode(code === 'runs' ? null : 'runs')}>Show me the code</button>
              </div>
              {code === 'runs' && <CodePanel title="Query that just ran" sql={runsSql} />}
              <table className="w-full text-sm" data-testid="runs">
                <thead className="text-xs text-muted-foreground sticky top-0 bg-background"><tr><th className="text-left p-1">Run</th><th className="text-left">Customer</th><th>Reply label</th><th>Reopened</th><th>CSAT</th></tr></thead>
                <tbody>
                  {runs.map((r) => (
                    <tr key={r.RUN_ID} data-testid="run-row" onClick={() => openRun(r)} className={`cursor-pointer border-t hover:bg-muted ${sel?.RUN_ID === r.RUN_ID ? 'bg-muted' : ''}`}>
                      <td className="p-1 font-mono">{r.RUN_ID}</td><td className="truncate max-w-56">{r.CUSTOMER_MSG}</td><td className="text-center text-xs">{r.LABEL}</td>
                      <td className="text-center">{r.REOPENED_7D ? <span className="rounded bg-rose-100 px-1.5 text-xs text-rose-800">reopened</span> : <span className="text-xs text-muted-foreground">closed</span>}</td><td className="text-center">{r.CSAT}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
            <div className="col-span-2 rounded-xl border p-4 text-sm" data-testid="drilldown">
              {sel ? (
                <div className="space-y-2">
                  <div className="flex items-center justify-between"><div className="font-medium">Run {sel.RUN_ID}: {sel.SPANS} spans, {sel.TOTAL_MS} ms</div><button className="text-xs underline" onClick={() => setCode(code === 'trace' ? null : 'trace')}>Show me the code</button></div>
                  <Waterfall spans={spans} />
                  <div><span className="text-muted-foreground">Customer:</span> &ldquo;{sel.CUSTOMER_MSG}&rdquo;</div>
                  <div><span className="text-muted-foreground">Agent:</span> &ldquo;{sel.FINAL_REPLY}&rdquo;</div>
                  <div><span className="text-muted-foreground">AI_CLASSIFY:</span> {sel.LABEL}. <span className="text-muted-foreground">Outcome:</span> {sel.REOPENED_7D ? 'reopened within 7 days' : 'stayed closed'}, CSAT {sel.CSAT}</div>
                  {code === 'trace' && <CodePanel title="Query that just ran" sql={traceSql} />}
                </div>
              ) : <div className="text-muted-foreground">Click a run to open its trace.</div>}
            </div>
          </section>
        </>
      )}

      <footer className="flex flex-wrap gap-2 text-xs">
        <span className="text-muted-foreground">Built with:</span>
        {BUILT_WITH.map((b) => <a key={b.label} href={b.href} target="_blank" rel="noreferrer" className="rounded-full border px-2 py-0.5 hover:underline">{b.label}</a>)}
        <span className="text-muted-foreground ml-auto">Tests: 5/5 SQL, 53/53 app</span>
      </footer>
    </main>
  );
}
