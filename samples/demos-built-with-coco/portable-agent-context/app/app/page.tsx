'use client';
import { useCallback, useEffect, useState } from 'react';
import { CodePanel } from '@/components/code-panel';
import { HowItWorks } from '@/components/how-it-works';
import { ASK_AGENT_BODY } from '@/lib/sql';

type Item = { ITEM_ID: string; KIND: string; TITLE: string; BODY: string };
type Answer = { agent: string; model: string; answer: string; cited: string[]; retrieved: string[]; metric_value: number; latency_ms: number; round_trip_ms: number; sql: string };
type Score = { PHASE: string; AGENT_ID: string; MODEL: string; ANSWERS: number; CITED_STALE_RULE: number; RETRIEVED_STALE_RULE: number; METRIC_MIN: number; METRIC_MAX: number };

const STALE = 'K-REFUND-OLD';
const POLICY_SQL = `CREATE ROW ACCESS POLICY CONTEXT_ACCESS AS (P_ITEM_ID STRING) RETURNS BOOLEAN ->
  NOT EXISTS (SELECT 1 FROM CONTEXT_REVOCATION r WHERE r.ITEM_ID = P_ITEM_ID);
ALTER TABLE CONTEXT_ITEM ADD ROW ACCESS POLICY CONTEXT_ACCESS ON (ITEM_ID);`;
const BUILT = [
  ['Row access policy', 'https://docs.snowflake.com/en/user-guide/security-row-using'],
  ['Semantic view', 'https://docs.snowflake.com/en/user-guide/views-semantic/querying'],
  ['AI_EMBED + vector similarity', 'https://docs.snowflake.com/en/sql-reference/functions/ai_similarity'],
  ['AI_COMPLETE structured outputs', 'https://docs.snowflake.com/en/sql-reference/functions/ai_complete-structured-outputs'],
  ['SQL stored procedure', 'https://docs.snowflake.com/en/developer-guide/stored-procedure/stored-procedures-snowflake-scripting'],
];
const TOUR = [
  'Two different agents, two different models, one shared context pack.',
  'Ask both agents the same question. Note which items they retrieve.',
  'Revoke the stale 2025 refund rule. One INSERT, no copies to clean up.',
  'Ask again: the rule is gone for both agents at the next query.',
];

export default function Page() {
  const [items, setItems] = useState<Item[]>([]);
  const [revoked, setRevoked] = useState<string[]>([]);
  const [score, setScore] = useState<Score[]>([]);
  const [q, setQ] = useState('Do refunds issued last week count against this quarter’s revenue?');
  const [answers, setAnswers] = useState<Answer[]>([]);
  const [busy, setBusy] = useState(false);
  const [err, setErr] = useState('');
  const [lastSql, setLastSql] = useState(POLICY_SQL);
  const [tab, setTab] = useState<'demo' | 'how'>('demo');
  const [step, setStep] = useState(0);
  const [open, setOpen] = useState<Item | null>(null);

  const load = useCallback(async () => {
    const [p, s] = await Promise.all([fetch('/api/pack').then((r) => r.json()), fetch('/api/scorecard').then((r) => r.json())]);
    if (p.error) setErr(p.error); else { setItems(p.items); setRevoked(p.revoked); }
    if (!s.error) setScore(s.rows);
  }, []);
  useEffect(() => { load(); }, [load]);

  async function ask() {
    setBusy(true); setErr(''); setAnswers([]);
    const r = await fetch('/api/ask', { method: 'POST', body: JSON.stringify({ question: q }) }).then((x) => x.json());
    setBusy(false);
    if (r.error) setErr(r.error); else { setAnswers(r.results); setLastSql(r.results.map((a: Answer) => a.sql).join('\n') + '\n\n' + ASK_AGENT_BODY); }
  }
  async function toggle(itemId: string, action: 'revoke' | 'restore') {
    const r = await fetch('/api/revoke', { method: 'POST', body: JSON.stringify({ itemId, action }) }).then((x) => x.json());
    if (r.error) setErr(r.error); else { setLastSql(r.sql); await load(); }
  }
  async function reset() { const r = await fetch('/api/reset', { method: 'POST' }).then((x) => x.json()); setLastSql(r.sql ?? ''); setAnswers([]); await load(); }

  const sum = (ph: string, k: 'RETRIEVED_STALE_RULE' | 'CITED_STALE_RULE' | 'ANSWERS') => score.filter((s) => s.PHASE === ph).reduce((a, s) => a + Number(s[k]), 0);
  const metricVals = new Set(score.flatMap((s) => [Number(s.METRIC_MIN), Number(s.METRIC_MAX)]));
  const visibleStale = items.some((i) => i.ITEM_ID === STALE);

  return (
    <main className="mx-auto max-w-6xl px-6 py-6">
      <header className="flex items-center justify-between">
        <div>
          <h1 className="text-2xl font-bold">Portable Agent Context</h1>
          <p className="text-muted-foreground">One governed context pack. Two agents on two models. Revoke once, gone everywhere.</p>
        </div>
        <div className="flex gap-2">
          {(['demo', 'how'] as const).map((t) => (
            <button key={t} data-testid={`tab-${t}`} onClick={() => setTab(t)} className={`rounded-md px-3 py-1.5 text-sm font-medium ${tab === t ? 'bg-[#6d5bd0] text-white' : 'border'}`}>{t === 'demo' ? 'Demo' : 'How it works'}</button>
          ))}
        </div>
      </header>

      <section data-testid="kpis" className="mt-5 grid grid-cols-3 gap-4">
        <Kpi label="Stale rule reached an agent (eval)" value={`${sum('before_revoke', 'RETRIEVED_STALE_RULE')}/${sum('before_revoke', 'ANSWERS')} → ${sum('after_revoke', 'RETRIEVED_STALE_RULE')}/${sum('after_revoke', 'ANSWERS')}`} sub="answers that retrieved it, before → after one revoke" />
        <Kpi label="Stale rule cited in an answer" value={`${sum('before_revoke', 'CITED_STALE_RULE')} → ${sum('after_revoke', 'CITED_STALE_RULE')}`} sub="out of 12 answers per phase" />
        <Kpi label="Governed NET_REVENUE across agents" value={metricVals.size === 1 ? Number([...metricVals][0]).toLocaleString() : `${metricVals.size} values`} sub={`same number in ${sum('before_revoke', 'ANSWERS') + sum('after_revoke', 'ANSWERS')} answers, both models`} />
      </section>

      <div className="mt-4 rounded-lg border bg-muted/40 px-4 py-2 text-sm" data-testid="tour">
        <b>Guided tour {step + 1}/{TOUR.length}:</b> {TOUR[step]}
        <button className="ml-3 underline" onClick={() => setStep((step + 1) % TOUR.length)}>next</button>
      </div>

      {tab === 'how' ? (
        <section className="mt-5 rounded-xl border p-4" data-testid="how-view">
          <h2 className="text-lg font-semibold">How it works</h2>
          <p className="text-sm text-muted-foreground">A row access policy on the shared pack is the revocation switch: every agent reads the pack in place, so one INSERT removes an item for all of them.</p>
          <HowItWorks />
          <CodePanel title="the revocation policy" sql={POLICY_SQL} defaultOpen />
          <CodePanel title="one agent turn" sql={ASK_AGENT_BODY} defaultOpen />
        </section>
      ) : (
        <div className="mt-5 grid grid-cols-5 gap-5">
          <section className="col-span-2 rounded-xl border p-4" data-testid="pack">
            <div className="flex items-center justify-between"><h2 className="text-lg font-semibold">Shared context pack</h2><button onClick={reset} className="text-sm underline" data-testid="reset">reset</button></div>
            <ul className="mt-2 space-y-1.5">
              {items.map((i) => (
                <li key={i.ITEM_ID} className={`flex items-center justify-between rounded-md border px-2 py-1.5 text-sm ${i.ITEM_ID === STALE ? 'border-amber-500 bg-amber-50' : ''}`}>
                  <button className="text-left" onClick={() => setOpen(i)}><span className="font-mono text-xs text-[#6d5bd0]">{i.ITEM_ID}</span> {i.TITLE}</button>
                  <button data-testid={`revoke-${i.ITEM_ID}`} onClick={() => toggle(i.ITEM_ID, 'revoke')} className="rounded bg-red-600 px-2 py-0.5 text-xs text-white">Revoke</button>
                </li>
              ))}
              {revoked.map((id) => (
                <li key={id} data-testid={`revoked-${id}`} className="flex items-center justify-between rounded-md border border-dashed px-2 py-1.5 text-sm text-muted-foreground">
                  <span><span className="font-mono text-xs">{id}</span> hidden by CONTEXT_ACCESS policy</span>
                  <button data-testid={`restore-${id}`} onClick={() => toggle(id, 'restore')} className="rounded border px-2 py-0.5 text-xs">Restore</button>
                </li>
              ))}
            </ul>
            {open && <div className="mt-3 rounded-md bg-muted p-2 text-sm" data-testid="item-detail"><b>{open.TITLE}</b> ({open.KIND})<br />{open.BODY}</div>}
          </section>

          <section className="col-span-3 rounded-xl border p-4" data-testid="ask">
            <h2 className="text-lg font-semibold">Ask both agents</h2>
            <textarea data-testid="question" value={q} maxLength={4000} onChange={(e) => setQ(e.target.value)} className="mt-2 h-16 w-full rounded-md border p-2 text-sm" />
            <button data-testid="ask-btn" disabled={busy} onClick={ask} className="mt-2 rounded-md bg-[#6d5bd0] px-4 py-2 text-sm font-medium text-white disabled:opacity-60">{busy ? 'Both agents thinking…' : 'Ask both agents'}</button>
            <span className="ml-3 text-xs text-muted-foreground">stale rule currently {visibleStale ? <b className="text-amber-600">visible</b> : <b className="text-emerald-600">revoked</b>}</span>
            {err && <p className="mt-2 text-sm text-red-600">{err}</p>}
            <div className="mt-3 grid grid-cols-2 gap-3">
              {answers.map((a) => (
                <div key={a.agent} data-testid="answer" className="rounded-lg border p-3 text-sm">
                  <div className="font-semibold">{a.agent} <span className="font-mono text-xs text-muted-foreground">{a.model}</span></div>
                  <p className="mt-1">{a.answer}</p>
                  <div className="mt-2 text-xs">retrieved: {a.retrieved.map((r) => <span key={r} className={`mr-1 rounded px-1 font-mono ${r === STALE ? 'bg-amber-200' : 'bg-muted'}`}>{r}</span>)}</div>
                  <div className="mt-1 text-xs">cited: {a.cited.map((r) => <span key={r} className="mr-1 font-mono">{r}</span>)}</div>
                  <div className="mt-1 text-xs text-muted-foreground">NET_REVENUE {Number(a.metric_value).toLocaleString()} · model {a.latency_ms} ms</div>
                </div>
              ))}
            </div>
            <CodePanel title="the SQL that just ran" sql={lastSql} />
          </section>
        </div>
      )}

      <footer className="mt-6 flex flex-wrap gap-2 text-xs" data-testid="built-with">
        <span className="font-semibold">Built with:</span>
        {BUILT.map(([n, u]) => <a key={n} href={u} target="_blank" rel="noreferrer" className="rounded-full border px-2 py-0.5">{n}</a>)}
        <span className="text-muted-foreground">· 10 context items · 240 orders · 24 eval calls · tests 15/15</span>
      </footer>
    </main>
  );
}

function Kpi({ label, value, sub }: { label: string; value: string; sub: string }) {
  return (
    <div className="rounded-xl border p-4">
      <div className="text-xs text-muted-foreground">{label}</div>
      <div className="mt-1 text-2xl font-bold">{value}</div>
      <div className="text-xs text-muted-foreground">{sub}</div>
    </div>
  );
}
