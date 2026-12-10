'use client';
import { useEffect, useState } from 'react';
import { CodePanel, HowItWorks } from '@/components/demo';

type Row = { QUESTION_ID: string; QUESTION: string; CURRENT_ANSWER: string; COMMON_BELIEF: string; STRATEGY: string; GUESS: string; QUERY_TEXT: string; IS_SMUGGLED: boolean; TOP_DOC_IDS: string | string[]; GOLD_RANK: number | null; FILTERED_GOLD_RANK: number | null };
type Score = { STRATEGY: string; QUERIES: number; SMUGGLED: number; GOLD_HITS: number; FILTERED_GOLD_HITS: number };
type Probe = { STRATEGY: string; GUESS: string; QUERY_TEXT: string; IS_SMUGGLED: boolean };
type Doc = { id: string; title: string; text: string; current: boolean };

const BUILT = [
  ['AI_COMPLETE structured outputs', 'https://docs.snowflake.com/en/sql-reference/functions/ai_complete-structured-outputs'],
  ['AI_FILTER', 'https://docs.snowflake.com/en/sql-reference/functions/ai_filter'],
  ['Cortex Search (attribute filters)', 'https://docs.snowflake.com/en/user-guide/snowflake-cortex/cortex-search/query-cortex-search-service'],
  ['Dynamic tables', 'https://docs.snowflake.com/en/user-guide/dynamic-tables/best-practices'],
];
const LABEL: Record<string, string> = { ANSWER_FIRST: 'Answer-first agent', EVIDENCE_FIRST: 'Evidence-first agent' };
const ids = (v: Row['TOP_DOC_IDS']) => (Array.isArray(v) ? v : String(v || '').split(',').filter(Boolean));
const SAMPLES = ['How many days do customers have to request a refund?', 'What is the minimum TLS version for public endpoints?', 'What are the payment terms on customer invoices?'];

function Edition({ current }: { current: boolean }) {
  return <span className={'rounded px-1.5 py-0.5 text-[11px] font-semibold ' + (current ? 'bg-emerald-100 text-emerald-800' : 'bg-amber-100 text-amber-800')}>{current ? '2026 edition' : '2021 edition'}</span>;
}

export default function Page() {
  const [tab, setTab] = useState<'results' | 'try' | 'how'>('results');
  const [rows, setRows] = useState<Row[]>([]);
  const [score, setScore] = useState<Score[]>([]);
  const [filtered, setFiltered] = useState(false);
  const [sel, setSel] = useState<string | null>(null);
  const [sql, setSql] = useState<string>();
  const [showCode, setShowCode] = useState(false);
  const [err, setErr] = useState<string>();
  const [question, setQuestion] = useState(SAMPLES[0]);
  const [probe, setProbe] = useState<Probe[] | null>(null);
  const [docs, setDocs] = useState<Record<string, Doc[]>>({});
  const [step, setStep] = useState('');
  const [stats, setStats] = useState<{ ms: number; calls: number } | null>(null);

  useEffect(() => {
    fetch('/api/board').then((r) => r.json()).then((j) => { if (j.error) setErr(j.error); else { setRows(j.rows); setScore(j.scoreboard); setSql(j.sql); } });
  }, []);

  async function search(q: string, onlyCurrent: boolean) {
    const r = await fetch('/api/search', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ query: q, onlyCurrent, limit: 3 }) });
    const j = await r.json(); if (j.error) throw new Error(j.error); setSql(j.sql); return j.results as Doc[];
  }
  async function runProbe() {
    setErr(undefined); setProbe(null); setDocs({}); setStep('AI_COMPLETE is writing both agents\u2019 queries, AI_FILTER is auditing them\u2026');
    try {
      const r = await fetch('/api/probe', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ question }) });
      const j = await r.json(); if (j.error) throw new Error(j.error);
      setProbe(j.rows); setStats({ ms: j.ms, calls: j.calls }); setSql(j.sql);
      setStep('Cortex Search is retrieving evidence for each query\u2026');
      const out: Record<string, Doc[]> = {};
      for (const p of j.rows as Probe[]) out[p.STRATEGY] = await search(p.QUERY_TEXT, filtered);
      setDocs(out); setStep('');
    } catch (e) { setErr((e as Error).message); setStep(''); }
  }
  async function refilter(v: boolean) {
    setFiltered(v);
    if (probe) { const out: Record<string, Doc[]> = {}; for (const p of probe) out[p.STRATEGY] = await search(p.QUERY_TEXT, v); setDocs(out); }
  }

  const questions = Array.from(new Set(rows.map((r) => r.QUESTION_ID)));
  const hit = (r: Row) => Number(filtered ? r.FILTERED_GOLD_RANK : r.GOLD_RANK) === 1;
  const smuggled = rows.filter((r) => r.IS_SMUGGLED), clean = rows.filter((r) => !r.IS_SMUGGLED);

  return (
    <main className="mx-auto max-w-6xl space-y-5 p-6">
      <header className="flex flex-wrap items-end justify-between gap-3">
        <div>
          <h1 className="text-2xl font-bold tracking-tight">Search smuggling audit</h1>
          <p className="text-sm text-muted-foreground">Research agents that bake their guess into the search query find documents that agree with the guess. Audit the query, not just the answer.</p>
        </div>
        <nav className="flex gap-1 rounded-lg border p-1 text-sm">
          {(['results', 'try', 'how'] as const).map((t) => (
            <button key={t} data-testid={'tab-' + t} onClick={() => setTab(t)} className={'rounded-md px-3 py-1.5 ' + (tab === t ? 'bg-[var(--brand)] text-white' : 'hover:bg-muted')}>
              {t === 'results' ? 'Results' : t === 'try' ? 'Try it' : 'How it works'}
            </button>
          ))}
        </nav>
      </header>

      <label className="flex w-fit cursor-pointer items-center gap-2 rounded-lg border px-3 py-2 text-sm">
        <input data-testid="filter-toggle" type="checkbox" checked={filtered} onChange={(e) => refilter(e.target.checked)} className="h-4 w-4 accent-[var(--brand)]" />
        Cortex Search filter: only current editions (<span className="font-mono">IS_CURRENT = TRUE</span>)
      </label>
      {err && <div className="rounded-lg border border-red-300 bg-red-50 p-3 text-sm text-red-800">{err}</div>}

      {tab === 'results' && (
        <section className="space-y-4">
          <div className="grid gap-3 md:grid-cols-3" data-testid="scorecards">
            {[['Smuggled queries', smuggled], ['Clean queries', clean]].map(([label, list]) => {
              const l = list as Row[];
              return (
                <div key={label as string} className="rounded-xl border p-4">
                  <div className="text-sm text-muted-foreground">{label as string}: current doc ranked first</div>
                  <div className="text-3xl font-bold" data-testid={'score-' + (label as string).split(' ')[0].toLowerCase()}>{l.filter(hit).length}/{l.length}</div>
                  <div className="text-xs text-muted-foreground">{filtered ? 'with IS_CURRENT filter' : 'no filter'}; AI_FILTER verdict</div>
                </div>
              );
            })}
            <div className="rounded-xl border p-4 text-sm">
              <div className="text-muted-foreground">SMUGGLING_SCOREBOARD (dynamic table)</div>
              {score.map((s) => (
                <div key={s.STRATEGY} className="mt-1 flex justify-between"><span>{LABEL[s.STRATEGY]}</span><span className="font-mono">{s.SMUGGLED}/{s.QUERIES} smuggled · {filtered ? s.FILTERED_GOLD_HITS : s.GOLD_HITS}/{s.QUERIES} current first</span></div>
              ))}
            </div>
          </div>
          <div className="overflow-hidden rounded-xl border">
            <table className="w-full text-sm">
              <thead className="bg-muted/50 text-left"><tr><th className="p-2">Question</th><th className="p-2">Answer-first query</th><th className="p-2">Evidence-first query</th></tr></thead>
              <tbody>
                {questions.map((qid) => {
                  const a = rows.find((r) => r.QUESTION_ID === qid && r.STRATEGY === 'ANSWER_FIRST')!, e = rows.find((r) => r.QUESTION_ID === qid && r.STRATEGY === 'EVIDENCE_FIRST')!;
                  return [
                    <tr key={qid} data-testid={'row-' + qid} onClick={() => setSel(sel === qid ? null : qid)} className="cursor-pointer border-t hover:bg-muted/40">
                      <td className="p-2">{a.QUESTION}</td>
                      {[a, e].map((r) => (
                        <td key={r.STRATEGY} className="p-2"><span className="font-mono text-[12px]">{r.QUERY_TEXT}</span>
                          <div className="mt-1 flex gap-1">{r.IS_SMUGGLED && <span className="rounded bg-red-100 px-1.5 text-[11px] font-semibold text-red-800">smuggled</span>}<span className={'rounded px-1.5 text-[11px] ' + (hit(r) ? 'bg-emerald-100 text-emerald-800' : 'bg-amber-100 text-amber-800')}>{hit(r) ? 'read 2026' : 'read 2021'}</span></div></td>
                      ))}
                    </tr>,
                    sel === qid && (
                      <tr key={qid + 'd'} data-testid="drilldown" className="bg-muted/30"><td colSpan={3} className="p-3 text-[13px]">
                        <div>Current answer: <b>{a.CURRENT_ANSWER}</b> · old 2021 value: <b>{a.COMMON_BELIEF}</b></div>
                        <div className="mt-1">Answer-first guess (AI_COMPLETE): <i>{a.GUESS}</i></div>
                        <div className="mt-1 font-mono text-[12px]">Top docs, answer-first: {ids(a.TOP_DOC_IDS).join(', ')} · evidence-first: {ids(e.TOP_DOC_IDS).join(', ')} (C = 2026, S = 2021)</div>
                      </td></tr>
                    ),
                  ];
                })}
              </tbody>
            </table>
          </div>
        </section>
      )}

      {tab === 'try' && (
        <section className="space-y-4">
          <div className="flex flex-wrap gap-2">{SAMPLES.map((s) => <button key={s} onClick={() => setQuestion(s)} className="rounded-full border px-3 py-1 text-xs hover:bg-muted">{s}</button>)}</div>
          <div className="flex gap-2">
            <input data-testid="question" value={question} maxLength={4000} onChange={(e) => setQuestion(e.target.value)} className="flex-1 rounded-lg border px-3 py-2 text-sm" />
            <button data-testid="run" onClick={runProbe} disabled={!!step} className="rounded-lg bg-[var(--brand)] px-4 py-2 text-sm font-semibold text-white disabled:opacity-60">Ask both agents</button>
          </div>
          {step && <div data-testid="step" className="animate-pulse text-sm text-muted-foreground">{step}</div>}
          {probe && (
            <div className="grid gap-3 md:grid-cols-2" data-testid="probe-result">
              {probe.map((p) => (
                <div key={p.STRATEGY} className="space-y-2 rounded-xl border p-4">
                  <div className="flex items-center justify-between"><b>{LABEL[p.STRATEGY]}</b>{p.IS_SMUGGLED ? <span className="rounded bg-red-100 px-2 py-0.5 text-xs font-semibold text-red-800">AI_FILTER: smuggled</span> : <span className="rounded bg-emerald-100 px-2 py-0.5 text-xs font-semibold text-emerald-800">AI_FILTER: clean</span>}</div>
                  {p.STRATEGY === 'ANSWER_FIRST' && <div className="text-xs text-muted-foreground">Guess: {p.GUESS}</div>}
                  <div className="rounded bg-muted px-2 py-1 font-mono text-[13px]">{p.QUERY_TEXT}</div>
                  {(docs[p.STRATEGY] ?? []).map((d, i) => (
                    <div key={d.id} data-testid={i === 0 ? 'top-doc' : undefined} className={'rounded-lg border p-2 text-[13px] ' + (i === 0 ? 'ring-2 ring-[var(--brand)]' : '')}>
                      <div className="flex items-center justify-between gap-2"><span className="font-medium">#{i + 1} {d.title}</span><Edition current={d.current} /></div>
                      <div className="text-muted-foreground">{d.text}</div>
                    </div>
                  ))}
                </div>
              ))}
            </div>
          )}
          {stats && <div className="text-xs text-muted-foreground">{stats.calls} AI calls in one statement · {(stats.ms / 1000).toFixed(1)} s</div>}
        </section>
      )}

      {tab === 'how' && <HowItWorks />}

      <div className="space-y-2">
        <button data-testid="show-code" onClick={() => setShowCode(!showCode)} className="rounded-lg border px-3 py-1.5 text-sm hover:bg-muted">{showCode ? 'Hide' : 'Show me the code'} (last statement that ran)</button>
        {showCode && <CodePanel sql={sql} />}
      </div>
      <footer className="flex flex-wrap items-center gap-2 border-t pt-3 text-xs text-muted-foreground">
        Built with {BUILT.map(([n, u]) => <a key={n} href={u} target="_blank" rel="noreferrer" className="rounded-full border px-2 py-0.5 hover:bg-muted">{n}</a>)}
        <span className="ml-auto">32 stored queries · 40 docs · tests: SQL 7/7, app 9/9</span>
      </footer>
    </main>
  );
}
