'use client';
import { useCallback, useEffect, useRef, useState } from 'react';
import { CodePanel, HowItWorks } from '@/components/demo';

type RegionRow = { REGION: string; NET_REVENUE: number };
type Board = { quarter: string; byView: Record<string, RegionRow[]>; drift: Record<string, { total: number; drift: number; pct: number }>; rule: { ORDER_STATUS: string; COUNTS_AS_REVENUE: boolean }[]; imports: { name: string; imports: string[] | string; comment: string }[]; quality: { NULL_CUSTOMER_IDS: number; DUPLICATE_ORDER_IDS: number }; ms: number; queries: number; sql: string };
type Answer = { view: string; text: string; sql: string; rows: Record<string, unknown>[]; models: string[]; analystMs: number; ran: boolean };

const VIEWS = ['SV_CORE_REVENUE', 'SV_FINANCE', 'SV_SALES', 'SV_SALES_COPIED'];
const ROLE: Record<string, string> = { SV_CORE_REVENUE: 'shared core', SV_FINANCE: 'finance, IMPORTS core', SV_SALES: 'sales, selective IMPORTS', SV_SALES_COPIED: 'copy-pasted, no imports' };
const REGIONS = ['AMER', 'EMEA', 'APJ'];
const usd = (n: number) => (n < 0 ? '-' : '') + '$' + Math.round(Math.abs(n)).toLocaleString('en-US');
const BUILT = [
  ['Composable semantic views (IMPORTS)', 'https://docs.snowflake.com/en/user-guide/views-semantic/composable-semantic-views'],
  ['SEMANTIC_VIEW() queries', 'https://docs.snowflake.com/en/user-guide/views-semantic/querying'],
  ['Cortex Analyst REST API', 'https://docs.snowflake.com/en/user-guide/snowflake-cortex/cortex-analyst/rest-api'],
  ['Data metric functions', 'https://docs.snowflake.com/en/user-guide/data-quality-intro'],
];
const TOUR = [
  { tab: 'board', text: 'Same question, four semantic views. The two that IMPORTS the core agree to the dollar; the copy-pasted one does not.' },
  { tab: 'board', text: 'Change the revenue rule once (e.g. refunds stop counting). Core, finance and sales move together; the copy stays stale.' },
  { tab: 'ask', text: 'Ask Cortex Analyst the same question over the composed view and the copy. Same words, different numbers.' },
  { tab: 'graph', text: 'Click any view to see its DDL: IMPORTS instead of copied definitions.' },
  { tab: 'how', text: 'How it works: one metric, defined once, imported everywhere.' },
];
const SAMPLES = ['What is net revenue by region?', 'What was net revenue in Q4 for EMEA?', 'Which region had the most orders?'];

export default function Page() {
  const [tab, setTab] = useState('board');
  const [quarter, setQuarter] = useState('ALL');
  const [board, setBoard] = useState<Board | null>(null);
  const [sql, setSql] = useState<string>();
  const [showCode, setShowCode] = useState(false);
  const [err, setErr] = useState<string>();
  const [busy, setBusy] = useState('');
  const [question, setQuestion] = useState(SAMPLES[0]);
  const [pair, setPair] = useState<[string, string]>(['SV_FINANCE', 'SV_SALES_COPIED']);
  const [answers, setAnswers] = useState<Answer[] | null>(null);
  const [aiCalls, setAiCalls] = useState(0);
  const [ddl, setDdl] = useState<{ view: string; ddl: string } | null>(null);
  const [tour, setTour] = useState(-1);

  const latest = useRef(0);
  const load = useCallback(async (q: string) => {
    setErr(undefined);
    const id = ++latest.current; // ignore responses that arrive after a newer request
    const j = await (await fetch('/api/board?quarter=' + q)).json();
    if (id !== latest.current) return;
    if (j.error) setErr(j.error); else { setBoard(j); setSql(j.sql); }
  }, []);
  useEffect(() => { load(quarter); }, [quarter, load]);

  async function setRule(body: object, label: string) {
    setBusy(label);
    const j = await (await fetch('/api/rule', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) })).json();
    if (j.error) setErr(j.error); else { await load(quarter); setSql(j.sql); }
    setBusy('');
  }
  async function ask() {
    setErr(undefined); setAnswers(null); setBusy('Cortex Analyst is writing SQL over both semantic views…');
    try {
      const j = await (await fetch('/api/ask', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ question, views: pair }) })).json();
      if (j.error) throw new Error(j.error);
      setAnswers(j.answers); setAiCalls((n) => n + j.calls); setSql(j.answers.map((a: Answer) => `-- ${a.view}\n${a.sql}`).join('\n\n'));
    } catch (e) { setErr((e as Error).message); }
    setBusy('');
  }
  async function openDdl(view: string) {
    const j = await (await fetch('/api/ddl?view=' + view)).json();
    if (j.error) setErr(j.error); else { setDdl({ view, ddl: j.ddl }); setSql(j.sql); }
  }
  const copy = board?.drift.SV_SALES_COPIED;
  const composedDrift = board ? Math.max(Math.abs(board.drift.SV_FINANCE?.drift ?? 0), Math.abs(board.drift.SV_SALES?.drift ?? 0)) : 0;

  return (
    <main className="mx-auto max-w-6xl space-y-4 p-5">
      <header className="flex flex-wrap items-end justify-between gap-2">
        <div>
          <h1 className="text-2xl font-bold tracking-tight">One revenue definition, every team</h1>
          <p className="text-sm text-muted-foreground">Composable semantic views: finance and sales IMPORTS one shared net revenue metric instead of copying it.</p>
        </div>
        <button data-testid="tour-start" className="rounded-md border px-3 py-1.5 text-sm font-medium hover:bg-muted" onClick={() => { setTour(0); setTab(TOUR[0].tab); }}>Guided tour</button>
      </header>

      {tour >= 0 && (
        <div data-testid="tour" className="flex items-center justify-between gap-3 rounded-lg border-2 border-[var(--brand)] bg-[color-mix(in_srgb,var(--brand)_8%,transparent)] px-4 py-2 text-sm">
          <span><b>Step {tour + 1}/{TOUR.length}:</b> {TOUR[tour].text}</span>
          <span className="flex gap-2">
            {tour < TOUR.length - 1 ? <button className="rounded bg-[var(--brand)] px-3 py-1 text-white" onClick={() => { setTour(tour + 1); setTab(TOUR[tour + 1].tab); }}>Next</button> : <button className="rounded border px-3 py-1" onClick={() => setTour(-1)}>Done</button>}
          </span>
        </div>
      )}

      <section className="grid grid-cols-2 gap-3 md:grid-cols-4">
        <Kpi testid="kpi-composed" label="Composed views vs core" value={board ? usd(composedDrift) : '…'} sub="drift (IMPORTS)" good />
        <Kpi testid="kpi-copied" label="Copy-pasted view vs core" value={copy ? (copy.drift >= 0 ? '+' : '') + usd(copy.drift) : '…'} sub={copy ? `${(copy.pct * 100).toFixed(1)}% off` : ''} bad={!!copy && copy.drift !== 0} />
        <Kpi label="Semantic views queried" value={board ? `${board.queries} in ${board.ms} ms` : '…'} sub="SEMANTIC_VIEW() per view" />
        <Kpi label="Base data checks" value={board ? `${board.quality.NULL_CUSTOMER_IDS} nulls · ${board.quality.DUPLICATE_ORDER_IDS} dupes` : '…'} sub={`DMFs on SALES_ORDER · ${aiCalls} Analyst calls`} />
      </section>

      <nav className="flex gap-1 border-b">
        {[['board', 'Revenue board'], ['ask', 'Ask Cortex Analyst'], ['graph', 'Import graph'], ['how', 'How it works']].map(([k, l]) => (
          <button key={k} data-testid={'tab-' + k} onClick={() => setTab(k)} className={'px-3 py-2 text-sm font-medium ' + (tab === k ? 'border-b-2 border-[var(--brand)] text-foreground' : 'text-muted-foreground')}>{l}</button>
        ))}
        <label className="ml-auto flex items-center gap-2 text-sm"><input data-testid="code-toggle" type="checkbox" checked={showCode} onChange={(e) => setShowCode(e.target.checked)} /> Show me the code</label>
      </nav>
      {err && <div className="rounded-md bg-red-50 p-2 text-sm text-red-800">{err}</div>}
      {busy && <div data-testid="busy" className="animate-pulse text-sm text-muted-foreground">{busy}</div>}

      {tab === 'board' && board && (
        <div className="grid gap-4 md:grid-cols-[1fr_280px]">
          <div className="rounded-lg border p-4">
            <div className="mb-3 flex items-center justify-between">
              <h2 className="font-semibold">Net revenue by region, from each semantic view</h2>
              <select data-testid="quarter" value={quarter} onChange={(e) => setQuarter(e.target.value)} className="rounded border bg-background px-2 py-1 text-sm">
                {['ALL', 'Q1', 'Q2', 'Q3', 'Q4'].map((q) => <option key={q} value={q}>{q === 'ALL' ? 'All of 2026' : q + ' 2026'}</option>)}
              </select>
            </div>
            <table data-testid="board" className="w-full text-sm">
              <thead><tr className="text-left text-muted-foreground"><th className="py-1">Semantic view</th>{REGIONS.map((r) => <th key={r} className="text-right">{r}</th>)}<th className="text-right">Total</th><th className="text-right">vs core</th></tr></thead>
              <tbody>
                {VIEWS.map((v) => {
                  const d = board.drift[v]; const off = Math.abs(d.drift) > 0.5;
                  return (
                    <tr key={v} className={'border-t ' + (off ? 'bg-amber-50 dark:bg-amber-950/30' : '')}>
                      <td className="py-2"><div className="font-mono text-[13px] font-semibold">{v}</div><div className="text-xs text-muted-foreground">{ROLE[v]}</div></td>
                      {REGIONS.map((r) => <td key={r} className="text-right tabular-nums">{usd(Number(board.byView[v].find((x) => x.REGION === r)?.NET_REVENUE ?? 0))}</td>)}
                      <td className="text-right font-semibold tabular-nums">{usd(d.total)}</td>
                      <td data-testid={'drift-' + v} className={'text-right font-semibold tabular-nums ' + (off ? 'text-amber-700' : 'text-emerald-700')}>{off ? (d.drift > 0 ? '+' : '') + usd(d.drift) : 'match'}</td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
          <div className="space-y-3 rounded-lg border p-4">
            <h2 className="font-semibold">Revenue rule <span className="text-xs font-normal text-muted-foreground">(REVENUE_RULE, read by the core)</span></h2>
            {board.rule.map((r) => (
              <div key={r.ORDER_STATUS} className="flex items-center justify-between text-sm">
                <span className="font-mono">{r.ORDER_STATUS}</span>
                <button data-testid={'rule-' + r.ORDER_STATUS} disabled={!!busy} onClick={() => setRule({ status: r.ORDER_STATUS, counts: !r.COUNTS_AS_REVENUE }, `Changing ${r.ORDER_STATUS} once, in the shared layer…`)}
                  className={'rounded-full px-3 py-1 text-xs font-semibold ' + (r.COUNTS_AS_REVENUE ? 'bg-emerald-100 text-emerald-800' : 'bg-zinc-200 text-zinc-700')}>{r.COUNTS_AS_REVENUE ? 'counts as revenue' : 'excluded'}</button>
              </div>
            ))}
            <button data-testid="rule-reset" disabled={!!busy} onClick={() => setRule({ reset: true }, 'Resetting the rule to seed values…')} className="w-full rounded-md border px-3 py-1.5 text-sm">Reset demo rule</button>
            <p className="text-xs text-muted-foreground">Imports resolve at query time, so every composed view picks up the change on its next query. The copy has its own hard-coded rule.</p>
          </div>
        </div>
      )}

      {tab === 'ask' && (
        <div className="space-y-3 rounded-lg border p-4">
          <div className="flex flex-wrap gap-2">{SAMPLES.map((s) => <button key={s} onClick={() => setQuestion(s)} className="rounded-full border px-3 py-1 text-xs hover:bg-muted">{s}</button>)}</div>
          <div className="flex gap-2">
            <input data-testid="question" value={question} maxLength={4000} onChange={(e) => setQuestion(e.target.value)} className="flex-1 rounded-md border bg-background px-3 py-2 text-sm" />
            {[0, 1].map((i) => (
              <select key={i} data-testid={'pair-' + i} value={pair[i]} onChange={(e) => setPair((p) => (i ? [p[0], e.target.value] : [e.target.value, p[1]]) as [string, string])} className="rounded border bg-background px-2 text-sm font-mono">
                {VIEWS.map((v) => <option key={v}>{v}</option>)}
              </select>
            ))}
            <button data-testid="ask" disabled={!!busy} onClick={ask} className="rounded-md bg-[var(--brand)] px-4 py-2 text-sm font-semibold text-white">Ask both</button>
          </div>
          {answers && (
            <div data-testid="answers" className="grid gap-3 md:grid-cols-2">
              {answers.map((a) => (
                <div key={a.view} className={'rounded-lg border p-3 ' + (a.view === 'SV_SALES_COPIED' ? 'border-amber-400' : 'border-[var(--brand)]')}>
                  <div className="flex justify-between"><span className="font-mono text-sm font-semibold">{a.view}</span><span className="text-xs text-muted-foreground">{(a.analystMs / 1000).toFixed(1)} s · {a.models.join(', ')}</span></div>
                  <p className="mt-1 text-xs text-muted-foreground">{a.text.replace('This is our interpretation of your question:', '').trim()}</p>
                  <table className="mt-2 w-full text-sm"><tbody>
                    {a.rows.map((r, i) => <tr key={i} className="border-t">{Object.values(r).map((c, j) => <td key={j} className={'py-1 ' + (typeof c === 'number' || /^-?\d+(\.\d+)?$/.test(String(c)) ? 'text-right tabular-nums font-semibold' : '')}>{/^-?\d+(\.\d+)?$/.test(String(c)) && Number(c) > 999 ? usd(Number(c)) : String(c)}</td>)}</tr>)}
                  </tbody></table>
                </div>
              ))}
            </div>
          )}
        </div>
      )}

      {tab === 'graph' && board && (
        <div className="grid gap-4 md:grid-cols-[320px_1fr]">
          <div className="space-y-2">
            {board.imports.map((v) => {
              const imp = Array.isArray(v.imports) ? v.imports : JSON.parse(String(v.imports || '[]'));
              return (
                <button key={v.name} data-testid={'view-' + v.name} onClick={() => openDdl(v.name)} className={'w-full rounded-lg border p-3 text-left hover:bg-muted ' + (ddl?.view === v.name ? 'border-[var(--brand)] border-2' : '')}>
                  <div className="font-mono text-sm font-semibold">{v.name}</div>
                  <div className="text-xs text-muted-foreground">{v.comment}</div>
                  <div className="mt-1 text-xs">{imp.length ? <span className="rounded bg-violet-100 px-1.5 py-0.5 font-mono text-violet-800">IMPORTS {imp.map((s: string) => s.split('.').pop()).join(', ')}</span> : <span className="text-muted-foreground">no imports</span>}</div>
                </button>
              );
            })}
          </div>
          <div>{ddl ? <CodePanel sql={ddl.ddl} /> : <p className="text-sm text-muted-foreground">Click a semantic view to see its definition.</p>}</div>
        </div>
      )}

      {tab === 'how' && <div className="rounded-lg border p-4"><HowItWorks /></div>}

      {showCode && <div className="space-y-1"><div className="text-xs font-semibold text-muted-foreground">The SQL that just ran</div><CodePanel sql={sql} /></div>}

      <footer className="flex flex-wrap items-center gap-2 border-t pt-3 text-xs text-muted-foreground">
        <span className="font-semibold">Built with</span>
        {BUILT.map(([l, u]) => <a key={l} href={u} target="_blank" rel="noreferrer" className="rounded-full border px-2 py-0.5 hover:text-foreground">{l}</a>)}
        <span className="ml-auto">Built with CoCo · 300 synthetic orders · tests: 6/7 SQL, 10/10 app</span>
      </footer>
    </main>
  );
}
function Kpi({ label, value, sub, good, bad, testid }: { label: string; value: string; sub?: string; good?: boolean; bad?: boolean; testid?: string }) {
  return (
    <div data-testid={testid} className={'rounded-lg border p-3 ' + (good ? 'border-emerald-400' : '') + (bad ? ' border-amber-400' : '')}>
      <div className="text-xs text-muted-foreground">{label}</div>
      <div className={'text-xl font-bold tabular-nums ' + (good ? 'text-emerald-700' : '') + (bad ? 'text-amber-700' : '')}>{value}</div>
      <div className="text-xs text-muted-foreground">{sub}</div>
    </div>
  );
}
