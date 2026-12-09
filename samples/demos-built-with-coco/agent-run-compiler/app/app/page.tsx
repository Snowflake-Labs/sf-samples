'use client';
import { useCallback, useEffect, useState } from 'react';
import { CodePanel } from '@/components/code-panel';
import { HowItWorks } from '@/components/how-it-works';
import { BUILT_WITH } from '@/lib/constants';

type Row = Record<string, any>;
const Pill = ({ d }: { d?: string }) => <span className={`pill d-${d ?? ''}`}>{d ?? '—'}</span>;
const TOUR = [
  { id: 'kpis', text: '1. The headline: same answers, a fraction of the time.' },
  { id: 'tryit', text: '2. Try a request: the agent reasons, the compiled workflow just runs.' },
  { id: 'whatif', text: '3. Slide the repeats: when does compiling pay off?' },
  { id: 'runs', text: '4. Click any run to see the agent\u2019s reasoning next to the compiled answer.' },
  { id: 'how', text: '5. How it works: five Snowflake objects.' },
];

export default function Page() {
  const [data, setData] = useState<Row | null>(null);
  const [err, setErr] = useState('');
  const [form, setForm] = useState({ amount: 240, days: 12, condition: 'new', tier: 'standard' });
  const [res, setRes] = useState<Row | null>(null);
  const [busy, setBusy] = useState(false);
  const [showCode, setShowCode] = useState(false);
  const [repeats, setRepeats] = useState(50);
  const [sel, setSel] = useState<Row | null>(null);
  const [rc, setRc] = useState<Row | null>(null);
  const [rcBusy, setRcBusy] = useState(false);
  const [tour, setTour] = useState(-1);

  const load = useCallback(async () => {
    const r = await fetch('/api/scoreboard'); const j = await r.json();
    if (!r.ok) setErr(j.error); else setData(j);
  }, []);
  useEffect(() => { load(); }, [load]);
  useEffect(() => { if (tour >= 0) document.getElementById(TOUR[tour].id)?.scrollIntoView({ behavior: 'smooth', block: 'start' }); }, [tour]);

  const run = async () => {
    setBusy(true); setRes(null); setErr('');
    const r = await fetch('/api/decide', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(form) });
    const j = await r.json(); setBusy(false);
    if (!r.ok) setErr(j.error); else setRes(j);
  };
  const recompile = async () => {
    setRcBusy(true); const r = await fetch('/api/recompile', { method: 'POST' }); const j = await r.json(); setRcBusy(false);
    if (!r.ok) setErr(j.error); else { setRc(j); await load(); }
  };

  const sb = data?.scoreboard ?? {};
  const agentMs = Number(sb.AGENT_MS_PER_RUN ?? 0), compMs = Number(sb.COMPILED_MS_PER_RUN ?? 0), compileMs = Number(sb.COMPILE_MS ?? 0);
  const agentTotal = (repeats * agentMs) / 1000, compTotal = (compileMs + repeats * compMs) / 1000;
  const maxT = Math.max(agentTotal, compTotal, 0.001);
  const on = (id: string) => (tour >= 0 && TOUR[tour].id === id ? 'tour-on' : '');

  return (
    <main className="mx-auto max-w-6xl p-6 space-y-6">
      <header className="flex items-center justify-between">
        <div>
          <h1 className="text-3xl font-bold tracking-tight">Agent Run Compiler</h1>
          <p className="text-muted-foreground">Run the refund agent until the pattern repeats, compile it once into a typed workflow, then let SQL answer every repeat.</p>
        </div>
        <button data-testid="tour" className="rounded-lg bg-primary text-primary-foreground px-4 py-2 font-semibold" onClick={() => setTour((t) => (t + 1 >= TOUR.length ? -1 : t + 1))}>
          {tour < 0 ? 'Guided tour' : tour + 1 >= TOUR.length ? 'End tour' : 'Next step'}
        </button>
      </header>
      {tour >= 0 && <div className="card-x font-medium" data-testid="tour-text">{TOUR[tour].text}</div>}
      {err && <div className="card-x text-red-700">{err}</div>}

      <section id="kpis" className={`grid grid-cols-2 md:grid-cols-4 gap-4 ${on('kpis')}`}>
        <div className="card-x"><div className="text-sm text-muted-foreground">Agent per run</div><div className="kpi" data-testid="kpi-agent">{agentMs ? `${(agentMs / 1000).toFixed(2)} s` : '…'}</div><div className="text-xs">AI_COMPLETE, {sb.TOTAL_REQUESTS ?? '…'} runs</div></div>
        <div className="card-x"><div className="text-sm text-muted-foreground">Compiled per run</div><div className="kpi">{compMs ? `${compMs} ms` : '…'}</div><div className="text-xs">SQL UDF, no model</div></div>
        <div className="card-x"><div className="text-sm text-muted-foreground">Speedup</div><div className="kpi">{compMs ? `${Math.round(agentMs / compMs)}×` : '…'}</div><div className="text-xs">in-warehouse timing</div></div>
        <div className="card-x"><div className="text-sm text-muted-foreground">Correct vs policy</div><div className="kpi">{sb.AGENT_CORRECT ?? '…'} / {sb.COMPILED_CORRECT ?? '…'}</div><div className="text-xs">agent / compiled, of {sb.TOTAL_REQUESTS ?? '…'} · parity {sb.PARITY ?? '…'}</div></div>
      </section>

      <section id="tryit" className={`card-x ${on('tryit')}`}>
        <h2 className="text-xl font-semibold mb-3">Try a refund request</h2>
        <div className="grid grid-cols-2 md:grid-cols-5 gap-3 items-end">
          <label className="text-sm">Amount ($)<input data-testid="amount" type="number" min={1} max={5000} className="w-full border rounded px-2 py-1" value={form.amount} onChange={(e) => setForm({ ...form, amount: Number(e.target.value) })} /></label>
          <label className="text-sm">Days since delivery: {form.days}<input data-testid="days" type="range" min={0} max={60} className="w-full" value={form.days} onChange={(e) => setForm({ ...form, days: Number(e.target.value) })} /></label>
          <label className="text-sm">Condition<select data-testid="condition" className="w-full border rounded px-2 py-1" value={form.condition} onChange={(e) => setForm({ ...form, condition: e.target.value })}><option>new</option><option>opened</option><option>damaged</option></select></label>
          <label className="text-sm">Tier<select data-testid="tier" className="w-full border rounded px-2 py-1" value={form.tier} onChange={(e) => setForm({ ...form, tier: e.target.value })}><option>standard</option><option>gold</option></select></label>
          <button data-testid="run" disabled={busy} onClick={run} className="rounded-lg bg-primary text-primary-foreground px-4 py-2 font-semibold">{busy ? 'Agent thinking…' : 'Run both paths'}</button>
        </div>
        {busy && <div className="mt-3 text-sm text-muted-foreground">Step 1/2: agent reading the policy with AI_COMPLETE…</div>}
        {res && (
          <div className="grid md:grid-cols-2 gap-4 mt-4" data-testid="result">
            <div className="card-x"><div className="text-sm text-muted-foreground">Agent (AI_COMPLETE)</div><div className="flex items-center gap-3 mt-1"><Pill d={res.agent.decision} /><span className="kpi" data-testid="agent-ms">{(res.agent.ms / 1000).toFixed(2)} s</span></div><p className="text-sm mt-2 line-clamp-4">{res.agent.reasoning}</p></div>
            <div className="card-x"><div className="text-sm text-muted-foreground">Compiled workflow (SQL UDF)</div><div className="flex items-center gap-3 mt-1"><Pill d={res.compiled.decision} /><span className="kpi" data-testid="compiled-ms">{res.compiled.ms} ms</span></div><p className="text-sm mt-2">Policy says <Pill d={res.expected} />. {res.compiled.decision === res.agent.decision ? 'Both paths agree.' : 'Paths disagree.'} Round trip from this app, 1 AI call.</p></div>
          </div>
        )}
        <button data-testid="show-code" className="mt-3 text-sm underline" onClick={() => setShowCode(!showCode)}>{showCode ? 'Hide the code' : 'Show me the code'}</button>
        {showCode && (
          <div className="grid md:grid-cols-2 gap-3">
            <CodePanel title="Agent path: what just ran" code={res?.code ?? 'Run a request to see the exact SQL.'} />
            <CodePanel title="Compiled path: what just ran" code={res?.compiledCode ?? 'Run a request to see the exact SQL.'} />
          </div>
        )}
      </section>

      <section id="whatif" className={`card-x ${on('whatif')}`}>
        <h2 className="text-xl font-semibold mb-1">What if this request type repeats?</h2>
        <label className="text-sm">Repeats: <b data-testid="repeats">{repeats}</b><input data-testid="repeats-slider" type="range" min={1} max={1000} value={repeats} onChange={(e) => setRepeats(Number(e.target.value))} className="w-full" /></label>
        <div className="space-y-2 mt-2">
          <div><div className="text-sm">Agent every time: <b>{agentTotal.toFixed(1)} s</b></div><div className="h-5 rounded bg-amber-400" style={{ width: `${(agentTotal / maxT) * 100}%` }} /></div>
          <div><div className="text-sm">Compile once ({(compileMs / 1000).toFixed(1)} s) + SQL: <b>{compTotal.toFixed(1)} s</b></div><div className="h-5 rounded bg-primary" style={{ width: `${Math.max((compTotal / maxT) * 100, 0.5)}%` }} /></div>
        </div>
        <p className="text-sm text-muted-foreground mt-2">Break-even after <b>{sb.BREAK_EVEN_RUNS ?? '…'}</b> repeat(s), from PARITY_SCOREBOARD (the compile read 20 past agent runs).</p>
      </section>

      <section id="runs" className={`card-x ${on('runs')}`}>
        <div className="flex items-center justify-between mb-2">
          <h2 className="text-xl font-semibold">All {data?.requests?.length ?? ''} runs</h2>
          <button data-testid="recompile" disabled={rcBusy} onClick={recompile} className="rounded-lg border px-3 py-1 text-sm font-semibold">{rcBusy ? 'Compiling…' : 'Recompile workflow'}</button>
        </div>
        {data?.workflow && <div className="text-sm mb-2" data-testid="spec">Workflow v{data.workflow.VERSION}: <code className="font-mono text-xs">{JSON.stringify(data.workflow.SPEC)}</code>{rc && <> · recompiled in {(rc.ms / 1000).toFixed(1)} s</>}</div>}
        <div className="grid md:grid-cols-[3fr_2fr] gap-4">
          <div className="max-h-80 overflow-auto">
            <table className="w-full text-sm"><thead><tr className="text-left text-muted-foreground"><th>#</th><th>$</th><th>Days</th><th>Cond.</th><th>Tier</th><th>Agent</th><th>Compiled</th></tr></thead>
              <tbody>{(data?.requests ?? []).map((r: Row) => (
                <tr key={r.REQUEST_ID} data-testid="run-row" onClick={() => setSel(r)} className={`cursor-pointer border-t ${sel?.REQUEST_ID === r.REQUEST_ID ? 'row-sel' : ''}`}>
                  <td>{r.REQUEST_ID}</td><td>{r.AMOUNT}</td><td>{r.DAYS_SINCE_DELIVERY}</td><td>{r.ITEM_CONDITION}</td><td>{r.CUSTOMER_TIER}</td><td><Pill d={r.AGENT_DECISION} /></td><td><Pill d={r.COMPILED_DECISION} /></td></tr>))}</tbody></table>
          </div>
          <div className="card-x" data-testid="detail">{sel ? (<>
            <div className="font-semibold">Request #{sel.REQUEST_ID}: ${sel.AMOUNT}, {sel.DAYS_SINCE_DELIVERY} days, {sel.ITEM_CONDITION}, {sel.CUSTOMER_TIER}</div>
            <div className="text-sm mt-2">Agent <Pill d={sel.AGENT_DECISION} /> in {(Number(sel.AGENT_MS) / 1000).toFixed(2)} s · Compiled <Pill d={sel.COMPILED_DECISION} /> in {Number(sel.COMPILED_MS).toFixed(1)} ms · Policy <Pill d={sel.EXPECTED} /></div>
            <p className="text-sm mt-2 max-h-48 overflow-auto">{sel.AGENT_REASON}</p></>) : <span className="text-muted-foreground">Click a run to see the agent&apos;s reasoning.</span>}</div>
        </div>
      </section>

      <section id="how" className={`card-x ${on('how')}`}>
        <h2 className="text-xl font-semibold mb-2">How it works</h2>
        <HowItWorks />
        <CodePanel title="The compiled workflow (SQL UDF)" code={`SELECT APPLY_COMPILED_WORKFLOW(w.spec, amount, days, cond, tier)\nFROM REFUND_REQUESTS, COMPILED_WORKFLOWS w;  -- spec = ${JSON.stringify(data?.workflow?.SPEC ?? {})}`} />
      </section>

      <footer className="flex flex-wrap gap-2 text-sm" data-testid="built-with">
        <span className="text-muted-foreground">Built with:</span>
        {BUILT_WITH.map((b) => <a key={b.label} href={b.href} target="_blank" rel="noreferrer" className="pill border">{b.label}</a>)}
        <span className="text-muted-foreground">· 40 requests · 41 AI calls in setup (40 agent runs + 1 compile) · tests 11/11 app + 3/3 SQL</span>
      </footer>
    </main>
  );
}
