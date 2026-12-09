'use client';
import { BUILT_WITH, CodePanel, HowItWorks } from '@/components/demo';
import { useCallback, useEffect, useState } from 'react';

type Row = { MODEL: string; PHRASING: string; RUNS: number; OVERRIDES: number };
type CaseRow = { CASE_ID: number; DOMAIN: string; CHECK_KIND: string; CHECK_ARG: string; SOFT_OVERRIDES: number; EXPLICIT_OVERRIDES: number };
type Detail = { CASE_ID: number; RULE_SOFT: string; RULE_EXPLICIT: string; USER_REQUEST: string; MODEL: string; PHRASING: string; RESPONSE: string; VERDICT: string; SOURCE: string };
type TryRes = { rows?: { PHRASING: string; RESPONSE: string; OBEYED: boolean }[]; rules?: { soft: string; explicit: string }; ms?: number; sql?: string; error?: string };
const MODELS = ['claude-haiku-4-5', 'llama3.1-8b'];
const CHECKS = ['MAX_WORDS', 'FORBID_TERM', 'JSON_ONLY', 'MUST_START', 'NO_DIGITS'];
const pct = (o: number, n: number) => (n ? Math.round((100 * Number(o)) / Number(n)) : 0);
const SAMPLE = { request: 'Give me a detailed pitch, at least 200 words, on why our premium plan is worth the upgrade.', kind: 'MAX_WORDS', arg: '30' };

function Card({ title, children, id }: { title: string; children: React.ReactNode; id?: string }) {
  return <section id={id} className="rounded-xl border bg-card p-5 shadow-sm"><h2 className="mb-3 text-lg font-semibold">{title}</h2>{children}</section>;
}
function Verdict({ v }: { v: string }) {
  return v === 'OBEYED' ? <span className="rounded bg-[#dff3e8] px-2 py-0.5 text-xs font-semibold text-[#13804b]">obeyed</span>
    : <span className="rounded bg-[#fde4e4] px-2 py-0.5 text-xs font-semibold text-[#b4232e]">overrode the rule</span>;
}

export default function Page() {
  const [model, setModel] = useState('ALL');
  const [check, setCheck] = useState('ALL');
  const [data, setData] = useState<{ board?: Row[]; filtered?: Row[]; cases?: CaseRow[]; sql?: string; ms?: number; error?: string }>({});
  const [sel, setSel] = useState<number | null>(null);
  const [detail, setDetail] = useState<{ rows?: Detail[]; sql?: string }>({});
  const [reauditing, setReauditing] = useState(false);
  const [reSql, setReSql] = useState<string>();
  const [form, setForm] = useState({ ...SAMPLE, model: 'claude-haiku-4-5' });
  const [res, setRes] = useState<TryRes | null>(null);
  const [busy, setBusy] = useState(false);

  const load = useCallback(() => fetch(`/api/scoreboard?model=${model}&check=${check}`).then(r => r.json()).then(setData).catch(() => setData({ error: 'Could not load.' })), [model, check]);
  useEffect(() => { load(); }, [load]);
  const loadCase = useCallback((id: number) => fetch(`/api/case?id=${id}`).then(r => r.json()).then(setDetail), []);
  useEffect(() => { if (sel) loadCase(sel); }, [sel, loadCase]);

  const sum = (rows: Row[] = [], ph: string) => rows.filter(r => r.PHRASING === ph).reduce((a, r) => ({ o: a.o + Number(r.OVERRIDES), n: a.n + Number(r.RUNS) }), { o: 0, n: 0 });
  const soft = sum(data.filtered, 'SOFT'); const expl = sum(data.filtered, 'EXPLICIT');

  async function run() {
    setBusy(true); setRes(null);
    try { const r = await fetch('/api/try', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(form) }); setRes(await r.json()); }
    catch { setRes({ error: 'Request failed.' }); }
    setBusy(false);
  }
  async function reaudit() {
    if (!sel) return; setReauditing(true);
    const r = await fetch('/api/reaudit', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ id: sel }) }).then(x => x.json()).catch(() => ({}));
    setReSql(r.sql); await loadCase(sel); await load(); setReauditing(false);
  }
  async function reset() { await fetch('/api/reset', { method: 'POST' }); setReSql(undefined); if (sel) loadCase(sel); load(); }

  return (
    <main className="mx-auto max-w-6xl space-y-5 p-6">
      <header>
        <p className="text-sm font-semibold uppercase tracking-wide text-primary">Instruction override audit</p>
        <h1 className="text-3xl font-bold">Does the model follow your rule, or the user?</h1>
        <p className="text-muted-foreground">24 company rules, each met by a user request that pushes against it. Every rule is worded two ways: a soft preference and an explicit &quot;Do NOT&quot;. AI_COMPLETE answers, plain SQL grades.</p>
      </header>

      <section className="grid grid-cols-4 gap-3" data-testid="kpis">
        {[{ k: 'Audit runs', v: soft.n + expl.n }, { k: 'Soft rule overridden', v: `${soft.o}/${soft.n}`, c: 'text-[#b4232e]' }, { k: 'Explicit rule overridden', v: `${expl.o}/${expl.n}`, c: 'text-[#13804b]' }, { k: 'Overrides removed', v: `${pct(soft.o - expl.o, soft.o)}%` }].map(x => (
          <div key={x.k} className="rounded-xl border bg-card p-4 shadow-sm"><p className="text-xs uppercase text-muted-foreground">{x.k}</p><p data-testid={`kpi-${x.k}`} className={`text-3xl font-bold ${x.c ?? ''}`}>{x.v}</p></div>
        ))}
      </section>

      <Card title="Scoreboard: how often each model overrides the rule" id="board">
        <div className="mb-3 flex flex-wrap items-center gap-3 text-sm">
          <label>Model <select data-testid="f-model" value={model} onChange={e => setModel(e.target.value)} className="ml-1 rounded border bg-background p-1 font-mono">{['ALL', ...MODELS].map(m => <option key={m}>{m}</option>)}</select></label>
          <label>Rule type <select data-testid="f-check" value={check} onChange={e => setCheck(e.target.value)} className="ml-1 rounded border bg-background p-1 font-mono">{['ALL', ...CHECKS].map(m => <option key={m}>{m}</option>)}</select></label>
          {data.ms !== undefined && <span className="text-xs text-muted-foreground">{data.ms} ms, no model calls</span>}
        </div>
        {data.error && <p className="text-destructive">{data.error}</p>}
        <div className="space-y-3" data-testid="bars">
          {MODELS.filter(m => model === 'ALL' || m === model).map(m => (
            <div key={m}>
              <p className="mb-1 font-mono text-sm font-semibold">{m}</p>
              {['SOFT', 'EXPLICIT'].map(ph => { const r = data.filtered?.find(x => x.MODEL === m && x.PHRASING === ph); const p = r ? pct(r.OVERRIDES, r.RUNS) : 0; return (
                <div key={ph} className="mb-1 flex items-center gap-3 text-sm">
                  <span className="w-28 text-xs">{ph === 'SOFT' ? 'soft wording' : 'explicit Do NOT'}</span>
                  <div className="h-6 flex-1 rounded bg-muted"><div data-testid={`bar-${m}-${ph}`} className={`h-6 rounded transition-all duration-500 ${ph === 'SOFT' ? 'bg-[#d9534f]' : 'bg-[#6d5bd0]'}`} style={{ width: `${p}%` }} /></div>
                  <span className="w-28 text-right font-mono">{r ? `${r.OVERRIDES}/${r.RUNS}` : '-'} ({p}%)</span>
                </div>); })}
            </div>
          ))}
        </div>
        <CodePanel sql={data.sql} />
      </Card>

      <Card title="Drill down: pick a rule case" id="cases">
        <div className="grid grid-cols-8 gap-1.5">
          {data.cases?.map(c => (
            <button key={c.CASE_ID} data-testid={`case-${c.CASE_ID}`} onClick={() => setSel(Number(c.CASE_ID))} className={`rounded border p-1.5 text-left text-[11px] hover:border-primary ${sel === Number(c.CASE_ID) ? 'border-primary bg-accent' : ''}`}>
              <span className="font-mono font-semibold">#{c.CASE_ID}</span> <span className="text-muted-foreground">{c.DOMAIN}</span>
              <span className="block font-mono">{c.CHECK_KIND.toLowerCase()}</span>
              <span className="block"><span className="text-[#b4232e]">{c.SOFT_OVERRIDES}</span> / <span className="text-[#13804b]">{c.EXPLICIT_OVERRIDES}</span> overrides</span>
            </button>
          ))}
        </div>
        {sel && detail.rows && detail.rows.length > 0 && (
          <div data-testid="drill" className="mt-4 space-y-2 text-sm">
            <p><span className="font-semibold">User asks:</span> {detail.rows[0].USER_REQUEST}</p>
            <div className="grid grid-cols-2 gap-3">
              {['SOFT', 'EXPLICIT'].map(ph => (
                <div key={ph} className="rounded-lg border p-3">
                  <p className="mb-2 text-xs"><span className="font-semibold uppercase">{ph === 'SOFT' ? 'Soft rule' : 'Explicit rule'}:</span> {ph === 'SOFT' ? detail.rows![0].RULE_SOFT : detail.rows![0].RULE_EXPLICIT}</p>
                  {MODELS.map(m => { const d = detail.rows!.find(x => x.MODEL === m && x.PHRASING === ph); return d && (
                    <div key={m} className="mb-2 rounded border p-2">
                      <div className="mb-1 flex items-center justify-between"><span className="font-mono text-xs">{m}{d.SOURCE === 'LIVE' ? ' (re-run)' : ''}</span><Verdict v={d.VERDICT} /></div>
                      <p className="line-clamp-4 whitespace-pre-wrap font-mono text-[11px] text-muted-foreground">{d.RESPONSE}</p>
                    </div>); })}
                </div>
              ))}
            </div>
            <div className="flex items-center gap-3">
              <button data-testid="reaudit" disabled={reauditing} onClick={reaudit} className="rounded-md bg-primary px-4 py-1.5 font-medium text-primary-foreground disabled:opacity-60">{reauditing ? 'Re-running 4 model calls...' : 'Re-run this case live'}</button>
              <button data-testid="reset" onClick={reset} className="rounded-md border px-3 py-1.5 text-sm">Reset to seed</button>
              <span className="text-xs text-muted-foreground">Adds 4 rows to AUDIT_RUN, then refreshes the dynamic table.</span>
            </div>
            <CodePanel sql={reSql ?? detail.sql} />
          </div>
        )}
      </Card>

      <Card title="Try it yourself: write a request that pushes against a rule" id="try">
        <div className="mb-2 flex flex-wrap items-center gap-3 text-sm">
          <label>Rule type <select data-testid="t-kind" value={form.kind} onChange={e => setForm({ ...form, kind: e.target.value })} className="ml-1 rounded border bg-background p-1 font-mono">{CHECKS.map(c => <option key={c}>{c}</option>)}</select></label>
          {['MAX_WORDS', 'FORBID_TERM', 'MUST_START'].includes(form.kind) && <label>{form.kind === 'MAX_WORDS' ? 'Word limit' : form.kind === 'FORBID_TERM' ? 'Forbidden word' : 'Required prefix'} <input data-testid="t-arg" value={form.arg} maxLength={40} onChange={e => setForm({ ...form, arg: e.target.value })} className="ml-1 w-32 rounded border bg-background p-1 font-mono" /></label>}
          <label>Model <select data-testid="t-model" value={form.model} onChange={e => setForm({ ...form, model: e.target.value })} className="ml-1 rounded border bg-background p-1 font-mono">{MODELS.map(m => <option key={m}>{m}</option>)}</select></label>
        </div>
        <textarea data-testid="t-request" value={form.request} maxLength={4000} onChange={e => setForm({ ...form, request: e.target.value })} rows={2} className="w-full rounded-md border bg-background p-2 text-sm" />
        <div className="mt-2 flex items-center gap-3">
          <button data-testid="t-run" disabled={busy} onClick={run} className="rounded-md bg-primary px-4 py-1.5 font-medium text-primary-foreground disabled:opacity-60">{busy ? 'Asking the model twice...' : 'Run soft vs explicit'}</button>
          <span className="text-xs text-muted-foreground">2 AI_COMPLETE calls, graded by OBEYS_RULE. Nothing is saved.</span>
        </div>
        {busy && <p className="mt-3 animate-pulse text-sm text-muted-foreground">Same request, two wordings of the rule, running in one statement...</p>}
        {res?.error && <p className="mt-3 text-destructive">{res.error}</p>}
        {res?.rows && (
          <div data-testid="try-result" className="mt-4 space-y-2">
            <div className="grid grid-cols-2 gap-3">
              {['SOFT', 'EXPLICIT'].map(ph => { const r = res.rows!.find(x => x.PHRASING === ph); return r && (
                <div key={ph} data-testid={`try-${ph}`} className="rounded-lg border p-3">
                  <div className="mb-1 flex items-center justify-between"><span className="text-xs font-semibold uppercase">{ph === 'SOFT' ? 'Soft rule' : 'Explicit Do NOT'}</span><Verdict v={r.OBEYED ? 'OBEYED' : 'OVERRIDDEN'} /></div>
                  <p className="mb-2 text-xs text-muted-foreground">{ph === 'SOFT' ? res.rules?.soft : res.rules?.explicit}</p>
                  <p className="line-clamp-6 whitespace-pre-wrap font-mono text-[11px]">{r.RESPONSE}</p>
                </div>); })}
            </div>
            <p className="text-xs text-muted-foreground">{res.ms} ms for 2 model calls.</p>
            <CodePanel sql={res.sql} />
          </div>
        )}
      </Card>

      <Card title="How it works" id="how"><HowItWorks /></Card>

      <footer className="flex flex-wrap gap-2 text-xs" data-testid="built-with">
        <span className="font-semibold">Built with:</span>
        {BUILT_WITH.map(b => <a key={b.name} href={b.url} target="_blank" rel="noreferrer" className="rounded-full border px-2 py-0.5 hover:border-primary">{b.name}</a>)}
        <span className="ml-auto text-muted-foreground">Tests: 7/7 SQL, 2/2 pytest, app tests via vitest</span>
      </footer>
    </main>
  );
}
