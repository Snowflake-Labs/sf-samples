'use client';
import { useCallback, useEffect, useMemo, useState } from 'react';
import { ACCURACY_SQL, CAUSE_SQL, pct, POLICY_SQL, RUN_SQL, RUNS_SQL, TOTALS_SQL } from '@/lib/domain';
import { streamJson } from '@/lib/ndjson';
import { StoryShell, toggleTheme, useStep, type Step } from '@/components/stage/shell';
import { startTour, type Tour } from '@/components/stage/tour';
import { ErrorState } from '@/components/stage/error';
import { openArch, type Arch } from '@/components/stage/arch';
import { CountUp, OutcomeHero } from '@/components/stage/hero';
import { InspectorProvider, Why, type Inspect } from '@/components/stage/inspector';
import { Bars, type Bar } from '@/components/stage/bars';
import { Trace, type Phase } from '@/components/stage/trace';
import { Flow, type FlowEdge, type FlowNode } from '@/components/stage/flow';
import { BeforeAfter } from '@/components/stage/compare';
import { CommandPalette, Toaster, useToast, type Action } from '@/components/stage/palette';

type Row = Record<string, unknown>;
type Board = { totals: Row; runs: Row[]; causes: Row[]; accuracy: Row; ms: number };
type StepRow = { STEP_ID: number; AGENT_ID: string; STEP_KIND: string; TOKENS: number; STATUS: string; DEPTH: number; RETRY_OF: number | null; ERROR_TEXT: string | null; BUCKET: string; CAUSE: string | null; RAW: string };
type PolicyRes = { maxRetries: number; skipNonRetryable: boolean; result: { SAVED_TOKENS: number; RETRIES_SKIPPED: number; LOST_RECOVERIES: number }; ms: number; sql: string };

export const ACCENT = '#fb923c';
export const STEPS: Step[] = [
  { id: 'outcome', title: 'A quarter of the tokens bought nothing', body: '40 agent runs, 862 steps, stored as rows. Every token lands in one bucket: useful, a failed retry, or a sub-agent whose answer was never used.' },
  { id: 'tree', title: 'Walk one trajectory', body: 'A recursive view turns parent links into a tree. Pick a run; click a step to see the raw step and the columns Snowflake materialized from it.' },
  { id: 'causes', title: 'Why the retries failed', body: 'AI_CLASSIFY labelled each failed tool call. Retries after timeouts and rate limits recover; retries after bad arguments, auth and missing objects never did.' },
  { id: 'policy', title: 'Change the retry policy', body: 'Replay every stored retry under a new policy. A blunt cap loses real recoveries; skipping only the causes that never recover does not.' },
  { id: 'live', title: 'Try an error', body: 'Paste any tool error. One AI_CLASSIFY call labels it, and the policy table says retry or stop.' },
  { id: 'how', title: 'How it works', body: 'Steps are rows with materialized virtual columns; a recursive view walks the tree; dynamic tables bucket the tokens; AI_CLASSIFY labels the errors.' },
];
export const NODES: FlowNode[] = [
  { id: 'ts', label: 'TRAJECTORY_STEP', short: 'STEPS', sub: 'table · 862 steps · materialized virtual columns', kind: 'table', col: 0, row: 0 },
  { id: 'sl', label: 'STEP_LINEAGE', short: 'LINEAGE', sub: 'view · recursive CTE', kind: 'logic', col: 1, row: 0 },
  { id: 'sb', label: 'STEP_BUCKET', short: 'BUCKET', sub: 'dynamic table · useful / retry / dead fork', kind: 'logic', col: 1, row: 1 },
  { id: 'rl', label: 'RUN_TOKEN_LEDGER', short: 'LEDGER', sub: 'dynamic table · per run', kind: 'logic', col: 2, row: 1 },
  { id: 'ac', label: 'AI_CLASSIFY', short: 'CLASSIFY', sub: '83 failed tool calls · 5 causes', kind: 'ai', col: 0, row: 2 },
  { id: 'ec', label: 'ERROR_CAUSE', short: 'CAUSE', sub: 'table · AI labels', kind: 'table', col: 1, row: 2 },
  { id: 'rp', label: 'RETRY_POLICY_SAVINGS', short: 'POLICY', sub: 'SQL table function + CAUSE_POLICY', kind: 'logic', col: 2, row: 2 },
  { id: 'app', label: 'This app', short: 'APP', sub: 'Next.js, local', kind: 'app', col: 3, row: 1 },
];
export const EDGES: FlowEdge[] = [['ts', 'sl'], ['ts', 'sb'], ['sb', 'rl'], ['ts', 'ac'], ['ac', 'ec'], ['ec', 'rp'], ['ts', 'rp'], ['sl', 'app'], ['rl', 'app'], ['rp', 'app'], ['app', 'ac', 'both']];
const ACTIVE: Record<string, string[]> = {
  outcome: ['ts', 'sb', 'rl', 'app'], tree: ['ts', 'sl', 'sb', 'app'], causes: ['ts', 'ac', 'ec', 'app'],
  policy: ['ec', 'rp', 'ts', 'app'], live: ['ac', 'rp', 'app'], how: NODES.map((n) => n.id),
};
const TOUR: Tour = {
  tree: [{ click: '[data-testid="step-row-4"]', say: 'Click a failed tool call: the raw step on one side, the materialized columns on the other.', wait: 2500 }],
  policy: [
    { set: '[data-testid="cap"]', value: '1', say: 'Cap every tool at one retry: tokens saved, but real recoveries lost.', wait: 3000 },
    { set: '[data-testid="cap"]', value: '6', wait: 300 },
    { click: '[data-testid="skip"]', say: 'Instead, skip only the causes that never recover: more saved, nothing lost.', wait: 3000 },
    { click: '[data-testid="policy-reset"]', wait: 400 },
  ],
  live: [{ click: '[data-testid="run"]', say: 'One live AI_CLASSIFY call labels the error; the policy table says stop.', waitFor: '[data-testid="try-cause"]', wait: 2000 }],
};
const SAMPLES = [
  "400 Bad Request: field 'order_date' must be an ISO date, got 'last Tuesday'",
  'upstream payments.api did not respond within 30 seconds',
  '403 Forbidden: service role cannot read table FINANCE.LEDGER',
];

export const n = (v: unknown) => Number(v ?? 0);
export const k = (v: number) => (v >= 10000 ? `${Math.round(v / 1000)}K` : v.toLocaleString());
export const BUCKET_TONE: Record<string, string> = { useful: 'var(--stage-dim, #8a8f98)', failed_retry: 'var(--bad)', dead_fork: 'var(--accent-stage)' };
/** Indentation for the tree view: depth steps, capped so deep trees stay on screen. */
export const indent = (depth: number) => Math.min(depth, 12) * 14;

export function HowItWorks({ active }: { active?: string[] }) {
  return <Flow nodes={NODES} edges={EDGES} active={active ?? NODES.map((x) => x.id)} />;
}

const ARCH: Arch = {
  nodes: NODES, edges: EDGES, active: ACTIVE,
  overview: {
    input: <>40 synthetic agent runs as 862 ATIF-style steps (tool calls, retries, sub-agent forks), each one JSON object with a parent link.</>,
    snowflake: <><b>Materialized virtual columns</b> pull kind, tokens and status out of the VARIANT at write time; a recursive view walks the tree; two <b>dynamic tables</b> bucket every token; <b>AI_CLASSIFY</b> labels 83 failed tool calls.</>,
    output: <>Where every token went per run, why retries failed, and what a retry policy would have saved, all as SQL.</>,
  },
  strip: [
    { label: 'TRAJECTORY_STEP', sub: '862 steps as rows' }, { label: 'STEP_LINEAGE', sub: 'recursive tree' }, { label: 'RUN_TOKEN_LEDGER', sub: 'dynamic tables' },
    { label: 'AI_CLASSIFY', sub: '83 error causes' }, { label: 'RETRY_POLICY', sub: 'what-if in SQL' },
  ],
};

export default function Demo() {
  return <Toaster><InspectorProvider><Stage /></InspectorProvider></Toaster>;
}

function Stage() {
  const { i, step, go } = useStep(STEPS);
  const [data, setData] = useState<Board | null>(null);
  const [err, setErr] = useState('');
  useEffect(() => { fetch('/api/board').then((r) => r.json()).then((x) => (x.error ? setErr(x.error) : setData(x))).catch(() => setErr('Could not load.')); }, []);
  const actions: Action[] = useMemo(() => [
    ...STEPS.map((s, x) => ({ id: s.id, label: `Go to: ${s.title}`, hint: String(x + 1), run: () => go(x) })),
    { id: 'arch', label: 'Open the architecture', hint: 'A', run: openArch },
    { id: 'tour', label: 'Play the tour (presenter mode)', run: startTour },
    { id: 'theme', label: 'Switch light / dark theme', run: toggleTheme },
    { id: 'policy', label: 'What-if: skip retries that never recover', run: () => go(3) },
    { id: 'try', label: 'Try your own error message', run: () => go(4) },
  ], [go]);

  if (err) return <ErrorState error={err} accent={ACCENT} />;
  if (!data) return <div className="stage grid min-h-screen place-items-center stage-dim" data-testid="loading" style={{ ['--accent-stage' as string]: ACCENT }}>Loading stored trajectories…</div>;
  const t = data.totals;
  const total = n(t.TOTAL), retry = n(t.RETRY_WASTE), dead = n(t.DEAD_FORK), useful = n(t.USEFUL);
  const ledger: Inspect = { title: 'RUN_TOKEN_LEDGER totals', sql: TOTALS_SQL, rows: [t], receipt: `1 query · ${data.ms} ms · 0 model calls`, note: 'RUN_TOKEN_LEDGER is a dynamic table over STEP_BUCKET, which puts every step in exactly one bucket. Data is synthetic; the SQL is real.' };

  return (
    <>
      <CommandPalette actions={actions} />
      <StoryShell kicker="Agent trajectory tree" title="Where agent tokens really go" accent={ACCENT} steps={STEPS} i={i} go={go} arch={ARCH} tour={TOUR}
        hero={step.id === 'outcome' ? (
          <OutcomeHero eyebrow="The outcome" big={<><CountUp value={pct(retry + dead, total)} format={(x) => x.toFixed(1)} />%</>}
            claim={<>of <Why what={ledger}>{total.toLocaleString()} agent tokens</Why> went to <Why what={ledger}>{k(retry)} in failed retries</Why> and <Why what={ledger}>{k(dead)} in sub-agents whose answer was never used</Why>.</>}
            compare={[{ label: 'useful steps', value: useful, display: k(useful), tone: 'good' }, { label: 'failed retries', value: retry, display: k(retry), tone: 'bad' }, { label: 'unused sub-agent forks', value: dead, display: k(dead), tone: 'dim' }]}
            foot="Click any underlined number for the SQL behind it." />) : undefined}>
        {step.id === 'outcome' && <Outcome data={data} />}
        {step.id === 'tree' && <TreeView runs={data.runs} />}
        {step.id === 'causes' && <Causes data={data} />}
        {step.id === 'policy' && <Policy />}
        {step.id === 'live' && <Live />}
        {step.id === 'how' && <div className="stage-panel p-6"><HowItWorks /></div>}
      </StoryShell>
    </>
  );
}

function Outcome({ data }: { data: Board }) {
  const top = data.runs.slice(0, 8);
  const rows: Bar[] = top.map((r) => ({ label: `${r.RUN_ID} · ${r.TASK}`, value: n(r.RETRY_WASTE_TOKENS) + n(r.DEAD_FORK_TOKENS), tone: 'bad' }));
  const what: Inspect = { title: 'Runs by wasted tokens', sql: RUNS_SQL, rows: top, receipt: '0 model calls' };
  return (
    <div className="grid gap-4 md:grid-cols-[minmax(0,1.3fr)_minmax(0,1fr)]">
      <div className="stage-panel p-5"><div className="mb-3 flex justify-between text-sm"><b>Top 8 runs by wasted tokens</b><span className="stage-dim"><Why what={what}>the SQL</Why></span></div><Bars rows={rows} format={k} /></div>
      <div className="stage-panel p-5 text-sm leading-relaxed">
        <div className="grid grid-cols-3 gap-4">
          {[['runs', n(data.totals.RUNS)], ['steps', n(data.totals.STEPS)], ['retries', n(data.totals.RETRIES)]].map(([l, v]) => (
            <div key={l as string}><div className="text-3xl font-bold tabular-nums">{String(v)}</div><div className="text-xs stage-dim">{l}</div></div>))}
        </div>
        <p className="mt-4 stage-dim">No trace store, no export: the trajectories are rows, so the cost of a retry or an abandoned sub-agent is a GROUP BY.</p>
      </div>
    </div>
  );
}

function TreeView({ runs }: { runs: Row[] }) {
  const [id, setId] = useState(String(runs[0]?.RUN_ID ?? 'R01'));
  const [steps, setSteps] = useState<StepRow[] | null>(null);
  const [ms, setMs] = useState(0);
  const [sel, setSel] = useState<StepRow | null>(null);
  useEffect(() => { setSteps(null); setSel(null); fetch(`/api/run?id=${id}`).then((r) => r.json()).then((x) => { setSteps(x.steps ?? []); setMs(x.ms); }); }, [id]);
  return (
    <div className="grid gap-4 xl:grid-cols-[minmax(0,1.1fr)_minmax(0,1fr)]">
      <div className="stage-panel p-4" data-testid="tree">
        <div className="mb-3 flex flex-wrap gap-1.5">{runs.slice(0, 10).map((r) => (
          <button key={String(r.RUN_ID)} data-testid={`run-${r.RUN_ID}`} onClick={() => setId(String(r.RUN_ID))}
            className={`rounded-full border px-2.5 py-0.5 font-mono text-xs ${id === r.RUN_ID ? 'border-[var(--accent-stage)] stage-accent' : 'border-[var(--stage-line)] stage-dim'}`}>{String(r.RUN_ID)}</button>))}</div>
        <div className="mb-2 flex gap-4 text-xs stage-dim">
          <span><i className="inline-block h-2 w-2 rounded-full bg-[var(--bad)]" /> failed retry</span><span><i className="inline-block h-2 w-2 rounded-full bg-[var(--accent-stage)]" /> unused sub-agent</span>
          {steps && <span className="ml-auto"><Why what={{ title: `Trajectory ${id}`, sql: RUN_SQL.replace('?', `'${id}'`), receipt: `${steps.length} steps · ${ms} ms · 0 model calls` }}>{steps.length} steps</Why></span>}
        </div>
        <div className="max-h-[430px] overflow-auto pr-1 font-mono text-[12px]">
          {!steps ? <div className="stage-dim">Loading {id}…</div> : steps.map((s) => (
            <button key={s.STEP_ID} data-testid={`step-row-${s.STEP_ID}`} onClick={() => setSel(s)}
              className={`flex w-full items-center gap-2 rounded px-1 py-[3px] text-left hover:bg-white/[.04] ${sel?.STEP_ID === s.STEP_ID ? 'ring-1 ring-[var(--accent-stage)]' : ''}`}>
              <span style={{ width: indent(s.DEPTH) }} className="shrink-0" />
              <i className="h-2 w-2 shrink-0 rounded-full" style={{ background: BUCKET_TONE[s.BUCKET] }} />
              <span className="w-8 stage-dim">{s.STEP_ID}</span><span className="w-16">{s.AGENT_ID}</span>
              <span className={s.STATUS === 'error' ? 'text-[var(--bad)]' : ''}>{s.STEP_KIND}{s.STATUS === 'error' ? ' ✕' : ''}</span>
              <span className="ml-auto tabular-nums stage-dim">{n(s.TOKENS).toLocaleString()}</span>
            </button>))}
        </div>
      </div>
      <div className="stage-panel p-5" data-testid="step-detail">
        {!sel ? <p className="stage-dim">Click a step in the tree.</p> : (
          <>
            <div className="mb-3 font-mono text-sm"><b>step {sel.STEP_ID}</b> <span className="stage-dim">· {sel.AGENT_ID} · bucket </span><span className="stage-accent">{sel.BUCKET}</span>{sel.CAUSE && <span className="stage-dim"> · AI cause </span>}{sel.CAUSE && <b>{sel.CAUSE}</b>}</div>
            <BeforeAfter beforeLabel="raw step (VARIANT)" afterLabel="materialized columns" height={250}
              before={<pre className="h-full overflow-hidden whitespace-pre-wrap p-3 font-mono text-[11px] stage-dim">{JSON.stringify(JSON.parse(sel.RAW), null, 2)}</pre>}
              after={<div className="h-full p-3 text-right font-mono text-[12px] leading-6">{[['STEP_KIND', sel.STEP_KIND], ['AGENT_ID', sel.AGENT_ID], ['TOKENS', sel.TOKENS], ['STATUS', sel.STATUS], ['RETRY_OF', sel.RETRY_OF ?? 'NULL'], ['ERROR_TEXT', sel.ERROR_TEXT ? sel.ERROR_TEXT.slice(0, 40) + '…' : 'NULL']].map(([a, b]) => <div key={String(a)}><span className="stage-dim">{a} </span>{String(b)}</div>)}</div>} />
            <p className="mt-3 text-xs stage-dim">Columns are defined as AS (AS_VARCHAR(STEP:kind)) MATERIALIZED: computed once at write time, read by every query.</p>
          </>)}
      </div>
    </div>
  );
}

function Causes({ data }: { data: Board }) {
  const acc = data.accuracy;
  const rows: Bar[] = data.causes.map((c) => ({ label: `${c.CAUSE} · ${n(c.RECOVERED)}/${n(c.RETRIES)} retries recovered`, value: n(c.TOKENS), tone: c.RETRYABLE ? 'good' : 'bad' }));
  const never = data.causes.filter((c) => !c.RETRYABLE);
  const neverRetries = never.reduce((a, c) => a + n(c.RETRIES), 0), neverRecovered = never.reduce((a, c) => a + n(c.RECOVERED), 0);
  return (
    <div className="grid gap-4 md:grid-cols-[minmax(0,1.3fr)_minmax(0,1fr)]" data-testid="causes">
      <div className="stage-panel p-5"><div className="mb-3 text-sm"><b>Retry tokens by AI-labelled cause</b></div><Bars rows={rows} format={k} />
        <div className="mt-3 text-xs stage-dim"><Why what={{ title: 'Retries by cause', sql: CAUSE_SQL, rows: data.causes, receipt: '0 model calls (labels are stored)' }}>the SQL</Why></div></div>
      <div className="stage-panel p-5">
        <div className="text-4xl font-bold stage-accent"><Why what={{ title: 'AI_CLASSIFY graded in plain SQL', sql: ACCURACY_SQL, rows: [acc], receipt: `${n(acc.N)} AI_CLASSIFY calls, one INSERT…SELECT`, note: 'Labels compared to the cause the synthetic seed planted.' }}>{n(acc.CORRECT)}/{n(acc.N)}</Why></div>
        <div className="text-sm stage-dim">failed tool calls labelled with the right cause by AI_CLASSIFY</div>
        <div className="mt-5 text-4xl font-bold">{neverRecovered === 0 ? 'none' : neverRecovered} <span className="text-lg font-normal stage-dim">of {neverRetries}</span></div>
        <div className="text-sm stage-dim">retries after bad arguments, auth or missing objects ever succeeded</div>
      </div>
    </div>
  );
}

function Policy() {
  const toast = useToast();
  const [cap, setCap] = useState(6);
  const [skip, setSkip] = useState(false);
  const [res, setRes] = useState<PolicyRes | null>(null);
  const [prev, setPrev] = useState<PolicyRes | null>(null);
  const run = useCallback(async (c: number, s: boolean) => {
    const x = await (await fetch('/api/policy', { method: 'POST', body: JSON.stringify({ maxRetries: c, skipNonRetryable: s }) })).json();
    if (x.error) { toast({ title: x.error, tone: 'bad' }); return; }
    setRes((r) => { setPrev(r); return x; });
    toast({ title: `Policy: ${c > 5 ? 'no cap' : `max ${c} retr${c === 1 ? 'y' : 'ies'}`}${s ? ' · skip non-retryable' : ''}`, detail: `1 query in ${x.ms} ms · 0 model calls` });
  }, [toast]);
  useEffect(() => { run(cap, skip); }, [cap, skip, run]);
  const r = res?.result, p = prev?.result;
  const rows: Bar[] = r ? [
    { label: 'tokens saved', value: n(r.SAVED_TOKENS), prev: p ? n(p.SAVED_TOKENS) : undefined, tone: 'good' },
    { label: 'retries skipped', value: n(r.RETRIES_SKIPPED), prev: p ? n(p.RETRIES_SKIPPED) : undefined },
    { label: 'recoveries lost', value: n(r.LOST_RECOVERIES), prev: p ? n(p.LOST_RECOVERIES) : undefined, tone: 'bad' },
  ] : [];
  return (
    <div className="grid gap-4 lg:grid-cols-[minmax(0,1fr)_minmax(0,1.3fr)]" data-testid="policy">
      <div className="stage-panel p-5">
        <div className="flex items-center justify-between"><b>Retry policy</b><button className="text-xs underline stage-dim" data-testid="policy-reset" onClick={() => { setCap(6); setSkip(false); }}>reset</button></div>
        <label className="mt-4 block text-sm">Max retries per failed call: <b className="stage-accent">{cap > 5 ? 'no cap' : cap}</b>
          <input data-testid="cap" type="range" min={0} max={6} value={cap} onChange={(e) => setCap(Number(e.target.value))} className="mt-2 w-full accent-[var(--accent-stage)]" /></label>
        <button role="switch" aria-checked={skip} data-testid="skip" onClick={() => setSkip(!skip)} className="mt-5 flex items-center gap-3 text-left text-sm">
          <span className={`relative h-5 w-9 shrink-0 rounded-full ${skip ? 'bg-[var(--accent-stage)]' : 'bg-white/[.12]'}`}><span className={`absolute top-0.5 h-4 w-4 rounded-full bg-white transition-all ${skip ? 'left-[18px]' : 'left-0.5'}`} /></span>
          Skip retries when AI_CLASSIFY says the cause never recovers</button>
      </div>
      <div className="stage-panel p-5">
        <div className="mb-3 flex justify-between text-sm"><b>Replayed over 180 stored retries</b>{res && <span className="stage-dim"><Why what={{ title: 'RETRY_POLICY_SAVINGS', sql: res.sql, receipt: `${res.ms} ms · 0 model calls`, rows: [res.result], note: 'A SQL table function over TRAJECTORY_STEP, ERROR_CAUSE and CAUSE_POLICY. Template: ' + POLICY_SQL }}>the SQL</Why></span>}</div>
        {r ? <Bars rows={rows} format={k} /> : <div className="stage-dim">Running…</div>}
        {r && <p className="mt-3 text-sm" data-testid="policy-verdict">{n(r.LOST_RECOVERIES) === 0 ? (n(r.SAVED_TOKENS) === 0 ? 'No retries skipped: this is today\u2019s behavior.' : 'Saved tokens without losing a single recovery.') : `${n(r.LOST_RECOVERIES)} retries that would have succeeded get skipped.`}</p>}
      </div>
    </div>
  );
}

const PHASES: Phase[] = [
  { id: 'sent', label: 'Statement sent to Snowflake', state: 'wait' },
  { id: 'model', label: 'AI_CLASSIFY answered', state: 'wait' },
  { id: 'policy', label: 'CAUSE_POLICY decided retry or stop', state: 'wait' },
];

function Live() {
  const toast = useToast();
  const [text, setText] = useState(SAMPLES[0]);
  const [phases, setPhases] = useState<Phase[]>(PHASES);
  const [res, setRes] = useState<{ cause: string; retryable: boolean; ms: number; sql: string; aiCalls: number } | null>(null);
  const [busy, setBusy] = useState(false);
  const run = async () => {
    setBusy(true); setRes(null); setPhases(PHASES.map((p, x) => ({ ...p, state: x === 0 ? 'run' : 'wait' })));
    const order = PHASES.map((p) => p.id);
    try {
      await streamJson('/api/classify?stream=1', { text }, (e) => {
        const ev = e as { type: string; id?: string; ms?: number; detail?: string; result?: typeof res; error?: string };
        if (ev.type === 'phase') setPhases((ps) => ps.map((p) => p.id === ev.id ? { ...p, state: 'done', ms: ev.ms, detail: ev.detail } : order.indexOf(p.id) === order.indexOf(ev.id!) + 1 ? { ...p, state: 'run' } : p));
        if (ev.type === 'done' && ev.result) { setRes(ev.result); toast({ title: `${ev.result.cause}: ${ev.result.retryable ? 'retry' : 'stop'}`, detail: `1 model call · ${(ev.result.ms / 1000).toFixed(1)} s` }); }
        if (ev.type === 'error') { setPhases((ps) => ps.map((p) => p.state === 'run' ? { ...p, state: 'fail', detail: ev.error } : p)); toast({ title: ev.error!, tone: 'bad' }); }
      });
    } catch { toast({ title: 'The AI call failed. Try again.', tone: 'bad' }); } finally { setBusy(false); }
  };
  return (
    <div className="grid gap-4 lg:grid-cols-[minmax(0,1.1fr)_minmax(0,1fr)]" data-testid="try">
      <div className="stage-panel p-5">
        <div className="flex flex-wrap gap-2">{SAMPLES.map((s, x) => (
          <button key={x} onClick={() => setText(s)} className={`rounded-full border px-3 py-1 text-xs ${text === s ? 'border-[var(--accent-stage)] stage-accent' : 'border-[var(--stage-line)] stage-dim'}`}>sample {x + 1}</button>))}</div>
        <textarea data-testid="error-text" maxLength={4000} value={text} onChange={(e) => setText(e.target.value)} className="mt-3 h-24 w-full resize-none rounded-xl border border-[var(--stage-line)] bg-black/20 p-3 font-mono text-sm outline-none focus:border-[var(--accent-stage)]" />
        <button data-testid="run" disabled={busy || text.trim().length < 5} onClick={run} className="stage-btn mt-3">{busy ? 'Classifying…' : 'Classify + decide'}</button>
        <div className="mt-5"><Trace phases={phases} /></div>
      </div>
      <div className="stage-panel p-5">
        {!res ? <p className="stage-dim">Run an error to see its cause and the retry decision.</p> : (
          <div className="stage-in">
            <div className="text-4xl font-bold stage-accent" data-testid="try-cause">{res.cause}</div>
            <div className="text-xs stage-dim">AI_CLASSIFY label</div>
            <div className={`mt-5 text-3xl font-bold ${res.retryable ? '' : 'text-[var(--bad)]'}`}>{res.retryable ? 'Retry' : 'Stop: do not retry'}</div>
            <div className="text-xs stage-dim">from CAUSE_POLICY · {(res.ms / 1000).toFixed(1)} s · {res.aiCalls} model call</div>
            <div className="mt-4 text-xs stage-dim"><Why what={{ title: 'The live statement', sql: res.sql, receipt: `${res.aiCalls} model call · ${res.ms} ms`, note: 'Your text is bound as a parameter, never pasted into the SQL.' }}>see the live statement</Why></div>
          </div>)}
      </div>
    </div>
  );
}
