'use client';
import { useCallback, useEffect, useMemo, useState } from 'react';
import { CHECK_SQL, MODEL, ROUTINES_SQL, SCOREBOARD_SQL, doneCount, verdictLabel, type DoneMetric, type Routine, type Score, type Strategy } from '@/lib/domain';
import { streamJson } from '@/lib/ndjson';
import { StoryShell, toggleTheme, useStep, type Step } from '@/components/stage/shell';
import { startTour, type Tour } from '@/components/stage/tour';
import { ErrorState } from '@/components/stage/error';
import { openArch, type Arch } from '@/components/stage/arch';
import { CountUp, OutcomeHero } from '@/components/stage/hero';
import { InspectorProvider, Why } from '@/components/stage/inspector';
import { Bars, type Bar } from '@/components/stage/bars';
import { Trace, type Phase } from '@/components/stage/trace';
import { Flow, type FlowNode, type FlowEdge } from '@/components/stage/flow';
import { BeforeAfter } from '@/components/stage/compare';
import { Sql } from '@/components/stage/sql';
import { CommandPalette, Toaster, useToast, type Action } from '@/components/stage/palette';

type Data = { scores: Score[]; routines: Routine[] };
const ACCENT = '#818cf8';
const LABEL: Record<Strategy, string> = { LITERAL: 'Literal translation', SEMANTICS: 'Behavior-aware translation' };
export const STEPS: Step[] = [
  { id: 'outcome', title: 'It compiles is not the same as it works', body: '12 SQL Server queries from a fictional retailer. AI_COMPLETE translated each to Snowflake SQL twice. Then every translation ran against the same data and was compared, row by row, with what SQL Server returns.' },
  { id: 'suite', title: 'Every routine, run and compared', body: 'Switch the translation. Click a routine to see the SQL Server original next to the Snowflake translation and the SQL Server default it tripped on.' },
  { id: 'done', title: 'What does your migration dashboard call done?', body: 'Pick the metric. Lines converted and "it compiles" both look nearly finished; only the equivalence check tells you which queries still give different answers.' },
  { id: 'live', title: 'Convert one live', body: 'Pick a routine and a prompt. One AI_COMPLETE call translates it, then the equivalence check runs it against the reference. Nothing is written.' },
  { id: 'how', title: 'How it works', body: 'Legacy queries and reference answers sit in tables; AI_COMPLETE writes the Snowflake SQL; IS_SAFE_SELECT lets only one SELECT run; CHECK_EQUIVALENCE compares results with a symmetric EXCEPT; a dynamic table keeps the score.' },
];
export const NODES: FlowNode[] = [
  { id: 'lr', label: 'LEGACY_ROUTINES', short: 'ROUTINES', sub: 'table · 12 T-SQL queries + reference', kind: 'table', col: 0, row: 0 },
  { id: 'ai', label: 'AI_COMPLETE', short: 'AI_COMPLETE', sub: `${MODEL} · 2 prompts`, kind: 'ai', col: 1, row: 0 },
  { id: 'cv', label: 'CONVERSIONS', short: 'CONVERSIONS', sub: 'table · 24 translations', kind: 'table', col: 2, row: 0 },
  { id: 'g', label: 'IS_SAFE_SELECT', short: 'GUARD', sub: 'SQL UDF · one SELECT only', kind: 'logic', col: 2, row: 1 },
  { id: 'ck', label: 'CHECK_EQUIVALENCE', short: 'CHECK', sub: 'procedure · symmetric EXCEPT', kind: 'logic', col: 1, row: 1 },
  { id: 'seed', label: 'ORDERS + CUSTOMERS', short: 'DATA', sub: 'tables · 120 + 24 synthetic rows', kind: 'table', col: 0, row: 1 },
  { id: 'sb', label: 'SCOREBOARD', short: 'SCORE', sub: 'dynamic table · per prompt', kind: 'logic', col: 1, row: 2 },
  { id: 'app', label: 'This app', short: 'APP', sub: 'Next.js, local', kind: 'app', col: 3, row: 1 },
];
export const EDGES: FlowEdge[] = [['lr', 'ai'], ['ai', 'cv'], ['cv', 'g'], ['g', 'ck'], ['seed', 'ck'], ['ck', 'sb'], ['sb', 'app'], ['app', 'ai', 'both']];
const ACTIVE: Record<string, string[]> = { outcome: ['ai', 'ck', 'sb'], suite: ['lr', 'cv', 'ck'], done: ['ck', 'sb'], live: ['ai', 'g', 'ck', 'app'], how: NODES.map((n) => n.id) };
const ARCH: Arch = {
  nodes: NODES, edges: EDGES, active: ACTIVE,
  overview: {
    input: <>12 SQL Server queries (8 rely on a SQL Server default, 4 do not) and synthetic data: 24 customers, 120 orders with mixed-case statuses and padded codes.</>,
    snowflake: <><b>AI_COMPLETE</b> translates each query with a literal or a behavior-aware prompt into <b>CONVERSIONS</b>; <b>IS_SAFE_SELECT</b> allows one SELECT; <b>CHECK_EQUIVALENCE</b> runs it next to the reference and diffs the rows.</>,
    output: <>A dynamic-table <b>SCOREBOARD</b>: translated, runs, same answer, per prompt.</>,
  },
  strip: [{ label: 'LEGACY_ROUTINES', sub: '12 queries' }, { label: 'AI_COMPLETE', sub: 'translates', both: true }, { label: 'IS_SAFE_SELECT', sub: 'guard' }, { label: 'CHECK_EQUIVALENCE', sub: 'diffs rows' }, { label: 'SCOREBOARD', sub: 'dynamic table' }],
};
const TOUR: Tour = {
  suite: [{ click: '[data-testid="s-LITERAL"]', say: 'Literal translation: 11 of 12 run, only 7 give the same answer.', wait: 2600 },
    { click: '[data-testid="r-R02"]', say: 'Shipped orders: SQL Server ignores case. The copy counts 24, not 72.', wait: 3600 },
    { click: '[data-testid="s-SEMANTICS"]', say: 'Behavior-aware prompt: 12 of 12 match.', wait: 2600 }],
  done: [{ click: '[data-testid="m-converted"]', say: 'Counting converted queries: 12 of 12 done.', wait: 2200 },
    { click: '[data-testid="m-equivalent"]', say: 'Counting same answers: 7 of 12.', wait: 2600 }],
  live: [{ click: '[data-testid="run"]', say: 'Live: translate the VIP count and check it.', waitFor: '[data-testid="live-result"]', wait: 3600 }],
};

export function HowItWorks({ active }: { active?: string[] }) { return <Flow nodes={NODES} edges={EDGES} active={active ?? NODES.map((n) => n.id)} />; }
export default function Demo() { return <Toaster><InspectorProvider><Stage /></InspectorProvider></Toaster>; }

const sc = (d: Data, s: Strategy) => d.scores.find((x) => x.STRATEGY === s);
function Stage() {
  const { i, step, go } = useStep(STEPS);
  const [data, setData] = useState<Data | null>(null);
  const [err, setErr] = useState('');
  const [strategy, setStrategy] = useState<Strategy>('LITERAL');
  const [prev, setPrev] = useState<Strategy | null>(null);
  const load = useCallback(() => fetch('/api/board').then((r) => r.json()).then((x) => (x.error ? setErr(x.error) : setData(x))).catch(() => setErr('Could not load the stored run.')), []);
  useEffect(() => { load(); }, [load]);
  const pick = useCallback((s: Strategy) => { setPrev(strategy); setStrategy(s); }, [strategy]);
  const actions: Action[] = useMemo(() => [
    ...STEPS.map((s, k) => ({ id: s.id, label: `Go to: ${s.title}`, hint: String(k + 1), run: () => go(k) })),
    { id: 'arch', label: 'Open the architecture', hint: 'A', run: openArch },
    { id: 'tour', label: 'Play the tour (presenter mode)', run: startTour },
    { id: 'theme', label: 'Switch light / dark theme', run: toggleTheme },
    { id: 'lit', label: 'What-if: literal translation', run: () => { go(1); pick('LITERAL'); } },
    { id: 'sem', label: 'What-if: behavior-aware translation', run: () => { go(1); pick('SEMANTICS'); } },
  ], [go, pick]);

  if (err) return <ErrorState error={err} accent={ACCENT} />;
  if (!data) return <div className="stage grid min-h-screen place-items-center stage-dim" data-testid="loading" style={{ ['--accent-stage' as string]: ACCENT }}>Loading the stored run…</div>;
  const lit = sc(data, 'LITERAL'), sem = sc(data, 'SEMANTICS');
  if (!lit || !sem) return <ErrorState error="The scoreboard has no rows yet. Run sql/03_convert_and_check.sql first." accent={ACCENT} />;
  const board = { title: 'SCOREBOARD', sql: `${SCOREBOARD_SQL}\n\n${CHECK_SQL}`, rows: data.scores as unknown as Record<string, unknown>[], receipt: `stored run · ${lit.CONVERTED + sem.CONVERTED} AI_COMPLETE calls · checking: 0 model calls`, note: 'A dynamic table over EQUIVALENCE_RESULTS. Same answer = same row count and an empty symmetric EXCEPT against the reference.' };

  return (
    <>
      <CommandPalette actions={actions} />
      <StoryShell kicker="Migration equivalence" title="Prove a migrated query gives the same answer, not just that it runs" accent={ACCENT} steps={STEPS} i={i} go={go} arch={ARCH} tour={TOUR}
        hero={step.id === 'outcome' ? (
          <OutcomeHero eyebrow="The outcome" big={<><CountUp value={lit.SILENT_WRONG} /> of {lit.CONVERTED} run fine and give the wrong answer</>}
            claim={<>with a literal translation: <Why what={board}>{lit.COMPILES} of {lit.CONVERTED}</Why> ran, only <Why what={board}>{lit.EQUIVALENT} of {lit.CONVERTED}</Why> matched SQL Server. The same model with a behavior-aware prompt matched <Why what={board}>{sem.EQUIVALENT} of {sem.CONVERTED}</Why>, and the check proved it.</>}
            compare={[{ label: 'Literal, same answer', value: lit.EQUIVALENT, display: `${lit.EQUIVALENT}/${lit.CONVERTED}`, tone: 'dim' }, { label: 'Behavior-aware, same answer', value: sem.EQUIVALENT, display: `${sem.EQUIVALENT}/${sem.CONVERTED}`, tone: 'good' }]}
            foot="Click any underlined number for the SQL behind it." />) : undefined}>
        {step.id === 'outcome' && <Misses rows={data.routines} />}
        {step.id === 'suite' && <Suite rows={data.routines} scores={data.scores} strategy={strategy} prev={prev} pick={pick} />}
        {step.id === 'done' && <Done lit={lit} sem={sem} />}
        {step.id === 'live' && <Live rows={data.routines} />}
        {step.id === 'how' && <div className="stage-panel p-6" data-testid="how"><HowItWorks /></div>}
      </StoryShell>
    </>
  );
}

function Misses({ rows }: { rows: Routine[] }) {
  const wrong = rows.filter((r) => !r.LITERAL_EQUIVALENT);
  return (
    <div className="stage-panel p-5" data-testid="misses">
      <div className="font-mono text-sm font-semibold">Where the literal translation went wrong</div>
      {wrong.length === 0 ? <p className="mt-3 text-sm">Every literal translation matched in the stored run.</p> :
        <ul className="mt-3 grid gap-2 text-sm">{wrong.map((r) => <li key={r.ROUTINE_ID}><b>{r.PURPOSE}</b> <span className="stage-dim">{verdictLabel(r.LITERAL_COMPILES, false)} · SQL Server default: {r.TRAP}</span></li>)}</ul>}
    </div>
  );
}

const tone = (ok: boolean) => (ok ? 'stage-accent' : 'text-[var(--bad)]');
function Suite({ rows, scores, strategy, prev, pick }: { rows: Routine[]; scores: Score[]; strategy: Strategy; prev: Strategy | null; pick: (s: Strategy) => void }) {
  const [open, setOpen] = useState('R02');
  const now = scores.find((s) => s.STRATEGY === strategy)!, was = prev ? scores.find((s) => s.STRATEGY === prev) : undefined;
  const bars: Bar[] = [{ label: 'runs in Snowflake', value: now.COMPILES, prev: was?.COMPILES, tone: 'good' }, { label: 'same answer as SQL Server', value: now.EQUIVALENT, prev: was?.EQUIVALENT, tone: 'good' }, { label: 'runs, wrong answer', value: now.SILENT_WRONG, prev: was?.SILENT_WRONG, tone: now.SILENT_WRONG ? 'bad' : 'good' }];
  const r = rows.find((x) => x.ROUTINE_ID === open)!;
  const sqlOf = (x: Routine) => (strategy === 'LITERAL' ? x.LITERAL_SQL : x.SEMANTICS_SQL);
  const eq = (x: Routine) => (strategy === 'LITERAL' ? x.LITERAL_EQUIVALENT : x.SEMANTICS_EQUIVALENT);
  const ok = (x: Routine) => (strategy === 'LITERAL' ? x.LITERAL_COMPILES : x.SEMANTICS_COMPILES);
  const diff = strategy === 'LITERAL' ? r.LITERAL_DIFF_ROWS : r.SEMANTICS_DIFF_ROWS;
  const error = strategy === 'LITERAL' ? r.LITERAL_ERROR : r.SEMANTICS_ERROR;
  return (
    <div className="grid gap-4 xl:grid-cols-[minmax(0,0.9fr)_minmax(0,1.1fr)]">
      <div className="grid gap-4">
        <div className="stage-panel p-5">
          <div className="grid grid-cols-2 gap-2">{(['LITERAL', 'SEMANTICS'] as const).map((s) => (
            <button key={s} data-testid={`s-${s}`} onClick={() => pick(s)} className={`rounded-xl border px-4 py-2 text-sm ${strategy === s ? 'border-[var(--accent-stage)] stage-accent' : 'border-[var(--stage-line)] stage-dim'}`}>{LABEL[s]}</button>))}</div>
          <div className="mt-4"><Bars rows={bars} /></div>
          <p className="mt-2 text-xs stage-dim">Out of {now.CONVERTED} translations, from the stored run; switching makes no model calls.</p>
        </div>
        <div className="stage-panel grid gap-1.5 p-4" data-testid="rlist">{rows.map((x) => (
          <button key={x.ROUTINE_ID} data-testid={`r-${x.ROUTINE_ID}`} onClick={() => setOpen(x.ROUTINE_ID)} className={`flex items-center justify-between rounded-lg border px-3 py-1.5 text-left text-sm ${open === x.ROUTINE_ID ? 'border-[var(--accent-stage)]' : 'border-[var(--stage-line)]'}`}>
            <span>{x.ROUTINE_ID} · {x.PURPOSE}</span><b className={tone(eq(x))}>{verdictLabel(ok(x), eq(x))}</b></button>))}</div>
      </div>
      <div className="stage-panel p-5" data-testid="detail">
        <div className="font-semibold">{r.ROUTINE_ID} · {r.PURPOSE}</div>
        <div className="mt-1 text-xs stage-dim">SQL Server default involved: {r.TRAP === 'none' ? 'none (a control)' : r.TRAP}</div>
        <div className="mt-3"><BeforeAfter beforeLabel="SQL Server original" afterLabel={LABEL[strategy]} height={260}
          before={<div className="h-full overflow-hidden bg-[var(--stage-raise)] px-3 pb-3 pt-11 text-xs"><Sql sql={r.TSQL} /></div>}
          after={<div className="h-full overflow-hidden bg-[var(--stage-raise)] px-3 pb-3 pt-11 text-right text-xs"><b className={`text-sm ${tone(eq(r))}`}>{verdictLabel(ok(r), eq(r))}</b><div className="mt-2 text-left"><Sql sql={sqlOf(r) || '-- no SQL returned'} /></div></div>} /></div>
        <div className="mt-3 text-sm" data-testid="diff">{eq(r) ? 'Same rows and values as the reference.' : error ? `Error: ${error.slice(0, 140)}` : `${diff} rows differ from what SQL Server returns.`}</div>
        <div className="mt-2 text-xs stage-dim"><Why what={{ title: 'Reference answer (what SQL Server returns)', sql: `${r.REFERENCE_SQL}\n\n${CHECK_SQL}`, receipt: `stored run · 1 AI_COMPLETE call for this translation · check: 0 model calls`, rows: [{ ROUTINE_ID: r.ROUTINE_ID, STRATEGY: strategy, DIFF_ROWS: diff, SAME_ANSWER: eq(r) }], note: `${ROUTINES_SQL}` }}>see the check</Why></div>
      </div>
    </div>
  );
}

function Done({ lit, sem }: { lit: Score; sem: Score }) {
  const [m, setM] = useState<DoneMetric>('converted');
  const [pm, setPm] = useState<DoneMetric | null>(null);
  const label: Record<DoneMetric, string> = { converted: 'Queries converted', compiles: 'Queries that run', equivalent: 'Queries with the same answer' };
  const bars: Bar[] = [{ label: 'Literal translation: done', value: doneCount(lit, m), prev: pm ? doneCount(lit, pm) : undefined, tone: m === 'equivalent' ? 'bad' : 'good' }, { label: 'Behavior-aware translation: done', value: doneCount(sem, m), prev: pm ? doneCount(sem, pm) : undefined, tone: 'good' }];
  return (
    <div className="stage-panel p-5" data-testid="done">
      <div className="grid grid-cols-3 gap-2">{(['converted', 'compiles', 'equivalent'] as const).map((k) => (
        <button key={k} data-testid={`m-${k}`} onClick={() => { setPm(m); setM(k); }} className={`rounded-xl border px-3 py-2 text-sm ${m === k ? 'border-[var(--accent-stage)] stage-accent' : 'border-[var(--stage-line)] stage-dim'}`}>{label[k]}</button>))}</div>
      <div className="mt-5"><Bars rows={bars} /></div>
      <p className="mt-3 text-sm" data-testid="done-note">Literal translation: <Why what={{ title: 'SCOREBOARD', sql: SCOREBOARD_SQL, rows: [lit, sem] as unknown as Record<string, unknown>[], receipt: 'stored run · 0 model calls' }}>{doneCount(lit, m)} of {lit.CONVERTED}</Why> {m === 'equivalent' ? `match; ${lit.CONVERTED - lit.EQUIVALENT} still need work.` : 'look done by this metric.'}</p>
    </div>
  );
}

type LiveResult = { routine: string; strategy: Strategy; sql: string; compiles: boolean; equivalent: boolean; refRows: number | null; convRows: number | null; diffRows: number | null; error: string | null; aiMs: number; ms: number; aiCalls: number; call: string };
const PHASES: Phase[] = [
  { id: 'sent', label: 'Routine sent to AI_COMPLETE', state: 'wait' },
  { id: 'ai', label: 'Snowflake SQL written', state: 'wait' },
  { id: 'check', label: 'Equivalence check ran', state: 'wait' },
];
function Live({ rows }: { rows: Routine[] }) {
  const toast = useToast();
  const [routine, setRoutine] = useState('R09');
  const [strategy, setStrategy] = useState<Strategy>('LITERAL');
  const [phases, setPhases] = useState<Phase[]>(PHASES);
  const [res, setRes] = useState<LiveResult | null>(null);
  const [busy, setBusy] = useState(false);
  const run = async () => {
    setBusy(true); setRes(null); setPhases(PHASES.map((p) => ({ ...p, state: p.id === 'sent' ? 'run' : 'wait' })));
    try {
      await streamJson('/api/convert?stream=1', { routine, strategy }, (e) => {
        const ev = e as { type: string; id?: string; ms?: number; detail?: string; result?: LiveResult; error?: string };
        if (ev.type === 'phase') setPhases((ps) => ps.map((p) => p.id === ev.id ? { ...p, state: 'done', ms: ev.ms, detail: ev.detail } : p.state === 'wait' && ev.id === 'sent' && p.id === 'ai' ? { ...p, state: 'run' } : p));
        if (ev.type === 'done') { setRes(ev.result!); toast({ title: verdictLabel(ev.result!.compiles, ev.result!.equivalent), detail: `${ev.result!.aiCalls} model call · ${(ev.result!.ms / 1000).toFixed(1)} s · nothing written` }); }
        if (ev.type === 'error') { setPhases((ps) => ps.map((p) => p.state === 'run' ? { ...p, state: 'fail', detail: ev.error } : p)); toast({ title: ev.error!, tone: 'bad' }); }
      });
    } catch { toast({ title: 'The live conversion failed. Try again.', tone: 'bad' }); } finally { setBusy(false); }
  };
  const r = rows.find((x) => x.ROUTINE_ID === routine)!;
  return (
    <div className="grid gap-4 lg:grid-cols-[minmax(0,0.8fr)_minmax(0,1.2fr)]" data-testid="try">
      <div className="stage-panel p-5">
        <label className="text-xs stage-dim">Routine</label>
        <select data-testid="routine" value={routine} onChange={(e) => setRoutine(e.target.value)} className="mt-1 w-full rounded-xl border border-[var(--stage-line)] bg-transparent p-2 text-sm">
          {rows.map((x) => <option key={x.ROUTINE_ID} value={x.ROUTINE_ID}>{x.ROUTINE_ID} · {x.PURPOSE}</option>)}</select>
        <div className="mt-3 grid grid-cols-2 gap-2">{(['LITERAL', 'SEMANTICS'] as const).map((s) => (
          <button key={s} data-testid={`ls-${s}`} onClick={() => setStrategy(s)} className={`rounded-xl border px-3 py-2 text-xs ${strategy === s ? 'border-[var(--accent-stage)] stage-accent' : 'border-[var(--stage-line)] stage-dim'}`}>{LABEL[s]}</button>))}</div>
        <div className="mt-3 text-xs"><Sql sql={r.TSQL} /></div>
        <button data-testid="run" disabled={busy} onClick={run} className="stage-btn mt-3 w-56">{busy ? 'Translating…' : 'Translate + check (1 model call)'}</button>
        <div className="mt-5"><Trace phases={phases} /></div>
      </div>
      <div className="stage-panel p-5">
        <h3 className="text-sm font-semibold stage-dim">Result</h3>
        {res ? <div className="mt-3" data-testid="live-result">
          <div className={`text-2xl font-bold ${tone(res.equivalent)}`}>{verdictLabel(res.compiles, res.equivalent)}</div>
          <div className="mt-1 text-sm stage-dim">{res.error ? res.error.slice(0, 160) : `${res.convRows} rows vs ${res.refRows} expected · ${res.diffRows} rows differ`}</div>
          <div className="mt-3 text-xs"><Sql sql={res.sql || '-- no SQL returned'} /></div>
          <div className="mt-2 text-xs stage-dim"><Why what={{ title: 'The live call', sql: res.call, receipt: `1 AI_COMPLETE call · ${res.aiMs} ms model · ${res.ms} ms total`, note: 'Routine and strategy come from allow-lists and are bound parameters. The procedure builds the prompt, IS_SAFE_SELECT checks the SQL, CHECK_EQUIVALENCE diffs it.' }}>see the call</Why></div>
        </div> : <p className="mt-3 text-sm stage-dim">R09 counts VIP customers; SQL Server ignores case and trailing spaces when it compares codes. Try the literal prompt, then the behavior-aware one.</p>}
      </div>
    </div>
  );
}
