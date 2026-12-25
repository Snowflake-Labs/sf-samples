'use client';
import { useCallback, useEffect, useMemo, useState } from 'react';
import { AIM_VERSION, CHECK_SQL, LIVE_STRATEGIES, MODEL, ROUTINES_SQL, SCOREBOARD_SQL, STRATEGIES, aimMisses, doneCount, verdictLabel, view, type DoneMetric, type LiveStrategy, type Routine, type Score, type Strategy } from '@/lib/domain';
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
const LABEL: Record<Strategy, string> = { AIM: 'AIM (SnowConvert AI)', LITERAL: 'AI prompt: literal', SEMANTICS: 'AI prompt: behavior-aware' };
const EWI_TEXT: Record<string, string> = { 'SSC-FDM-TS0191': 'text comparison is case and accent sensitive in Snowflake; results differ if the source collation is case insensitive' };
export const STEPS: Step[] = [
  { id: 'outcome', title: 'AIM converts it. The suite proves it.', body: '12 SQL Server queries from a fictional retailer. AIM (SnowConvert AI) converted all 12 to Snowflake SQL and warned where it could not be sure. Then every conversion ran against the same data and was compared, row by row, with what SQL Server returns.' },
  { id: 'suite', title: 'Every routine, run and compared', body: "Start with AIM's conversion, then compare two AI_COMPLETE prompts. Click a routine to see the SQL Server original next to the conversion, AIM's warnings and the SQL Server default involved." },
  { id: 'done', title: 'What does your migration dashboard call done?', body: 'Pick the metric. Queries converted and "it runs" both look finished; only the equivalence check tells you which queries still give different answers.' },
  { id: 'live', title: 'Compare an AI prompt, live', body: 'AIM ran as a CLI before the data was loaded. Here, pick a routine and an AI_COMPLETE prompt: one call translates it, then the same check runs it against the reference. Nothing is written.' },
  { id: 'how', title: 'How it works', body: "AIM converts the SQL Server code and its warnings land in AIM_EWIS; two AI_COMPLETE prompts give a comparison; IS_SAFE_SELECT lets only one SELECT run; CHECK_EQUIVALENCE compares results with a symmetric EXCEPT; a dynamic table keeps the score." },
];
export const NODES: FlowNode[] = [
  { id: 'lr', label: 'LEGACY_ROUTINES', short: 'ROUTINES', sub: 'table · 12 T-SQL queries + reference', kind: 'table', col: 0, row: 0 },
  { id: 'aim', label: 'SnowConvert AI (AIM)', short: 'AIM', sub: `${AIM_VERSION} · CLI · deterministic`, kind: 'ai', col: 1, row: 0 },
  { id: 'cv', label: 'CONVERSIONS', short: 'CONVERSIONS', sub: 'table · AIM + 2 AI prompts · 36', kind: 'table', col: 1, row: 1 },
  { id: 'ewi', label: 'AIM_EWIS', short: 'EWIS', sub: "table · AIM's warnings", kind: 'table', col: 2, row: 0 },
  { id: 'ai', label: 'AI_COMPLETE', short: 'AI_COMPLETE', sub: `${MODEL} · 2 prompts, comparison`, kind: 'ai', col: 0, row: 1 },
  { id: 'g', label: 'IS_SAFE_SELECT', short: 'GUARD', sub: 'SQL UDF · one SELECT only', kind: 'logic', col: 2, row: 1 },
  { id: 'seed', label: 'ORDERS + CUSTOMERS', short: 'DATA', sub: 'tables · 120 + 24 synthetic rows', kind: 'table', col: 3, row: 0 },
  { id: 'ck', label: 'CHECK_EQUIVALENCE', short: 'CHECK', sub: 'procedure · symmetric EXCEPT', kind: 'logic', col: 3, row: 1 },
  { id: 'sb', label: 'SCOREBOARD', short: 'SCORE', sub: 'dynamic table · per strategy', kind: 'logic', col: 3, row: 2 },
  { id: 'app', label: 'This app', short: 'APP', sub: 'Next.js, local', kind: 'app', col: 0, row: 2 },
];
export const EDGES: FlowEdge[] = [['lr', 'aim'], ['aim', 'cv'], ['aim', 'ewi'], ['lr', 'ai'], ['ai', 'cv'], ['cv', 'g'], ['g', 'ck'], ['seed', 'ck'], ['ck', 'sb'], ['sb', 'app'], ['app', 'ai', 'both']];
const ACTIVE: Record<string, string[]> = { outcome: ['aim', 'ewi', 'ck', 'sb'], suite: ['lr', 'aim', 'cv', 'ewi', 'ck'], done: ['ck', 'sb'], live: ['ai', 'g', 'ck', 'app'], how: NODES.map((n) => n.id) };
const ARCH: Arch = {
  nodes: NODES, edges: EDGES, active: ACTIVE,
  overview: {
    input: <>12 SQL Server queries (8 rely on a SQL Server default, 4 do not), their table DDL, and synthetic data: 24 customers, 120 orders with mixed-case statuses and padded codes.</>,
    snowflake: <><b>AIM</b> (SnowConvert AI) converts each query into <b>CONVERSIONS</b> and its warnings into <b>AIM_EWIS</b>; two <b>AI_COMPLETE</b> prompts add a comparison; <b>IS_SAFE_SELECT</b> allows one SELECT; <b>CHECK_EQUIVALENCE</b> runs each next to the reference and diffs the rows.</>,
    output: <>A dynamic-table <b>SCOREBOARD</b>: converted, runs, same answer, per strategy, plus which wrong answers AIM warned about.</>,
  },
  strip: [{ label: 'LEGACY_ROUTINES', sub: '12 queries' }, { label: 'AIM', sub: 'converts + warns' }, { label: 'IS_SAFE_SELECT', sub: 'guard' }, { label: 'CHECK_EQUIVALENCE', sub: 'diffs rows' }, { label: 'SCOREBOARD', sub: 'dynamic table' }],
};
const TOUR: Tour = {
  outcome: [{ wait: 5000, say: '4 of 12 AIM conversions give a different answer. AIM warned on 2; the check caught all 4.' }],
  suite: [{ click: '[data-testid="s-AIM"]', say: 'AIM: all 12 run; 8 give the same answer as SQL Server.', wait: 2600 },
    { click: '[data-testid="r-R02"]', say: 'Shipped orders: AIM warned that Snowflake compares text with case. The check confirms it: a different count.', wait: 3800 },
    { click: '[data-testid="r-R03"]', say: 'First five customers: no warning, yet SQL Server sorts ignoring case. Only the check caught it.', wait: 3800 },
    { click: '[data-testid="s-SEMANTICS"]', say: 'For comparison, an AI prompt that names every SQL Server default: 12 of 12.', wait: 2800 }],
  done: [{ click: '[data-testid="m-converted"]', say: 'Counting converted queries: 12 of 12 done.', wait: 2200 },
    { click: '[data-testid="m-equivalent"]', say: 'Counting same answers: AIM 8 of 12. Four still need work, and the suite says which.', wait: 3000 }],
  live: [{ click: '[data-testid="run"]', say: 'Live: an AI prompt translates the VIP count, and the same check runs.', waitFor: '[data-testid="live-result"]', wait: 3600 }],
};

export function HowItWorks({ active }: { active?: string[] }) { return <Flow nodes={NODES} edges={EDGES} active={active ?? NODES.map((n) => n.id)} />; }
export default function Demo() { return <Toaster><InspectorProvider><Stage /></InspectorProvider></Toaster>; }

const sc = (d: Data, s: Strategy) => d.scores.find((x) => x.STRATEGY === s);
function Stage() {
  const { i, step, go } = useStep(STEPS);
  const [data, setData] = useState<Data | null>(null);
  const [err, setErr] = useState('');
  const [strategy, setStrategy] = useState<Strategy>('AIM');
  const [prev, setPrev] = useState<Strategy | null>(null);
  const load = useCallback(() => fetch('/api/board').then((r) => r.json()).then((x) => (x.error ? setErr(x.error) : setData(x))).catch(() => setErr('Could not load the stored run.')), []);
  useEffect(() => { load(); }, [load]);
  const pick = useCallback((s: Strategy) => { setPrev(strategy); setStrategy(s); }, [strategy]);
  const actions: Action[] = useMemo(() => [
    ...STEPS.map((s, k) => ({ id: s.id, label: `Go to: ${s.title}`, hint: String(k + 1), run: () => go(k) })),
    { id: 'arch', label: 'Open the architecture', hint: 'A', run: openArch },
    { id: 'tour', label: 'Play the tour (presenter mode)', run: startTour },
    { id: 'theme', label: 'Switch light / dark theme', run: toggleTheme },
    ...STRATEGIES.map((x) => ({ id: `s-${x}`, label: `What-if: ${LABEL[x]}`, run: () => { go(1); pick(x); } })),
  ], [go, pick]);

  if (err) return <ErrorState error={err} accent={ACCENT} />;
  if (!data) return <div className="stage grid min-h-screen place-items-center stage-dim" data-testid="loading" style={{ ['--accent-stage' as string]: ACCENT }}>Loading the stored run…</div>;
  const aim = sc(data, 'AIM'), lit = sc(data, 'LITERAL'), sem = sc(data, 'SEMANTICS');
  if (!aim || !lit || !sem) return <ErrorState error="The scoreboard is missing a strategy. Run sql/03_convert_and_check.sql, then sql/05_aim.sql." accent={ACCENT} />;
  const m = aimMisses(data.routines);
  const board = { title: 'SCOREBOARD', sql: `${SCOREBOARD_SQL}\n\n${CHECK_SQL}`, rows: data.scores as unknown as Record<string, unknown>[], receipt: `stored run · AIM: 0 model calls · ${lit.CONVERTED + sem.CONVERTED} AI_COMPLETE calls for the comparison · checking: 0 model calls`, note: 'A dynamic table over EQUIVALENCE_RESULTS. Same answer = same row count and an empty symmetric EXCEPT against the reference.' };
  const ewis = { title: 'AIM_EWIS', sql: `SELECT e.routine_id, e.equivalent, w.code\nFROM EQUIVALENCE_RESULTS e LEFT JOIN AIM_EWIS w USING (routine_id)\nWHERE e.strategy = 'AIM' AND NOT e.equivalent`, rows: m.wrong.map((r) => ({ ROUTINE_ID: r.ROUTINE_ID, EQUIVALENT: false, EWI: r.AIM_EWIS.join(', ') || null })), receipt: 'stored run · 0 model calls', note: "AIM's warnings are parsed from the SSC- comments in its output (aim/converted.sql)." };

  return (
    <>
      <CommandPalette actions={actions} />
      <StoryShell kicker="Migration equivalence" title="AIM converts the SQL. The suite proves it gives the same answer." accent={ACCENT} steps={STEPS} i={i} go={go} arch={ARCH} tour={TOUR}
        hero={step.id === 'outcome' ? (
          <OutcomeHero eyebrow="The outcome" big={<><CountUp value={m.wrong.length} /> of {aim.CONVERTED} AIM conversions run and give a different answer</>}
            claim={<>AIM converted <Why what={board}>{aim.COMPILES} of {aim.CONVERTED}</Why> into SQL that runs, and warned about <Why what={ewis}>{m.flagged.length} of those {m.wrong.length}</Why>. The other <Why what={ewis}>{m.silent.length}</Why> had no warning: only the equivalence check caught them. For comparison, an AI prompt that names every SQL Server default matched <Why what={board}>{sem.EQUIVALENT} of {sem.CONVERTED}</Why>, and the same check proved it.</>}
            compare={[{ label: 'AIM, same answer', value: aim.EQUIVALENT, display: `${aim.EQUIVALENT}/${aim.CONVERTED}`, tone: 'good' }, { label: 'AI prompt (literal), same answer', value: lit.EQUIVALENT, display: `${lit.EQUIVALENT}/${lit.CONVERTED}`, tone: 'dim' }, { label: 'AI prompt (behavior-aware), same answer', value: sem.EQUIVALENT, display: `${sem.EQUIVALENT}/${sem.CONVERTED}`, tone: 'dim' }]}
            foot="Click any underlined number for the SQL behind it." />) : undefined}>
        {step.id === 'outcome' && <Misses rows={data.routines} />}
        {step.id === 'suite' && <Suite rows={data.routines} scores={data.scores} strategy={strategy} prev={prev} pick={pick} />}
        {step.id === 'done' && <Done scores={[aim, lit, sem]} />}
        {step.id === 'live' && <Live rows={data.routines} />}
        {step.id === 'how' && <div className="stage-panel p-6" data-testid="how"><HowItWorks /></div>}
      </StoryShell>
    </>
  );
}

function Ewi({ codes }: { codes: string[] }) {
  return codes.length === 0
    ? <span className="rounded-md border border-[var(--stage-line)] px-1.5 py-0.5 font-mono text-[11px] stage-dim" data-testid="no-ewi">no warning</span>
    : <>{codes.map((c) => <span key={c} title={EWI_TEXT[c] ?? c} className="rounded-md border border-[var(--accent-stage)] px-1.5 py-0.5 font-mono text-[11px] stage-accent" data-testid="ewi">{c}</span>)}</>;
}

function Misses({ rows }: { rows: Routine[] }) {
  const { wrong } = aimMisses(rows);
  return (
    <div className="stage-panel p-5" data-testid="misses">
      <div className="font-mono text-sm font-semibold">Where AIM&apos;s conversion gives a different answer</div>
      {wrong.length === 0 ? <p className="mt-3 text-sm">Every AIM conversion matched in the stored run.</p> :
        <ul className="mt-3 grid gap-2 text-sm">{wrong.map((r) => <li key={r.ROUTINE_ID} className="flex flex-wrap items-center gap-2"><b>{r.PURPOSE}</b> <span className="stage-dim">SQL Server default: {r.TRAP}</span> <Ewi codes={r.AIM_EWIS} /></li>)}</ul>}
    </div>
  );
}

const tone = (ok: boolean) => (ok ? 'stage-accent' : 'text-[var(--bad)]');
function Suite({ rows, scores, strategy, prev, pick }: { rows: Routine[]; scores: Score[]; strategy: Strategy; prev: Strategy | null; pick: (s: Strategy) => void }) {
  const [open, setOpen] = useState('R02');
  const now = scores.find((s) => s.STRATEGY === strategy)!, was = prev ? scores.find((s) => s.STRATEGY === prev) : undefined;
  const bars: Bar[] = [{ label: 'runs in Snowflake', value: now.COMPILES, prev: was?.COMPILES, tone: 'good' }, { label: 'same answer as SQL Server', value: now.EQUIVALENT, prev: was?.EQUIVALENT, tone: 'good' }, { label: 'runs, different answer', value: now.SILENT_WRONG, prev: was?.SILENT_WRONG, tone: now.SILENT_WRONG ? 'bad' : 'good' }];
  const r = rows.find((x) => x.ROUTINE_ID === open)!;
  const v = view(r, strategy);
  return (
    <div className="grid gap-4 xl:grid-cols-[minmax(0,0.9fr)_minmax(0,1.1fr)]">
      <div className="grid gap-4">
        <div className="stage-panel p-5">
          <div className="grid grid-cols-3 gap-2">{STRATEGIES.map((s) => (
            <button key={s} data-testid={`s-${s}`} onClick={() => pick(s)} className={`rounded-xl border px-3 py-2 text-xs ${strategy === s ? 'border-[var(--accent-stage)] stage-accent' : 'border-[var(--stage-line)] stage-dim'}`}>{LABEL[s]}</button>))}</div>
          <div className="mt-4"><Bars rows={bars} /></div>
          <p className="mt-2 text-xs stage-dim">Out of {now.CONVERTED} conversions, from the stored run; switching makes no model calls.</p>
        </div>
        <div className="stage-panel grid gap-1.5 p-4" data-testid="rlist">{rows.map((x) => { const xv = view(x, strategy); return (
          <button key={x.ROUTINE_ID} data-testid={`r-${x.ROUTINE_ID}`} onClick={() => setOpen(x.ROUTINE_ID)} className={`flex items-center justify-between rounded-lg border px-3 py-1.5 text-left text-sm ${open === x.ROUTINE_ID ? 'border-[var(--accent-stage)]' : 'border-[var(--stage-line)]'}`}>
            <span>{x.ROUTINE_ID} · {x.PURPOSE}</span><b className={tone(xv.equivalent)}>{verdictLabel(xv.compiles, xv.equivalent)}</b></button>); })}</div>
      </div>
      <div className="stage-panel p-5" data-testid="detail">
        <div className="font-semibold">{r.ROUTINE_ID} · {r.PURPOSE}</div>
        <div className="mt-1 text-xs stage-dim">SQL Server default involved: {r.TRAP === 'none' ? 'none (a control)' : r.TRAP}</div>
        {strategy === 'AIM' && <div className="mt-2 flex flex-wrap items-center gap-2 text-xs" data-testid="aim-ewis"><span className="stage-dim">AIM warnings:</span><Ewi codes={v.ewis} />{v.ewis.map((c) => <span key={c} className="stage-dim">{EWI_TEXT[c] ?? ''}</span>)}</div>}
        <div className="mt-3"><BeforeAfter beforeLabel="SQL Server original" afterLabel={LABEL[strategy]} height={250}
          before={<div className="h-full overflow-hidden bg-[var(--stage-raise)] px-3 pb-3 pt-11 text-xs"><Sql sql={r.TSQL} /></div>}
          after={<div className="h-full overflow-hidden bg-[var(--stage-raise)] px-3 pb-3 pt-11 text-right text-xs"><b className={`text-sm ${tone(v.equivalent)}`}>{verdictLabel(v.compiles, v.equivalent)}</b><div className="mt-2 text-left"><Sql sql={v.sql || '-- no SQL returned'} /></div></div>} /></div>
        <div className="mt-3 text-sm" data-testid="diff">{v.equivalent ? 'Same rows and values as the reference.' : v.error ? `Error: ${v.error.slice(0, 140)}` : `${v.diff} rows differ from what SQL Server returns.`}</div>
        <div className="mt-2 text-xs stage-dim"><Why what={{ title: 'Reference answer (what SQL Server returns)', sql: `${r.REFERENCE_SQL}\n\n${CHECK_SQL}`, receipt: strategy === 'AIM' ? `stored run · ${AIM_VERSION}, 0 model calls · check: 0 model calls` : 'stored run · 1 AI_COMPLETE call for this translation · check: 0 model calls', rows: [{ ROUTINE_ID: r.ROUTINE_ID, STRATEGY: strategy, DIFF_ROWS: v.diff, SAME_ANSWER: v.equivalent }], note: `${ROUTINES_SQL}` }}>see the check</Why></div>
      </div>
    </div>
  );
}

function Done({ scores }: { scores: Score[] }) {
  const [m, setM] = useState<DoneMetric>('converted');
  const [pm, setPm] = useState<DoneMetric | null>(null);
  const label: Record<DoneMetric, string> = { converted: 'Queries converted', compiles: 'Queries that run', equivalent: 'Queries with the same answer' };
  const aim = scores[0];
  const bars: Bar[] = scores.map((s) => ({ label: `${LABEL[s.STRATEGY]}: done`, value: doneCount(s, m), prev: pm ? doneCount(s, pm) : undefined, tone: m === 'equivalent' && s.EQUIVALENT < s.CONVERTED ? 'bad' : 'good' }));
  return (
    <div className="stage-panel p-5" data-testid="done">
      <div className="grid grid-cols-3 gap-2">{(['converted', 'compiles', 'equivalent'] as const).map((k) => (
        <button key={k} data-testid={`m-${k}`} onClick={() => { setPm(m); setM(k); }} className={`rounded-xl border px-3 py-2 text-sm ${m === k ? 'border-[var(--accent-stage)] stage-accent' : 'border-[var(--stage-line)] stage-dim'}`}>{label[k]}</button>))}</div>
      <div className="mt-5"><Bars rows={bars} /></div>
      <p className="mt-3 text-sm" data-testid="done-note">AIM: <Why what={{ title: 'SCOREBOARD', sql: SCOREBOARD_SQL, rows: scores as unknown as Record<string, unknown>[], receipt: 'stored run · 0 model calls' }}>{doneCount(aim, m)} of {aim.CONVERTED}</Why> {m === 'equivalent' ? `match; ${aim.CONVERTED - aim.EQUIVALENT} still need work, and the suite names them.` : 'look done by this metric.'}</p>
    </div>
  );
}

type LiveResult = { routine: string; strategy: LiveStrategy; sql: string; compiles: boolean; equivalent: boolean; refRows: number | null; convRows: number | null; diffRows: number | null; error: string | null; aiMs: number; ms: number; aiCalls: number; call: string };
const PHASES: Phase[] = [
  { id: 'sent', label: 'Routine sent to AI_COMPLETE', state: 'wait' },
  { id: 'ai', label: 'Snowflake SQL written', state: 'wait' },
  { id: 'check', label: 'Equivalence check ran', state: 'wait' },
];
function Live({ rows }: { rows: Routine[] }) {
  const toast = useToast();
  const [routine, setRoutine] = useState('R09');
  const [strategy, setStrategy] = useState<LiveStrategy>('LITERAL');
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
        <div className="mt-3 grid grid-cols-2 gap-2">{LIVE_STRATEGIES.map((s) => (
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
        </div> : <p className="mt-3 text-sm stage-dim">R09 counts VIP customers; SQL Server ignores case and trailing spaces when it compares codes. AIM warned on this one (SSC-FDM-TS0191). Try the literal prompt, then the behavior-aware one.</p>}
      </div>
    </div>
  );
}
