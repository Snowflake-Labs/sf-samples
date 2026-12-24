'use client';
import { useCallback, useEffect, useMemo, useState } from 'react';
import { ATTEMPTS_SQL, GRADE_SQL, MAX_CHARS, RULES, SCOREBOARD_SQL, fmt, scoreOf, type Arm, type Attempt, type Score } from '@/lib/domain';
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

type Data = { scores: Score[]; attempts: Attempt[] };
const ACCENT = '#f97316';
const ARM_LABEL: Record<Arm, string> = { RAW_TABLE: 'Raw table only', SEMANTIC_VIEW: 'Semantic view' };
export const STEPS: Step[] = [
  { id: 'outcome', title: 'Same model, same questions. The rules made the difference.', body: '8 revenue questions at a fictional retailer. The same model wrote SQL twice: once seeing only the raw table, once seeing the semantic view that holds the business rules. Plain SQL graded both against an answer key.' },
  { id: 'questions', title: 'Every question: what each version answered', body: 'Switch what the model is given. Click a question to see both SQL statements side by side and the rule the raw table could not tell it.' },
  { id: 'live', title: 'Ask your own question', body: 'Type a revenue question. Both versions answer it live with one AI_COMPLETE call each; the guard lets only a single SELECT run. Nothing is written.' },
  { id: 'how', title: 'How it works', body: 'Business rules live once in a semantic view; the model reads their definitions and writes AGG(metric) SQL; a guard UDF checks it; a procedure grades it; a dynamic table keeps the score.' },
];
export const NODES: FlowNode[] = [
  { id: 'o', label: 'ORDERS', short: 'ORDERS', sub: 'table · 300 synthetic orders', kind: 'table', col: 0, row: 0 },
  { id: 'sv', label: 'REVENUE_RULES', short: 'RULES', sub: 'semantic view · 5 metrics, 4 dimensions', kind: 'logic', col: 1, row: 0 },
  { id: 'ai', label: 'AI_COMPLETE', short: 'AI_COMPLETE', sub: 'claude-haiku-4-5 · writes SQL', kind: 'ai', col: 2, row: 0 },
  { id: 'g', label: 'IS_SAFE_SELECT', short: 'GUARD', sub: 'SQL UDF · one SELECT only', kind: 'logic', col: 2, row: 1 },
  { id: 'at', label: 'ATTEMPTS', short: 'ATTEMPTS', sub: 'table · graded vs ANSWER_KEY', kind: 'table', col: 1, row: 1 },
  { id: 'sb', label: 'SCOREBOARD', short: 'SCORE', sub: 'dynamic table · pass rate per arm', kind: 'logic', col: 0, row: 1 },
  { id: 'app', label: 'This app', short: 'APP', sub: 'Next.js, local', kind: 'app', col: 3, row: 0 },
];
export const EDGES: FlowEdge[] = [['o', 'sv'], ['sv', 'ai'], ['ai', 'g'], ['g', 'at'], ['at', 'sb'], ['sb', 'app'], ['app', 'ai', 'both']];
const ACTIVE: Record<string, string[]> = { outcome: ['ai', 'at', 'sb'], questions: ['o', 'sv', 'ai', 'at'], live: ['sv', 'ai', 'g', 'app'], how: NODES.map((n) => n.id) };
const ARCH: Arch = {
  nodes: NODES, edges: EDGES, active: ACTIVE,
  overview: {
    input: <>300 synthetic orders with the usual traps (refunds, cancellations, test accounts, billing vs shipping region) and 8 revenue questions with an answer key.</>,
    snowflake: <><b>REVENUE_RULES</b>, a semantic view, holds the definitions; <b>AI_COMPLETE</b> writes SQL from either the raw column list or those definitions; <b>IS_SAFE_SELECT</b> lets one SELECT run; <b>RUN_EVAL</b> grades in plain SQL into <b>ATTEMPTS</b>.</>,
    output: <>A dynamic-table <b>SCOREBOARD</b>: correct answers per version, plus every generated statement for review.</>,
  },
  strip: [{ label: 'ORDERS', sub: '300 orders' }, { label: 'REVENUE_RULES', sub: 'semantic view' }, { label: 'AI_COMPLETE', sub: 'writes SQL', both: true }, { label: 'IS_SAFE_SELECT', sub: 'guard' }, { label: 'SCOREBOARD', sub: 'dynamic table' }],
};
export const SAMPLE_Q = 'How many orders did the EMEA region place?';
const TOUR: Tour = {
  questions: [{ click: '[data-testid="arm-RAW_TABLE"]', say: 'Raw table only: 4 of 8 numbers are wrong.', wait: 2600 },
    { click: '[data-testid="arm-SEMANTIC_VIEW"]', say: 'Semantic view: all 8 match the answer key.', wait: 2600 },
    { click: '[data-testid="q-4"]', say: 'Orders in NA: the raw version counted cancelled orders and shipping regions.', wait: 3600 }],
  live: [{ click: '[data-testid="run"]', say: 'Live: both versions answer the same new question.', waitFor: '[data-testid="live-result"]', wait: 3600 }],
};

export function HowItWorks({ active }: { active?: string[] }) { return <Flow nodes={NODES} edges={EDGES} active={active ?? NODES.map((n) => n.id)} />; }
export default function Demo() { return <Toaster><InspectorProvider><Stage /></InspectorProvider></Toaster>; }

function Stage() {
  const { i, step, go } = useStep(STEPS);
  const [data, setData] = useState<Data | null>(null);
  const [err, setErr] = useState('');
  const [arm, setArm] = useState<Arm>('SEMANTIC_VIEW');
  const [prevArm, setPrevArm] = useState<Arm | null>(null);
  const load = useCallback(() => fetch('/api/board').then((r) => r.json()).then((x) => (x.error ? setErr(x.error) : setData(x))).catch(() => setErr('Could not load the stored run.')), []);
  useEffect(() => { load(); }, [load]);
  const pick = useCallback((a: Arm) => { setPrevArm(arm); setArm(a); }, [arm]);
  const actions: Action[] = useMemo(() => [
    ...STEPS.map((s, k) => ({ id: s.id, label: `Go to: ${s.title}`, hint: String(k + 1), run: () => go(k) })),
    { id: 'arch', label: 'Open the architecture', hint: 'A', run: openArch },
    { id: 'tour', label: 'Play the tour (presenter mode)', run: startTour },
    { id: 'theme', label: 'Switch light / dark theme', run: toggleTheme },
    { id: 'raw', label: 'What-if: give the model only the raw table', run: () => { go(1); pick('RAW_TABLE'); } },
    { id: 'sv', label: 'What-if: give the model the semantic view', run: () => { go(1); pick('SEMANTIC_VIEW'); } },
  ], [go, pick]);

  if (err) return <ErrorState error={err} accent={ACCENT} />;
  if (!data) return <div className="stage grid min-h-screen place-items-center stage-dim" data-testid="loading" style={{ ['--accent-stage' as string]: ACCENT }}>Loading the stored run…</div>;
  const raw = scoreOf(data.attempts, 'RAW_TABLE'), sv = scoreOf(data.attempts, 'SEMANTIC_VIEW');
  const board = { title: 'SCOREBOARD', sql: `${SCOREBOARD_SQL}\n\n${GRADE_SQL}`, rows: data.scores as unknown as Record<string, unknown>[], receipt: `stored run · ${raw.total + sv.total} AI_COMPLETE calls · grading: 0 model calls`, note: 'A dynamic table over LATEST_ATTEMPTS. PASS = the number equals ANSWER_KEY.' };

  return (
    <>
      <CommandPalette actions={actions} />
      <StoryShell kicker="Rules, not screens" title="Give the AI your business rules, not just your tables" accent={ACCENT} steps={STEPS} i={i} go={go} arch={ARCH} tour={TOUR}
        hero={step.id === 'outcome' ? (
          <OutcomeHero eyebrow="The outcome" big={<><CountUp value={raw.wrong} /> of {raw.total} wrong</>}
            claim={<>when the model saw only the raw table. With the business rules in a semantic view, the same model got <Why what={board}>{sv.passed} of {sv.total}</Why> right, vs <Why what={board}>{raw.passed} of {raw.total}</Why>.</>}
            compare={[{ label: 'Raw table only, correct', value: raw.passed, display: `${raw.passed}/${raw.total}`, tone: 'dim' }, { label: 'Semantic view, correct', value: sv.passed, display: `${sv.passed}/${sv.total}`, tone: 'good' }]}
            foot="Click any underlined number for the SQL behind it." />) : undefined}>
        {step.id === 'outcome' && <Misses rows={data.attempts} />}
        {step.id === 'questions' && <Questions rows={data.attempts} arm={arm} prev={prevArm} pick={pick} />}
        {step.id === 'live' && <Live />}
        {step.id === 'how' && <div className="stage-panel p-6" data-testid="how"><HowItWorks /></div>}
      </StoryShell>
    </>
  );
}

function Misses({ rows }: { rows: Attempt[] }) {
  const wrong = rows.filter((r) => r.ARM === 'RAW_TABLE' && r.VERDICT !== 'PASS');
  return (
    <div className="stage-panel p-5" data-testid="misses">
      <div className="font-mono text-sm font-semibold">What the raw-table answers missed</div>
      {wrong.length === 0 ? <p className="mt-3 text-sm">The raw-table version got every question right in the stored run.</p> :
        <ul className="mt-3 grid gap-2 text-sm">{wrong.map((r) => <li key={r.QUESTION_ID}><b>{r.QUESTION}</b> <span className="stage-dim">answered {fmt(r.RESULT, r.QUESTION_ID)}, correct {fmt(r.EXPECTED, r.QUESTION_ID)} · rule: {RULES[r.QUESTION_ID]}</span></li>)}</ul>}
    </div>
  );
}

const vt = (v: string) => (v === 'PASS' ? 'stage-accent' : 'text-[var(--bad)]');
function Questions({ rows, arm, prev, pick }: { rows: Attempt[]; arm: Arm; prev: Arm | null; pick: (a: Arm) => void }) {
  const [open, setOpen] = useState(4);
  const qs = [...new Set(rows.map((r) => r.QUESTION_ID))];
  const get = (q: number, a: Arm) => rows.find((r) => r.QUESTION_ID === q && r.ARM === a);
  const now = scoreOf(rows, arm), was = prev ? scoreOf(rows, prev) : null;
  const bars: Bar[] = [{ label: 'answers matching the answer key', value: now.passed, prev: was?.passed, tone: 'good' }, { label: 'wrong or failed answers', value: now.wrong, prev: was?.wrong, tone: now.wrong ? 'bad' : 'good' }];
  const r = get(open, 'RAW_TABLE'), s = get(open, 'SEMANTIC_VIEW');
  return (
    <div className="grid gap-4 xl:grid-cols-[minmax(0,0.9fr)_minmax(0,1.1fr)]">
      <div className="grid gap-4">
        <div className="stage-panel p-5">
          <div className="grid grid-cols-2 gap-2">{(['RAW_TABLE', 'SEMANTIC_VIEW'] as const).map((a) => (
            <button key={a} data-testid={`arm-${a}`} onClick={() => pick(a)} className={`rounded-xl border px-4 py-2 text-sm ${arm === a ? 'border-[var(--accent-stage)] stage-accent' : 'border-[var(--stage-line)] stage-dim'}`}>{ARM_LABEL[a]}</button>))}</div>
          <div className="mt-4"><Bars rows={bars} /></div>
          <p className="mt-2 text-xs stage-dim">From the {rows.length} stored attempts; switching makes no model calls.</p>
        </div>
        <div className="stage-panel grid gap-1.5 p-4" data-testid="qlist">{qs.map((q) => { const x = get(q, arm); return (
          <button key={q} data-testid={`q-${q}`} onClick={() => setOpen(q)} className={`flex items-center justify-between rounded-lg border px-3 py-1.5 text-left text-sm ${open === q ? 'border-[var(--accent-stage)]' : 'border-[var(--stage-line)]'}`}>
            <span>{x?.QUESTION}</span><b className={vt(x?.VERDICT ?? '')}>{x?.VERDICT === 'PASS' ? 'right' : 'wrong'}</b></button>); })}</div>
      </div>
      {r && s && <div className="stage-panel p-5" data-testid="detail">
        <div className="font-semibold">{r.QUESTION}</div>
        <div className="mt-1 text-xs stage-dim">Answer key {fmt(r.EXPECTED, open)} · rule: {RULES[open]}</div>
        <div className="mt-3"><BeforeAfter beforeLabel="Raw table only" afterLabel="Semantic view" height={250}
          before={<div className="h-full overflow-hidden bg-[var(--stage-raise)] px-3 pb-3 pt-11 text-sm"><b className={vt(r.VERDICT)}>{fmt(r.RESULT, open)}</b><div className="mt-2 text-xs"><Sql sql={r.GENERATED_SQL} /></div></div>}
          after={<div className="h-full overflow-hidden bg-[var(--stage-raise)] px-3 pb-3 pt-11 text-right text-sm"><b className={vt(s.VERDICT)}>{fmt(s.RESULT, open)}</b><div className="mt-2 text-left text-xs"><Sql sql={s.GENERATED_SQL} /></div></div>} /></div>
        <div className="mt-3 text-xs stage-dim"><Why what={{ title: 'Stored attempts', sql: ATTEMPTS_SQL, receipt: `raw ${r.MS} ms · semantic ${s.MS} ms · 1 AI_COMPLETE each`, note: 'Each statement was written by claude-haiku-4-5 at temperature 0, passed IS_SAFE_SELECT, and ran in Snowflake.' }}>see the SQL</Why></div>
      </div>}
    </div>
  );
}

type ArmRes = { arm: Arm; sql: string; result: number | null; error: string | null; ms: number; call: string };
type LiveResult = { question: string; arms: ArmRes[]; aiCalls: number; ms: number };
const PHASES: Phase[] = [
  { id: 'sent', label: 'Question sent to both versions', state: 'wait' },
  { id: 'RAW_TABLE', label: 'Raw table only: SQL written and run', state: 'wait' },
  { id: 'SEMANTIC_VIEW', label: 'Semantic view: SQL written and run', state: 'wait' },
];
function Live() {
  const toast = useToast();
  const [q, setQ] = useState(SAMPLE_Q);
  const [phases, setPhases] = useState<Phase[]>(PHASES);
  const [res, setRes] = useState<LiveResult | null>(null);
  const [busy, setBusy] = useState(false);
  const run = async () => {
    setBusy(true); setRes(null); setPhases(PHASES.map((p) => ({ ...p, state: p.id === 'sent' ? 'run' : 'wait' })));
    try {
      await streamJson('/api/ask?stream=1', { question: q }, (e) => {
        const ev = e as { type: string; id?: string; ms?: number; detail?: string; result?: LiveResult; error?: string };
        if (ev.type === 'phase') setPhases((ps) => ps.map((p) => p.id === ev.id ? { ...p, state: 'done', ms: ev.ms, detail: ev.detail } : ev.id === 'sent' && p.id !== 'sent' ? { ...p, state: 'run' } : p));
        if (ev.type === 'done') { setRes(ev.result!); toast({ title: 'Both versions answered', detail: `${ev.result!.aiCalls} model calls · ${(ev.result!.ms / 1000).toFixed(1)} s · nothing written` }); }
        if (ev.type === 'error') { setPhases((ps) => ps.map((p) => p.state === 'run' ? { ...p, state: 'fail', detail: ev.error } : p)); toast({ title: ev.error!, tone: 'bad' }); }
      });
    } catch { toast({ title: 'The live question failed. Try again.', tone: 'bad' }); } finally { setBusy(false); }
  };
  return (
    <div className="grid gap-4 lg:grid-cols-[minmax(0,0.8fr)_minmax(0,1.2fr)]" data-testid="try">
      <div className="stage-panel p-5">
        <label className="text-xs stage-dim">Your question ({q.length}/{MAX_CHARS})</label>
        <textarea data-testid="q-input" value={q} maxLength={MAX_CHARS} onChange={(e) => setQ(e.target.value)} rows={3} className="mt-1 w-full rounded-xl border border-[var(--stage-line)] bg-transparent p-2 text-sm" />
        <button data-testid="run" disabled={busy || !q.trim()} onClick={run} className="stage-btn mt-3 w-56">{busy ? 'Asking…' : 'Ask both (2 model calls)'}</button>
        <div className="mt-5"><Trace phases={phases} /></div>
      </div>
      <div className="stage-panel p-5">
        <h3 className="text-sm font-semibold stage-dim">Side by side</h3>
        {res ? <div className="mt-3 grid gap-3 md:grid-cols-2" data-testid="live-result">{res.arms.map((a) => (
          <div key={a.arm} className={`rounded-xl border p-3 ${a.arm === 'SEMANTIC_VIEW' ? 'border-[var(--accent-stage)]' : 'border-[var(--stage-line)]'}`}>
            <div className="text-xs stage-dim">{ARM_LABEL[a.arm]} · {a.ms} ms</div>
            <div className="text-2xl font-bold" data-testid={`live-${a.arm}`}>{a.error ? 'no answer' : fmt(a.result)}</div>
            {a.error && <div className="text-xs text-[var(--bad)]">{a.error.slice(0, 120)}</div>}
            <div className="mt-2 text-xs"><Sql sql={a.sql} /></div>
            <div className="mt-2 text-xs stage-dim"><Why what={{ title: `${ARM_LABEL[a.arm]}: the live call`, sql: a.call, receipt: `1 AI_COMPLETE call · ${a.ms} ms`, note: 'The question is a bound parameter; ASK builds the prompt, IS_SAFE_SELECT checks the SQL, then it runs.' }}>see the call</Why></div>
          </div>))}</div>
          : <p className="mt-3 text-sm stage-dim">Keep the sample (a trap: cancelled orders and shipping regions) or write your own, then ask.</p>}
      </div>
    </div>
  );
}
