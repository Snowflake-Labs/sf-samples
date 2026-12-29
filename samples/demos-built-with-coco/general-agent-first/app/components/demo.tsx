'use client';
import { useCallback, useEffect, useMemo, useState } from 'react';
import { BESPOKE_SQL, BESPOKE_STEP, GENERAL_SQL, GRADE_SQL, MODEL, SCOREBOARD_SQL, VERTICALS, promoted, verdict, type Item, type Score, type Vertical } from '@/lib/domain';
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

type Board = { scoreboard: Score[]; items: Item[] };
type Ans = { answer: string; ms: number; modelCalls: number };
type LiveResult = { id: string; vertical: Vertical; general: Ans; bespoke: Ans; agree: boolean; aiCalls: number; ms: number; sql: string };

const ACCENT = '#f5a524';
const STEPS: Step[] = [
  { id: 'outcome', title: 'Start general', body: 'Four new jobs, six graded cases each. One general model call per case, against the purpose-built step for each job.' },
  { id: 'board', title: 'Where bespoke earns it', body: 'Open any job to see both answers next to the gold answer. Plain SQL grades every one.' },
  { id: 'whatif', title: 'Set the bar', body: 'Raise how many more cases a bespoke step must win before you build it, and watch the build list change.' },
  { id: 'live', title: 'Try your own case', body: 'Pick a job and type a case: it runs both ways live and logs two ATTEMPT rows.' },
  { id: 'how', title: 'How it works', body: 'One procedure runs both strategies. A view grades them in SQL, a dynamic table keeps the scoreboard, a UDF applies the promotion rule.' },
];
export const NODES: FlowNode[] = [
  { id: 'wi', label: 'WORK_ITEM', short: 'WORK_ITEM', sub: 'table · 24 cases + gold answers', kind: 'table', col: 0, row: 0 },
  { id: 'rs', label: 'RUN_STRATEGY', short: 'RUN', sub: 'procedure · one INSERT...SELECT per job', kind: 'logic', col: 1, row: 0 },
  { id: 'gc', label: 'AI_COMPLETE', short: 'GENERAL', sub: `general · ${MODEL}, same prompt for every job`, kind: 'ai', col: 2, row: 0 },
  { id: 'bs', label: 'AI_CLASSIFY · AI_EXTRACT · AI_FILTER', short: 'BESPOKE AI', sub: 'bespoke · one task-specific function per job', kind: 'ai', col: 2, row: 1 },
  { id: 'ot', label: 'ORDER_TOTAL', short: 'ORDER_TOTAL', sub: 'bespoke · SQL UDF, 0 model calls', kind: 'logic', col: 1, row: 1 },
  { id: 'at', label: 'ATTEMPT', short: 'ATTEMPT', sub: 'table · 48 stored answers', kind: 'table', col: 3, row: 0 },
  { id: 'ga', label: 'GRADED_ATTEMPT', short: 'GRADED', sub: 'view · NORMALIZE_ANSWER = gold', kind: 'logic', col: 3, row: 1 },
  { id: 'sb', label: 'VERTICAL_SCOREBOARD', short: 'SCOREBOARD', sub: 'dynamic table · 1 row per job', kind: 'table', col: 3, row: 2 },
  { id: 'pv', label: 'PROMOTION_VERDICT', short: 'VERDICT', sub: 'SQL UDF · bespoke must win by min_gain', kind: 'logic', col: 2, row: 2 },
  { id: 'app', label: 'This app', short: 'APP', sub: 'Next.js, local', kind: 'app', col: 1, row: 2 },
];
const EDGES: FlowEdge[] = [['wi', 'rs'], ['rs', 'gc', 'both'], ['rs', 'bs', 'both'], ['rs', 'ot'], ['gc', 'at'], ['bs', 'at'], ['ot', 'at'], ['at', 'ga'], ['ga', 'sb'], ['sb', 'pv'], ['pv', 'app']];
const ACTIVE: Record<string, string[]> = {
  outcome: ['sb', 'pv', 'app'], board: ['wi', 'at', 'ga', 'sb', 'app'], whatif: ['sb', 'pv', 'app'],
  live: ['gc', 'bs', 'ot', 'at', 'app'], how: NODES.map((n) => n.id),
};
const TOUR: Tour = {
  board: [{ click: '[data-testid="vert-TRIAGE"]', say: 'Triage: the general call routed all 6 tickets; the classifier missed 2.', waitFor: '[data-testid="vert-detail"]', wait: 2400 },
    { click: '[data-testid="vert-MATH"]', say: 'Order math: the general call got 0 of 6 to the cent. Plain SQL got 6 of 6.', waitFor: '[data-testid="vert-detail"]', wait: 2800 }],
  whatif: [{ set: '[data-testid="min-gain"]', value: '7', say: 'Demand a 7-case win and nothing gets built.', wait: 1800 },
    { set: '[data-testid="min-gain"]', value: '1', say: 'At one case, only order math earns a bespoke step.', wait: 1800 }],
  live: [{ click: '[data-testid="sample-MATH"]', say: 'Your own order, both ways, live.', wait: 400 },
    { click: '[data-testid="live-run"]', waitFor: '[data-testid="live-result"]', wait: 3000 },
    { click: '[data-testid="live-reset"]', say: 'Reset removes only the live rows.', wait: 700 }],
};
const SAMPLES: Record<Vertical, string> = {
  TRIAGE: 'I renewed yesterday but the app still says my plan expired and blocks the export.',
  EXTRACT: 'Invoice 9031. Subtotal 2,310.00. Credit note -310.00. Tax 160.00. Previous balance 75.00. Total payable now 2,235.00.',
  POLICY: 'Bought 18 days ago, opened it, and the zipper broke on the first use.',
  MATH: 'Lines: 14 x 8.79, 3 x 112.40, 9 x 0.65. Discount 17.5%. Sales tax 6.35%.',
};
const LABEL: Record<Vertical, string> = { TRIAGE: 'Ticket triage', EXTRACT: 'Invoice totals', POLICY: 'Refund policy', MATH: 'Order math' };

const ARCH: Arch = {
  nodes: NODES, edges: EDGES, active: ACTIVE,
  overview: {
    input: <>24 synthetic work items in 4 jobs (6 each): support tickets, invoices, refund requests and order lines, each with a gold answer.</>,
    snowflake: <><b>RUN_STRATEGY</b> answers every item twice: one generic <b>AI_COMPLETE</b> call, and the job&apos;s own step (<b>AI_CLASSIFY</b>, <b>AI_EXTRACT</b>, <b>AI_FILTER</b>, or the <b>ORDER_TOTAL</b> SQL UDF). <b>GRADED_ATTEMPT</b> grades in SQL; <b>VERTICAL_SCOREBOARD</b> (dynamic table) keeps the counts.</>,
    output: <>A per-job scoreboard and a <b>PROMOTION_VERDICT</b>: keep the general call, or build the bespoke step because the tests say so.</>,
  },
  strip: [
    { label: 'WORK_ITEM', sub: '24 cases' }, { label: 'AI_COMPLETE', sub: 'general', both: true }, { label: 'BESPOKE STEP', sub: 'per job' },
    { label: 'GRADED_ATTEMPT', sub: 'SQL grade' }, { label: 'VERDICT', sub: 'build or not' },
  ],
};

export function HowItWorks({ active }: { active?: string[] }) {
  return <Flow nodes={NODES} edges={EDGES} active={active ?? NODES.map((n) => n.id)} />;
}
export default function Demo() {
  return <Toaster><InspectorProvider><Stage /></InspectorProvider></Toaster>;
}

function Stage() {
  const { i, step, go } = useStep(STEPS);
  const [data, setData] = useState<Board | null>(null);
  const [err, setErr] = useState('');
  const [minGain, setMinGain] = useState(1);
  const load = useCallback(() => fetch('/api/board').then((r) => r.json()).then((x) => (x.error ? setErr(x.error) : setData(x))).catch(() => setErr('Could not load the stored run.')), []);
  useEffect(() => { load(); }, [load]);
  const actions: Action[] = useMemo(() => [
    ...STEPS.map((s, k) => ({ id: s.id, label: `Go to: ${s.title}`, hint: String(k + 1), run: () => go(k) })),
    { id: 'arch', label: 'Open the architecture', hint: 'A', run: openArch },
    { id: 'tour', label: 'Play the tour (presenter mode)', run: startTour },
    { id: 'theme', label: 'Switch light / dark theme', run: toggleTheme },
    { id: 'w1', label: 'What-if: require a 3-case win', run: () => { go(2); setMinGain(3); } },
    { id: 'w2', label: 'What-if: back to a 1-case win', run: () => { go(2); setMinGain(1); } },
  ], [go]);
  if (err) return <ErrorState error={err} accent={ACCENT} onRetry={() => { setErr(''); load(); }} />;
  if (!data) return <div className="stage grid min-h-screen place-items-center stage-dim" data-testid="loading" style={{ ['--accent-stage' as string]: ACCENT }}>Loading the stored run…</div>;
  const s = data.scoreboard;
  const built = promoted(s, 1);
  const gTotal = s.reduce((a, x) => a + x.GENERAL_CORRECT, 0), bTotal = s.reduce((a, x) => a + x.BESPOKE_CORRECT, 0), n = s.reduce((a, x) => a + x.GENERAL_ITEMS, 0);
  const board: Inspect = { title: 'VERTICAL_SCOREBOARD + PROMOTION_VERDICT', sql: `${SCOREBOARD_SQL};\n\n${GRADE_SQL}`, rows: s.map((x) => ({ ...x, VERDICT: verdict(x.GENERAL_CORRECT, x.BESPOKE_CORRECT, 1) })) as unknown as Record<string, unknown>[], receipt: `${s.length} rows · 0 model calls · graded from ${n * 2} ATTEMPT rows`, note: 'Every grade is NORMALIZE_ANSWER(answer) = gold_answer in plain SQL. min_gain = 1.' };
  return (
    <>
      <CommandPalette actions={actions} />
      <StoryShell kicker="General agent first" title="Build the bespoke step only where the tests say so" accent={ACCENT} steps={STEPS} i={i} go={go} arch={ARCH} tour={TOUR}
        hero={step.id === 'outcome' ? (
          <OutcomeHero eyebrow="The outcome" big={<><CountUp value={s.length - built.length} /> of {s.length} jobs need no bespoke step</>}
            claim={<>One general call per case was right on <Why what={board}>{gTotal} of {n}</Why>; the four purpose-built steps on <Why what={board}>{bTotal} of {n}</Why>. The tests promote exactly <Why what={board}>{built.length === 0 ? 'none' : built.map((v) => LABEL[v].toLowerCase()).join(', ')}</Why>, where plain SQL beat the model by {s.find((x) => x.VERTICAL === 'MATH')!.BESPOKE_CORRECT - s.find((x) => x.VERTICAL === 'MATH')!.GENERAL_CORRECT} cases.</>}
            compare={[{ label: 'Bespoke steps built up front', value: s.length, display: `${s.length} steps`, tone: 'bad' }, { label: 'Bespoke steps the tests prove', value: built.length, display: `${built.length} step${built.length === 1 ? '' : 's'}`, tone: 'good' }]}
            foot="Click any underlined number for the SQL behind it." />) : undefined}>
        {step.id === 'outcome' && <Outcome s={s} board={board} />}
        {step.id === 'board' && <BoardView data={data} />}
        {step.id === 'whatif' && <WhatIf s={s} minGain={minGain} setMinGain={setMinGain} />}
        {step.id === 'live' && <Live />}
        {step.id === 'how' && <div className="stage-panel p-6"><HowItWorks /></div>}
      </StoryShell>
    </>
  );
}

function Outcome({ s, board }: { s: Score[]; board: Inspect }) {
  return (
    <div className="grid gap-4 md:grid-cols-4">{s.map((x) => {
      const v = verdict(x.GENERAL_CORRECT, x.BESPOKE_CORRECT, 1);
      return (
        <div key={x.VERTICAL} className={`stage-panel p-5 ${v === 'PROMOTE_BESPOKE' ? 'stage-glow' : ''}`} data-testid={`card-${x.VERTICAL}`}>
          <div className="font-mono text-xs stage-dim">{x.VERTICAL}</div><div className="font-semibold">{LABEL[x.VERTICAL]}</div>
          <div className="mt-3 grid grid-cols-2 gap-2">
            <div><div className="text-3xl font-bold tabular-nums"><Why what={board}>{x.GENERAL_CORRECT}/{x.GENERAL_ITEMS}</Why></div><div className="text-xs stage-dim">general</div></div>
            <div><div className="text-3xl font-bold tabular-nums stage-accent"><Why what={board}>{x.BESPOKE_CORRECT}/{x.BESPOKE_ITEMS}</Why></div><div className="text-xs stage-dim">{BESPOKE_STEP[x.VERTICAL]}</div></div>
          </div>
          <div className={`mt-3 text-sm font-semibold ${v === 'PROMOTE_BESPOKE' ? 'stage-accent' : 'stage-dim'}`}>{v === 'PROMOTE_BESPOKE' ? 'build the bespoke step' : 'keep the general call'}</div>
        </div>);
    })}</div>
  );
}

function Mark({ ok }: { ok: boolean }) { return <span className={ok ? 'stage-accent font-bold' : 'text-[var(--bad)] font-bold'}>{ok ? 'right' : 'wrong'}</span>; }

function BoardView({ data }: { data: Board }) {
  const [v, setV] = useState<Vertical>('TRIAGE');
  const items = data.items.filter((x) => x.VERTICAL === v);
  const sc = data.scoreboard.find((x) => x.VERTICAL === v)!;
  const why: Inspect = { title: `${v}: how both answers were made`, sql: `${GENERAL_SQL}\n\n-- BESPOKE for ${v}\n${BESPOKE_SQL[v]}`, rows: items.map((x) => ({ ITEM_ID: x.ITEM_ID, GOLD: x.GOLD_ANSWER, GENERAL: x.G_NORM, BESPOKE: x.B_NORM })), receipt: `${items.length * 2} ATTEMPT rows · ${sc.GENERAL_MODEL_CALLS + sc.BESPOKE_MODEL_CALLS} model calls · batches ${sc.GENERAL_BATCH_MS} ms / ${sc.BESPOKE_BATCH_MS} ms`, note: 'batch ms = measured wall time of each INSERT...SELECT for this job in the stored run.' };
  return (
    <div className="grid gap-4 xl:grid-cols-[minmax(0,0.6fr)_minmax(0,1.4fr)]">
      <div className="stage-panel grid content-start gap-2 p-4">{VERTICALS.map((x) => {
        const s = data.scoreboard.find((y) => y.VERTICAL === x)!;
        return (
          <button key={x} data-testid={`vert-${x}`} onClick={() => setV(x)} className={`rounded-xl border p-3 text-left ${x === v ? 'border-[var(--accent-stage)]' : 'border-[var(--stage-line)]'}`}>
            <div className="flex justify-between font-mono text-xs"><span className={x === v ? 'stage-accent font-bold' : ''}>{x}</span><span className="stage-dim">{s.GENERAL_CORRECT} vs {s.BESPOKE_CORRECT}</span></div>
            <div className="text-sm">{LABEL[x]}</div>
          </button>);
      })}</div>
      <div className="stage-panel p-5" data-testid="vert-detail">
        <div className="flex items-baseline justify-between"><h3 className="font-semibold">{LABEL[v]} · general {sc.GENERAL_CORRECT}/6 · {BESPOKE_STEP[v]} {sc.BESPOKE_CORRECT}/6</h3><Why what={why}><span className="text-xs">the SQL</span></Why></div>
        <table className="mt-3 w-full text-sm"><thead><tr className="text-left text-xs stage-dim"><th>case</th><th>gold</th><th>general (AI_COMPLETE)</th><th>bespoke ({BESPOKE_STEP[v]})</th></tr></thead>
          <tbody>{items.map((x) => (
            <tr key={x.ITEM_ID} className="border-t border-[var(--stage-line)] align-top">
              <td className="py-2 pr-2"><div className="font-mono text-xs">{x.ITEM_ID}</div><div className="max-w-[26rem] text-xs stage-dim">{x.INPUT_TEXT}</div></td>
              <td className="py-2 font-mono">{x.GOLD_ANSWER}</td>
              <td className="py-2 font-mono">{x.G_NORM ?? '—'} <Mark ok={x.G_OK} /></td>
              <td className="py-2 font-mono">{x.B_NORM ?? '—'} <Mark ok={x.B_OK} /></td>
            </tr>))}</tbody></table>
      </div>
    </div>
  );
}

function WhatIf({ s, minGain, setMinGain }: { s: Score[]; minGain: number; setMinGain: (n: number) => void }) {
  const [prev, setPrev] = useState<number[] | null>(null);
  const gains = s.map((x) => x.BESPOKE_CORRECT - x.GENERAL_CORRECT);
  const now = gains;
  const rows: Bar[] = s.map((x, k) => ({ label: `${LABEL[x.VERTICAL]} · bespoke minus general`, value: Math.max(0, now[k]), prev: prev ? Math.max(0, prev[k]) : undefined, tone: verdict(x.GENERAL_CORRECT, x.BESPOKE_CORRECT, minGain) === 'PROMOTE_BESPOKE' ? 'good' : 'bad' }));
  const list = promoted(s, minGain);
  return (
    <div className="grid gap-4 lg:grid-cols-[minmax(0,0.9fr)_minmax(0,1.1fr)]" data-testid="whatif">
      <div className="stage-panel p-5">
        <h3 className="font-semibold">Promotion rule</h3>
        <p className="mt-1 text-sm stage-dim">Build a bespoke step only if it is right on at least this many more cases than the general call.</p>
        <label className="mt-4 block text-sm">min_gain = <b className="stage-accent text-2xl tabular-nums">{minGain}</b> of 6
          <input type="range" min={1} max={7} value={minGain} data-testid="min-gain" onChange={(e) => { setPrev(gains); setMinGain(Math.min(7, Math.max(1, +e.target.value))); }} className="mt-2 w-full accent-[var(--accent-stage)]" /></label>
        <div className="mt-5 text-sm" data-testid="build-list">Build list: {list.length === 0 ? <b>nothing. Every job stays on the general call.</b> : <b className="stage-accent">{list.map((v) => `${LABEL[v]} (${BESPOKE_STEP[v]})`).join(', ')}</b>}</div>
        <div className="mt-2 text-xs stage-dim"><Why what={{ title: 'PROMOTION_VERDICT', sql: `SELECT vertical, PROMOTION_VERDICT(general_correct, bespoke_correct, ${minGain}) AS verdict\nFROM VERTICAL_SCOREBOARD;\n-- IFF(bespoke_correct - general_correct >= GREATEST(min_gain, 1), 'PROMOTE_BESPOKE', 'KEEP_GENERAL')`, rows: s.map((x) => ({ VERTICAL: x.VERTICAL, VERDICT: verdict(x.GENERAL_CORRECT, x.BESPOKE_CORRECT, minGain) })), receipt: '0 model calls · 0 queries · the UDF rule, mirrored by verdict() in lib/domain.ts (unit-tested)' }}>the rule</Why></div>
      </div>
      <div className="stage-panel p-5"><h3 className="mb-4 font-semibold">How many more cases the bespoke step wins</h3><Bars rows={rows} />
        <p className="mt-4 text-sm stage-dim">Triage is shown as 0: the classifier lost 2 cases to the general call. Extraction and policy tied.</p></div>
    </div>
  );
}

const PHASES: Phase[] = [
  { id: 'general', label: 'General: one AI_COMPLETE call', state: 'wait' },
  { id: 'bespoke', label: 'Bespoke: the job\'s own step', state: 'wait' },
  { id: 'compare', label: 'Normalize, compare, log 2 ATTEMPT rows', state: 'wait' },
];

function Live() {
  const toast = useToast();
  const [v, setV] = useState<Vertical>('MATH');
  const [text, setText] = useState(SAMPLES.MATH);
  const [phases, setPhases] = useState<Phase[]>(PHASES);
  const [res, setRes] = useState<LiveResult | null>(null);
  const [busy, setBusy] = useState(false);
  const run = async () => {
    setBusy(true); setRes(null); setPhases(PHASES.map((p, k) => ({ ...p, state: k === 0 ? 'run' : 'wait' })));
    const order = PHASES.map((p) => p.id);
    try {
      await streamJson('/api/live?stream=1', { vertical: v, text }, (ev0) => {
        const ev = ev0 as { type: string; id?: string; ms?: number; detail?: string; result?: LiveResult; error?: string };
        if (ev.type === 'phase') setPhases((ps) => ps.map((p) => p.id === ev.id ? { ...p, state: ev.ms === undefined ? 'run' : 'done', ms: ev.ms, detail: ev.detail }
          : ev.ms !== undefined && order.indexOf(p.id) === order.indexOf(ev.id!) + 1 ? { ...p, state: 'run' } : p));
        if (ev.type === 'done') { setRes(ev.result!); toast({ title: ev.result!.agree ? 'Same answer both ways' : 'The two strategies disagree', detail: `2 ATTEMPT rows · ${ev.result!.aiCalls} model calls · ${(ev.result!.ms / 1000).toFixed(1)} s` }); }
        if (ev.type === 'error') { setPhases((ps) => ps.map((p) => p.state === 'run' ? { ...p, state: 'fail', detail: ev.error } : p)); toast({ title: ev.error!, tone: 'bad' }); }
      });
    } catch { toast({ title: 'The live run failed. Try again.', tone: 'bad' }); }
    finally { setBusy(false); }
  };
  const reset = async () => {
    const x = await (await fetch('/api/reset', { method: 'POST' })).json();
    setRes(null); setPhases(PHASES);
    toast(x.error ? { title: x.error, tone: 'bad' } : { title: 'Live attempts removed', detail: `${x.statements} DELETE in ${x.ms} ms · 0 model calls · stored run untouched` });
  };
  return (
    <div className="grid gap-4 lg:grid-cols-[minmax(0,1fr)_minmax(0,1.1fr)]" data-testid="try">
      <div className="stage-panel p-5">
        <div className="flex flex-wrap gap-2">{VERTICALS.map((x) => (
          <button key={x} data-testid={`sample-${x}`} onClick={() => { setV(x); setText(SAMPLES[x]); }} className={`rounded-full border px-3 py-1 text-xs ${v === x ? 'border-[var(--accent-stage)] stage-accent' : 'border-[var(--stage-line)] stage-dim'}`}>{LABEL[x]}</button>))}</div>
        <textarea data-testid="live-text" maxLength={4000} value={text} onChange={(e) => setText(e.target.value)}
          className="mt-3 h-24 w-full resize-none rounded-xl border border-[var(--stage-line)] bg-black/30 p-3 text-base outline-none focus:border-[var(--accent-stage)]" />
        <div className="mt-3 flex gap-3"><button data-testid="live-run" disabled={busy || text.trim().length < 8} onClick={run} className="stage-btn">{busy ? 'Running…' : 'Run both ways'}</button>
          <button data-testid="live-reset" disabled={busy} onClick={reset} className="text-xs underline stage-dim">reset live attempts</button></div>
        <div className="mt-4"><Trace phases={phases} /></div>
      </div>
      <div className="stage-panel p-5">
        <h3 className="text-sm font-semibold stage-dim">{LABEL[v]}: general vs {BESPOKE_STEP[v]}</h3>
        {res ? (
          <div className="stage-in mt-3" data-testid="live-result">
            <BeforeAfter beforeLabel="General · AI_COMPLETE" afterLabel={`Bespoke · ${BESPOKE_STEP[res.vertical]}`} height={170}
              before={<div className="h-full bg-black/30 px-4 pb-3 pt-11"><div className="font-mono text-3xl font-bold">{res.general.answer || '—'}</div><div className="mt-2 text-xs stage-dim">{res.general.ms} ms · 1 model call</div></div>}
              after={<div className="flex h-full flex-col items-end bg-[color-mix(in_oklab,var(--accent-stage)_10%,transparent)] px-4 pb-3 pt-11 text-right"><div className="font-mono text-3xl font-bold stage-accent">{res.bespoke.answer || '—'}</div><div className="mt-2 text-xs stage-dim">{res.bespoke.ms} ms · {res.bespoke.modelCalls} model calls</div></div>} />
            <p className="mt-3 text-base">{res.agree ? 'Both strategies give the same answer here.' : 'The strategies disagree on this case.'}{res.vertical === 'MATH' ? ' The SQL answer is exact to the cent by construction.' : ''}</p>
            <div className="mt-3 text-xs stage-dim"><Why what={{ title: 'What just ran', sql: res.sql, receipt: `${res.aiCalls} model calls · ${res.ms} ms · 2 ATTEMPT rows (run_id 'live')`, note: 'Your text is bound as a parameter, never pasted into SQL. The job comes from an allow-list. Reset deletes only run_id = live rows.' }}>see what just ran</Why></div>
          </div>) : <p className="mt-3 text-sm stage-dim">Run it to see both answers side by side.</p>}
      </div>
    </div>
  );
}
