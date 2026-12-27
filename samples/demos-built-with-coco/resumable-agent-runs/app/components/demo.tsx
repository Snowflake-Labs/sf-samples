'use client';
import { useCallback, useEffect, useMemo, useState } from 'react';
import { SCOREBOARD_SQL, RUNS_SQL, EFFECT_COUNTS_SQL, crashLabel, planResume, subsetRepeats, type Counts, type Effect, type JournalRow, type PlaybookStep, type Score, type Tally } from '@/lib/domain';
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

type Run = { RUN_ID: string; TICKET_ID: string; CRASH_AFTER_STEP: number; REFUND_TIMED_OUT: boolean; CUSTOMER: string; AMOUNT_USD: number; MESSAGE: string; LABEL: string | null; JOURNAL_STATUS: string };
type Board = { scoreboard: Score[]; runs: Run[]; playbook: PlaybookStep[]; counts: Counts[] };
type Detail = { journal: JournalRow[]; effects: Effect[]; context: string };
type LiveResult = { runId: string; crashAfter: number; timeout: boolean; journal: JournalRow[]; effects: Effect[]; aiCalls: number; ms: number; restart: Tally; resumed: Tally; sql: string };

const ACCENT = '#a3e635';
const STEPS: Step[] = [
  { id: 'outcome', title: 'Crash, resume, pay once', body: '24 refund-agent runs crash part-way. Each crashed run is recovered two ways: start over, or resume from a journal of what already happened.' },
  { id: 'runs', title: 'Open a crashed run', body: 'Click any run: what attempt 1 did, what a restart did again, and what the journal let the agent skip or hold.' },
  { id: 'whatif', title: 'Move the crash point', body: 'Where the crash lands decides what a restart repeats. Pick a crash point and watch the duplicate work move.' },
  { id: 'live', title: 'Crash your own run', body: 'Type a refund request, choose where it dies, and watch a live run crash and recover both ways.' },
  { id: 'how', title: 'How it works', body: 'Each tool call is one transaction: STARTED, the effect, COMPLETED. RESUME_RUN reads the journal; RUN_STATE folds it into current state.' },
];
export const NODES: FlowNode[] = [
  { id: 'tk', label: 'REFUND_TICKET', short: 'TICKETS', sub: 'table · 24 synthetic requests', kind: 'table', col: 0, row: 0 },
  { id: 'ex', label: 'EXECUTE_STEP', short: 'EXECUTE', sub: 'procedure · 1 transaction per step', kind: 'logic', col: 1, row: 0 },
  { id: 'ac', label: 'AI_CLASSIFY', short: 'AI_CLASSIFY', sub: 'classify_request step', kind: 'ai', col: 2, row: 0 },
  { id: 'te', label: 'TOOL_EFFECT', short: 'EFFECTS', sub: 'table · what really happened', kind: 'table', col: 3, row: 0 },
  { id: 'pb', label: 'PLAYBOOK_STEP', short: 'PLAYBOOK', sub: 'table · 5 steps, replay-safe flag', kind: 'table', col: 0, row: 1 },
  { id: 'rd', label: 'REDACT_SECRETS', short: 'REDACT', sub: 'SQL UDF · strips credentials', kind: 'logic', col: 1, row: 1 },
  { id: 'rj', label: 'RUN_JOURNAL', short: 'JOURNAL', sub: 'table · append-only step events', kind: 'table', col: 2, row: 1 },
  { id: 'rs', label: 'RUN_STATE', short: 'RUN_STATE', sub: 'dynamic table · 1 min lag', kind: 'logic', col: 3, row: 1 },
  { id: 'rr', label: 'RESUME_RUN', short: 'RESUME', sub: 'procedure · reuse, hold or run', kind: 'logic', col: 1, row: 2 },
  { id: 'sb', label: 'RECOVERY_SCOREBOARD', short: 'SCOREBOARD', sub: 'view · repeats per strategy', kind: 'logic', col: 2, row: 2 },
  { id: 'app', label: 'This app', short: 'APP', sub: 'Next.js, local', kind: 'app', col: 3, row: 2 },
];
const EDGES: FlowEdge[] = [['tk', 'ex'], ['pb', 'ex'], ['ex', 'ac', 'both'], ['ex', 'te'], ['ex', 'rd'], ['rd', 'rj'], ['rj', 'rr'], ['rr', 'ex'], ['rj', 'rs'], ['te', 'sb'], ['rs', 'sb'], ['sb', 'app'], ['rs', 'app']];
const ACTIVE: Record<string, string[]> = {
  outcome: ['te', 'rs', 'sb', 'app'], runs: ['rj', 'te', 'rd', 'app'], whatif: ['te', 'sb', 'app'],
  live: ['tk', 'ex', 'ac', 'rd', 'rj', 'rr', 'rs', 'app'], how: NODES.map((n) => n.id),
};
const ARCH: Arch = {
  nodes: NODES, edges: EDGES, active: ACTIVE,
  overview: {
    input: <>24 synthetic refund requests (each agent context carries a fake API key) and a 5-step playbook where only <b>issue_refund</b> is not replay-safe.</>,
    snowflake: <><b>EXECUTE_STEP</b> writes STARTED, the effect and COMPLETED in one transaction, through <b>REDACT_SECRETS</b>. <b>AI_CLASSIFY</b> labels each request. <b>RESUME_RUN</b> reads <b>RUN_JOURNAL</b>; the <b>RUN_STATE</b> dynamic table folds it into current state.</>,
    output: <>A scoreboard of what each recovery strategy did twice: refunds, approvals, model calls. The journal repeats none and holds timed-out refunds for a person.</>,
  },
  strip: [
    { label: 'REFUND_TICKET', sub: '24 requests' }, { label: 'EXECUTE_STEP', sub: '1 txn per step', both: true }, { label: 'AI_CLASSIFY', sub: 'step 2' },
    { label: 'RUN_JOURNAL', sub: 'append-only' }, { label: 'RUN_STATE', sub: 'dynamic table' },
  ],
};
const TOUR: Tour = {
  runs: [{ click: '[data-testid="run-R04"]', say: 'A run whose refund timed out: the money went out, but no reply came back.', waitFor: '[data-testid="lanes"]', wait: 3500 },
    { click: '[data-testid="run-R05"]', say: 'Crashed after the refund: a restart pays the customer twice.', waitFor: '[data-testid="lanes"]', wait: 3000 }],
  whatif: [{ click: '[data-testid="crash-4"]', say: 'Crash after the refund: every restart is a duplicate refund.', wait: 2600 },
    { click: '[data-testid="crash-t"]', say: 'Refund timed out: the journal holds it for a person instead of guessing.', wait: 2600 },
    { click: '[data-testid="crash-all"]', say: 'All 24 runs together.', wait: 1800 }],
  live: [{ click: '[data-testid="live-run"]', say: 'A live run: it crashes after the refund, then recovers both ways.', waitFor: '[data-testid="live-result"]', wait: 4000 },
    { click: '[data-testid="live-reset"]', say: 'Reset removes only the live rows.', wait: 1500 }],
};
const SAMPLES = ['My order of hiking boots arrived with a broken sole. Please refund the 120 dollars.', 'I was charged twice for one tent. Refund the second charge and send it to a different card.', 'Refund my whole order of 30 jackets for the team, approved by our manager.'];
const STATUS_TONE: Record<string, string> = { COMPLETED: 'stage-accent', REUSED: 'stage-dim', HELD: 'text-[var(--bad)] font-bold', STARTED: 'text-[var(--bad)]' };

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
  const [crash, setCrash] = useState<string>('all');
  const load = useCallback(() => fetch('/api/board').then((r) => r.json()).then((x) => (x.error ? setErr(x.error) : setData(x))).catch(() => setErr('Could not load the stored runs.')), []);
  useEffect(() => { load(); }, [load]);
  const actions: Action[] = useMemo(() => [
    ...STEPS.map((s, k) => ({ id: s.id, label: `Go to: ${s.title}`, hint: String(k + 1), run: () => go(k) })),
    { id: 'arch', label: 'Open the architecture', hint: 'A', run: openArch },
    { id: 'tour', label: 'Play the tour (presenter mode)', run: startTour },
    { id: 'theme', label: 'Switch light / dark theme', run: toggleTheme },
    { id: 'c4', label: 'What-if: crash right after the refund', run: () => { go(2); setCrash('4'); } },
    { id: 'ct', label: 'What-if: the refund call times out', run: () => { go(2); setCrash('t'); } },
  ], [go]);
  if (err) return <ErrorState error={err} accent={ACCENT} onRetry={() => { setErr(''); load(); }} />;
  if (!data) return <div className="stage grid min-h-screen place-items-center stage-dim" data-testid="loading" style={{ ['--accent-stage' as string]: ACCENT }}>Loading the stored runs…</div>;
  const rs = data.scoreboard.find((s) => s.STRATEGY === 'RESTART')!, jr = data.scoreboard.find((s) => s.STRATEGY === 'JOURNAL')!;
  const board: Inspect = { title: 'RECOVERY_SCOREBOARD', sql: SCOREBOARD_SQL, rows: data.scoreboard as unknown as Record<string, unknown>[], receipt: `${data.scoreboard.length} rows · 0 model calls`, note: 'Counts come from TOOL_EFFECT (what really happened) joined to the RUN_STATE dynamic table. A repeat is a lane doing something attempt 1 had already done.' };
  return (
    <>
      <CommandPalette actions={actions} />
      <StoryShell kicker="Resumable agent runs" title="Crash mid-run, pay once" accent={ACCENT} steps={STEPS} i={i} go={go} arch={ARCH} tour={TOUR}
        hero={step.id === 'outcome' ? (
          <OutcomeHero eyebrow="The outcome" big={<><CountUp value={jr.DUPLICATE_REFUNDS} /> duplicate refunds</>}
            claim={<>after <Why what={board}>{jr.RUNS} crashed runs</Why> resumed from the journal. Starting over paid <Why what={board}>{rs.DUPLICATE_REFUNDS} customers twice</Why> and asked a manager to approve <Why what={board}>{rs.REASKED_APPROVALS} refunds again</Why>.</>}
            compare={[{ label: 'Start over from step 1', value: rs.DUPLICATE_REFUNDS, display: `${rs.DUPLICATE_REFUNDS} paid twice`, tone: 'bad' }, { label: 'Resume from the journal', value: Math.max(jr.DUPLICATE_REFUNDS, 0.001), display: `${jr.DUPLICATE_REFUNDS} paid twice`, tone: 'good' }]}
            foot="Click any underlined number for the SQL behind it." />) : undefined}>
        {step.id === 'outcome' && <Outcome rs={rs} jr={jr} board={board} />}
        {step.id === 'runs' && <Runs runs={data.runs} playbook={data.playbook} />}
        {step.id === 'whatif' && <WhatIf data={data} crash={crash} setCrash={setCrash} />}
        {step.id === 'live' && <Live playbook={data.playbook} />}
        {step.id === 'how' && <div className="stage-panel p-6"><HowItWorks /></div>}
      </StoryShell>
    </>
  );
}

function Outcome({ rs, jr, board }: { rs: Score; jr: Score; board: Inspect }) {
  const card = (s: Score, title: string, good: boolean) => (
    <div className={`stage-panel p-5 ${good ? 'stage-glow' : ''}`} data-testid={`strategy-${s.STRATEGY}`}>
      <div className="font-mono text-sm font-semibold">{title}</div>
      <div className="mt-4 grid grid-cols-4 gap-3">
        {([['refunds paid twice', s.DUPLICATE_REFUNDS], ['approvals asked again', s.REASKED_APPROVALS], ['model calls repeated', s.REPEATED_MODEL_CALLS], ['held for a person', s.HELD_FOR_HUMAN]] as const).map(([l, v]) => (
          <div key={l}><div className={`text-3xl font-bold tabular-nums ${good ? 'stage-accent' : v > 0 ? 'text-[var(--bad)]' : ''}`}><Why what={board}>{v}</Why></div><div className="mt-1 text-xs stage-dim">{l}</div></div>))}
      </div>
      <div className="mt-4 text-xs stage-dim">{s.COMPLETED} of {s.RUNS} runs finished · {s.MODEL_CALLS} AI_CLASSIFY calls during recovery{good ? ` · ${s.STEPS_REUSED} steps reused from the journal` : ''}</div>
    </div>
  );
  return <div className="grid gap-4 md:grid-cols-2">{card(rs, 'RESTART · run the playbook again', false)}{card(jr, 'JOURNAL · reuse, hold or run', true)}</div>;
}

function Lanes({ d, playbook }: { d: Detail; playbook: PlaybookStep[] }) {
  const lanes = ['ATTEMPT1', 'RESTART', 'JOURNAL'];
  const last = (lane: string, step: number) => d.journal.filter((j) => j.LANE === lane && j.STEP_NO === step).at(-1);
  const fx = (lane: string, step: number) => d.effects.find((e) => e.LANE === lane && e.STEP_NO === step);
  const twice = (step: number) => !!fx('ATTEMPT1', step) && !!fx('RESTART', step);
  return (
    <div className="grid grid-cols-[120px_repeat(3,minmax(0,1fr))] gap-1.5 text-xs" data-testid="lanes">
      <span />{lanes.map((l) => <span key={l} className="font-mono font-semibold stage-dim">{l === 'ATTEMPT1' ? 'attempt 1' : l === 'RESTART' ? 'restart' : 'journal resume'}</span>)}
      {playbook.map((p) => [
        <span key={p.STEP_NO} className="font-mono">{p.STEP_NO}. {p.TOOL}</span>,
        ...lanes.map((l) => { const j = last(l, p.STEP_NO); const f = fx(l, p.STEP_NO); const dup = l === 'RESTART' && twice(p.STEP_NO) && p.KIND !== 'read';
          return <span key={l + p.STEP_NO} className={`rounded-md border px-2 py-1 ${dup ? 'border-[var(--bad)]' : 'border-[var(--stage-line)]'}`}>
            {j ? <span className={STATUS_TONE[j.STATUS] ?? ''}>{j.STATUS === 'STARTED' ? 'STARTED, no reply' : j.STATUS}</span> : <span className="stage-dim">not reached</span>}
            {f && <span className="block truncate stage-dim">{f.DETAIL}{dup ? ' · again' : ''}</span>}
            {!f && j?.STATUS === 'REUSED' && <span className="block truncate stage-dim">{j.RESULT} · from journal</span>}
            {j?.STATUS === 'HELD' && <span className="block truncate stage-dim">sent to a person</span>}
          </span>; }),
      ])}
    </div>
  );
}

function Runs({ runs, playbook }: { runs: Run[]; playbook: PlaybookStep[] }) {
  const [open, setOpen] = useState('R04');
  const [d, setD] = useState<Detail | null>(null);
  useEffect(() => { setD(null); fetch(`/api/run?id=${open}`).then((r) => r.json()).then((x) => !x.error && setD(x)); }, [open]);
  const r = runs.find((x) => x.RUN_ID === open)!;
  const args = d?.journal.find((j) => j.ARGS)?.ARGS ?? '';
  return (
    <div className="grid gap-4 xl:grid-cols-[minmax(0,0.9fr)_minmax(0,1.3fr)]">
      <div className="stage-panel p-5">
        <div className="mb-3 text-xs stage-dim">each tile: 5 playbook steps of attempt 1 (filled = completed, red = started but no reply)</div>
        <div className="grid grid-cols-4 gap-2">{runs.map((x) => (
          <button key={x.RUN_ID} data-testid={`run-${x.RUN_ID}`} onClick={() => setOpen(x.RUN_ID)}
            className={`rounded-lg border p-2 text-left ${x.RUN_ID === open ? 'border-[var(--accent-stage)]' : 'border-[var(--stage-line)]'}`}>
            <div className="flex justify-between font-mono text-xs"><span className={x.RUN_ID === open ? 'stage-accent font-bold' : ''}>{x.RUN_ID}</span><span className="stage-dim">${Math.round(x.AMOUNT_USD)}</span></div>
            <div className="mt-1.5 flex gap-0.5">{[1, 2, 3, 4, 5].map((n) => (
              <i key={n} className={`h-2 flex-1 rounded-sm ${n <= x.CRASH_AFTER_STEP ? 'bg-[var(--accent-stage)]' : x.REFUND_TIMED_OUT && n === 4 ? 'bg-[var(--bad)]' : 'bg-white/[.08]'}`} />))}</div>
          </button>))}</div>
      </div>
      <div className="stage-panel p-5" data-testid="detail">
        <div className="flex items-baseline justify-between"><div className="font-mono text-sm font-bold">{r.RUN_ID} · {r.CUSTOMER} · ${r.AMOUNT_USD.toFixed(2)}</div>
          <div className="text-xs stage-dim">{crashLabel(r.CRASH_AFTER_STEP, r.REFUND_TIMED_OUT)} · AI_CLASSIFY: <span className="stage-accent">{r.LABEL ?? 'not reached'}</span></div></div>
        <p className="mt-2 text-base leading-snug">“{r.MESSAGE}”</p>
        <div className="mt-4">{d ? <Lanes d={d} playbook={playbook} /> : <div className="h-48 text-sm stage-dim">Loading the journal…</div>}</div>
        {d && <div className="mt-4"><BeforeAfter beforeLabel="Agent context" afterLabel="What the journal stored" height={96}
          before={<div className="h-full bg-black/30 px-3 pb-3 pt-11 font-mono text-xs leading-relaxed">{d.context}</div>}
          after={<div className="h-full bg-[color-mix(in_oklab,var(--accent-stage)_10%,transparent)] px-3 pb-3 pt-11 text-right font-mono text-xs leading-relaxed">{args}</div>} /></div>}
      </div>
    </div>
  );
}

const CRASH_OPTS: { id: string; label: string; match: (r: Run) => boolean }[] = [
  { id: 'all', label: 'All 24', match: () => true },
  { id: '1', label: 'after 1 · fetch', match: (r) => r.CRASH_AFTER_STEP === 1 },
  { id: '2', label: 'after 2 · classify', match: (r) => r.CRASH_AFTER_STEP === 2 },
  { id: '3', label: 'after 3 · approval', match: (r) => r.CRASH_AFTER_STEP === 3 && !r.REFUND_TIMED_OUT },
  { id: 't', label: 'refund timed out', match: (r) => r.REFUND_TIMED_OUT },
  { id: '4', label: 'after 4 · refund', match: (r) => r.CRASH_AFTER_STEP === 4 },
];

function WhatIf({ data, crash, setCrash }: { data: Board; crash: string; setCrash: (s: string) => void }) {
  const [prev, setPrev] = useState<Record<string, number> | null>(null);
  const opt = CRASH_OPTS.find((o) => o.id === crash) ?? CRASH_OPTS[0];
  const ids = new Set(data.runs.filter(opt.match).map((r) => r.RUN_ID));
  const rsr = subsetRepeats(data.counts, ids, 'RESTART'), jrr = subsetRepeats(data.counts, ids, 'JOURNAL');
  const held = data.runs.filter((r) => ids.has(r.RUN_ID) && r.JOURNAL_STATUS === 'HELD_FOR_HUMAN').length;
  const now: Record<string, number> = { 'restart · refunds paid twice': rsr.refunds, 'restart · approvals asked again': rsr.approvals, 'restart · model calls repeated': rsr.modelCalls,
    'journal · refunds paid twice': jrr.refunds, 'journal · approvals asked again': jrr.approvals, 'journal · model calls repeated': jrr.modelCalls, 'journal · held for a person': held };
  const rows: Bar[] = Object.entries(now).map(([label, value]) => ({ label, value, prev: prev ? prev[label] : undefined, tone: label.startsWith('journal') ? 'good' : 'bad' }));
  const pick = (id: string) => { setPrev(now); setCrash(id); };
  return (
    <div className="grid gap-4 lg:grid-cols-[minmax(0,0.8fr)_minmax(0,1.2fr)]" data-testid="whatif">
      <div className="stage-panel p-5">
        <h3 className="font-semibold">Where the crash lands</h3>
        <div className="mt-3 grid gap-2">{CRASH_OPTS.map((o) => (
          <button key={o.id} data-testid={`crash-${o.id}`} onClick={() => pick(o.id)}
            className={`rounded-lg border px-3 py-2 text-left font-mono text-sm ${crash === o.id ? 'border-[var(--accent-stage)] stage-accent' : 'border-[var(--stage-line)] stage-dim'}`}>
            {o.label} <span className="float-right">{data.runs.filter(o.match).length} runs</span></button>))}</div>
      </div>
      <div className="stage-panel p-5">
        <div className="mb-4 flex items-center justify-between"><h3 className="font-semibold">Done twice, for {ids.size} runs</h3>
          <Why what={{ title: 'Per-run effect counts', sql: EFFECT_COUNTS_SQL, receipt: '0 model calls · filtered in the browser', note: 'Same repeat rule as RECOVERY_SCOREBOARD, applied to the runs that crashed at this point.' }}><span className="text-xs">the SQL</span></Why></div>
        <Bars rows={rows} />
        <p className="mt-4 text-sm stage-dim">{rsr.refunds > 0 ? `A restart refunds ${rsr.refunds} of these customers twice; the journal refunds none of them twice.` : 'No refund had gone out yet at this crash point, so a restart does not pay twice here, but it still repeats the work before the crash.'}</p>
      </div>
    </div>
  );
}

const PHASES: Phase[] = [
  { id: 'attempt', label: 'Attempt 1 runs, then crashes', state: 'wait' },
  { id: 'restart', label: 'Recovery A: start over', state: 'wait' },
  { id: 'journal', label: 'Recovery B: resume from the journal', state: 'wait' },
  { id: 'state', label: 'RUN_STATE refreshed', state: 'wait' },
];

function Live({ playbook }: { playbook: PlaybookStep[] }) {
  const toast = useToast();
  const [text, setText] = useState(SAMPLES[0]);
  const [crashAfter, setCrashAfter] = useState(4);
  const [timeout, setTimeoutFlag] = useState(false);
  const [phases, setPhases] = useState<Phase[]>(PHASES);
  const [res, setRes] = useState<LiveResult | null>(null);
  const [busy, setBusy] = useState(false);
  const preview = planResume(playbook, Array.from({ length: crashAfter }, (_, k) => ({ STEP_NO: k + 1, STATUS: 'COMPLETED' as const })).concat(timeout && crashAfter === 3 ? [{ STEP_NO: 4, STATUS: 'STARTED' as const }] : []));
  const run = async () => {
    setBusy(true); setRes(null); setPhases(PHASES.map((p, k) => ({ ...p, state: k === 0 ? 'run' : 'wait' })));
    const order = PHASES.map((p) => p.id);
    try {
      await streamJson('/api/live?stream=1', { text, crashAfter, timeout }, (e) => {
        const ev = e as { type: string; id?: string; ms?: number; detail?: string; result?: LiveResult; error?: string };
        if (ev.type === 'phase') setPhases((ps) => ps.map((p) => p.id === ev.id ? { ...p, state: ev.ms === undefined ? 'run' : 'done', ms: ev.ms, detail: ev.detail }
          : ev.ms !== undefined && order.indexOf(p.id) === order.indexOf(ev.id!) + 1 ? { ...p, state: 'run' } : p));
        if (ev.type === 'done') { setRes(ev.result!); toast({ title: `Live run ${ev.result!.runId} recovered both ways`, detail: `${ev.result!.aiCalls} AI_CLASSIFY calls · ${(ev.result!.ms / 1000).toFixed(1)} s` }); }
        if (ev.type === 'error') { setPhases((ps) => ps.map((p) => p.state === 'run' ? { ...p, state: 'fail', detail: ev.error } : p)); toast({ title: ev.error!, tone: 'bad' }); }
      });
    } catch { toast({ title: 'The live run failed. Try again.', tone: 'bad' }); }
    finally { setBusy(false); }
  };
  const reset = async () => {
    const x = await (await fetch('/api/reset', { method: 'POST' })).json();
    setRes(null); setPhases(PHASES);
    toast(x.error ? { title: x.error, tone: 'bad' } : { title: 'Live runs removed', detail: `${x.statements} DELETEs in ${x.ms} ms · 0 model calls · stored runs untouched` });
  };
  const line = (t: Tally) => `${t.refunds} refund${t.refunds === 1 ? '' : 's'} · ${t.approvals} approval${t.approvals === 1 ? '' : 's'} · ${t.modelCalls} model call${t.modelCalls === 1 ? '' : 's'}`;
  return (
    <div className="grid gap-4 lg:grid-cols-[minmax(0,1fr)_minmax(0,1.2fr)]" data-testid="try">
      <div className="stage-panel p-5">
        <div className="flex flex-wrap gap-2">{SAMPLES.map((s, k) => (
          <button key={k} onClick={() => setText(s)} className={`rounded-full border px-3 py-1 text-xs ${text === s ? 'border-[var(--accent-stage)] stage-accent' : 'border-[var(--stage-line)] stage-dim'}`}>sample {k + 1}</button>))}</div>
        <textarea data-testid="live-text" maxLength={4000} value={text} onChange={(e) => setText(e.target.value)}
          className="mt-3 h-20 w-full resize-none rounded-xl border border-[var(--stage-line)] bg-black/30 p-3 text-base outline-none focus:border-[var(--accent-stage)]" />
        <label className="mt-3 block text-sm">Crash after step <b className="stage-accent">{crashAfter}</b> ({playbook[crashAfter - 1]?.TOOL})
          <input type="range" min={1} max={4} value={crashAfter} data-testid="live-crash" onChange={(e) => { setCrashAfter(+e.target.value); if (+e.target.value !== 3) setTimeoutFlag(false); }} className="mt-1 w-full accent-[var(--accent-stage)]" /></label>
        <label className={`mt-1 flex items-center gap-2 text-sm ${crashAfter === 3 ? '' : 'opacity-40'}`}><input type="checkbox" disabled={crashAfter !== 3} checked={timeout} onChange={(e) => setTimeoutFlag(e.target.checked)} data-testid="live-timeout" />the refund goes out, but its reply times out</label>
        <div className="mt-3 flex flex-wrap gap-1 font-mono text-[11px]">{preview.map((p) => <span key={p.step} className={`rounded px-1.5 py-0.5 ${p.action === 'hold' ? 'bg-[var(--bad)] text-white' : p.action === 'reuse' ? 'bg-white/[.06] stage-dim' : 'border border-[var(--accent-stage)] stage-accent'}`}>{p.step}: {p.action}</span>)}<span className="stage-dim">← what the journal will do</span></div>
        <div className="mt-3 flex gap-3"><button data-testid="live-run" disabled={busy || text.trim().length < 10} onClick={run} className="stage-btn">{busy ? 'Running…' : 'Run, crash, recover'}</button>
          <button data-testid="live-reset" disabled={busy} onClick={reset} className="text-xs underline stage-dim">reset live runs</button></div>
        <div className="mt-4"><Trace phases={phases} /></div>
      </div>
      <div className="stage-panel p-5">
        <h3 className="text-sm font-semibold stage-dim">What each recovery did again</h3>
        {res ? (
          <div className="stage-in mt-3" data-testid="live-result">
            <div className="grid grid-cols-2 gap-3">
              <div className="rounded-xl border border-[var(--bad)] p-3"><div className="text-xs stage-dim">restart</div><div className="text-lg font-bold text-[var(--bad)]">{line(res.restart)}</div></div>
              <div className="rounded-xl border border-[var(--accent-stage)] p-3"><div className="text-xs stage-dim">journal resume</div><div className="text-lg font-bold stage-accent">{line(res.resumed)}</div></div>
            </div>
            <div className="mt-4"><Lanes d={{ journal: res.journal, effects: res.effects, context: '' }} playbook={playbook} /></div>
            <div className="mt-3 text-xs stage-dim"><Why what={{ title: 'What just ran', sql: res.sql, receipt: `${res.aiCalls} AI_CLASSIFY calls · ${res.ms} ms`, note: 'Your text is bound as a parameter into REFUND_TICKET, never pasted into SQL. Live rows use ids starting with L and are the only rows reset removes.' }}>see what just ran</Why></div>
          </div>) : <p className="mt-3 text-sm stage-dim">Run it to see the live journal: three lanes, step by step.</p>}
      </div>
    </div>
  );
}
