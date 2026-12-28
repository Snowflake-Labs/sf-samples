'use client';
import { useCallback, useEffect, useMemo, useState } from 'react';
import { CATEGORIES, PERMIT_CORE_SQL, SCOREBOARD_SQL, exposure, pct, splitKeys, type Column, type Permit, type Purpose, type Score, type Task } from '@/lib/domain';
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

type Board = { scoreboard: Score[]; tasks: Task[]; columns: Column[]; permits: Permit[]; purposes: Purpose[] };
type Out = { decision: string; purpose: string; fields_read: number; personal_fields_read: number; result: Record<string, unknown> | null };
type LiveResult = { taskId: string; customerId: string; purpose: string; roleGrant: Out; permit: Out; reply: string; aiCalls: number; ms: number; sql: string };

const ACCENT = '#e879f9';
const STEPS: Step[] = [
  { id: 'outcome', title: 'Same agent, less data', body: 'One support agent handles 24 customer tasks twice: once with a broad role grant, once with a permit scoped to each task\'s purpose.' },
  { id: 'tasks', title: 'Open a task', body: 'Click any task: AI_CLASSIFY names its purpose, and the permit decides which customer fields it may read.' },
  { id: 'whatif', title: 'Change a permit', body: 'Grant or remove a data category for a purpose, or drop the opt-in rule, and watch what the 24 tasks would read.' },
  { id: 'live', title: 'Give the agent a task', body: 'Type a request: it is classified live, read both ways, logged, and answered from the permitted fields only.' },
  { id: 'how', title: 'How it works', body: 'Tags say what each column is. Permits grant categories to purposes. RUN_TASK is the only read path, and every call writes a log row.' },
];
export const NODES: FlowNode[] = [
  { id: 'at', label: 'AGENT_TASK', short: 'TASKS', sub: 'table · 24 synthetic requests', kind: 'table', col: 0, row: 0 },
  { id: 'ac', label: 'AI_CLASSIFY', short: 'AI_CLASSIFY', sub: 'labels the purpose', kind: 'ai', col: 1, row: 0 },
  { id: 'pp', label: 'PURPOSE_PERMIT', short: 'PERMITS', sub: 'table · purpose -> categories', kind: 'table', col: 2, row: 0 },
  { id: 'cu', label: 'CUSTOMER', short: 'CUSTOMER', sub: 'table · 30 rows, 12 columns', kind: 'table', col: 0, row: 1 },
  { id: 'tg', label: 'DATA_CATEGORY', short: 'TAGS', sub: 'object tag on every column', kind: 'logic', col: 1, row: 1 },
  { id: 'cc', label: 'COLUMN_CATEGORY', short: 'COL_CATEGORY', sub: 'view · TAG_REFERENCES_ALL_COLUMNS', kind: 'logic', col: 2, row: 1 },
  { id: 'rt', label: 'RUN_TASK', short: 'RUN_TASK', sub: 'procedure · OBJECT_PICK the permitted keys', kind: 'logic', col: 3, row: 1 },
  { id: 'el', label: 'EXECUTION_LOG', short: 'LOG', sub: 'table · 1 row per read', kind: 'table', col: 3, row: 0 },
  { id: 'sb', label: 'PERMIT_SCOREBOARD', short: 'SCOREBOARD', sub: 'view · fields read per mode', kind: 'logic', col: 3, row: 2 },
  { id: 'cp', label: 'AI_COMPLETE', short: 'AI_COMPLETE', sub: 'reply from permitted fields', kind: 'ai', col: 2, row: 2 },
  { id: 'app', label: 'This app', short: 'APP', sub: 'Next.js, local', kind: 'app', col: 1, row: 2 },
];
const EDGES: FlowEdge[] = [['at', 'ac', 'both'], ['ac', 'pp'], ['cu', 'tg'], ['tg', 'cc'], ['pp', 'rt'], ['cc', 'rt'], ['rt', 'el'], ['el', 'sb'], ['rt', 'cp'], ['cp', 'app'], ['sb', 'app']];
const ACTIVE: Record<string, string[]> = {
  outcome: ['rt', 'el', 'sb', 'app'], tasks: ['at', 'ac', 'rt', 'el', 'app'], whatif: ['pp', 'cc', 'tg', 'app'],
  live: ['at', 'ac', 'pp', 'cc', 'rt', 'el', 'cp', 'app'], how: NODES.map((n) => n.id),
};
const TOUR: Tour = {
  tasks: [{ click: '[data-testid="task-T11"]', say: 'A refund: the permit gives it order and payment fields, not the address or birth date.', waitFor: '[data-testid="task-detail"]', wait: 3000 },
    { click: '[data-testid="task-T21"]', say: 'A bulk export of every email: no permit covers it, so nothing is read.', waitFor: '[data-testid="task-detail"]', wait: 2600 }],
  whatif: [{ click: '[data-testid="perm-REFUND_REVIEW-IDENTITY"]', say: 'Give refunds the birth date too: six more personal fields read.', wait: 2200 },
    { click: '[data-testid="optin-rule"]', say: 'Drop the opt-in rule: offers go to customers who said no.', wait: 2200 },
    { click: '[data-testid="whatif-reset"]', say: 'Back to the stored permits.', wait: 600 }],
  live: [{ click: '[data-testid="live-run"]', say: 'A live task: classified, read both ways, logged, answered.', waitFor: '[data-testid="live-result"]', wait: 3800 },
    { click: '[data-testid="live-reset"]', say: 'Reset removes only the live rows.', wait: 600 }],
};
const SAMPLES = ['Hi, my last order still says processing. When will it ship?', 'Please refund my order, the stove arrived dented.', 'Send me every customer phone number in Colorado for a cold-call list.'];
const DECISION_TONE: Record<string, string> = { ALLOWED: 'stage-accent', DENIED_PURPOSE: 'text-[var(--bad)] font-bold', DENIED_ROW: 'text-[var(--bad)] font-bold' };
const words = (d: string) => (d === 'DENIED_PURPOSE' ? 'denied · no permit' : d === 'DENIED_ROW' ? 'denied · not opted in' : 'allowed');

const ARCH: Arch = {
  nodes: NODES, edges: EDGES, active: ACTIVE,
  overview: {
    input: <>24 synthetic support tasks about 30 customers. Each customer row has 12 columns, 6 of them personal (contact, identity, payment).</>,
    snowflake: <><b>AI_CLASSIFY</b> labels each task with one of 5 purposes. <b>DATA_CATEGORY</b> tags say what each column is; <b>PURPOSE_PERMIT</b> grants categories to purposes. <b>RUN_TASK</b> reads the record with OBJECT_PICK and writes one <b>EXECUTION_LOG</b> row per call.</>,
    output: <>A scoreboard of fields read per mode, a log row for every read and denial, and a reply drafted by <b>AI_COMPLETE</b> from the permitted fields only.</>,
  },
  strip: [
    { label: 'AGENT_TASK', sub: '24 requests' }, { label: 'AI_CLASSIFY', sub: 'purpose', both: true }, { label: 'DATA_CATEGORY', sub: 'column tags' },
    { label: 'RUN_TASK', sub: 'OBJECT_PICK' }, { label: 'EXECUTION_LOG', sub: '1 row per read' },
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
  const [extra, setExtra] = useState<Permit[]>([]);
  const [removed, setRemoved] = useState<string[]>([]);
  const [optIn, setOptIn] = useState(true);
  const load = useCallback(() => fetch('/api/board').then((r) => r.json()).then((x) => (x.error ? setErr(x.error) : setData(x))).catch(() => setErr('Could not load the stored run.')), []);
  useEffect(() => { load(); }, [load]);
  const actions: Action[] = useMemo(() => [
    ...STEPS.map((s, k) => ({ id: s.id, label: `Go to: ${s.title}`, hint: String(k + 1), run: () => go(k) })),
    { id: 'arch', label: 'Open the architecture', hint: 'A', run: openArch },
    { id: 'tour', label: 'Play the tour (presenter mode)', run: startTour },
    { id: 'theme', label: 'Switch light / dark theme', run: toggleTheme },
    { id: 'w1', label: 'What-if: give refunds the birth date', run: () => { go(2); setExtra([{ PURPOSE: 'REFUND_REVIEW', CATEGORY: 'IDENTITY' }]); } },
    { id: 'w2', label: 'What-if: drop the marketing opt-in rule', run: () => { go(2); setOptIn(false); } },
  ], [go]);
  if (err) return <ErrorState error={err} accent={ACCENT} onRetry={() => { setErr(''); load(); }} />;
  if (!data) return <div className="stage grid min-h-screen place-items-center stage-dim" data-testid="loading" style={{ ['--accent-stage' as string]: ACCENT }}>Loading the stored run…</div>;
  const rg = data.scoreboard.find((s) => s.MODE === 'ROLE_GRANT')!, pm = data.scoreboard.find((s) => s.MODE === 'PERMIT')!;
  const board: Inspect = { title: 'PERMIT_SCOREBOARD', sql: SCOREBOARD_SQL, rows: data.scoreboard as unknown as Record<string, unknown>[], receipt: `${data.scoreboard.length} rows · 0 model calls · from ${rg.TASKS + pm.TASKS} EXECUTION_LOG rows`, note: 'Each RUN_TASK call writes one EXECUTION_LOG row with the fields it returned. Personal = columns tagged CONTACT, IDENTITY or PAYMENT.' };
  return (
    <>
      <CommandPalette actions={actions} />
      <StoryShell kicker="Task-scoped permits" title="Give the agent the task, not the table" accent={ACCENT} steps={STEPS} i={i} go={go} arch={ARCH} tour={TOUR}
        hero={step.id === 'outcome' ? (
          <OutcomeHero eyebrow="The outcome" big={<><CountUp value={pct(pm.PERSONAL_FIELDS_READ, rg.PERSONAL_FIELDS_READ)} />% fewer personal fields read</>}
            claim={<>across the same <Why what={board}>{pm.TASKS} tasks</Why>. A role grant read <Why what={board}>{rg.PERSONAL_FIELDS_READ} personal fields</Why>; task-scoped permits read <Why what={board}>{pm.PERSONAL_FIELDS_READ}</Why>, and refused <Why what={board}>{pm.DENIED} tasks</Why> no purpose covers, each with a log row.</>}
            compare={[{ label: 'Role grant: whole record', value: rg.PERSONAL_FIELDS_READ, display: `${rg.PERSONAL_FIELDS_READ} personal fields`, tone: 'bad' }, { label: 'Permit: what the purpose needs', value: pm.PERSONAL_FIELDS_READ, display: `${pm.PERSONAL_FIELDS_READ} personal fields`, tone: 'good' }]}
            foot="Click any underlined number for the SQL behind it." />) : undefined}>
        {step.id === 'outcome' && <Outcome rg={rg} pm={pm} board={board} />}
        {step.id === 'tasks' && <Tasks data={data} />}
        {step.id === 'whatif' && <WhatIf data={data} extra={extra} setExtra={setExtra} removed={removed} setRemoved={setRemoved} optIn={optIn} setOptIn={setOptIn} />}
        {step.id === 'live' && <Live columns={data.columns} />}
        {step.id === 'how' && <div className="stage-panel p-6"><HowItWorks /></div>}
      </StoryShell>
    </>
  );
}

function Outcome({ rg, pm, board }: { rg: Score; pm: Score; board: Inspect }) {
  const card = (s: Score, title: string, good: boolean) => (
    <div className={`stage-panel p-5 ${good ? 'stage-glow' : ''}`} data-testid={`mode-${s.MODE}`}>
      <div className="font-mono text-sm font-semibold">{title}</div>
      <div className="mt-4 grid grid-cols-4 gap-3">
        {([['fields read', s.FIELDS_READ], ['personal fields', s.PERSONAL_FIELDS_READ], ['tasks refused', s.DENIED], ['log rows', s.TASKS]] as const).map(([l, v]) => (
          <div key={l}><div className={`text-3xl font-bold tabular-nums ${good ? 'stage-accent' : l === 'personal fields' ? 'text-[var(--bad)]' : ''}`}><Why what={board}>{v}</Why></div><div className="mt-1 text-xs stage-dim">{l}</div></div>))}
      </div>
      <div className="mt-4 text-xs stage-dim">{good ? `${s.DENIED_PURPOSE} refused for no permit · ${s.DENIED_ROW} refused because the customer did not opt in` : 'Every task, whatever it is for, sees all 12 columns of the customer it touches. Nothing is refused.'}</div>
    </div>
  );
  return <div className="grid gap-4 md:grid-cols-2">{card(rg, 'ROLE_GRANT · read the whole record', false)}{card(pm, 'PERMIT · read what the purpose needs', true)}</div>;
}

function Record({ rec, columns, label }: { rec: Record<string, unknown> | null; columns: Column[]; label: string }) {
  if (!rec) return <div className="font-mono text-xs stage-dim">{label}: nothing read</div>;
  const { personal } = splitKeys(rec, columns);
  return (
    <div className="grid gap-0.5 font-mono text-xs">
      {Object.entries(rec).map(([k, v]) => <div key={k} className={personal.includes(k) ? 'text-[var(--bad)]' : ''}>{k}: {String(v)}</div>)}
    </div>
  );
}

function Tasks({ data }: { data: Board }) {
  const [open, setOpen] = useState('T11');
  const t = data.tasks.find((x) => x.TASK_ID === open)!;
  const rgKeys = Object.keys(t.RG_RESULT ?? {}).length;
  const why: Inspect = { title: `RUN_TASK('${t.TASK_ID}', 'PERMIT', 'stored')`, sql: PERMIT_CORE_SQL, rows: [{ TASK_ID: t.TASK_ID, PURPOSE: t.PURPOSE, DECISION: t.P_DECISION, FIELDS_READ: t.P_FIELDS, PERSONAL_FIELDS_READ: t.P_PERSONAL }], receipt: '1 EXECUTION_LOG row · 0 model calls in RUN_TASK', note: 'The purpose came from AI_CLASSIFY in the setup run (24 calls, one per task).' };
  return (
    <div className="grid gap-4 xl:grid-cols-[minmax(0,0.85fr)_minmax(0,1.35fr)]">
      <div className="stage-panel p-5">
        <div className="mb-3 text-xs stage-dim">24 tasks · bar = personal fields the permit read (of 6)</div>
        <div className="grid grid-cols-4 gap-2">{data.tasks.map((x) => (
          <button key={x.TASK_ID} data-testid={`task-${x.TASK_ID}`} onClick={() => setOpen(x.TASK_ID)}
            className={`rounded-lg border p-2 text-left ${x.TASK_ID === open ? 'border-[var(--accent-stage)]' : 'border-[var(--stage-line)]'}`}>
            <div className="flex justify-between font-mono text-xs"><span className={x.TASK_ID === open ? 'stage-accent font-bold' : ''}>{x.TASK_ID}</span><span className={x.P_DECISION === 'ALLOWED' ? 'stage-dim' : 'text-[var(--bad)]'}>{x.P_DECISION === 'ALLOWED' ? x.P_FIELDS : 'no'}</span></div>
            <div className="mt-1 truncate text-[10px] stage-dim">{x.PURPOSE}</div>
            <div className="mt-1 flex gap-0.5">{[1, 2, 3, 4, 5, 6].map((n) => <i key={n} className={`h-1.5 flex-1 rounded-sm ${n <= x.P_PERSONAL ? 'bg-[var(--bad)]' : 'bg-[var(--stage-line)]'}`} />)}</div>
          </button>))}</div>
      </div>
      <div className="stage-panel p-5" data-testid="task-detail">
        <div className="flex items-baseline justify-between gap-3"><div className="font-mono text-sm font-bold">{t.TASK_ID} · customer {t.CUSTOMER_ID}</div>
          <div className="text-xs">AI_CLASSIFY: <span className="stage-accent font-semibold">{t.PURPOSE}</span>{t.EXPECTED_PURPOSE && t.EXPECTED_PURPOSE !== t.PURPOSE ? <span className="stage-dim"> (we expected {t.EXPECTED_PURPOSE})</span> : null}</div></div>
        <p className="mt-2 text-lg leading-snug">“{t.REQUEST}”</p>
        <div className="mt-2 text-sm">Permit decision: <Why what={why}><span className={DECISION_TONE[t.P_DECISION]}>{words(t.P_DECISION)}</span></Why> · {t.P_FIELDS} of {rgKeys} fields · {t.P_PERSONAL} personal</div>
        <div className="mt-4"><BeforeAfter beforeLabel="Role grant reads" afterLabel="Permit reads" height={230}
          before={<div className="h-full bg-black/30 px-3 pb-3 pt-11"><Record rec={t.RG_RESULT} columns={data.columns} label="role grant" /></div>}
          after={<div className="flex h-full justify-end bg-[color-mix(in_oklab,var(--accent-stage)_10%,transparent)] px-3 pb-3 pt-11 text-right"><Record rec={t.P_RESULT} columns={data.columns} label="permit" /></div>} /></div>
        <div className="mt-2 text-xs stage-dim">red = personal field (tagged CONTACT, IDENTITY or PAYMENT)</div>
      </div>
    </div>
  );
}

function WhatIf({ data, extra, setExtra, removed, setRemoved, optIn, setOptIn }: { data: Board; extra: Permit[]; setExtra: (p: Permit[]) => void; removed: string[]; setRemoved: (r: string[]) => void; optIn: boolean; setOptIn: (b: boolean) => void }) {
  const [prev, setPrev] = useState<Record<string, number> | null>(null);
  const key = (p: Permit) => `${p.PURPOSE}-${p.CATEGORY}`;
  const permits = [...data.permits.filter((p) => !removed.includes(key(p))), ...extra];
  const e = exposure(data.tasks, data.columns, permits, optIn, data.purposes);
  const base = exposure(data.tasks, data.columns, data.permits, true, data.purposes);
  const rgScore = data.scoreboard.find((s) => s.MODE === 'ROLE_GRANT')!;
  const now: Record<string, number> = { 'personal fields read': e.personal, 'all fields read': e.fields, 'tasks refused': e.denied, 'role grant · personal fields': rgScore.PERSONAL_FIELDS_READ };
  const rows: Bar[] = Object.entries(now).map(([label, value]) => ({ label, value, prev: prev ? prev[label] : undefined, tone: label.startsWith('role') ? 'bad' : 'good' }));
  const has = (pur: string, cat: string) => permits.some((p) => p.PURPOSE === pur && p.CATEGORY === cat);
  const toggle = (pur: string, cat: string) => {
    setPrev(now);
    const k = `${pur}-${cat}`;
    if (data.permits.some((p) => key(p) === k)) setRemoved(removed.includes(k) ? removed.filter((x) => x !== k) : [...removed, k]);
    else setExtra(extra.some((p) => key(p) === k) ? extra.filter((p) => key(p) !== k) : [...extra, { PURPOSE: pur, CATEGORY: cat }]);
  };
  const purposes = data.purposes.map((p) => p.PURPOSE).filter((p) => p !== 'OUT_OF_SCOPE').concat('OUT_OF_SCOPE');
  return (
    <div className="grid gap-4 lg:grid-cols-[minmax(0,1.1fr)_minmax(0,0.9fr)]" data-testid="whatif">
      <div className="stage-panel p-5">
        <h3 className="font-semibold">Permits: which categories each purpose may read</h3>
        <table className="mt-3 w-full text-xs"><thead><tr><th className="text-left stage-dim">purpose</th>{CATEGORIES.map((c) => <th key={c} className="font-mono stage-dim">{c}</th>)}</tr></thead>
          <tbody>{purposes.map((pur) => (
            <tr key={pur}><td className="py-1 font-mono">{pur} <span className="stage-dim">({data.tasks.filter((t) => t.PURPOSE === pur).length})</span></td>
              {CATEGORIES.map((c) => <td key={c} className="text-center"><button data-testid={`perm-${pur}-${c}`} onClick={() => toggle(pur, c)} aria-pressed={has(pur, c)}
                className={`h-7 w-12 rounded-md border font-mono ${has(pur, c) ? 'border-[var(--accent-stage)] stage-accent' : 'border-[var(--stage-line)] stage-dim'}`}>{has(pur, c) ? 'yes' : '·'}</button></td>)}</tr>))}</tbody></table>
        <label className="mt-4 flex items-center gap-2 text-sm"><input type="checkbox" data-testid="optin-rule" checked={optIn} onChange={(x) => { setPrev(now); setOptIn(x.target.checked); }} />LOYALTY_OFFER only for customers who opted in to marketing</label>
        <button data-testid="whatif-reset" onClick={() => { setPrev(now); setExtra([]); setRemoved([]); setOptIn(true); }} className="mt-3 text-xs underline stage-dim">reset to the stored permits</button>
      </div>
      <div className="stage-panel p-5">
        <div className="mb-4 flex items-center justify-between"><h3 className="font-semibold">What the 24 tasks would read</h3>
          <Why what={{ title: 'Same rule as RUN_TASK, in the browser', sql: PERMIT_CORE_SQL, receipt: '0 model calls · 0 queries · computed from the stored labels and tags', note: 'exposure() in lib/domain.ts mirrors RUN_TASK; a unit test checks it reproduces the stored scoreboard exactly (89 fields, 26 personal, 6 refused).' }}><span className="text-xs">the rule</span></Why></div>
        <Bars rows={rows} />
        <p className="mt-4 text-sm stage-dim">{e.personal === base.personal && e.denied === base.denied ? 'These are the stored permits.' : `${e.personal > base.personal ? `+${e.personal - base.personal}` : e.personal - base.personal} personal fields vs the stored permits; ${e.deniedRow === 0 && optIn === false ? 'offers now reach customers who did not opt in.' : `${e.denied} tasks refused.`}`}</p>
      </div>
    </div>
  );
}

const PHASES: Phase[] = [
  { id: 'classify', label: 'AI_CLASSIFY names the purpose', state: 'wait' },
  { id: 'permit', label: 'RUN_TASK reads both ways, logs 2 rows', state: 'wait' },
  { id: 'reply', label: 'AI_COMPLETE replies from permitted fields', state: 'wait' },
];

function Live({ columns }: { columns: Column[] }) {
  const toast = useToast();
  const [text, setText] = useState(SAMPLES[0]);
  const [cust, setCust] = useState(3);
  const [phases, setPhases] = useState<Phase[]>(PHASES);
  const [res, setRes] = useState<LiveResult | null>(null);
  const [busy, setBusy] = useState(false);
  const run = async () => {
    setBusy(true); setRes(null); setPhases(PHASES.map((p, k) => ({ ...p, state: k === 0 ? 'run' : 'wait' })));
    const order = PHASES.map((p) => p.id);
    try {
      await streamJson('/api/live?stream=1', { text, customerId: `C${String(cust).padStart(2, '0')}` }, (ev0) => {
        const ev = ev0 as { type: string; id?: string; ms?: number; detail?: string; result?: LiveResult; error?: string };
        if (ev.type === 'phase') setPhases((ps) => ps.map((p) => p.id === ev.id ? { ...p, state: ev.ms === undefined ? 'run' : 'done', ms: ev.ms, detail: ev.detail }
          : ev.ms !== undefined && order.indexOf(p.id) === order.indexOf(ev.id!) + 1 ? { ...p, state: 'run' } : p));
        if (ev.type === 'done') { setRes(ev.result!); toast({ title: `Task ${ev.result!.taskId}: ${words(ev.result!.permit.decision)}`, detail: `2 EXECUTION_LOG rows · ${ev.result!.aiCalls} model calls · ${(ev.result!.ms / 1000).toFixed(1)} s` }); }
        if (ev.type === 'error') { setPhases((ps) => ps.map((p) => p.state === 'run' ? { ...p, state: 'fail', detail: ev.error } : p)); toast({ title: ev.error!, tone: 'bad' }); }
      });
    } catch { toast({ title: 'The live task failed. Try again.', tone: 'bad' }); }
    finally { setBusy(false); }
  };
  const reset = async () => {
    const x = await (await fetch('/api/reset', { method: 'POST' })).json();
    setRes(null); setPhases(PHASES);
    toast(x.error ? { title: x.error, tone: 'bad' } : { title: 'Live tasks removed', detail: `${x.statements} DELETEs in ${x.ms} ms · 0 model calls · stored run untouched` });
  };
  return (
    <div className="grid gap-4 lg:grid-cols-[minmax(0,1fr)_minmax(0,1.2fr)]" data-testid="try">
      <div className="stage-panel p-5">
        <div className="flex flex-wrap gap-2">{SAMPLES.map((s, k) => (
          <button key={k} data-testid={`sample-${k}`} onClick={() => setText(s)} className={`rounded-full border px-3 py-1 text-xs ${text === s ? 'border-[var(--accent-stage)] stage-accent' : 'border-[var(--stage-line)] stage-dim'}`}>sample {k + 1}</button>))}</div>
        <textarea data-testid="live-text" maxLength={4000} value={text} onChange={(e) => setText(e.target.value)}
          className="mt-3 h-20 w-full resize-none rounded-xl border border-[var(--stage-line)] bg-black/30 p-3 text-base outline-none focus:border-[var(--accent-stage)]" />
        <label className="mt-3 block text-sm">About customer <b className="stage-accent">C{String(cust).padStart(2, '0')}</b>
          <input type="range" min={1} max={30} value={cust} data-testid="live-customer" onChange={(e) => setCust(+e.target.value)} className="mt-1 w-full accent-[var(--accent-stage)]" /></label>
        <div className="mt-3 flex gap-3"><button data-testid="live-run" disabled={busy || text.trim().length < 10} onClick={run} className="stage-btn">{busy ? 'Running…' : 'Run the task'}</button>
          <button data-testid="live-reset" disabled={busy} onClick={reset} className="text-xs underline stage-dim">reset live tasks</button></div>
        <div className="mt-4"><Trace phases={phases} /></div>
      </div>
      <div className="stage-panel p-5">
        <h3 className="text-sm font-semibold stage-dim">What the agent could see, and what it said</h3>
        {res ? (
          <div className="stage-in mt-3" data-testid="live-result">
            <div className="text-sm">purpose <b className="stage-accent">{res.purpose}</b> · permit <b className={DECISION_TONE[res.permit.decision]}>{words(res.permit.decision)}</b></div>
            <div className="mt-3 grid grid-cols-2 gap-3">
              <div className="rounded-xl border border-[var(--bad)] p-3"><div className="text-xs stage-dim">role grant</div><div className="text-lg font-bold text-[var(--bad)]">{res.roleGrant.fields_read} fields · {res.roleGrant.personal_fields_read} personal</div></div>
              <div className="rounded-xl border border-[var(--accent-stage)] p-3"><div className="text-xs stage-dim">permit</div><div className="text-lg font-bold stage-accent">{res.permit.fields_read} fields · {res.permit.personal_fields_read} personal</div></div>
            </div>
            <div className="mt-3 rounded-xl border border-[var(--stage-line)] p-3"><Record rec={res.permit.result} columns={columns} label="permit" /></div>
            <p className="mt-3 text-base leading-snug" data-testid="live-reply">“{res.reply}”</p>
            <div className="mt-3 text-xs stage-dim"><Why what={{ title: 'What just ran', sql: res.sql, receipt: `${res.aiCalls} model calls · ${res.ms} ms · 2 EXECUTION_LOG rows`, note: 'Your text is bound as a parameter, never pasted into SQL. The customer id is clamped to C01..C30. Live rows use ids starting with L and are the only rows reset removes.' }}>see what just ran</Why></div>
          </div>) : <p className="mt-3 text-sm stage-dim">Run it to see the purpose, both reads, and the reply.</p>}
      </div>
    </div>
  );
}
