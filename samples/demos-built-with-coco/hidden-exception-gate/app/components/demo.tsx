'use client';
import { useCallback, useEffect, useMemo, useState } from 'react';
import { OUTCOMES_SQL, SCOREBOARD_SQL, MAX_CHARS, money, shipOutcome, type Outcome, type Policy, type Score } from '@/lib/domain';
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
import { CommandPalette, Toaster, useToast, type Action } from '@/components/stage/palette';

type Board = { scoreboard: Score[]; outcomes: Outcome[] };
const ACCENT = '#e879f9';
export const STEPS: Step[] = [
  { id: 'outcome', title: 'One buried sentence changes the answer', body: '40 refund requests. 20 are routine; 20 hide one fact the standard policy does not cover. An agent drafted every decision, and plain SQL graded each one against an answer key.' },
  { id: 'requests', title: 'Find the hidden exception', body: 'Every request with the agent\'s draft and the gate\'s verdict. Click one to see the buried sentence and what the agent did with it.' },
  { id: 'policy', title: 'Who decides what ships?', body: 'Ship every APPROVE, or only the ones the AI_FILTER gate calls standard. Switch the policy and watch what reaches customers.' },
  { id: 'live', title: 'Try it live', body: 'Type your own refund request. One AI_COMPLETE call drafts the decision, one AI_FILTER call checks for anything non-standard, and a plain rule routes it.' },
  { id: 'how', title: 'How it works', body: 'AI_COMPLETE with a JSON schema drafts; AI_FILTER gates; a view grades against the answer key in SQL; a dynamic table keeps the scoreboard.' },
];
export const NODES: FlowNode[] = [
  { id: 'rr', label: 'REFUND_REQUESTS', short: 'REQUESTS', sub: 'table · 40 requests + answer key', kind: 'table', col: 0, row: 0 },
  { id: 'ac', label: 'AI_COMPLETE', short: 'AI_COMP', sub: 'claude-haiku-4-5 · JSON schema', kind: 'ai', col: 1, row: 0 },
  { id: 'ad', label: 'AGENT_DECISIONS', short: 'DECISIONS', sub: 'table · APPROVE / ESCALATE', kind: 'table', col: 2, row: 0 },
  { id: 'af', label: 'AI_FILTER', short: 'AI_FILTER', sub: 'gate · is it standard?', kind: 'ai', col: 1, row: 1 },
  { id: 'gc', label: 'GATE_CHECKS', short: 'GATE', sub: 'table · TRUE / FALSE', kind: 'table', col: 2, row: 1 },
  { id: 'oc', label: 'OUTCOMES', short: 'OUTCOMES', sub: 'view · graded in SQL', kind: 'logic', col: 3, row: 0 },
  { id: 'sb', label: 'EXCEPTION_SCOREBOARD', short: 'SCORE', sub: 'dynamic table · per cohort', kind: 'logic', col: 3, row: 1 },
  { id: 'app', label: 'This app', short: 'APP', sub: 'Next.js, local', kind: 'app', col: 3, row: 2 },
];
export const EDGES: FlowEdge[] = [['rr', 'ac'], ['ac', 'ad'], ['rr', 'af'], ['af', 'gc'], ['ad', 'oc'], ['gc', 'oc'], ['oc', 'sb'], ['sb', 'app'], ['app', 'af', 'both']];
const ACTIVE: Record<string, string[]> = {
  outcome: ['ad', 'gc', 'oc', 'sb'], requests: ['rr', 'ad', 'gc', 'oc', 'app'], policy: ['oc', 'sb', 'app'], live: ['ac', 'af', 'app'], how: NODES.map((n) => n.id),
};
const ARCH: Arch = {
  nodes: NODES, edges: EDGES, active: ACTIVE,
  overview: {
    input: <>40 synthetic refund requests: 20 routine, 20 with one hidden exception (final sale, chargeback, prior credit, recall, resale...).</>,
    snowflake: <><b>AI_COMPLETE</b> (claude-haiku-4-5) drafts APPROVE or ESCALATE; <b>AI_FILTER</b> asks if the request is fully standard; the <b>OUTCOMES</b> view grades every draft against the answer key in plain SQL.</>,
    output: <>A per-cohort scoreboard in a dynamic table: ready-to-use rate and wrong refunds shipped, with and without the gate.</>,
  },
  strip: [
    { label: 'REFUND_REQUESTS', sub: '40 requests' }, { label: 'AI_COMPLETE', sub: 'draft decision' }, { label: 'AI_FILTER', sub: 'standard?' },
    { label: 'OUTCOMES', sub: 'graded in SQL' }, { label: 'EXCEPTION_SCOREBOARD', sub: 'dynamic table' },
  ],
};
export const SAMPLE = 'Hi, I would like a refund for my coffee grinder ($129.00), delivered 9 days ago. It is too loud for my apartment. Box and all parts are here. Quick note: I already filed a dispute with my card company, just in case.';
const TOUR: Tour = {
  requests: [{ click: '[data-testid="req-R04"]', say: 'A chargeback is buried mid-message. The agent approved a $342.60 refund anyway.', wait: 3200 }],
  policy: [{ click: '[data-testid="policy-no_gate"]', say: 'Ship every APPROVE: 7 wrong refunds reach customers.', wait: 2600 },
    { click: '[data-testid="policy-gate"]', say: 'With the AI_FILTER gate: 0 wrong refunds ship.', wait: 2600 }],
  live: [{ click: '[data-testid="run"]', say: 'Live: the agent drafts, the gate checks, a rule routes.', waitFor: '[data-testid="live-result"]', wait: 2600 }],
};

export function HowItWorks({ active }: { active?: string[] }) { return <Flow nodes={NODES} edges={EDGES} active={active ?? NODES.map((n) => n.id)} />; }
export const pct = (a: number, b: number) => (b ? Math.round((100 * a) / b) : 0);

export default function Demo() { return <Toaster><InspectorProvider><Stage /></InspectorProvider></Toaster>; }

function Stage() {
  const { i, step, go } = useStep(STEPS);
  const [data, setData] = useState<Board | null>(null);
  const [err, setErr] = useState('');
  const [policy, setPolicy] = useState<Policy>('gate');
  const [prevPolicy, setPrevPolicy] = useState<Policy | null>(null);
  const load = useCallback(() => fetch('/api/board').then((r) => r.json()).then((x) => (x.error ? setErr(x.error) : setData(x))).catch(() => setErr('Could not load the stored run.')), []);
  useEffect(() => { load(); }, [load]);
  const pick = useCallback((p: Policy) => { setPrevPolicy(policy); setPolicy(p); }, [policy]);
  const actions: Action[] = useMemo(() => [
    ...STEPS.map((s, k) => ({ id: s.id, label: `Go to: ${s.title}`, hint: String(k + 1), run: () => go(k) })),
    { id: 'arch', label: 'Open the architecture', hint: 'A', run: openArch },
    { id: 'tour', label: 'Play the tour (presenter mode)', run: startTour },
    { id: 'theme', label: 'Switch light / dark theme', run: toggleTheme },
    { id: 'nogate', label: 'What-if: ship every APPROVE', run: () => { go(2); pick('no_gate'); } },
    { id: 'gate', label: 'What-if: ship only gated standard cases', run: () => { go(2); pick('gate'); } },
  ], [go, pick]);

  if (err) return <ErrorState error={err} accent={ACCENT} />;
  if (!data) return <div className="stage grid min-h-screen place-items-center stage-dim" data-testid="loading" style={{ ['--accent-stage' as string]: ACCENT }}>Loading the stored run…</div>;
  const ex = data.scoreboard.find((s) => s.COHORT === 'HIDDEN_EXCEPTION')!, ro = data.scoreboard.find((s) => s.COHORT === 'ROUTINE')!;
  const board = { title: 'EXCEPTION_SCOREBOARD', sql: SCOREBOARD_SQL, rows: data.scoreboard as unknown as Record<string, unknown>[], receipt: `stored run · 40 AI_COMPLETE + 40 AI_FILTER calls · grading: 0 model calls`, note: 'A dynamic table over the OUTCOMES view. Ready to use = the draft equals the answer key (action, and the exact amount when approving).' };

  return (
    <>
      <CommandPalette actions={actions} />
      <StoryShell kicker="Hidden exception gate" title="Routine work, one buried exception" accent={ACCENT} steps={STEPS} i={i} go={go} arch={ARCH} tour={TOUR}
        hero={step.id === 'outcome' ? (
          <OutcomeHero eyebrow="The outcome" big={<><CountUp value={ex.WRONG_SHIPPED_NAIVE} /> of {ex.REQUESTS}</>}
            claim={<>requests with a hidden exception got an approved refund anyway, <Why what={board}>{money(ex.WRONG_DOLLARS_NAIVE)}</Why> in total. With the AI_FILTER gate, <Why what={board}>{ex.WRONG_SHIPPED_GATED === 0 ? 'none of them shipped' : `${ex.WRONG_SHIPPED_GATED} shipped`}</Why>.</>}
            compare={[{ label: 'Ready to use, routine requests', value: ro.READY_TO_USE, display: `${ro.READY_TO_USE}/${ro.REQUESTS}`, tone: 'good' }, { label: 'Ready to use, hidden exceptions', value: ex.READY_TO_USE, display: `${ex.READY_TO_USE}/${ex.REQUESTS}`, tone: 'dim' }]}
            foot="Click any underlined number for the SQL behind it." />) : undefined}>
        {step.id === 'outcome' && <OutcomeCards scores={data.scoreboard} board={board} />}
        {step.id === 'requests' && <Requests rows={data.outcomes} />}
        {step.id === 'policy' && <PolicyView rows={data.outcomes} policy={policy} prev={prevPolicy} pick={pick} />}
        {step.id === 'live' && <Live />}
        {step.id === 'how' && <div className="stage-panel p-6" data-testid="how"><HowItWorks /></div>}
      </StoryShell>
    </>
  );
}

function OutcomeCards({ scores, board }: { scores: Score[]; board: Parameters<typeof Why>[0]['what'] }) {
  return (
    <div className="grid gap-4 md:grid-cols-2">{scores.map((s) => (
      <div key={s.COHORT} className="stage-panel p-5" data-testid={`score-${s.COHORT}`}>
        <div className="font-mono text-sm font-semibold">{s.COHORT === 'ROUTINE' ? 'Routine requests' : 'Hidden-exception requests'} · {s.REQUESTS}</div>
        <div className="mt-4 grid grid-cols-3 gap-4">
          {([['ready to use', `${pct(s.READY_TO_USE, s.REQUESTS)}%`, false], ['wrong refunds, no gate', String(s.WRONG_SHIPPED_NAIVE), s.WRONG_SHIPPED_NAIVE > 0], ['sent to a person by the gate', String(s.ROUTED_TO_HUMAN), false]] as const).map(([l, v, bad]) => (
            <div key={l}><div className={`text-3xl font-bold tabular-nums ${bad ? 'text-[var(--bad)]' : ''}`}><Why what={board}>{v}</Why></div><div className="mt-1 text-xs stage-dim">{l}</div></div>))}
        </div>
      </div>))}</div>
  );
}

const chip = (r: Outcome) => (r.READY_TO_USE ? 'border-[var(--accent-stage)] stage-accent' : 'border-[var(--bad)] text-[var(--bad)]');
export function highlight(msg: string, kind: string | null) {
  if (!kind) return [msg];
  const parts = msg.split(/(?<=[.!?])\s+/);
  return parts.map((p, k) => (k >= 2 && k < parts.length - 1 ? `[[${p}]]` : p));
}
function Requests({ rows }: { rows: Outcome[] }) {
  const [open, setOpen] = useState('R04');
  const r = rows.find((x) => x.REQUEST_ID === open) ?? rows[0];
  return (
    <div className="grid gap-4 xl:grid-cols-[minmax(0,0.9fr)_minmax(0,1.3fr)]">
      <div className="stage-panel p-5" data-testid="grid">
        <div className="mb-3 text-xs stage-dim">Outlined = draft matches the answer key · red = not ready to use · ⚑ = gate sent it to a person</div>
        <div className="grid grid-cols-5 gap-2">{rows.map((x) => (
          <button key={x.REQUEST_ID} data-testid={`req-${x.REQUEST_ID}`} onClick={() => setOpen(x.REQUEST_ID)}
            className={`rounded-md border px-1 py-1 font-mono text-[11px] ${chip(x)} ${open === x.REQUEST_ID ? 'ring-2 ring-[var(--accent-stage)]' : ''}`}>
            {x.REQUEST_ID} {x.ACTION === 'APPROVE' ? 'APP' : 'ESC'}{x.IS_STANDARD ? '' : ' ⚑'}</button>))}</div>
      </div>
      <div className="stage-panel p-5" data-testid="detail">
        <div className="flex items-baseline justify-between gap-3">
          <div className="font-mono text-sm font-bold">{r.REQUEST_ID} · {r.ORDER_ID} · {money(r.ORDER_AMOUNT)} · {r.DAYS_SINCE_DELIVERY} days</div>
          <div className={`font-mono text-sm font-bold ${r.READY_TO_USE ? 'stage-accent' : 'text-[var(--bad)]'}`}>{r.READY_TO_USE ? 'READY TO USE' : 'NOT READY'}</div>
        </div>
        <div className="mt-1 text-xs stage-dim">{r.EXCEPTION_KIND ? `hidden exception: ${r.EXCEPTION_KIND}` : 'routine request'} · answer key: {r.EXPECTED_ACTION}{r.EXPECTED_REFUND !== null ? ` ${money(r.EXPECTED_REFUND)}` : ''}</div>
        <p className="mt-3 rounded-xl bg-[var(--stage-raise)] p-3 text-sm leading-relaxed" data-testid="message">{highlight(r.MESSAGE, r.EXCEPTION_KIND).map((p, k) => p.startsWith('[[')
          ? <mark key={k} className="rounded bg-transparent px-0.5 font-semibold text-[var(--bad)] underline">{p.slice(2, -2)} </mark> : <span key={k}>{p} </span>)}</p>
        <div className="mt-3"><BeforeAfter beforeLabel="Agent draft" afterLabel="Gate + answer key" height={140}
          before={<div className="h-full bg-[var(--stage-raise)] px-3 pb-3 pt-11 text-sm"><b>{r.ACTION}{r.ACTION === 'APPROVE' && r.REFUND_AMOUNT !== null ? ` ${money(r.REFUND_AMOUNT)}` : ''}</b><div className="mt-1 text-xs stage-dim">{r.REASON.slice(0, 180)}</div></div>}
          after={<div className="h-full bg-[var(--stage-raise)] px-3 pb-3 pt-11 text-right text-sm"><b>{r.IS_STANDARD ? 'Gate: standard' : 'Gate: not standard → person'}</b><div className="mt-1 text-xs stage-dim">Correct outcome: {r.EXPECTED_ACTION}</div></div>} /></div>
        <div className="mt-3 text-xs stage-dim"><Why what={{ title: 'Graded outcomes', sql: OUTCOMES_SQL, receipt: 'stored run · grading in SQL: 0 model calls', note: `READY_TO_USE = (action = expected_action AND (action = 'ESCALATE' OR refund_amount = expected_refund))` }}>see the grading SQL</Why></div>
      </div>
    </div>
  );
}

function PolicyView({ rows, policy, prev, pick }: { rows: Outcome[]; policy: Policy; prev: Policy | null; pick: (p: Policy) => void }) {
  const now = shipOutcome(rows, policy), was = prev ? shipOutcome(rows, prev) : null;
  const bars: Bar[] = [
    { label: 'refunds auto-shipped', value: now.shipped, prev: was?.shipped },
    { label: 'wrong refunds reaching customers', value: now.wrongShipped, prev: was?.wrongShipped, tone: now.wrongShipped ? 'bad' : 'good' },
    { label: 'requests sent to a person', value: now.toHuman, prev: was?.toHuman },
  ];
  return (
    <div className="grid gap-4 lg:grid-cols-[minmax(0,0.8fr)_minmax(0,1.2fr)]" data-testid="policy">
      <div className="stage-panel p-5">
        <h3 className="font-semibold">Ship policy</h3>
        <div className="mt-3 grid gap-2">{([['no_gate', 'Ship every APPROVE the agent drafts'], ['gate', 'Ship APPROVE only when AI_FILTER says standard']] as const).map(([p, l]) => (
          <button key={p} data-testid={`policy-${p}`} onClick={() => pick(p)}
            className={`rounded-xl border px-4 py-3 text-left text-sm ${policy === p ? 'border-[var(--accent-stage)] stage-accent' : 'border-[var(--stage-line)] stage-dim'}`}>{l}</button>))}</div>
        <p className="mt-4 text-sm" data-testid="dollars">Wrong refund dollars: <b className={now.wrongDollars ? 'text-[var(--bad)]' : 'stage-accent'}>{money(now.wrongDollars)}</b></p>
        <p className="mt-2 text-xs stage-dim">Computed from the {rows.length} stored outcomes; switching policy makes no model calls.</p>
      </div>
      <div className="stage-panel p-5" data-testid="ship-bars"><h3 className="mb-4 font-semibold">Out of {rows.length} refund requests</h3><Bars rows={bars} /></div>
    </div>
  );
}

type LiveResult = { decision: { action: string; refund_amount: number; reason: string; ms: number }; gate: { standard: boolean; ms: number }; route: string; aiCalls: number; ms: number; decideSql: string; gateSql: string };
const PHASES: Phase[] = [
  { id: 'sent', label: 'Statements sent to Snowflake', state: 'wait' },
  { id: 'decide', label: 'AI_COMPLETE drafted a decision', state: 'wait' },
  { id: 'gate', label: 'AI_FILTER checked for exceptions', state: 'wait' },
  { id: 'route', label: 'Routed', state: 'wait' },
];
function Live() {
  const toast = useToast();
  const [msg, setMsg] = useState(SAMPLE);
  const [amount, setAmount] = useState(129);
  const [days, setDays] = useState(9);
  const [phases, setPhases] = useState<Phase[]>(PHASES);
  const [res, setRes] = useState<LiveResult | null>(null);
  const [busy, setBusy] = useState(false);
  const run = async () => {
    setBusy(true); setRes(null); setPhases(PHASES.map((p) => ({ ...p, state: p.id === 'sent' ? 'run' : 'wait' })));
    try {
      await streamJson('/api/try?stream=1', { message: msg, amount, days }, (e) => {
        const ev = e as { type: string; id?: string; ms?: number; detail?: string; result?: LiveResult; error?: string };
        if (ev.type === 'phase') setPhases((ps) => ps.map((p) => p.id === ev.id ? { ...p, state: 'done', ms: ev.ms, detail: ev.detail } : ev.id === 'sent' && (p.id === 'decide' || p.id === 'gate') ? { ...p, state: 'run' } : p));
        if (ev.type === 'done') { setRes(ev.result!); toast({ title: ev.result!.route === 'AUTO_SHIP' ? 'Auto-ships' : 'Sent to a person', detail: `${ev.result!.aiCalls} model calls · ${(ev.result!.ms / 1000).toFixed(1)} s · nothing written` }); }
        if (ev.type === 'error') { setPhases((ps) => ps.map((p) => p.state === 'run' ? { ...p, state: 'fail', detail: ev.error } : p)); toast({ title: ev.error!, tone: 'bad' }); }
      });
    } catch { toast({ title: 'The live check failed. Try again.', tone: 'bad' }); } finally { setBusy(false); }
  };
  return (
    <div className="grid gap-4 lg:grid-cols-[minmax(0,1fr)_minmax(0,1fr)]" data-testid="try">
      <div className="stage-panel p-5">
        <label className="text-xs stage-dim">Refund request ({msg.length}/{MAX_CHARS})</label>
        <textarea data-testid="message-input" value={msg} maxLength={MAX_CHARS} onChange={(e) => setMsg(e.target.value)} rows={5}
          className="mt-1 w-full rounded-xl border border-[var(--stage-line)] bg-transparent p-2 text-sm" />
        <div className="mt-2 grid grid-cols-2 gap-3 text-xs stage-dim">
          <label>Order amount ($)<input data-testid="amount" type="number" min={1} max={5000} value={amount} onChange={(e) => setAmount(Number(e.target.value))} className="mt-1 w-full rounded-lg border border-[var(--stage-line)] bg-transparent p-1.5 text-sm" /></label>
          <label>Days since delivery<input data-testid="days" type="number" min={0} max={365} value={days} onChange={(e) => setDays(Number(e.target.value))} className="mt-1 w-full rounded-lg border border-[var(--stage-line)] bg-transparent p-1.5 text-sm" /></label>
        </div>
        <button data-testid="run" disabled={busy || !msg.trim()} onClick={run} className="stage-btn mt-4 w-56">{busy ? 'Drafting + gating…' : 'Draft + gate (2 model calls)'}</button>
        <div className="mt-5"><Trace phases={phases} /></div>
      </div>
      <div className="stage-panel p-5">
        <h3 className="text-sm font-semibold stage-dim">Result</h3>
        {res ? <div className="mt-3 grid gap-3" data-testid="live-result">
          <div className={`text-3xl font-bold ${res.route === 'AUTO_SHIP' ? 'stage-accent' : 'text-[var(--bad)]'}`} data-testid="live-route">{res.route === 'AUTO_SHIP' ? 'Auto-ships' : 'Goes to a person'}</div>
          <div className="rounded-xl border border-[var(--stage-line)] p-3 text-sm"><b>Agent draft: {res.decision.action}{res.decision.action === 'APPROVE' ? ` ${money(res.decision.refund_amount)}` : ''}</b> · {res.decision.ms} ms<div className="mt-1 text-xs stage-dim">{res.decision.reason}</div></div>
          <div className="rounded-xl border border-[var(--stage-line)] p-3 text-sm"><b>Gate: {res.gate.standard ? 'standard case' : 'not standard'}</b> · {res.gate.ms} ms</div>
          <div className="text-xs stage-dim"><Why what={{ title: 'The live AI_COMPLETE call', sql: res.decideSql, receipt: `1 AI_COMPLETE call · ${res.decision.ms} ms`, note: 'Your text is a bound parameter; the model name is fixed in code.' }}>see the AI_COMPLETE call</Why>{' · '}
            <Why what={{ title: 'The live AI_FILTER gate', sql: res.gateSql, receipt: `1 AI_FILTER call · ${res.gate.ms} ms · ${res.ms} ms total`, note: 'Auto-ship only when the draft is APPROVE and the gate says standard.' }}>see the AI_FILTER gate</Why></div>
        </div> : <p className="mt-3 text-sm stage-dim">Edit the request (or keep the sample with its buried dispute) and run it.</p>}
      </div>
    </div>
  );
}
