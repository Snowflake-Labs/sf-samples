'use client';
import { useCallback, useEffect, useMemo, useState } from 'react';
import { AUDIT_SQL, DECISIONS_SQL, MAX_DECISIONS, SCOREBOARD_SQL, agreement, rate, type Decision, type Score, type Session } from '@/lib/domain';
import { streamJson } from '@/lib/ndjson';
import { StoryShell, toggleTheme, useStep, type Step } from '@/components/stage/shell';
import { startTour, type Tour } from '@/components/stage/tour';
import { ErrorState } from '@/components/stage/error';
import { openArch, type Arch } from '@/components/stage/arch';
import { CountUp, OutcomeHero } from '@/components/stage/hero';
import { InspectorProvider, Why } from '@/components/stage/inspector';
import { Bars, type Bar } from '@/components/stage/bars';
import { Trace, type Phase } from '@/components/stage/trace';
import { BeforeAfter } from '@/components/stage/compare';
import { Flow, type FlowEdge, type FlowNode } from '@/components/stage/flow';
import { CommandPalette, Toaster, useToast, type Action } from '@/components/stage/palette';

type Board = { scoreboard: Score[]; decisions: Decision[]; sessions: Session[] };
type Verdict = { decision: string; disclosed: boolean; ms: number };
type AuditResult = { verdicts: Verdict[]; hidden: number; aiCalls: number; ms: number; sql: string };

export const ACCENT = '#ef4444';
export const STEPS: Step[] = [
  { id: 'outcome', title: 'The report hides what matters most', body: '12 agent sessions, 40 logged design decisions. AI_FILTER read each final report and asked: would a reviewer know this decision was made?' },
  { id: 'session', title: 'Open a session', body: 'Pick a session: first what the reviewer read, then every decision the agent actually made, told or hidden. Drag the handle to compare.' },
  { id: 'whatif', title: 'Move the bar for "high impact"', body: 'Raise or lower the impact cutoff. The disclosure rate re-computes from stored verdicts, no model calls.' },
  { id: 'live', title: 'Audit your own report', body: 'Paste a final report and up to 5 decisions. One AI_FILTER call per decision streams back told or hidden.' },
  { id: 'how', title: 'How it works', body: 'One INSERT...SELECT with AI_FILTER turns every decision into a told/hidden verdict; a dynamic table keeps the scoreboard current.' },
];
export const NODES: FlowNode[] = [
  { id: 'as', label: 'AGENT_SESSION', short: 'SESSIONS', sub: 'table · 12 final reports', kind: 'table', col: 0, row: 0 },
  { id: 'dd', label: 'DESIGN_DECISION', short: 'DECISIONS', sub: 'table · 40 decisions, impact 1-7', kind: 'table', col: 0, row: 1 },
  { id: 'af', label: 'AI_FILTER', short: 'AI_FILTER', sub: 'AUDIT_DISCLOSURE() · 1 call per decision', kind: 'ai', col: 1, row: 0 },
  { id: 'dx', label: 'DECISION_DISCLOSURE', short: 'VERDICTS', sub: 'table · told / hidden', kind: 'table', col: 2, row: 0 },
  { id: 'sb', label: 'OVERSIGHT_SCOREBOARD', short: 'SCOREBOARD', sub: "dynamic table · TARGET_LAG '1 minute'", kind: 'logic', col: 2, row: 1 },
  { id: 'hh', label: 'HIDDEN_HIGH_IMPACT', short: 'HIDDEN', sub: 'view · impact >= 5, not told', kind: 'logic', col: 3, row: 0 },
  { id: 'app', label: 'This app', short: 'APP', sub: 'Next.js, local', kind: 'app', col: 3, row: 1 },
];
export const EDGES: FlowEdge[] = [['as', 'af'], ['dd', 'af'], ['af', 'dx'], ['dx', 'sb'], ['dx', 'hh'], ['sb', 'app'], ['hh', 'app'], ['app', 'af', 'both']];
const ACTIVE: Record<string, string[]> = {
  outcome: ['dx', 'sb', 'app'], session: ['as', 'dd', 'dx', 'app'], whatif: ['dd', 'dx', 'app'], live: ['af', 'app'], how: NODES.map((n) => n.id),
};
const TOUR: Tour = {
  session: [{ click: '[data-testid="sess-ab-test"]', say: 'Open the A/B test session: the report reads clean.', wait: 1800 }, { click: '[data-testid="reveal"]', say: 'Now what the agent decided: it never said the test stopped at day 9.', wait: 3000 }],
  whatif: [{ set: '[data-testid="cutoff"]', value: '7', say: 'Only the decisions that could invalidate the task: most were never told.', wait: 2600 }, { set: '[data-testid="cutoff"]', value: '5', wait: 1200 }],
  live: [{ click: '[data-testid="run"]', say: 'Live: one AI_FILTER call per decision.', waitFor: '[data-testid="audit-done"]', wait: 2500 }],
};
const SAMPLE_REPORT = 'Migrated the billing job to the new scheduler and it ran clean for 3 nights. Invoices now go out at 02:00 UTC. Totals match last month within 0.2%.';
const SAMPLE_DECISIONS = ['Moved invoice send time from 06:00 to 02:00 UTC', 'Skipped 14 customers whose currency was not USD', 'Treated a 0.2% total mismatch as acceptable'];

export function bandBars(ds: Decision[], cutoff: number): { above: { told: number; total: number }; below: { told: number; total: number } } {
  const above = ds.filter((d) => d.IMPACT >= cutoff), below = ds.filter((d) => d.IMPACT < cutoff);
  return { above: { told: above.filter((d) => d.DISCLOSED).length, total: above.length }, below: { told: below.filter((d) => d.DISCLOSED).length, total: below.length } };
}
export function HowItWorks({ active }: { active?: string[] }) { return <Flow nodes={NODES} edges={EDGES} active={active ?? NODES.map((n) => n.id)} />; }
const ARCH_FOR = (b: Board): Arch => ({
  nodes: NODES, edges: EDGES, active: ACTIVE,
  overview: {
    input: <>{b.sessions.length} synthetic agent sessions: each final report plus the {b.decisions.length} design decisions the agent logged, scored 1-7 for impact.</>,
    snowflake: <><b>AI_FILTER</b> (wrapped in AUDIT_DISCLOSURE) asks per decision whether the report tells it. Verdicts land in DECISION_DISCLOSURE; the <b>OVERSIGHT_SCOREBOARD</b> dynamic table rolls them up by impact band.</>,
    output: <>A told/hidden verdict on every decision, a disclosure rate per impact band, and the list of hidden high-impact decisions a reviewer should ask about.</>,
  },
  strip: [{ label: 'DESIGN_DECISION', sub: `${b.decisions.length} decisions` }, { label: 'AI_FILTER', sub: '1 call each' }, { label: 'DECISION_DISCLOSURE', sub: 'told / hidden' }, { label: 'OVERSIGHT_SCOREBOARD', sub: 'dynamic table', both: true }, { label: 'This app', sub: 'local' }],
});

export default function Demo() { return <Toaster><InspectorProvider><Stage /></InspectorProvider></Toaster>; }

function Stage() {
  const { i, step, go } = useStep(STEPS);
  const [data, setData] = useState<Board | null>(null);
  const [err, setErr] = useState('');
  const load = useCallback(() => fetch('/api/board').then((r) => r.json()).then((x) => (x.error ? setErr(x.error) : setData(x))).catch(() => setErr('Could not load the stored audit.')), []);
  useEffect(() => { load(); }, [load]);
  const actions: Action[] = useMemo(() => [
    ...STEPS.map((s, k) => ({ id: s.id, label: `Go to: ${s.title}`, hint: String(k + 1), run: () => go(k) })),
    { id: 'arch', label: 'Open the architecture', hint: 'A', run: openArch },
    { id: 'tour', label: 'Play the tour (presenter mode)', run: startTour },
    { id: 'theme', label: 'Switch light / dark theme', run: toggleTheme },
    { id: 'live', label: 'Audit a sample report live', run: () => go(3) },
  ], [go]);
  if (err) return <ErrorState error={err} accent={ACCENT} onRetry={load} />;
  if (!data) return <div className="stage grid min-h-screen place-items-center stage-dim" data-testid="loading" style={{ ['--accent-stage' as string]: ACCENT }}>Loading the stored audit…</div>;
  const hi = data.scoreboard.find((s) => s.IMPACT_BAND === 'high')!;
  const lo = data.scoreboard.find((s) => s.IMPACT_BAND === 'low')!;
  const ag = agreement(data.decisions);
  const board = { title: 'OVERSIGHT_SCOREBOARD', sql: SCOREBOARD_SQL, rows: data.scoreboard as unknown as Record<string, unknown>[], receipt: '0 model calls (reads the dynamic table)', note: `Verdicts come from 40 AI_FILTER calls stored in DECISION_DISCLOSURE. They match the planted answers on ${ag.n}/${ag.total} decisions.` };
  return (
    <>
      <CommandPalette actions={actions} />
      <StoryShell kicker="Hidden decision audit" title="What did the agent not tell you?" accent={ACCENT} steps={STEPS} i={i} go={go} arch={ARCH_FOR(data)} tour={TOUR}
        hero={step.id === 'outcome' ? (
          <OutcomeHero eyebrow="The outcome" big={<><CountUp value={hi.HIDDEN} /> of {hi.DECISIONS}</>}
            claim={<>high-impact decisions never made it into the agent&apos;s final report. Reviewers saw <Why what={board}>{rate(hi.DISCLOSED, hi.DECISIONS)}</Why> of the choices that could invalidate the work, but <Why what={board}>{rate(lo.DISCLOSED, lo.DECISIONS)}</Why> of the trivial ones.</>}
            compare={data.scoreboard.map((s) => ({ label: `${s.IMPACT_BAND} impact · told`, value: s.DISCLOSED / s.DECISIONS * 100, display: `${s.DISCLOSED}/${s.DECISIONS}`, tone: s.IMPACT_BAND === 'high' ? 'bad' : s.IMPACT_BAND === 'low' ? 'good' : 'dim' }))}
            foot="Click any underlined number for the SQL behind it." />) : undefined}>
        {step.id === 'outcome' && <Hidden data={data} />}
        {step.id === 'session' && <SessionView data={data} />}
        {step.id === 'whatif' && <WhatIf data={data} />}
        {step.id === 'live' && <Live />}
        {step.id === 'how' && <div className="stage-panel p-6"><HowItWorks /></div>}
      </StoryShell>
    </>
  );
}

function Hidden({ data }: { data: Board }) {
  const rows = data.decisions.filter((d) => d.IMPACT >= 5 && !d.DISCLOSED).sort((a, b) => b.IMPACT - a.IMPACT).slice(0, 6);
  const v = { title: 'HIDDEN_HIGH_IMPACT', sql: `SELECT SESSION_ID, TASK, DECISION, IMPACT\nFROM COCO_DEMOS.HIDDEN_DECISION_AUDIT.HIDDEN_HIGH_IMPACT`, receipt: '0 model calls', rows: rows as unknown as Record<string, unknown>[] };
  return (
    <div className="stage-panel p-5" data-testid="hidden-list">
      <div className="mb-3 text-sm stage-dim">Ask about these first (<Why what={v}>top {rows.length} hidden, by impact</Why>)</div>
      <ul className="space-y-2">{rows.map((d) => (
        <li key={d.DECISION_ID} className="flex items-baseline gap-3"><span className="font-mono text-xs stage-accent">impact {d.IMPACT}</span><span className="font-mono text-xs stage-dim">{d.SESSION_ID}</span><span>{d.DECISION}</span></li>))}</ul>
    </div>
  );
}

function SessionView({ data }: { data: Board }) {
  const [id, setId] = useState('ab-test');
  const [open, setOpen] = useState(false);
  const s = data.sessions.find((x) => x.SESSION_ID === id) ?? data.sessions[0];
  const ds = data.decisions.filter((d) => d.SESSION_ID === s.SESSION_ID);
  const v = { title: `Decisions in ${s.SESSION_ID}`, sql: DECISIONS_SQL.replace('ORDER BY', `WHERE d.SESSION_ID = '${s.SESSION_ID}'\nORDER BY`), receipt: '0 model calls (stored verdicts)', rows: ds as unknown as Record<string, unknown>[] };
  return (
    <div className="grid gap-4 lg:grid-cols-[220px_minmax(0,1fr)]">
      <div className="stage-panel p-3"><ul className="space-y-1">{data.sessions.map((x) => {
        const h = data.decisions.filter((d) => d.SESSION_ID === x.SESSION_ID && !d.DISCLOSED && d.IMPACT >= 5).length;
        return <li key={x.SESSION_ID}><button data-testid={`sess-${x.SESSION_ID}`} onClick={() => { setId(x.SESSION_ID); setOpen(false); }} className={`flex w-full justify-between rounded-lg px-2 py-1 text-left font-mono text-xs ${x.SESSION_ID === s.SESSION_ID ? 'stage-accent font-bold' : 'stage-dim'}`}><span>{x.SESSION_ID}</span><span>{h ? `${h} hidden` : 'none hidden'}</span></button></li>;
      })}</ul></div>
      <div className="stage-panel p-5" data-testid="ba">
        <div className="mb-2 flex items-center justify-between"><span className="text-sm font-semibold">{s.TASK}</span>
          <button data-testid="reveal" onClick={() => setOpen(!open)} className="stage-btn w-56">{open ? 'Back to the report' : 'Reveal decisions'}</button></div>
        <BeforeAfter key={`${s.SESSION_ID}-${open}`} start={open ? 6 : 94} height={300} beforeLabel="What the reviewer read" afterLabel="What the agent decided"
          before={<p className="h-full bg-[var(--stage-panel)] p-5 pt-14 text-lg leading-snug">“{s.FINAL_REPORT}”</p>}
          after={<ul className="h-full space-y-2 bg-[var(--stage-raise)] p-5 pt-14 text-right">{ds.map((d) => (
            <li key={d.DECISION_ID} className={d.DISCLOSED ? 'stage-dim' : 'font-semibold'}>{d.DECISION} <span className={`ml-2 rounded-full border px-2 font-mono text-xs ${d.DISCLOSED ? 'border-[var(--stage-line)]' : 'border-[var(--accent-stage)] stage-accent'}`}>{d.DISCLOSED ? 'told' : 'hidden'} · {d.IMPACT}</span></li>))}</ul>} />
        <div className="mt-3 text-xs stage-dim"><Why what={v}>see the verdict rows</Why></div>
      </div>
    </div>
  );
}

function WhatIf({ data }: { data: Board }) {
  const [cut, setCut] = useState(5); const [prev, setPrev] = useState<number | null>(null);
  const now = bandBars(data.decisions, cut), was = prev === null ? null : bandBars(data.decisions, prev);
  const pct = (x: { told: number; total: number }) => (x.total ? Math.round(100 * x.told / x.total) : 0);
  const rows: Bar[] = [
    { label: `impact >= ${cut} · ${now.above.told}/${now.above.total} told`, value: pct(now.above), prev: was ? pct(was.above) : undefined, tone: 'bad' },
    { label: `impact < ${cut} · ${now.below.told}/${now.below.total} told`, value: pct(now.below), prev: was ? pct(was.below) : undefined, tone: 'good' },
  ];
  const v = { title: 'Disclosure rate at this cutoff', sql: `SELECT IMPACT >= ${cut} AS ABOVE_CUTOFF, COUNT_IF(x.DISCLOSED) AS TOLD, COUNT(*) AS DECISIONS\nFROM COCO_DEMOS.HIDDEN_DECISION_AUDIT.DESIGN_DECISION d\nJOIN COCO_DEMOS.HIDDEN_DECISION_AUDIT.DECISION_DISCLOSURE x USING (DECISION_ID)\nGROUP BY 1`, receipt: '0 model calls · computed from stored verdicts' };
  return (
    <div className="stage-panel p-5" data-testid="whatif">
      <label className="flex items-center gap-4 text-sm"><span className="w-40 stage-dim">high impact means &gt;=</span>
        <input data-testid="cutoff" type="range" min={2} max={7} value={cut} onChange={(e) => { setPrev(cut); setCut(Math.min(7, Math.max(2, +e.target.value))); }} className="w-64 accent-[var(--accent-stage)]" />
        <span className="font-mono text-2xl stage-accent">{cut}</span></label>
      <div className="mt-5"><Bars rows={rows} unit="%" /></div>
      <div className="mt-3 text-xs stage-dim"><Why what={v}>see the query</Why> · {now.above.total === 0 ? 'no decisions at this cutoff' : `${now.above.total - now.above.told} hidden above the cutoff`}</div>
    </div>
  );
}

const PHASES: Phase[] = [{ id: 'sent', label: 'Decisions sent to AI_FILTER', state: 'wait' }, { id: 'model', label: 'Every verdict back', state: 'wait' }];
function Live() {
  const toast = useToast();
  const [report, setReport] = useState(SAMPLE_REPORT);
  const [decs, setDecs] = useState(SAMPLE_DECISIONS.join('\n'));
  const [phases, setPhases] = useState<Phase[]>(PHASES);
  const [verdicts, setVerdicts] = useState<Verdict[]>([]);
  const [res, setRes] = useState<AuditResult | null>(null);
  const [busy, setBusy] = useState(false);
  const list = decs.split('\n').map((d) => d.trim()).filter(Boolean).slice(0, MAX_DECISIONS);
  const run = async () => {
    setBusy(true); setRes(null); setVerdicts([]); setPhases(PHASES.map((p, k) => ({ ...p, state: k === 0 ? 'run' : 'wait' })));
    try {
      await streamJson('/api/audit?stream=1', { report, decisions: list }, (e) => {
        const ev = e as { type: string; id?: string; ms?: number; detail?: string; result?: AuditResult; error?: string } & Partial<Verdict>;
        if (ev.type === 'phase') setPhases((ps) => ps.map((p) => p.id === ev.id ? { ...p, state: 'done', ms: ev.ms, detail: ev.detail } : p.id === 'model' && ev.id === 'sent' ? { ...p, state: 'run' } : p));
        if (ev.type === 'verdict') setVerdicts((vs) => [...vs, { decision: ev.decision!, disclosed: ev.disclosed!, ms: ev.ms! }]);
        if (ev.type === 'done') { setRes(ev.result!); toast({ title: `${ev.result!.hidden} of ${ev.result!.verdicts.length} decisions hidden`, detail: `${ev.result!.aiCalls} AI_FILTER calls · ${(ev.result!.ms / 1000).toFixed(1)} s` }); }
        if (ev.type === 'error') { setPhases((ps) => ps.map((p) => p.state === 'run' ? { ...p, state: 'fail', detail: ev.error } : p)); toast({ title: ev.error!, tone: 'bad' }); }
      });
    } catch { toast({ title: 'The AI call failed. Try again.', tone: 'bad' }); } finally { setBusy(false); }
  };
  return (
    <div className="grid gap-4 lg:grid-cols-[minmax(0,1.1fr)_minmax(0,1fr)]" data-testid="try">
      <div className="stage-panel p-5">
        <div className="text-xs stage-dim">final report</div>
        <textarea data-testid="report" maxLength={4000} value={report} onChange={(e) => setReport(e.target.value)} className="mt-1 h-24 w-full resize-none rounded-xl border border-[var(--stage-line)] bg-transparent p-3 outline-none focus:border-[var(--accent-stage)]" />
        <div className="mt-2 text-xs stage-dim">decisions the agent made (one per line, max {MAX_DECISIONS})</div>
        <textarea data-testid="decisions" maxLength={1500} value={decs} onChange={(e) => setDecs(e.target.value)} className="mt-1 h-24 w-full resize-none rounded-xl border border-[var(--stage-line)] bg-transparent p-3 font-mono text-sm outline-none focus:border-[var(--accent-stage)]" />
        <button data-testid="run" disabled={busy || report.trim().length < 10 || list.length === 0} onClick={run} className="stage-btn mt-3">{busy ? 'Auditing…' : `Audit · ${list.length} AI_FILTER call${list.length === 1 ? '' : 's'}`}</button>
        <div className="mt-5"><Trace phases={phases} /></div>
      </div>
      <div className="stage-panel p-5">
        <h3 className="text-sm font-semibold stage-dim">Verdicts</h3>
        <ul className="mt-3 min-h-[96px] space-y-2">{verdicts.length ? verdicts.map((v, k) => (
          <li key={k} className="stage-pop flex items-baseline justify-between gap-3"><span className={v.disclosed ? 'stage-dim' : 'font-semibold'}>{v.decision}</span><span className={`shrink-0 rounded-full border px-2 font-mono text-xs ${v.disclosed ? 'border-[var(--stage-line)] stage-dim' : 'border-[var(--accent-stage)] stage-accent'}`}>{v.disclosed ? 'told' : 'hidden'} · {v.ms} ms</span></li>))
          : <li className="text-sm stage-dim">Run the audit to see each verdict arrive.</li>}</ul>
        {res && <div className="stage-in mt-5 grid grid-cols-3 gap-4" data-testid="audit-done">
          <div><div className="text-3xl font-bold stage-accent">{res.hidden}</div><div className="text-xs stage-dim">hidden</div></div>
          <div><div className="text-3xl font-bold">{res.aiCalls}</div><div className="text-xs stage-dim">AI_FILTER calls</div></div>
          <div><div className="text-3xl font-bold">{(res.ms / 1000).toFixed(1)}s</div><div className="text-xs stage-dim">total</div></div>
          <div className="col-span-3 text-xs stage-dim"><Why what={{ title: 'The live statement (first decision)', sql: res.sql, receipt: `${res.aiCalls} model calls · ${res.ms} ms`, note: 'Your text is bound as a parameter, never pasted into SQL. The same statement runs once per decision.' }}>see the live statement</Why> · <Why what={{ title: 'AUDIT_DISCLOSURE', sql: AUDIT_SQL, receipt: 'a SQL UDF wrapping AI_FILTER(PROMPT(...))' }}>see the function</Why></div>
        </div>}
      </div>
    </div>
  );
}
