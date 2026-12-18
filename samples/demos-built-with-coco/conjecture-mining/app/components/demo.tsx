'use client';
import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { MODELS, SCOREBOARD_SQL, VERDICTS_SQL, CORRELATION_SQL, type Model } from '@/lib/domain';
import { streamJson } from '@/lib/ndjson';
import { StoryShell, toggleTheme, useStep, type Step } from '@/components/stage/shell';
import { startTour, type Tour } from '@/components/stage/tour';
import { ErrorState } from '@/components/stage/error';
import { openArch, type Arch } from '@/components/stage/arch';
import { CountUp, OutcomeHero } from '@/components/stage/hero';
import { InspectorProvider, Why } from '@/components/stage/inspector';
import { Bars, type Bar } from '@/components/stage/bars';
import { Trace, type Phase } from '@/components/stage/trace';
import { Flow, type FlowNode } from '@/components/stage/flow';
import { BeforeAfter } from '@/components/stage/compare';
import { CommandPalette, Toaster, useToast, type Action } from '@/components/stage/palette';

type V = { CALL_ID: string; MODEL: string; LENS_ID: string; GENE: string; DIRECTION: string; RATIONALE: string; R: number; N: number; CONFIRMED: boolean };
type Score = { MODEL: string; CALLS: number; CONJECTURES: number; CONFIRMED: number; LEADS: number; DEAD_ENDS: number; TOKENS: number; LEADS_PER_M_TOKENS: number };
type Board = { scoreboard: Score[]; verdicts: V[]; correlation: { GENE: string; R: number; N: number }[] };
type LiveV = { gene: string; direction: string; rationale: string; r: number; n: number; confirmed: boolean };
type LiveResult = { model: string; verdicts: LiveV[]; tokens: { prompt: number; completion: number } | null; aiCalls: number; ms: number; modelMs: number; sql: string };

export const ACCENT = '#f472b6';
// Lens names as seeded in COCO_DEMOS.CONJECTURE_MINING.LENSES
export const LENSES: Record<string, string> = { L1: 'drug uptake and transport', L2: 'cell metabolism and energy', L3: 'what the literature says matters most', L4: 'overlooked genes nobody has studied' };
const STEPS: Step[] = [
  { id: 'outcome', title: 'The data said no 10 times', body: 'An AI agent team read 12 gene notes and proposed 24 conjectures about what drives drug response. One CORR over 240 samples checked every one.' },
  { id: 'team', title: 'Who found what', body: '4 agents with different lenses, 2 models each. Click any conjecture to see the model\u2019s claim next to the data\u2019s answer.' },
  { id: 'bar', title: 'Raise the bar', body: 'How strong must a correlation be to count as a lead? Move the bar: the stored conjectures are re-graded in SQL with no model calls.' },
  { id: 'live', title: 'Send your own agent', body: 'Give an agent a lens. One live AI_COMPLETE call proposes conjectures, then the data grades them in the same request.' },
  { id: 'how', title: 'How it works', body: 'AI_COMPLETE with a JSON schema writes conjectures as rows; a CORR view over the samples and a dynamic table decide which are leads.' },
];
export const NODES: FlowNode[] = [
  { id: 'gn', label: 'GENE_NOTES', short: 'NOTES', sub: 'table · 12 notes', kind: 'table', col: 0, row: 0 },
  { id: 'ln', label: 'LENSES', short: 'LENSES', sub: 'table · 4 agent lenses', kind: 'table', col: 0, row: 1 },
  { id: 'ac', label: 'AI_COMPLETE', short: 'AI_COMP', sub: 'PROPOSE_CONJECTURES · JSON schema', kind: 'ai', col: 1, row: 0 },
  { id: 'cj', label: 'CONJECTURES', short: 'CONJ', sub: 'table · 24 from 8 calls', kind: 'table', col: 2, row: 0 },
  { id: 'ex', label: 'EXPRESSION', short: 'EXPR', sub: 'table · 240 samples × 12 genes', kind: 'table', col: 0, row: 2 },
  { id: 'gc', label: 'GENE_CORRELATION', short: 'CORR', sub: 'view · CORR vs DRUG_RESPONSE', kind: 'logic', col: 1, row: 2 },
  { id: 'cv', label: 'CONJECTURE_VERDICTS', short: 'VERDICTS', sub: 'dynamic table · sign + |r| ≥ 0.3', kind: 'logic', col: 2, row: 1 },
  { id: 'sb', label: 'LEAD_SCOREBOARD', short: 'BOARD', sub: 'view · leads per M tokens', kind: 'logic', col: 3, row: 1 },
  { id: 'app', label: 'This app', short: 'APP', sub: 'Next.js, local', kind: 'app', col: 3, row: 0 },
];
const EDGES: ([string, string] | [string, string, 'both'])[] = [['gn', 'ac'], ['ln', 'ac'], ['ac', 'cj'], ['cj', 'cv'], ['ex', 'gc'], ['gc', 'cv'], ['cv', 'sb'], ['sb', 'app'], ['app', 'ac', 'both']];
const ACTIVE: Record<string, string[]> = {
  outcome: ['ac', 'cj', 'gc', 'cv', 'sb'], team: ['ln', 'ac', 'cj', 'cv'], bar: ['cv', 'sb', 'app'], live: ['gn', 'ac', 'gc', 'app'], how: NODES.map((n) => n.id),
};
const ARCH: Arch = {
  nodes: NODES, edges: EDGES as [string, string][], active: ACTIVE,
  overview: {
    input: <>12 gene notes (some true, some red herrings), 4 agent lenses, and 240 synthetic cell lines with 12 gene levels and a drug-response score.</>,
    snowflake: <>8 <b>AI_COMPLETE</b> calls (2 models × 4 lenses) return 24 conjectures as JSON rows. A <b>CORR</b> view over the samples and the <b>CONJECTURE_VERDICTS</b> dynamic table decide each one.</>,
    output: <>14 conjectures confirmed, 10 dead ends, all 3 real drivers found: leads per million tokens for each model.</>,
  },
  strip: [
    { label: 'GENE_NOTES', sub: '12 notes · 4 lenses' }, { label: 'AI_COMPLETE', sub: '24 conjectures' }, { label: 'CORR', sub: '240 samples' },
    { label: 'CONJECTURE_VERDICTS', sub: 'dynamic table' }, { label: 'LEAD_SCOREBOARD', sub: 'leads per M tokens' },
  ],
};
const TOUR: Tour = {
  team: [{ click: '[data-testid="chip-claude-haiku-4-5-L4-HOLB"]', say: 'Only the agent told to look at overlooked genes found HOLB, a real driver with a dull note.', wait: 2600 },
    { click: '[data-testid="chip-claude-haiku-4-5-L3-SULF9"]', say: 'The most-cited gene in the notes: proposed 4 times, r = 0.06. The data said no every time.', wait: 2600 }],
  bar: [{ set: '[data-testid="bar-slider"]', value: '0.45', say: 'Demand a stronger correlation: TMB4 drops out and the lead count falls, re-graded in SQL.', waitFor: '[data-testid="bar-done"]', wait: 2800 },
    { set: '[data-testid="bar-slider"]', value: '0.3', say: 'Back to 0.3.', wait: 900 }],
  live: [{ click: '[data-testid="run"]', say: 'One live AI_COMPLETE call proposes conjectures; the same request grades them against the data.', waitFor: '[data-testid="live-result"]', wait: 2500 }],
};
const SAMPLE_LENSES = ['genes that pump drugs out of the cell', 'genes nobody has studied much', 'whatever the reviews say matters most'];

const num = (s: Score): Score => ({ ...s, CALLS: +s.CALLS, CONJECTURES: +s.CONJECTURES, CONFIRMED: +s.CONFIRMED, LEADS: +s.LEADS, DEAD_ENDS: +s.DEAD_ENDS, TOKENS: +s.TOKENS, LEADS_PER_M_TOKENS: +s.LEADS_PER_M_TOKENS });
const yes = (x: unknown) => x === true || x === 'true';
export function summarize(vs: Pick<V, 'GENE' | 'CONFIRMED'>[]) {
  const confirmed = vs.filter((v) => yes(v.CONFIRMED)).length;
  const leads = new Set(vs.filter((v) => yes(v.CONFIRMED)).map((v) => v.GENE));
  const counts: Record<string, number> = {};
  vs.forEach((v) => (counts[v.GENE] = (counts[v.GENE] ?? 0) + 1));
  return { total: vs.length, confirmed, deadEnds: vs.length - confirmed, leads: [...leads].sort(), counts };
}
const arrow = (d: string) => (d === 'up' ? '↑' : '↓');

export function HowItWorks({ active }: { active?: string[] }) {
  return <Flow nodes={NODES} edges={EDGES as [string, string][]} active={active ?? NODES.map((n) => n.id)} />;
}

export default function Demo() {
  return <Toaster><InspectorProvider><Stage /></InspectorProvider></Toaster>;
}

function Stage() {
  const { i, step, go } = useStep(STEPS);
  const [data, setData] = useState<Board | null>(null);
  const [err, setErr] = useState('');
  useEffect(() => { fetch('/api/board').then((r) => r.json()).then((x) => (x.error ? setErr(x.error) : setData(x))).catch(() => setErr('Could not load the stored results.')); }, []);
  const actions: Action[] = useMemo(() => [
    ...STEPS.map((s, k) => ({ id: s.id, label: `Go to: ${s.title}`, hint: String(k + 1), run: () => go(k) })),
    { id: 'arch', label: 'Open the architecture', hint: 'A', run: openArch },
    { id: 'tour', label: 'Play the tour (presenter mode)', run: startTour },
    { id: 'theme', label: 'Switch light / dark theme', run: toggleTheme },
    { id: 'live', label: 'Send your own agent', run: () => go(3) },
  ], [go]);

  if (err) return <ErrorState error={err} accent={ACCENT} />;
  if (!data) return <div className="stage grid min-h-screen place-items-center stage-dim" data-testid="loading" style={{ ['--accent-stage' as string]: ACCENT }}>Loading stored conjectures…</div>;
  const s = summarize(data.verdicts);
  const sv = { title: 'CONJECTURE_VERDICTS', sql: VERDICTS_SQL, rows: data.verdicts as unknown as Record<string, unknown>[], note: 'Each row is one model conjecture joined to the data\u2019s Pearson r over 240 samples. CONFIRMED = the sign matches and |r| ≥ 0.3.' };
  const sb = { title: 'LEAD_SCOREBOARD', sql: SCOREBOARD_SQL, rows: data.scoreboard as unknown as Record<string, unknown>[], note: 'Tokens are the real prompt + completion tokens from AI_COMPLETE show_details, summed per model over its 4 calls.' };
  const sulf = s.counts['SULF9'] ?? 0;

  return (
    <>
      <CommandPalette actions={actions} />
      <StoryShell kicker="Conjecture mining" title="Models propose. The data decides." accent={ACCENT} steps={STEPS} i={i} go={go} arch={ARCH} tour={TOUR}
        hero={step.id === 'outcome' ? (
          <OutcomeHero eyebrow="The outcome" big={<><CountUp value={s.deadEnds} /> dead ends</>}
            claim={<>caught out of <Why what={sv}>{s.total} AI conjectures</Why>, before anyone ran an experiment. <Why what={sv}>{s.confirmed} survived</Why>, covering <Why what={sv}>all {s.leads.length} real drivers</Why>. The most-cited gene was proposed <Why what={sv}>{sulf} times</Why> and failed every time.</>}
            compare={[{ label: 'proposed by 8 AI_COMPLETE calls', value: s.total, display: `${s.total} conjectures`, tone: 'dim' }, { label: 'confirmed by CORR over 240 samples', value: s.confirmed, display: `${s.confirmed} confirmed`, tone: 'good' }]}
            foot="Click any underlined number for the SQL behind it." />) : undefined}>
        {step.id === 'outcome' && <Outcome board={data} sb={sb} />}
        {step.id === 'team' && <Team verdicts={data.verdicts} />}
        {step.id === 'bar' && <Threshold scoreboard={data.scoreboard.map(num)} />}
        {step.id === 'live' && <Live />}
        {step.id === 'how' && <div className="stage-panel p-6"><HowItWorks /></div>}
      </StoryShell>
    </>
  );
}

function Outcome({ board, sb }: { board: Board; sb: Parameters<typeof Why>[0]['what'] }) {
  return (
    <div className="grid gap-4 md:grid-cols-2">
      {board.scoreboard.map(num).map((s) => (
        <div key={s.MODEL} className="stage-panel p-5" data-testid={`model-${s.MODEL}`}>
          <div className="font-mono text-sm font-semibold">{s.MODEL}</div>
          <div className="mt-4 grid grid-cols-3 gap-4">
            {[['real leads', `${s.LEADS}`], ['confirmed', `${s.CONFIRMED}/${s.CONJECTURES}`], ['leads per M tokens', s.LEADS_PER_M_TOKENS.toFixed(0)]].map(([l, v]) => (
              <div key={l}><div className="text-3xl font-bold tabular-nums"><Why what={sb}>{v}</Why></div><div className="mt-1 text-xs stage-dim">{l}</div></div>))}
          </div>
          <div className="mt-4 text-xs stage-dim">{s.CALLS} calls · {s.TOKENS.toLocaleString()} tokens · {s.DEAD_ENDS} distinct dead-end genes</div>
        </div>))}
    </div>
  );
}

function Team({ verdicts }: { verdicts: V[] }) {
  const [sel, setSel] = useState<V | null>(verdicts.find((v) => v.GENE === 'HOLB') ?? verdicts[0]);
  return (
    <div className="grid gap-4 xl:grid-cols-[minmax(0,1.2fr)_minmax(0,1fr)]">
      <div className="stage-panel p-5" data-testid="team">
        <div className="grid grid-cols-[minmax(0,1.1fr)_minmax(0,1fr)_minmax(0,1fr)] gap-2 text-sm">
          <span className="text-xs stage-dim">agent lens</span>{MODELS.map((m) => <span key={m} className="font-mono text-xs stage-dim">{m}</span>)}
          {Object.entries(LENSES).map(([id, lens]) => [
            <span key={id} className="pr-2 text-sm">{lens}</span>,
            ...MODELS.map((m) => (
              <div key={id + m} className="flex flex-wrap gap-1.5">
                {verdicts.filter((v) => v.LENS_ID === id && v.MODEL === m).map((v) => {
                  const ok = yes(v.CONFIRMED), on = sel?.CALL_ID === v.CALL_ID && sel?.GENE === v.GENE;
                  return <button key={v.GENE} data-testid={`chip-${m}-${id}-${v.GENE}`} onClick={() => setSel(v)}
                    className={`rounded-full border px-2.5 py-0.5 font-mono text-xs ${ok ? 'border-[var(--accent-stage)] stage-accent' : 'border-[var(--stage-line)] stage-dim line-through'} ${on ? 'ring-2 ring-[var(--accent-stage)]' : ''}`}>{v.GENE} {arrow(v.DIRECTION)}</button>;
                })}
              </div>)),
          ])}
        </div>
        <div className="mt-4 text-xs stage-dim">accent = confirmed by the data · struck through = rejected</div>
      </div>
      {sel && (
        <div className="stage-panel p-5" data-testid="detail">
          <div className="mb-3 font-mono text-sm font-bold">{sel.GENE} {arrow(sel.DIRECTION)} <span className="stage-dim">· {sel.MODEL} · {LENSES[sel.LENS_ID]}</span></div>
          <BeforeAfter beforeLabel="The model said" afterLabel="The data says" height={240}
            before={<div className="max-w-[47%] px-4 pb-4 pt-12"><div className="text-xs stage-dim">conjecture</div><p className="mt-2 text-sm leading-snug">“{sel.RATIONALE}”</p></div>}
            after={<div className="ml-auto max-w-[47%] px-4 pb-4 pt-12 text-right"><div className="text-xs stage-dim">CORR over {sel.N} samples</div><div className={`mt-2 whitespace-nowrap text-3xl font-bold tabular-nums ${yes(sel.CONFIRMED) ? 'stage-accent' : 'text-[var(--bad)]'}`}>r = {(+sel.R).toFixed(2)}</div><div className="mt-1 text-sm">{yes(sel.CONFIRMED) ? 'confirmed: a lead' : 'rejected: a dead end'}</div></div>} />
          <div className="mt-3 text-xs stage-dim"><Why what={{ title: 'The data\u2019s answer', sql: CORRELATION_SQL, receipt: '0 model calls', note: 'Pearson r between each gene\u2019s level and the drug-response score.' }}>see the SQL that decides</Why></div>
        </div>)}
    </div>
  );
}

function Threshold({ scoreboard }: { scoreboard: Score[] }) {
  const toast = useToast();
  const [t, setT] = useState(0.3);
  const base = Object.fromEntries(scoreboard.map((s) => [s.MODEL, { LEADS: s.LEADS, CONFIRMED: s.CONFIRMED }]));
  const [rows, setRows] = useState<Record<string, { LEADS: number; CONFIRMED: number }>>(base);
  const [prev, setPrev] = useState<Record<string, { LEADS: number; CONFIRMED: number }> | null>(null);
  const [busy, setBusy] = useState(false);
  const [sql, setSql] = useState('');
  const rowsRef = useRef(rows); rowsRef.current = rows;
  const first = useRef(true);
  useEffect(() => { if (first.current) { first.current = false; return; } const h = setTimeout(() => regrade(t), 250); return () => clearTimeout(h); }, [t]); // eslint-disable-line react-hooks/exhaustive-deps
  const regrade = useCallback(async (x: number) => {
    setBusy(true);
    const r = await (await fetch('/api/threshold', { method: 'POST', body: JSON.stringify({ t: x }) })).json();
    if (r.error) toast({ title: r.error, tone: 'bad' });
    else {
      setPrev(rowsRef.current); setRows(Object.fromEntries(r.rows.map((o: Record<string, unknown>) => [o.MODEL, { LEADS: +(o.LEADS as number), CONFIRMED: +(o.CONFIRMED as number) }]))); setSql(r.sql);
      toast({ title: `Re-graded at |r| ≥ ${r.t}`, detail: `1 SELECT in ${r.ms} ms · 0 model calls` });
    }
    setBusy(false);
  }, [toast]);
  const bars: Bar[] = MODELS.flatMap((m) => [
    { label: `${m} · real leads`, value: rows[m]?.LEADS ?? 0, prev: prev?.[m]?.LEADS },
    { label: `${m} · confirmed conjectures`, value: rows[m]?.CONFIRMED ?? 0, prev: prev?.[m]?.CONFIRMED },
  ]);
  return (
    <div className="grid gap-4 lg:grid-cols-[minmax(0,0.8fr)_minmax(0,1.2fr)]" data-testid="bar">
      <div className="stage-panel p-5">
        <h3 className="font-semibold">Lead bar: |r| ≥ <span className="font-mono stage-accent" data-testid="bar-value">{t.toFixed(2)}</span></h3>
        <input data-testid="bar-slider" type="range" role="slider" min={0.1} max={0.6} step={0.05} value={t} className="mt-4 w-full accent-[var(--accent-stage)]"
          onChange={(e) => setT(+e.target.value)} />
        <div className="mt-2 flex justify-between font-mono text-xs stage-dim"><span>0.10</span><span>0.60</span></div>
        <p className="mt-4 text-sm stage-dim">The data: ORX2 r = 0.51, HOLB r = 0.47, TMB4 r = −0.40. Every other gene is within ±0.07.</p>
      </div>
      <div className="stage-panel p-5">
        <div className="mb-4 flex items-center justify-between"><h3 className="font-semibold">Leads per model</h3>
          <span className="font-mono text-xs stage-accent" data-testid={busy ? 'bar-busy' : 'bar-done'}>{busy ? 'SELECT … FROM CONJECTURE_VERDICTS…' : 'model calls for this re-grade: 0'}</span></div>
        <Bars rows={bars} />
        {sql && <div className="mt-4 text-xs stage-dim"><Why what={{ title: 'What just ran', sql, receipt: '0 model calls', note: 'The conjectures are stored rows; only the bar changes.' }}>see what just ran</Why></div>}
      </div>
    </div>
  );
}

const PHASES: Phase[] = [
  { id: 'sent', label: 'Statement sent to Snowflake', state: 'wait' },
  { id: 'model', label: 'Model proposed conjectures', state: 'wait' },
  { id: 'verify', label: 'Data graded them (CORR)', state: 'wait' },
];

function Live() {
  const toast = useToast();
  const [lens, setLens] = useState(SAMPLE_LENSES[1]);
  const [model, setModel] = useState<Model>('claude-haiku-4-5');
  const [phases, setPhases] = useState<Phase[]>(PHASES);
  const [proposed, setProposed] = useState<{ gene: string; direction: string }[] | null>(null);
  const [res, setRes] = useState<LiveResult | null>(null);
  const [busy, setBusy] = useState(false);
  const run = async () => {
    setBusy(true); setRes(null); setProposed(null);
    setPhases(PHASES.map((p, k) => ({ ...p, state: k === 0 ? 'run' : 'wait' })));
    const order = PHASES.map((p) => p.id);
    try {
      await streamJson('/api/mine?stream=1', { lens, model }, (e) => {
        const ev = e as { type: string; id?: string; ms?: number; detail?: string; list?: { gene: string; direction: string }[]; result?: LiveResult; error?: string };
        if (ev.type === 'phase') setPhases((ps) => ps.map((p) => p.id === ev.id ? { ...p, state: 'done', ms: ev.ms, detail: ev.detail }
          : order.indexOf(p.id) === order.indexOf(ev.id!) + 1 ? { ...p, state: 'run' } : p));
        if (ev.type === 'proposed') setProposed(ev.list!);
        if (ev.type === 'done') { setRes(ev.result!); toast({ title: `${ev.result!.verdicts.filter((v) => v.confirmed).length} of ${ev.result!.verdicts.length} confirmed`, detail: `1 model call · ${(ev.result!.ms / 1000).toFixed(1)} s` }); }
        if (ev.type === 'error') { setPhases((ps) => ps.map((p) => p.state === 'run' ? { ...p, state: 'fail', detail: ev.error } : p)); toast({ title: ev.error!, tone: 'bad' }); }
      });
    } catch { toast({ title: 'The AI call failed. Try again.', tone: 'bad' }); }
    finally { setBusy(false); }
  };
  return (
    <div className="grid gap-4 lg:grid-cols-[minmax(0,1.1fr)_minmax(0,1fr)]" data-testid="try">
      <div className="stage-panel p-5">
        <div className="flex flex-wrap gap-2">{SAMPLE_LENSES.map((s, k) => (
          <button key={k} onClick={() => setLens(s)} className={`rounded-full border px-3 py-1 text-xs ${lens === s ? 'border-[var(--accent-stage)] stage-accent' : 'border-[var(--stage-line)] stage-dim'}`}>lens {k + 1}</button>))}</div>
        <textarea data-testid="lens" maxLength={400} value={lens} onChange={(e) => setLens(e.target.value)}
          className="mt-3 h-20 w-full resize-none rounded-xl border border-[var(--stage-line)] bg-black/30 p-3 text-base outline-none focus:border-[var(--accent-stage)]" />
        <div className="mt-3 flex flex-wrap items-center gap-3">
          <div className="inline-flex rounded-xl border border-[var(--stage-line)] p-1">{MODELS.map((m) => (
            <button key={m} data-testid={`model-pick-${m}`} onClick={() => setModel(m)}
              className={`rounded-lg px-3 py-1.5 font-mono text-xs font-medium ${model === m ? 'bg-[var(--accent-stage)] text-[#0a0c10]' : 'stage-dim'}`}>{m}</button>))}</div>
          <button data-testid="run" disabled={busy || lens.trim().length < 3} onClick={run} className="stage-btn">{busy ? 'Mining…' : 'Mine + verify'}</button>
        </div>
        <div className="mt-5"><Trace phases={phases} /></div>
      </div>
      <div className="stage-panel p-5">
        <h3 className="text-sm font-semibold stage-dim">Conjectures, graded</h3>
        <div className="mt-3 min-h-[120px] space-y-2">
          {res ? res.verdicts.map((v, n) => (
            <div key={v.gene + n} className="stage-pop flex items-baseline justify-between gap-3 border-b border-[var(--stage-line)] pb-2" style={{ animationDelay: `${n * 80}ms` }}>
              <div className="min-w-0"><span className={`font-mono font-bold ${v.confirmed ? 'stage-accent' : 'stage-dim line-through'}`}>{v.gene} {arrow(v.direction)}</span><div className="truncate text-xs stage-dim">{v.rationale}</div></div>
              <div className="shrink-0 text-right"><div className={`font-mono text-lg tabular-nums ${v.confirmed ? 'stage-accent' : 'text-[var(--bad)]'}`}>r = {v.r.toFixed(2)}</div><div className="text-xs stage-dim">{v.confirmed ? 'lead' : 'dead end'}</div></div>
            </div>))
            : proposed ? proposed.map((p) => <div key={p.gene} className="font-mono stage-dim">{p.gene} {arrow(p.direction)} · checking the data…</div>)
              : <span className="text-sm stage-dim">Run an agent to see its conjectures graded by the data.</span>}
        </div>
        {res && (
          <div className="stage-in mt-4 grid grid-cols-3 gap-4" data-testid="live-result">
            <div><div className="text-3xl font-bold stage-accent tabular-nums">{res.verdicts.filter((v) => v.confirmed).length}/{res.verdicts.length}</div><div className="text-xs stage-dim">confirmed</div></div>
            <div><div className="text-3xl font-bold tabular-nums">{res.aiCalls}</div><div className="text-xs stage-dim">model call</div></div>
            <div><div className="text-3xl font-bold tabular-nums">{(res.ms / 1000).toFixed(1)}s</div><div className="text-xs stage-dim">{res.tokens ? `${res.tokens.prompt}+${res.tokens.completion} tokens` : 'latency'}</div></div>
            <div className="col-span-3 text-xs stage-dim"><Why what={{ title: 'The live statements', sql: res.sql, receipt: `1 model call · ${res.modelMs} ms model · ${res.ms} ms total`, note: 'Your lens is bound as a parameter, never pasted into the SQL; the model name comes from a fixed allow-list.' }}>see the live statements</Why></div>
          </div>)}
      </div>
    </div>
  );
}
