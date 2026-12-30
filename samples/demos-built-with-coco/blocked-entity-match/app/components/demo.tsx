'use client';
import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { BLOCK_SQL, DECIDE_SQL, PAIRS_SQL, SCOREBOARD_SQL, blockingStats, type Pair, type Score } from '@/lib/domain';
import { streamJson } from '@/lib/ndjson';
import { StoryShell, toggleTheme, useStep, type Step } from '@/components/stage/shell';
import { startTour, type Tour } from '@/components/stage/tour';
import { ErrorState } from '@/components/stage/error';
import { openArch, type Arch } from '@/components/stage/arch';
import { CountUp, OutcomeHero } from '@/components/stage/hero';
import { InspectorProvider, Why } from '@/components/stage/inspector';
import { Bars, type Bar } from '@/components/stage/bars';
import { BeforeAfter } from '@/components/stage/compare';
import { Trace, type Phase } from '@/components/stage/trace';
import { Flow, type FlowEdge, type FlowNode } from '@/components/stage/flow';
import { CommandPalette, Toaster, useToast, type Action } from '@/components/stage/palette';

type Board = { scoreboard: Score[]; pairs: Pair[]; counts: { RECORDS: number; PAIRS: number } };
type Th = { t: number; called: number; tp: number; gold: number; ms: number; sql: string };
type Neighbour = { id: string; name: string; text: string; similarity: number; isMatch?: boolean };
type ProbeResult = { neighbours: Neighbour[]; aiCalls: number; ms: number; sql: string };

const ACCENT = '#fb7185';
const STEPS: Step[] = [
  { id: 'outcome', title: 'Every duplicate, 10× fewer model calls', body: '60 company records from CRM and billing. Asking a model about every pair is 1,770 calls. Blocking first, then asking, found all 42 duplicate pairs with 176.' },
  { id: 'block', title: 'Block first: 1,770 pairs → 116', body: 'One embedding per record, then plain SQL keeps each record’s nearest neighbours. Slide K and watch how many pairs reach the model, and how many true duplicates survive.' },
  { id: 'lookalikes', title: 'Similarity alone merges lookalikes', body: 'A bluebird dental clinic and a bluebird dental lab look alike to an embedding. Slide the cutoff: no setting finds every duplicate without merging different companies. AI_FILTER reads the records.' },
  { id: 'probe', title: 'Try a new record', body: 'Type a record the way another system would write it. One AI_EMBED finds its 3 nearest records, then 3 AI_FILTER calls decide: 4 model calls, not 60.' },
  { id: 'how', title: 'How it works', body: 'AI_EMBED once per record, VECTOR_COSINE_SIMILARITY and ROW_NUMBER in SQL for blocking, AI_FILTER on the survivors, and a dynamic table that grades it.' },
];
export const NODES: FlowNode[] = [
  { id: 'pr', label: 'PARTY_RECORD', short: 'RECORDS', sub: 'table · 60 records, 2 systems', kind: 'table', col: 0, row: 0 },
  { id: 'em', label: 'AI_EMBED', short: 'EMBED', sub: '1 call per record · 60', kind: 'ai', col: 1, row: 0 },
  { id: 're', label: 'RECORD_EMBEDDING', short: 'VECTORS', sub: 'table · VECTOR(FLOAT, 1024)', kind: 'table', col: 2, row: 0 },
  { id: 'ps', label: 'PAIR_SIMILARITY', short: 'SIMILARITY', sub: 'view · 1,770 pairs, 0 calls', kind: 'logic', col: 3, row: 0 },
  { id: 'cp', label: 'CANDIDATE_PAIR', short: 'BLOCKED', sub: 'view · top-3 neighbours · 116', kind: 'logic', col: 3, row: 1 },
  { id: 'af', label: 'AI_FILTER', short: 'AI_FILTER', sub: '1 call per candidate · 116', kind: 'ai', col: 2, row: 1 },
  { id: 'md', label: 'MATCH_DECISION', short: 'DECISIONS', sub: 'table · yes/no per pair', kind: 'table', col: 1, row: 1 },
  { id: 'gp', label: 'GOLD_PAIR', short: 'GOLD', sub: 'view · 42 true pairs', kind: 'table', col: 0, row: 1 },
  { id: 'sb', label: 'MATCH_SCOREBOARD', short: 'SCOREBOARD', sub: 'dynamic table · graded in SQL', kind: 'logic', col: 1, row: 2 },
  { id: 'app', label: 'This app', short: 'APP', sub: 'Next.js, local', kind: 'app', col: 2, row: 2 },
];
const EDGES: FlowEdge[] = [['pr', 'em'], ['em', 're'], ['re', 'ps'], ['ps', 'cp'], ['cp', 'af'], ['af', 'md'], ['md', 'sb'], ['gp', 'sb'], ['sb', 'app'], ['app', 'em', 'both']];
const ACTIVE: Record<string, string[]> = {
  outcome: ['em', 'cp', 'af', 'md', 'sb'], block: ['pr', 'em', 're', 'ps', 'cp'], lookalikes: ['ps', 'af', 'md', 'gp', 'sb'],
  probe: ['em', 're', 'af', 'app'], how: NODES.map((n) => n.id),
};
const ARCH: Arch = {
  nodes: NODES, edges: EDGES, active: ACTIVE,
  overview: {
    input: <>60 synthetic company records for 26 fictional companies, written two ways (CRM and billing), including 5 pairs of lookalike companies.</>,
    snowflake: <><b>AI_EMBED</b> once per record; <b>VECTOR_COSINE_SIMILARITY</b> and ROW_NUMBER keep each record’s 3 nearest neighbours (116 of 1,770 pairs); <b>AI_FILTER</b> decides those; a <b>dynamic table</b> grades against 42 true pairs.</>,
    output: <>All 42 duplicate pairs found with 176 model calls, 2 false merges. Similarity alone at its best cutoff: 10 false merges.</>,
  },
  strip: [
    { label: 'PARTY_RECORD', sub: '60 records' }, { label: 'AI_EMBED', sub: '60 calls' }, { label: 'CANDIDATE_PAIR', sub: '1,770 → 116 pairs' },
    { label: 'AI_FILTER', sub: '116 calls' }, { label: 'MATCH_SCOREBOARD', sub: 'dynamic table' },
  ],
};
const TOUR: Tour = {
  block: [
    { set: '[data-testid="k-slider"]', value: '1', say: 'Keep only the nearest neighbour: 35 pairs, but 8 true duplicates are lost.', wait: 2800 },
    { set: '[data-testid="k-slider"]', value: '3', say: 'Keep 3 neighbours: 116 pairs reach the model and all 42 duplicates survive.', wait: 2800 },
  ],
  lookalikes: [
    { set: '[data-testid="th-slider"]', value: '0.75', say: 'Raise the cutoff and similarity starts missing real duplicates.', waitFor: '[data-testid="th-done"]', wait: 2200 },
    { set: '[data-testid="th-slider"]', value: '0.65', say: 'Its best cutoff still merges 10 different companies. AI_FILTER merged 2.', waitFor: '[data-testid="th-done"]', wait: 2200 },
    { click: '[data-testid="pair-B07-B09"]', say: 'Click a pair: same brand, same city, different business. AI_FILTER said no.', wait: 2600 },
  ],
  probe: [{ click: '[data-testid="run"]', say: 'A misspelled billing record: one embed, 3 neighbours, 3 AI_FILTER calls. Traders: same. Logistics: different.', waitFor: '[data-testid="probe-done"]', wait: 3200 }],
};
const SAMPLES = [
  'Northwind Trdrs, Elliott Avenue West, Seattle WA, invoices@northwindtraders.com',
  'Summit Ridge Realty - Cherry Creek office, 250 Columbine St, Denver CO, finance@summitridgerealty.com',
  'BLUEBIRD DENTAL LAB INC, 7800 Shoal Creek, Austin TX, payables@bluebirdlab.com',
];
const pct = (x: number | null) => (x === null ? 'not run' : `${Math.round(x * 1000) / 10}%`);

export function HowItWorks({ active }: { active?: string[] }) {
  return <Flow nodes={NODES} edges={EDGES} active={active ?? NODES.map((n) => n.id)} />;
}
export default function Demo() {
  return <Toaster><InspectorProvider><Stage /></InspectorProvider></Toaster>;
}

function Stage() {
  const { i, step, go } = useStep(STEPS);
  const toast = useToast();
  const [data, setData] = useState<Board | null>(null);
  const [err, setErr] = useState('');
  const load = useCallback(() => fetch('/api/board').then((r) => r.json()).then((x) => (x.error ? setErr(x.error) : setData(x))).catch(() => setErr('Could not load the stored run.')), []);
  useEffect(() => { load(); }, [load]);
  const reset = useCallback(async () => {
    const x = await (await fetch('/api/reset', { method: 'POST' })).json();
    toast(x.error ? { title: x.error, tone: 'bad' } : { title: 'Probe log cleared', detail: `1 DELETE in ${x.ms} ms · 0 model calls` });
  }, [toast]);
  const actions: Action[] = useMemo(() => [
    ...STEPS.map((s, k) => ({ id: s.id, label: `Go to: ${s.title}`, hint: String(k + 1), run: () => go(k) })),
    { id: 'arch', label: 'Open the architecture', hint: 'A', run: openArch },
    { id: 'tour', label: 'Play the tour (presenter mode)', run: startTour },
    { id: 'theme', label: 'Switch light / dark theme', run: toggleTheme },
    { id: 'probe', label: 'Try a new record', run: () => go(3) },
    { id: 'reset', label: 'Reset the probe log', run: reset },
  ], [go, reset]);

  if (err) return <ErrorState error={err} accent={ACCENT} onRetry={() => { setErr(''); load(); }} />;
  if (!data) return <div className="stage grid min-h-screen place-items-center stage-dim" data-testid="loading" style={{ ['--accent-stage' as string]: ACCENT }}>Loading the stored run…</div>;
  const by = (a: string) => data.scoreboard.find((s) => s.APPROACH === a)!;
  const naive = by('naive_all_pairs'), emb = by('embedding_threshold'), ai = by('blocked_ai_filter');
  const board = { title: 'MATCH_SCOREBOARD', sql: SCOREBOARD_SQL, rows: data.scoreboard as unknown as Record<string, unknown>[], note: 'Graded in SQL against GOLD_PAIR (42 true pairs). Model calls come from RUN_LOG; the naive row is the pair count, not a run.' };

  return (
    <>
      <CommandPalette actions={actions} />
      <StoryShell kicker="Blocked semantic join" title="Find duplicates without asking about every pair" accent={ACCENT} steps={STEPS} i={i} go={go} arch={ARCH} tour={TOUR}
        hero={step.id === 'outcome' ? (
          <OutcomeHero eyebrow="The outcome" big={<><CountUp value={naive.AI_CALLS / ai.AI_CALLS} format={(n) => n.toFixed(0)} />× fewer</>}
            claim={<>model calls to find <Why what={board}>all {ai.GOLD - (ai.MISSED ?? 0)} of {ai.GOLD}</Why> duplicate pairs: <Why what={board}>{ai.AI_CALLS} instead of {naive.AI_CALLS.toLocaleString()}</Why>, with <Why what={board}>{ai.FALSE_MERGES} false merges</Why> where similarity alone made {emb.FALSE_MERGES}.</>}
            compare={[{ label: 'AI_FILTER on every pair', value: naive.AI_CALLS, display: `${naive.AI_CALLS.toLocaleString()} calls`, tone: 'dim' }, { label: 'Block, then AI_FILTER', value: ai.AI_CALLS, display: `${ai.AI_CALLS} calls`, tone: 'good' }]}
            foot="Click any underlined number for the SQL behind it." />) : undefined}>
        {step.id === 'outcome' && <Outcome rows={[emb, ai]} board={board} />}
        {step.id === 'block' && <Block pairs={data.pairs} total={data.counts.PAIRS} />}
        {step.id === 'lookalikes' && <Lookalikes pairs={data.pairs} ai={ai} />}
        {step.id === 'probe' && <Probe reset={reset} />}
        {step.id === 'how' && <div className="stage-panel p-6"><HowItWorks /><BuiltWith /></div>}
      </StoryShell>
    </>
  );
}

function Outcome({ rows, board }: { rows: Score[]; board: Parameters<typeof Why>[0]['what'] }) {
  return (
    <div className="grid gap-4 md:grid-cols-2">{rows.map((s) => {
      const good = s.APPROACH === 'blocked_ai_filter';
      return (
        <div key={s.APPROACH} className={`stage-panel p-5 ${good ? 'stage-glow' : ''}`} data-testid={`approach-${s.APPROACH}`}>
          <div className="font-mono text-sm font-semibold">{good ? 'Top-3 neighbours + AI_FILTER' : `Similarity alone, best cutoff (${s.LABEL.split('>= ')[1]})`}</div>
          <div className="mt-4 grid grid-cols-3 gap-4">
            {[['model calls', String(s.AI_CALLS)], ['duplicates found', `${s.GOLD - (s.MISSED ?? 0)} of ${s.GOLD}`], ['false merges', String(s.FALSE_MERGES)]].map(([l, v]) => (
              <div key={l}><div className={`text-3xl font-bold tabular-nums ${good && l === 'false merges' ? 'stage-accent' : ''}`}><Why what={board}>{v}</Why></div><div className="mt-1 text-xs stage-dim">{l}</div></div>))}
          </div>
          <div className="mt-4 text-xs stage-dim">precision {pct(s.PRECISION)} · recall {pct(s.RECALL)}{good ? '' : ' · cutoff picked with the answers in hand'}</div>
        </div>);
    })}</div>
  );
}

function Block({ pairs, total }: { pairs: Pair[]; total: number }) {
  const [k, setK] = useState(3);
  const prev = useRef<number | null>(null);
  const [p, setP] = useState<ReturnType<typeof blockingStats> | null>(null);
  const s = blockingStats(pairs, k);
  const gold = pairs.filter((x) => x.GOLD).length;
  const rows: Bar[] = [
    { label: 'pairs sent to the model', value: s.candidates, prev: p?.candidates },
    { label: 'true duplicates kept', value: s.goldCovered, prev: p?.goldCovered, tone: s.goldCovered === gold ? 'good' : 'bad' },
  ];
  return (
    <div className="grid gap-4 lg:grid-cols-[minmax(0,1fr)_minmax(0,1.2fr)]" data-testid="block">
      <div className="stage-panel p-5">
        <h3 className="font-semibold">Neighbours kept per record: <span className="stage-accent font-mono" data-testid="k-value">K = {k}</span></h3>
        <input type="range" min={1} max={3} step={1} value={k} data-testid="k-slider" aria-label="neighbours per record"
          onChange={(e) => { prev.current = k; setP(blockingStats(pairs, k)); setK(Number(e.target.value)); }} className="mt-4 w-full accent-[var(--accent-stage)]" />
        <div className="mt-5 grid grid-cols-3 gap-3 text-center">
          <div><div className="text-2xl font-bold tabular-nums">{total.toLocaleString()}</div><div className="text-xs stage-dim">all pairs</div></div>
          <div><div className="text-2xl font-bold tabular-nums stage-accent">{s.candidates}</div><div className="text-xs stage-dim">after blocking</div></div>
          <div><div className="text-2xl font-bold tabular-nums">{s.goldCovered} of {gold}</div><div className="text-xs stage-dim">duplicates kept</div></div>
        </div>
        <p className="mt-4 text-sm stage-dim">{s.goldCovered === gold ? `Every true duplicate is still a candidate, so the model can find them all.` : `${gold - s.goldCovered} true duplicates never reach the model at K = ${k}; nothing later can recover them.`}</p>
        <div className="mt-3 text-xs stage-dim"><Why what={{ title: 'Blocking: embed once, rank in SQL', sql: BLOCK_SQL, receipt: '60 AI_EMBED calls · similarity and ranking: 0 calls', note: 'The slider reads BEST_RANK from the stored candidates; nothing is re-run.' }}>see the blocking SQL</Why></div>
      </div>
      <div className="stage-panel p-5"><h3 className="mb-4 font-semibold">What reaches AI_FILTER</h3><Bars rows={rows} /></div>
    </div>
  );
}

function Lookalikes({ pairs, ai }: { pairs: Pair[]; ai: Score }) {
  const toast = useToast();
  const [t, setT] = useState(0.65);
  const [th, setTh] = useState<Th | null>(null);
  const [prev, setPrev] = useState<Th | null>(null);
  const [busy, setBusy] = useState(false);
  const [open, setOpen] = useState('B07-B09');
  const run = useCallback(async (v: number) => {
    setBusy(true);
    const x = await (await fetch(`/api/threshold?t=${v}`)).json();
    if (x.error) toast({ title: x.error, tone: 'bad' }); else { setTh((o) => { setPrev(o); return x; }); }
    setBusy(false);
  }, [toast]);
  useEffect(() => { run(0.65); }, [run]);
  const tricky = pairs.filter((p) => !p.GOLD && p.SIMILARITY >= 0.6).slice(0, 8);
  const sel = pairs.find((p) => `${p.A_ID}-${p.B_ID}` === open) ?? tricky[0];
  const fm = th ? th.called - th.tp : 0, missed = th ? th.gold - th.tp : 0;
  const bars: Bar[] = th ? [
    { label: 'false merges · similarity alone', value: fm, prev: prev ? prev.called - prev.tp : undefined, tone: 'bad' },
    { label: 'duplicates missed · similarity alone', value: missed, prev: prev ? prev.gold - prev.tp : undefined, tone: 'bad' },
    { label: 'false merges · AI_FILTER', value: ai.FALSE_MERGES ?? 0, tone: 'good' },
    { label: 'duplicates missed · AI_FILTER', value: ai.MISSED ?? 0, tone: 'good' },
  ] : [];
  return (
    <div className="grid gap-4 xl:grid-cols-[minmax(0,1fr)_minmax(0,1fr)]" data-testid="lookalikes">
      <div className="stage-panel p-5">
        <h3 className="font-semibold">Similarity cutoff: <span className="font-mono stage-accent">{t.toFixed(2)}</span></h3>
        <input type="range" min={0.5} max={0.95} step={0.01} value={t} data-testid="th-slider" aria-label="similarity cutoff"
          onChange={(e) => { const v = Number(e.target.value); setT(v); run(v); }} className="mt-4 w-full accent-[var(--accent-stage)]" />
        <div className="mt-5" data-testid={busy ? 'th-busy' : 'th-done'}><Bars rows={bars} /></div>
        {th && <div className="mt-3 text-xs stage-dim"><Why what={{ title: 'Similarity alone at this cutoff', sql: th.sql, receipt: `${th.ms} ms · 0 model calls`, note: 'All 1,770 pairs, graded against GOLD_PAIR.' }}>{fm === 0 ? 'no false merges' : `${fm} false merges`} and {missed === 0 ? 'no misses' : `${missed} misses`} at {th.t.toFixed(2)}: see the SQL</Why></div>}
      </div>
      <div className="stage-panel p-5" data-testid="pairs">
        <h3 className="font-semibold">Lookalike pairs (different companies)</h3>
        <div className="mt-3 flex flex-wrap gap-2">{tricky.map((p) => {
          const id = `${p.A_ID}-${p.B_ID}`;
          return <button key={id} data-testid={`pair-${id}`} onClick={() => setOpen(id)}
            className={`rounded-full border px-3 py-1 font-mono text-xs ${open === id ? 'border-[var(--accent-stage)] stage-accent' : 'border-[var(--stage-line)] stage-dim'}`}>{id} · {p.SIMILARITY.toFixed(2)}</button>;
        })}</div>
        {sel && <div className="mt-4" data-testid="pair-detail">
          <BeforeAfter beforeLabel="Similarity sees" afterLabel="AI_FILTER reads" height={230}
            before={<div className="h-full max-w-[46%] px-4 pt-14"><div className="text-4xl font-bold tabular-nums">{sel.SIMILARITY.toFixed(2)}</div><div className="mt-1 text-sm stage-dim">{sel.SIMILARITY >= 0.65 ? 'merged at the 0.65 cutoff' : 'kept apart at 0.65'}</div><div className="mt-3 truncate font-mono text-xs">{sel.A_NAME}</div><div className="truncate font-mono text-xs">{sel.B_NAME}</div></div>}
            after={<div className="ml-auto h-full max-w-[46%] px-4 pt-14 text-right"><div className={`text-4xl font-bold ${sel.IS_MATCH === sel.GOLD ? 'stage-accent' : 'text-[var(--bad)]'}`}>{sel.IS_MATCH ? 'same' : 'different'}</div><div className="mt-1 text-sm stage-dim">truth: {sel.GOLD ? 'same company' : 'different companies'}</div><div className="mt-3 text-xs stage-dim">read both full records: name, address, contact</div></div>} />
          <div className="mt-2 text-xs stage-dim"><Why what={{ title: 'The match decision', sql: DECIDE_SQL, receipt: '116 AI_FILTER calls for the whole batch', rows: [sel as unknown as Record<string, unknown>] }}>see the AI_FILTER statement</Why> · <Why what={{ title: 'Stored pairs', sql: PAIRS_SQL }}>all 116 decisions</Why></div>
        </div>}
      </div>
    </div>
  );
}

const PHASES: Phase[] = [
  { id: 'embed', label: 'AI_EMBED + rank 60 records in SQL', state: 'wait' },
  { id: 'decide', label: 'AI_FILTER on the 3 nearest', state: 'wait' },
  { id: 'log', label: 'Written to PROBE_LOG', state: 'wait' },
];
function Probe({ reset }: { reset: () => void }) {
  const toast = useToast();
  const [text, setText] = useState(SAMPLES[0]);
  const [phases, setPhases] = useState<Phase[]>(PHASES);
  const [nb, setNb] = useState<Neighbour[] | null>(null);
  const [res, setRes] = useState<ProbeResult | null>(null);
  const [busy, setBusy] = useState(false);
  const run = async () => {
    setBusy(true); setRes(null); setNb(null);
    setPhases(PHASES.map((p, k) => ({ ...p, state: k === 0 ? 'run' : 'wait' })));
    const order = PHASES.map((p) => p.id);
    try {
      await streamJson('/api/probe?stream=1', { text }, (e) => {
        const ev = e as { type: string; id?: string; ms?: number; detail?: string; neighbours?: Neighbour[]; result?: ProbeResult; error?: string };
        if (ev.type === 'phase' && ev.ms !== undefined) setPhases((ps) => ps.map((p) => p.id === ev.id ? { ...p, state: 'done', ms: ev.ms, detail: ev.detail }
          : order.indexOf(p.id) === order.indexOf(ev.id!) + 1 ? { ...p, state: 'run' } : p));
        if (ev.type === 'neighbours') setNb(ev.neighbours!);
        if (ev.type === 'done') { setRes(ev.result!); setNb(ev.result!.neighbours); const m = ev.result!.neighbours.filter((n) => n.isMatch).length;
          toast({ title: m === 0 ? 'No match: a new company' : `Matched ${m} stored record${m > 1 ? 's' : ''}`, detail: `${ev.result!.aiCalls} model calls · ${(ev.result!.ms / 1000).toFixed(1)} s · 3 rows written` }); }
        if (ev.type === 'error') { setPhases((ps) => ps.map((p) => p.state === 'run' ? { ...p, state: 'fail', detail: ev.error } : p)); toast({ title: ev.error!, tone: 'bad' }); }
      });
    } catch { toast({ title: 'The live probe failed. Try again.', tone: 'bad' }); }
    finally { setBusy(false); }
  };
  return (
    <div className="grid gap-4 lg:grid-cols-[minmax(0,1.1fr)_minmax(0,1fr)]" data-testid="probe">
      <div className="stage-panel p-5">
        <div className="flex flex-wrap items-center gap-2">{SAMPLES.map((s, k) => (
          <button key={k} onClick={() => setText(s)} className={`rounded-full border px-3 py-1 text-xs ${text === s ? 'border-[var(--accent-stage)] stage-accent' : 'border-[var(--stage-line)] stage-dim'}`}>sample {k + 1}</button>))}
          <button onClick={reset} className="ml-auto text-xs underline stage-dim" data-testid="reset">reset log</button></div>
        <textarea data-testid="record" maxLength={4000} value={text} onChange={(e) => setText(e.target.value)}
          className="mt-3 h-24 w-full resize-none rounded-xl border border-[var(--stage-line)] bg-black/20 p-3 text-base outline-none focus:border-[var(--accent-stage)]" />
        <button data-testid="run" disabled={busy || text.trim().length < 8} onClick={run} className="stage-btn mt-3">{busy ? 'Matching…' : 'Find its matches'}</button>
        <div className="mt-5"><Trace phases={phases} /></div>
      </div>
      <div className="stage-panel p-5" data-testid={res ? 'probe-done' : 'probe-wait'}>
        <h3 className="text-sm font-semibold stage-dim">3 nearest stored records</h3>
        <ul className="mt-3 min-h-[150px] space-y-2">
          {nb ? nb.map((n, k) => (
            <li key={n.id} style={{ animationDelay: `${k * 80}ms` }} className="stage-pop flex items-center gap-3 rounded-xl border border-[var(--stage-line)] p-3">
              <span className="font-mono text-xs stage-dim">{n.id}</span>
              <span className="min-w-0 flex-1 truncate text-sm">{n.name}</span>
              <span className="font-mono text-xs tabular-nums stage-dim">{n.similarity.toFixed(2)}</span>
              <span className={`w-20 text-right font-mono text-sm font-bold ${n.isMatch ? 'stage-accent' : 'stage-dim'}`}>{n.isMatch === undefined ? '…' : n.isMatch ? 'same' : 'different'}</span>
            </li>)) : <li className="text-sm stage-dim">Run a record to see its neighbours arrive.</li>}
        </ul>
        {res && <div className="stage-in mt-4 grid grid-cols-2 gap-4">
          <div><div className="text-3xl font-bold tabular-nums">{res.aiCalls}</div><div className="text-xs stage-dim">model calls (not 60)</div></div>
          <div><div className="text-3xl font-bold tabular-nums">{(res.ms / 1000).toFixed(1)}s</div><div className="text-xs stage-dim">end to end</div></div>
          <div className="col-span-2 text-xs stage-dim"><Why what={{ title: 'The live statements', sql: res.sql, receipt: `${res.aiCalls} model calls · ${res.ms} ms`, note: 'Your text is bound as a parameter, never pasted into SQL.' }}>see the live statements</Why></div>
        </div>}
      </div>
    </div>
  );
}

const BUILT = [
  ['AI_EMBED', 'https://docs.snowflake.com/en/sql-reference/functions/ai_embed'],
  ['VECTOR_COSINE_SIMILARITY', 'https://docs.snowflake.com/en/sql-reference/functions/vector_cosine_similarity'],
  ['AI_FILTER', 'https://docs.snowflake.com/en/sql-reference/functions/ai_filter'],
  ['Dynamic tables', 'https://docs.snowflake.com/en/user-guide/dynamic-tables-about'],
];
function BuiltWith() {
  return <div className="mt-6 flex flex-wrap items-center gap-2 text-xs"><span className="stage-dim">Built with</span>{BUILT.map(([l, u]) => (
    <a key={l} href={u} target="_blank" rel="noreferrer" className="rounded-full border border-[var(--stage-line)] px-3 py-1 font-mono hover:border-[var(--accent-stage)]">{l}</a>))}
    <span className="stage-dim">· 6 SQL tests + 46 app tests · built with Cortex Code</span></div>;
}
