'use client';
import { useCallback, useEffect, useMemo, useState } from 'react';
import { QUERY_IDS, MODELS, REVIEWS_SQL, SCOREBOARD_SQL, shipOutcome, type Model, type Policy, type Review, type Score } from '@/lib/domain';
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

type Board = { scoreboard: Score[]; reviews: Review[] };
const ACCENT = '#34d399';
export const STEPS: Step[] = [
  { id: 'outcome', title: 'The model said "same". Was it?', body: '12 slow queries, 2 models, 24 faster rewrites. Each model claimed its rewrite returns the same rows. A verifier in plain SQL checked every claim.' },
  { id: 'claims', title: 'Where the claims broke', body: 'Every rewrite, by query and model. Click one to compare the original and the rewrite and see what the verifier measured.' },
  { id: 'policy', title: 'Who decides what ships?', body: 'Ship on the model\'s word, or only on the verifier\'s SAME. Switch the policy and watch how many wrong rewrites reach production.' },
  { id: 'live', title: 'Try it live', body: 'Pick a query and the models. Each writes a rewrite with one AI_COMPLETE call, then CHECK_PAIR fingerprints both result sets. No model grades the model.' },
  { id: 'how', title: 'How it works', body: 'AI_COMPLETE with a JSON schema proposes; a procedure compares row counts, HASH_AGG(*) and a symmetric EXCEPT; a dynamic table keeps the scoreboard.' },
];
export const NODES: FlowNode[] = [
  { id: 'oq', label: 'ORIGINAL_QUERIES', short: 'QUERIES', sub: 'table · 12 slow queries', kind: 'table', col: 0, row: 0 },
  { id: 'ac', label: 'AI_COMPLETE', short: 'AI_COMP', sub: '2 models · JSON schema', kind: 'ai', col: 1, row: 0 },
  { id: 'rp', label: 'REWRITE_PROPOSALS', short: 'PROPOSALS', sub: 'table · 24 rewrites + claims', kind: 'table', col: 2, row: 0 },
  { id: 'od', label: 'ORDERS · CUSTOMERS', short: 'DATA', sub: 'tables · 400 + 60 rows', kind: 'table', col: 0, row: 1 },
  { id: 'cp', label: 'CHECK_PAIR', short: 'VERIFIER', sub: 'procedure · HASH_AGG + EXCEPT', kind: 'logic', col: 1, row: 1 },
  { id: 'vd', label: 'VERDICTS', short: 'VERDICTS', sub: 'table · SAME / DIFFERS', kind: 'table', col: 2, row: 1 },
  { id: 'sb', label: 'REVIEW_SCOREBOARD', short: 'SCORE', sub: 'dynamic table · per model', kind: 'logic', col: 1, row: 2 },
  { id: 'app', label: 'This app', short: 'APP', sub: 'Next.js, local', kind: 'app', col: 2, row: 2 },
];
export const EDGES: FlowEdge[] = [['oq', 'ac'], ['ac', 'rp'], ['rp', 'cp'], ['od', 'cp'], ['cp', 'vd'], ['vd', 'sb'], ['rp', 'sb'], ['sb', 'app'], ['app', 'cp', 'both']];
const ACTIVE: Record<string, string[]> = {
  outcome: ['rp', 'cp', 'vd', 'sb'], claims: ['rp', 'vd', 'app'], policy: ['rp', 'vd', 'app'], live: ['oq', 'ac', 'cp', 'od', 'app'], how: NODES.map((n) => n.id),
};
const ARCH: Arch = {
  nodes: NODES, edges: EDGES, active: ACTIVE,
  overview: {
    input: <>12 slow analytics queries over 400 synthetic orders and 60 customers, with NULLs, ties and duplicates planted.</>,
    snowflake: <><b>AI_COMPLETE</b> (claude-haiku-4-5, openai-gpt-5.4-nano) proposes 24 rewrites with a claim; the <b>CHECK_PAIR</b> procedure runs both queries and compares row count, <b>HASH_AGG(*)</b> and a symmetric EXCEPT.</>,
    output: <>A SAME / DIFFERS verdict for every rewrite and a per-model scoreboard in a dynamic table. Only SAME ships.</>,
  },
  strip: [
    { label: 'ORIGINAL_QUERIES', sub: '12 queries' }, { label: 'AI_COMPLETE', sub: 'rewrite + claim' }, { label: 'CHECK_PAIR', sub: 'HASH_AGG + EXCEPT' },
    { label: 'VERDICTS', sub: 'SAME / DIFFERS' }, { label: 'REVIEW_SCOREBOARD', sub: 'dynamic table' },
  ],
};
const TOUR: Tour = {
  claims: [{ click: '[data-testid="cell-Q01-N"]', say: 'Customers who never ordered: a NULL inside NOT IN. 0 rows before, 10 after.', wait: 3000 }],
  policy: [{ click: '[data-testid="policy-trust_claim"]', say: 'Ship on the model\'s word: 3 wrong rewrites reach production.', wait: 2500 },
    { click: '[data-testid="policy-verifier"]', say: 'Ship only on SAME: 0 wrong rewrites.', wait: 2500 }],
  live: [{ click: '[data-testid="run"]', say: 'Live: both models rewrite the NOT IN query, then the verifier checks each one.', waitFor: '[data-testid="live-result"]', wait: 2500 }],
};

export function HowItWorks({ active }: { active?: string[] }) { return <Flow nodes={NODES} edges={EDGES} active={active ?? NODES.map((n) => n.id)} />; }
export const short = (m: string) => (m.startsWith('claude') ? 'claude-haiku-4-5' : 'gpt-5.4-nano');

export default function Demo() { return <Toaster><InspectorProvider><Stage /></InspectorProvider></Toaster>; }

function Stage() {
  const { i, step, go } = useStep(STEPS);
  const [data, setData] = useState<Board | null>(null);
  const [err, setErr] = useState('');
  const [policy, setPolicy] = useState<Policy>('verifier');
  const [prevPolicy, setPrevPolicy] = useState<Policy | null>(null);
  const load = useCallback(() => fetch('/api/board').then((r) => r.json()).then((x) => (x.error ? setErr(x.error) : setData(x))).catch(() => setErr('Could not load the stored run.')), []);
  useEffect(() => { load(); }, [load]);
  const pick = useCallback((p: Policy) => { setPrevPolicy(policy); setPolicy(p); }, [policy]);
  const actions: Action[] = useMemo(() => [
    ...STEPS.map((s, k) => ({ id: s.id, label: `Go to: ${s.title}`, hint: String(k + 1), run: () => go(k) })),
    { id: 'arch', label: 'Open the architecture', hint: 'A', run: openArch },
    { id: 'tour', label: 'Play the tour (presenter mode)', run: startTour },
    { id: 'theme', label: 'Switch light / dark theme', run: toggleTheme },
    { id: 'trust', label: 'What-if: ship on the model\'s claim', run: () => { go(2); pick('trust_claim'); } },
    { id: 'verify', label: 'What-if: ship only verified rewrites', run: () => { go(2); pick('verifier'); } },
  ], [go, pick]);

  if (err) return <ErrorState error={err} accent={ACCENT} />;
  if (!data) return <div className="stage grid min-h-screen place-items-center stage-dim" data-testid="loading" style={{ ['--accent-stage' as string]: ACCENT }}>Loading the stored run…</div>;
  const claimed = data.scoreboard.reduce((a, s) => a + s.CLAIMED_SAME, 0);
  const falseClaims = data.scoreboard.reduce((a, s) => a + s.FALSE_CLAIMS, 0);
  const total = data.reviews.length;
  const board = { title: 'REVIEW_SCOREBOARD', sql: SCOREBOARD_SQL, rows: data.scoreboard as unknown as Record<string, unknown>[], receipt: `${total} proposals · ${total} AI_COMPLETE calls in the stored run · verifier: 0 model calls`, note: 'A dynamic table over REWRITE_PROPOSALS joined to VERDICTS. A false claim = the model said equivalent, the verifier said DIFFERS.' };

  return (
    <>
      <CommandPalette actions={actions} />
      <StoryShell kicker="Verifier-checked rewrites" title="Models propose, the data decides" accent={ACCENT} steps={STEPS} i={i} go={go} arch={ARCH} tour={TOUR}
        hero={step.id === 'outcome' ? (
          <OutcomeHero eyebrow="The outcome" big={<><CountUp value={falseClaims} /> of {claimed}</>}
            claim={<>&ldquo;same results&rdquo; claims were wrong, and <Why what={board}>all {falseClaims} were caught</Why> before shipping. A model checking itself would have shipped them.</>}
            compare={[{ label: 'Rewrites the models called equivalent', value: claimed, display: `${claimed}`, tone: 'dim' }, { label: 'Verified SAME by CHECK_PAIR', value: claimed - falseClaims, display: `${claimed - falseClaims}`, tone: 'good' }]}
            foot="Click any underlined number for the SQL behind it." />) : undefined}>
        {step.id === 'outcome' && <Outcome scores={data.scoreboard} board={board} />}
        {step.id === 'claims' && <Claims reviews={data.reviews} />}
        {step.id === 'policy' && <PolicyView reviews={data.reviews} policy={policy} prev={prevPolicy} pick={pick} />}
        {step.id === 'live' && <Live />}
        {step.id === 'how' && <div className="stage-panel p-6" data-testid="how"><HowItWorks /></div>}
      </StoryShell>
    </>
  );
}

function Outcome({ scores, board }: { scores: Score[]; board: Parameters<typeof Why>[0]['what'] }) {
  return (
    <div className="grid gap-4 md:grid-cols-2">{scores.map((s) => (
      <div key={s.MODEL} className="stage-panel p-5" data-testid={`score-${short(s.MODEL)}`}>
        <div className="font-mono text-sm font-semibold">{s.MODEL}</div>
        <div className="mt-4 grid grid-cols-3 gap-4">
          {[['claimed same', s.CLAIMED_SAME], ['verified same', s.VERIFIED_SAME], ['false claims', s.FALSE_CLAIMS]].map(([l, v]) => (
            <div key={String(l)}><div className={`text-3xl font-bold tabular-nums ${l === 'false claims' && Number(v) > 0 ? 'text-[var(--bad)]' : ''}`}><Why what={board}>{String(v)}</Why></div><div className="mt-1 text-xs stage-dim">{l} of {s.PROPOSALS}</div></div>))}
        </div>
      </div>))}</div>
  );
}

const tone = (r: Review) => (r.STATUS === 'SAME' ? 'border-[var(--accent-stage)] stage-accent' : 'border-[var(--bad)] text-[var(--bad)]');
function Claims({ reviews }: { reviews: Review[] }) {
  const [open, setOpen] = useState('Q12-H');
  const r = reviews.find((x) => x.PROPOSAL_ID === open) ?? reviews[0];
  return (
    <div className="grid gap-4 xl:grid-cols-[minmax(0,0.9fr)_minmax(0,1.3fr)]">
      <div className="stage-panel p-5" data-testid="grid">
        <div className="mb-3 grid grid-cols-[1fr_88px_88px] gap-2 text-xs stage-dim"><span>query</span><span>haiku-4-5</span><span>gpt-5.4-nano</span></div>
        {QUERY_IDS.map((q) => (
          <div key={q} className="grid grid-cols-[1fr_88px_88px] items-center gap-2 py-0.5">
            <span className="truncate text-sm">{q} · {reviews.find((x) => x.QUERY_ID === q)?.TITLE}</span>
            {['H', 'N'].map((m) => { const x = reviews.find((y) => y.PROPOSAL_ID === `${q}-${m}`); if (!x) return <span key={m} />;
              return <button key={m} data-testid={`cell-${x.PROPOSAL_ID}`} onClick={() => setOpen(x.PROPOSAL_ID)}
                className={`rounded-md border px-1 py-0.5 font-mono text-[11px] ${tone(x)} ${open === x.PROPOSAL_ID ? 'ring-2 ring-[var(--accent-stage)]' : ''}`}>{x.CLAIMS_EQUIVALENT ? 'claim ✓' : 'unsure'} · {x.STATUS === 'SAME' ? 'SAME' : 'DIFF'}</button>; })}
          </div>))}
      </div>
      <div className="stage-panel p-5" data-testid="detail">
        <div className="flex items-baseline justify-between gap-3">
          <div className="font-mono text-sm font-bold">{r.PROPOSAL_ID} · {r.TITLE}</div>
          <div className={`font-mono text-sm font-bold ${r.STATUS === 'SAME' ? 'stage-accent' : 'text-[var(--bad)]'}`}>{r.STATUS}</div>
        </div>
        <div className="mt-1 text-xs stage-dim">{r.MODEL} {r.CLAIMS_EQUIVALENT ? 'claimed the same rows' : 'did not claim equivalence'} · trap: {r.TRAP}</div>
        <div className="mt-3"><BeforeAfter beforeLabel="Original" afterLabel="Rewrite" height={190}
          before={<div className="h-full overflow-hidden bg-[var(--stage-raise)] p-3 text-[12px]"><Sql sql={r.ORIGINAL_SQL} /></div>}
          after={<div className="h-full overflow-hidden bg-[var(--stage-raise)] p-3 text-right text-[12px]"><Sql sql={r.REWRITE_SQL} /></div>} /></div>
        <div className="mt-4 grid grid-cols-3 gap-4" data-testid="measured">
          <div><div className="text-2xl font-bold tabular-nums">{r.ORIG_ROWS ?? '—'}</div><div className="text-xs stage-dim">rows, original</div></div>
          <div><div className="text-2xl font-bold tabular-nums">{r.REWRITE_ROWS ?? 'failed'}</div><div className="text-xs stage-dim">rows, rewrite</div></div>
          <div><div className="text-2xl font-bold tabular-nums">{r.DIFF_ROWS ?? (r.NOTE ? 'n/a' : '—')}</div><div className="text-xs stage-dim">rows in EXCEPT both ways</div></div>
        </div>
        {r.NOTE && <div className="mt-2 text-xs text-[var(--bad)]">{r.NOTE.slice(0, 140)}</div>}
        <div className="mt-3 text-xs stage-dim"><Why what={{ title: 'Stored verdicts', sql: REVIEWS_SQL, receipt: 'stored run · CHECK_PAIR: 0 model calls', note: `Model's reason: ${r.REASON}` }}>see the SQL and the model&apos;s reason</Why></div>
      </div>
    </div>
  );
}

function PolicyView({ reviews, policy, prev, pick }: { reviews: Review[]; policy: Policy; prev: Policy | null; pick: (p: Policy) => void }) {
  const now = shipOutcome(reviews, policy), was = prev ? shipOutcome(reviews, prev) : null;
  const rows: Bar[] = [
    { label: 'rewrites shipped', value: now.shipped, prev: was?.shipped },
    { label: 'wrong rewrites in production', value: now.wrongShipped, prev: was?.wrongShipped, tone: now.wrongShipped ? 'bad' : 'good' },
    { label: 'correct rewrites held back', value: now.goodHeldBack, prev: was?.goodHeldBack },
  ];
  return (
    <div className="grid gap-4 lg:grid-cols-[minmax(0,0.8fr)_minmax(0,1.2fr)]" data-testid="policy">
      <div className="stage-panel p-5">
        <h3 className="font-semibold">Ship policy</h3>
        <div className="mt-3 grid gap-2">{([['trust_claim', 'Ship when the model says "same"'], ['verifier', 'Ship only when CHECK_PAIR says SAME']] as const).map(([p, l]) => (
          <button key={p} data-testid={`policy-${p}`} onClick={() => pick(p)}
            className={`rounded-xl border px-4 py-3 text-left text-sm ${policy === p ? 'border-[var(--accent-stage)] stage-accent' : 'border-[var(--stage-line)] stage-dim'}`}>{l}</button>))}</div>
        <p className="mt-4 text-xs stage-dim">Computed from the {reviews.length} stored verdicts; switching policy makes no model calls.</p>
      </div>
      <div className="stage-panel p-5" data-testid="ship-bars"><h3 className="mb-4 font-semibold">Out of {reviews.length} proposed rewrites</h3><Bars rows={rows} /></div>
    </div>
  );
}

type LiveResult = { model: Model; rewrite: string; claim: boolean; reason: string; verdict: { status?: string; orig_rows?: number; rewrite_rows?: number; diff_rows?: number; note?: string; ms?: number }; aiMs: number; verifyMs: number; sql: string };
const PHASES: Phase[] = [
  { id: 'sent', label: 'Statement sent to Snowflake', state: 'wait' },
  { id: 'model', label: 'Models proposed rewrites', state: 'wait' },
  { id: 'verify', label: 'CHECK_PAIR compared result sets', state: 'wait' },
];
function Live() {
  const toast = useToast();
  const [q, setQ] = useState<string>('Q01');
  const [models, setModels] = useState<Model[]>([...MODELS]);
  const [phases, setPhases] = useState<Phase[]>(PHASES);
  const [res, setRes] = useState<{ results: LiveResult[]; ms: number; aiCalls: number; proposeSql: string } | null>(null);
  const [busy, setBusy] = useState(false);
  const run = async () => {
    setBusy(true); setRes(null); setPhases(PHASES.map((p, k) => ({ ...p, state: k === 0 ? 'run' : 'wait' })));
    const order = PHASES.map((p) => p.id);
    try {
      await streamJson('/api/check?stream=1', { queryId: q, models }, (e) => {
        const ev = e as { type: string; id?: string; ms?: number; detail?: string; result?: { results: LiveResult[]; ms: number; aiCalls: number; proposeSql: string }; error?: string };
        if (ev.type === 'phase') setPhases((ps) => ps.map((p) => p.id === ev.id ? { ...p, state: 'done', ms: ev.ms, detail: ev.detail } : order.indexOf(p.id) === order.indexOf(ev.id!) + 1 ? { ...p, state: 'run' } : p));
        if (ev.type === 'done') { setRes(ev.result!); const bad = ev.result!.results.filter((r) => r.verdict.status !== 'SAME').length;
          toast({ title: bad ? `${bad} rewrite${bad > 1 ? 's' : ''} blocked` : 'Every rewrite verified SAME', detail: `${ev.result!.aiCalls} model call${ev.result!.aiCalls > 1 ? 's' : ''} · ${(ev.result!.ms / 1000).toFixed(1)} s · nothing written` }); }
        if (ev.type === 'error') { setPhases((ps) => ps.map((p) => p.state === 'run' ? { ...p, state: 'fail', detail: ev.error } : p)); toast({ title: ev.error!, tone: 'bad' }); }
      });
    } catch { toast({ title: 'The live check failed. Try again.', tone: 'bad' }); } finally { setBusy(false); }
  };
  return (
    <div className="grid gap-4 lg:grid-cols-[minmax(0,0.9fr)_minmax(0,1.2fr)]" data-testid="try">
      <div className="stage-panel p-5">
        <label className="text-xs stage-dim">Query</label>
        <select data-testid="query" value={q} onChange={(e) => setQ(e.target.value)} className="mt-1 w-full rounded-xl border border-[var(--stage-line)] bg-transparent p-2 text-sm">
          {QUERY_IDS.map((id) => <option key={id} value={id}>{id}</option>)}</select>
        <div className="mt-3 flex flex-wrap gap-3">{MODELS.map((m) => (
          <label key={m} className="flex items-center gap-1 font-mono text-xs"><input type="checkbox" data-testid={`model-${short(m)}`} checked={models.includes(m)}
            onChange={() => setModels(models.includes(m) ? models.filter((x) => x !== m) : [...models, m])} />{m}</label>))}</div>
        <button data-testid="run" disabled={busy || !models.length} onClick={run} className="stage-btn mt-4">{busy ? 'Rewriting + verifying…' : `Rewrite with ${models.length} model${models.length === 1 ? '' : 's'} + verify`}</button>
        <div className="mt-5"><Trace phases={phases} /></div>
      </div>
      <div className="stage-panel p-5">
        <h3 className="text-sm font-semibold stage-dim">Verdicts</h3>
        {res ? <div className="mt-3 grid gap-3" data-testid="live-result">{res.results.map((r) => (
          <div key={r.model} className="rounded-xl border border-[var(--stage-line)] p-3">
            <div className="flex items-baseline justify-between"><span className="font-mono text-sm">{r.model}</span>
              <span className={`font-mono text-lg font-bold ${r.verdict.status === 'SAME' ? 'stage-accent' : 'text-[var(--bad)]'}`} data-testid={`live-${short(r.model)}`}>{r.claim ? 'claimed same → ' : 'unsure → '}{r.verdict.status}</span></div>
            <div className="mt-1 text-xs stage-dim">rows {r.verdict.orig_rows ?? '—'} → {r.verdict.rewrite_rows ?? 'failed'} · EXCEPT both ways {r.verdict.diff_rows ?? 'n/a'} · model {r.aiMs} ms · verify {r.verifyMs} ms</div>
            <div className="mt-2 max-h-24 overflow-hidden text-[12px]"><Sql sql={r.rewrite} /></div>
            <div className="mt-1 text-xs stage-dim"><Why what={{ title: 'The verifier call', sql: r.sql, receipt: `CHECK_PAIR · ${r.verifyMs} ms · 0 model calls`, note: r.reason }}>see the verifier call</Why>{' · '}
              <Why what={{ title: 'The live AI_COMPLETE call', sql: res.proposeSql, receipt: `${res.aiCalls} AI_COMPLETE call${res.aiCalls > 1 ? 's' : ''} · ${res.ms} ms total`, note: 'The query id is bound as a parameter; the model name comes from an allow-list.' }}>see the AI call</Why></div>
          </div>))}</div> : <p className="mt-3 text-sm stage-dim">Run a query to see each model&apos;s rewrite and the verifier&apos;s verdict.</p>}
      </div>
    </div>
  );
}
