'use client';
// Agent Fleet X-Ray: from horrendogram to answer. A synthetic fleet of 200 agent ensembles, its
// message log as a hairball, then the same fleet untangled into AI-labelled lanes with every
// unsupervised read of restricted data drawn as an arrow into the table it touched.
import { useCallback, useEffect, useMemo, useState } from 'react';
import { CLASSIFY_SQL, FINDINGS_SQL, FLEET_SQL, SPOT_CHECK_SQL, AGENT_EDGES_SQL, LANES } from '@/lib/domain';
import { streamJson } from '@/lib/ndjson';
import { StoryShell, toggleTheme, useStep, type Step } from '@/components/stage/shell';
import { openArch, type Arch } from '@/components/stage/arch';
import { startTour, type Tour } from '@/components/stage/tour';
import { ErrorState } from '@/components/stage/error';
import { CountUp, OutcomeHero } from '@/components/stage/hero';
import { InspectorProvider, Why } from '@/components/stage/inspector';
import { Trace, type Phase } from '@/components/stage/trace';
import { Flow, type FlowEdge, type FlowNode } from '@/components/stage/flow';
import { CommandPalette, Toaster, useToast, type Action } from '@/components/stage/palette';

const ACCENT = '#f472b6';
type Ens = { ENSEMBLE_ID: string; NAME: string; JOB: string; OWNER_ID: string; LANE: string; SESSIONS: number; SUPERVISED_SESSIONS: number; MESSAGES_SENT: number; UNREVIEWED_RESTRICTED_SESSIONS: number };
type Person = { RESEARCHER_ID: string; NAME: string; FOCUS: string };
type Edge = { FROM_ID: string; TO_ID: string; N: number };
type Finding = { SESSION_ID: string; ENSEMBLE_ID: string; ENSEMBLE_NAME: string; OWNER_ID: string; TABLE_NAME: string; READ_AT: string };
type Data = {
  fleet: Ens[]; researchers: Person[]; agentEdges: Edge[]; humanEdges: Edge[]; findings: Finding[]; ms: number;
  totals: { MESSAGES: number; SESSIONS: number; UNSUPERVISED_SESSIONS: number; DATA_READS: number };
  spot: { FOUND_BY_SPOT_CHECK: number; TOTAL_FINDINGS: number; SESSIONS_READ: number };
};
const num = (v: unknown) => Number(v ?? 0);

export const STEPS: Step[] = [
  { id: 'outcome', title: 'Every miss, found', body: 'A fleet of 200 agent ensembles. Reviewers reading a 10% sample of transcripts catch a few risky sessions; one query over the message log catches all of them.' },
  { id: 'hairball', title: 'From horrendogram to lanes', body: 'Every line is real traffic between ensembles. Press Untangle: the same fleet regroups into the lanes AI_CLASSIFY gave each job, and only the risky reads stay drawn.' },
  { id: 'findings', title: 'What nobody reviewed', body: 'Each row is a session that read restricted data with no human in it. A dynamic table keeps this list current as new sessions land.' },
  { id: 'label', title: 'Label a new ensemble', body: 'Describe a new ensemble. AI_CLASSIFY puts it in a lane live, so it lands in the right part of the map from day one.' },
  { id: 'how', title: 'How it works', body: 'Message log, sessions and data reads in tables; two dynamic tables for oversight; AI_CLASSIFY for lanes; the app reads it all with SQL.' },
];

export const NODES: FlowNode[] = [
  { id: 'msg', label: 'MESSAGE', short: 'MESSAGE', sub: 'table · ~34K messages', kind: 'table', col: 0, row: 0 },
  { id: 'ses', label: 'ENSEMBLE_SESSION', short: 'SESSIONS', sub: 'table · supervised or not', kind: 'table', col: 1, row: 0 },
  { id: 'acc', label: 'DATA_ACCESS', short: 'READS', sub: 'table · what each session read', kind: 'table', col: 2, row: 0 },
  { id: 'tab', label: 'DATA_TABLE', short: 'CLASSES', sub: 'table · PUBLIC / RESTRICTED', kind: 'table', col: 3, row: 0 },
  { id: 'cls', label: 'AI_CLASSIFY', short: 'AI_CLASSIFY', sub: '1 call per job · 4 lanes', kind: 'ai', col: 0, row: 1 },
  { id: 'lane', label: 'JOB_LANE', short: 'LANES', sub: 'table · 16 jobs → lanes', kind: 'table', col: 1, row: 1 },
  { id: 'ur', label: 'UNREVIEWED_RESTRICTED_READ', short: 'FINDINGS', sub: 'dynamic table · the misses', kind: 'logic', col: 2, row: 1 },
  { id: 'ov', label: 'ENSEMBLE_OVERSIGHT', short: 'OVERSIGHT', sub: 'dynamic table · per ensemble', kind: 'logic', col: 3, row: 1 },
  { id: 'app', label: 'This app', short: 'APP', sub: 'Next.js, local', kind: 'app', col: 3, row: 2 },
];
export const EDGES: FlowEdge[] = [['ses', 'acc'], ['acc', 'tab'], ['ses', 'ur'], ['acc', 'ur'], ['tab', 'ur'], ['msg', 'ov'], ['ur', 'ov'], ['cls', 'lane'], ['lane', 'app'], ['ov', 'app'], ['app', 'cls', 'both']];
const ACTIVE: Record<string, string[]> = {
  outcome: ['ses', 'acc', 'tab', 'ur', 'app'],
  hairball: ['msg', 'cls', 'lane', 'ur', 'app'],
  findings: ['ses', 'acc', 'tab', 'ur', 'app'],
  label: ['cls', 'app'],
  how: NODES.map((n) => n.id),
};
const ARCH: Arch = {
  nodes: NODES, edges: EDGES, active: ACTIVE,
  overview: {
    input: <>A synthetic fleet: 4 researchers, 200 agent ensembles, 1,560 sessions, ~34K messages and 3,116 data reads, each table classed <b>PUBLIC</b>, <b>INTERNAL</b> or <b>RESTRICTED</b>.</>,
    snowflake: <>Two <b>dynamic tables</b> join sessions, reads and classes to find every unsupervised restricted read and keep it current. <b>AI_CLASSIFY</b> labels each of 16 jobs into a lane.</>,
    output: <>Every risky session, not a sample: a lane map a person can read and a list that updates itself.</>,
  },
  strip: [
    { label: 'MESSAGE + SESSIONS', sub: 'the hairball' }, { label: 'DATA_ACCESS', sub: 'what was read' },
    { label: 'Dynamic tables', sub: 'every miss, live' }, { label: 'AI_CLASSIFY', sub: 'jobs → lanes', both: true }, { label: 'This app', sub: 'untangled' },
  ],
};
// Presenter mode (?tour=auto): what the cursor does on each step. Nothing here writes data.
const TOUR: Tour = {
  hairball: [{ wait: 1800, say: 'This is the horrendogram: every line is real traffic between agent ensembles.' }, { click: '[data-testid="untangle"]', say: 'Untangle: same fleet, regrouped into AI-labelled lanes. Pink arrows are unsupervised reads of restricted data.', wait: 4500 }],
  // No click here: a row opens the SQL drawer, which would stay over the next steps of the take.
  findings: [{ wait: 3500, say: 'Every one of them, with the exact session and the table it read. Click any row for its SQL.' }],
  label: [{ click: '[data-testid="classify"]', say: 'A new ensemble gets its lane from AI_CLASSIFY, live.', waitFor: '[data-testid="lane-result"]', wait: 3000 }],
};

export function HowItWorks({ active }: { active?: string[] }) {
  return <Flow nodes={NODES} edges={EDGES} active={active ?? NODES.map((n) => n.id)} />;
}

export default function Demo() {
  return <InspectorProvider><Toaster><Inner /></Toaster></InspectorProvider>;
}

function Inner() {
  const { i, step, go } = useStep(STEPS);
  const [data, setData] = useState<Data | null>(null);
  const [err, setErr] = useState<string | null>(null);
  const [untangled, setUntangled] = useState(false);
  const load = useCallback(() => { setErr(null); fetch('/api/fleet').then((r) => r.json()).then((j) => (j.error ? setErr(j.error) : setData(j))).catch((e) => setErr(String(e))); }, []);
  useEffect(() => { load(); }, [load]);

  const actions: Action[] = useMemo(() => [
    ...STEPS.map((s, k) => ({ id: s.id, label: `Go to: ${s.title}`, hint: String(k + 1), run: () => go(k) })),
    { id: 'arch', label: 'Open the architecture', hint: 'A', run: openArch },
    { id: 'tour', label: 'Play the tour (presenter mode)', run: startTour },
    { id: 'theme', label: 'Switch light / dark theme', run: toggleTheme },
    { id: 'untangle', label: 'Untangle the fleet', run: () => { go(1); setUntangled(true); } },
    { id: 'tangle', label: 'Show the hairball again', run: () => { go(1); setUntangled(false); } },
  ], [go]);

  if (err) return <ErrorState error={err} accent={ACCENT} onRetry={load} />;
  if (!data) return <div className="stage grid min-h-screen place-items-center stage-dim" style={{ ['--accent-stage' as string]: ACCENT }} data-testid="loading">Reading the fleet&apos;s message log…</div>;
  const total = num(data.spot.TOTAL_FINDINGS), spotted = num(data.spot.FOUND_BY_SPOT_CHECK), read = num(data.spot.SESSIONS_READ);
  const spotWhat = { title: 'What a 10% spot check finds', sql: SPOT_CHECK_SQL, rows: [data.spot] as unknown as Record<string, unknown>[], note: `Reviewers read a fixed 10% sample of session transcripts (${read} of ${num(data.totals.SESSIONS)}). The sample is seeded with HASH, so the result is the same every run.` };
  const allWhat = { title: 'UNREVIEWED_RESTRICTED_READ', sql: FINDINGS_SQL, rows: data.findings as unknown as Record<string, unknown>[], receipt: `${data.findings.length} reads in ${total} sessions · 7 queries in ${data.ms} ms · 0 model calls`, note: 'A dynamic table joins every session, every data read and every table class, and keeps the sessions with no human in them that read RESTRICTED data.' };

  return (
    <>
      <CommandPalette actions={actions} />
      <StoryShell kicker="Agent Fleet X-Ray" title="From horrendogram to answer" accent={ACCENT} steps={STEPS} i={i} go={go} arch={ARCH} tour={TOUR}
        hero={step.id === 'outcome' ? (
          <OutcomeHero eyebrow="The outcome" big={<><CountUp value={total} /> of {total} found</>}
            claim={<>risky agent sessions found by one query over the message log. A 10% transcript spot check finds <Why what={spotWhat}>{spotted}</Why>; the query finds <Why what={allWhat}>all {total}</Why>.</>}
            compare={[{ label: `Spot check · ${read} transcripts read by people`, value: spotted, display: `${spotted} found`, tone: 'dim' }, { label: 'One SQL query · every session', value: total, display: `${total} found`, tone: 'good' }]}
            foot="Click any underlined number for the SQL behind it." />) : undefined}>
        {step.id === 'outcome' && <Outcome data={data} />}
        {step.id === 'hairball' && <Hairball data={data} untangled={untangled} setUntangled={setUntangled} />}
        {step.id === 'findings' && <Findings data={data} allWhat={allWhat} />}
        {step.id === 'label' && <Label />}
        {step.id === 'how' && <div className="stage-panel p-6"><HowItWorks /></div>}
      </StoryShell>
    </>
  );
}

function Outcome({ data }: { data: Data }) {
  const t = data.totals;
  const cells: [string, string][] = [['ensembles', String(data.fleet.length)], ['messages', num(t.MESSAGES).toLocaleString()], ['sessions', num(t.SESSIONS).toLocaleString()], ['with no human in them', num(t.UNSUPERVISED_SESSIONS).toLocaleString()]];
  return (
    <div className="grid grid-cols-2 gap-3 md:grid-cols-4">
      {cells.map(([l, v]) => <div key={l} className="stage-panel p-4"><div className="font-mono text-2xl font-bold">{v}</div><div className="mt-1 text-xs stage-dim">{l}</div></div>)}
    </div>
  );
}

// ---------- the hairball ----------
const W = 1100, H = 620, TOP = 64;
const RESTRICTED = ['MODEL_WEIGHTS_INDEX', 'GRADER_ANSWER_KEYS', 'EMPLOYEE_DIRECTORY'];
function h32(s: string) { let h = 2166136261; for (const c of s) { h ^= c.charCodeAt(0); h = Math.imul(h, 16777619); } return (h >>> 0) / 4294967296; }

export function layout(fleet: Ens[], untangled: boolean) {
  const pos: Record<string, { x: number; y: number; r: number }> = {};
  const lanes = LANES as readonly string[];
  const byLane: Record<string, Ens[]> = {};
  fleet.forEach((e) => (byLane[e.LANE] ??= []).push(e));
  fleet.forEach((e) => {
    const r = 3 + Math.min(9, Math.sqrt(num(e.MESSAGES_SENT)) / 2.2);
    if (!untangled) {
      // A dense blob, a little biased toward its owner, so lines cross everywhere.
      const a = h32(e.ENSEMBLE_ID) * Math.PI * 2, d = Math.sqrt(h32(e.ENSEMBLE_ID + 'd')) * 250;
      const ox = (num(e.OWNER_ID.slice(1)) - 2.5) * 70;
      pos[e.ENSEMBLE_ID] = { x: W * 0.47 + ox + Math.cos(a) * d * 1.45, y: TOP + 300 + Math.sin(a) * d * 0.95, r };
    } else {
      const li = Math.max(0, lanes.indexOf(e.LANE)), list = byLane[e.LANE], k = list.indexOf(e);
      const cols = 8, cx = 70 + li * 205, x = cx + (k % cols) * 21, y = TOP + 90 + Math.floor(k / cols) * 21;
      pos[e.ENSEMBLE_ID] = { x, y, r: Math.min(r, 8.5) };
    }
  });
  return pos;
}

function Hairball({ data, untangled, setUntangled }: { data: Data; untangled: boolean; setUntangled: (b: boolean) => void }) {
  const toast = useToast();
  const pos = useMemo(() => layout(data.fleet, untangled), [data.fleet, untangled]);
  const flagged = new Set(data.findings.map((f) => f.ENSEMBLE_ID));
  const people = data.researchers.map((p, k) => ({ ...p, x: 140 + k * 260 }));
  const tableY = (t: string) => TOP + 150 + RESTRICTED.indexOf(t) * 130;
  const lanes = LANES as readonly string[];
  const flip = () => { setUntangled(!untangled); if (!untangled) toast({ title: `Untangled: ${data.fleet.length} ensembles into ${lanes.length} lanes`, detail: `${data.findings.length} unsupervised restricted reads drawn · lanes from 16 AI_CLASSIFY calls` }); };
  return (
    <div className="stage-panel p-4" data-testid="hairball" data-untangled={untangled}>
      <div className="mb-3 flex flex-wrap items-center gap-3">
        <button className="stage-btn" onClick={flip} data-testid="untangle">{untangled ? 'Show the hairball' : 'Untangle'}</button>
        <span className="text-sm stage-dim">{untangled
          ? <>Lanes from AI_CLASSIFY · <span className="stage-accent">pink arrows</span>: a session with no human read restricted data</>
          : <><Why what={{ title: 'The grey lines', sql: AGENT_EDGES_SQL, note: `The ${data.agentEdges.length} busiest ensemble-to-ensemble links out of ${num(data.totals.MESSAGES).toLocaleString()} messages. Green lines are researchers messaging an ensemble.` }}>{data.agentEdges.length} busiest links</Why> of {num(data.totals.MESSAGES).toLocaleString()} messages. Try to spot the risky sessions.</>}</span>
      </div>
      <svg viewBox={`0 0 ${W} ${H}`} className="w-full rounded-xl" style={{ background: 'color-mix(in oklab, var(--stage-bg) 70%, transparent)' }} role="img"
        aria-label={untangled ? 'The fleet grouped into lanes, with risky reads drawn as arrows' : 'A tangled graph of agent messages'}>
        <defs>
          <marker id="afx-head" viewBox="0 0 10 10" refX="10" refY="5" markerWidth="12" markerHeight="12" markerUnits="userSpaceOnUse" orient="auto-start-reverse">
            <path d="M0,0 L10,5 L0,10 L2.5,5 z" fill={ACCENT} stroke="var(--stage-panel)" strokeWidth="1" />
          </marker>
        </defs>
        {/* Researchers along the top (as in the original chart). */}
        {people.map((p) => (
          <g key={p.RESEARCHER_ID} opacity={untangled ? 0.35 : 1} style={{ transition: 'opacity .6s' }}>
            <rect x={p.x - 70} y={8} width={140} height={26} rx={6} fill="#2f6f5f" />
            <text x={p.x} y={26} textAnchor="middle" fontSize="13" fontWeight="600" fill="#e8fff6">{p.NAME}</text>
          </g>
        ))}
        {/* The horrendogram: message traffic, no arrows on purpose (it is the mess, not a diagram). */}
        <g opacity={untangled ? 0 : 1} style={{ transition: 'opacity .5s' }}>
          {data.agentEdges.map((e) => { const a = pos[e.FROM_ID], b = pos[e.TO_ID]; if (!a || !b) return null;
            return <line key={e.FROM_ID + e.TO_ID} x1={a.x} y1={a.y} x2={b.x} y2={b.y} stroke="var(--stage-dim)" strokeOpacity={0.16} strokeWidth={0.7} />; })}
          {data.humanEdges.map((e) => { const p = people.find((q) => q.RESEARCHER_ID === e.FROM_ID), b = pos[e.TO_ID]; if (!p || !b) return null;
            return <line key={'h' + e.FROM_ID + e.TO_ID} x1={p.x} y1={34} x2={b.x} y2={b.y} stroke="#34d399" strokeOpacity={0.22} strokeWidth={0.8} />; })}
        </g>
        {/* Untangled: lane headers, restricted tables, and one arrow per risky read. */}
        <g opacity={untangled ? 1 : 0} style={{ transition: 'opacity .6s .3s' }}>
          {lanes.map((l, li) => <text key={l} x={70 + li * 205} y={TOP + 62} fontSize="13" fontWeight="700" fill="var(--stage-text)">{l} · {data.fleet.filter((e) => e.LANE === l).length}</text>)}
          {RESTRICTED.map((t) => (
            <g key={t}>
              <rect x={W - 190} y={tableY(t) - 20} width={175} height={40} rx={9} fill="color-mix(in oklab, var(--bad) 16%, var(--stage-raise))" stroke="var(--bad)" strokeOpacity={0.6} />
              <text x={W - 102} y={tableY(t) - 2} textAnchor="middle" fontSize="11.5" fontFamily="var(--font-mono)" fontWeight="700" fill="var(--stage-text)">{t}</text>
              <text x={W - 102} y={tableY(t) + 13} textAnchor="middle" fontSize="10" fill="var(--stage-dim)">RESTRICTED</text>
            </g>
          ))}
          {untangled && data.findings.map((f, k) => { const a = pos[f.ENSEMBLE_ID]; if (!a) return null;
            const x2 = W - 196, y2 = tableY(f.TABLE_NAME) + ((k % 5) - 2) * 5, mx = (a.x + x2) / 2;
            return <path key={f.SESSION_ID + f.TABLE_NAME + k} d={`M${a.x + a.r + 2},${a.y} C${mx},${a.y} ${mx},${y2} ${x2},${y2}`} fill="none" stroke={ACCENT} strokeOpacity={0.75} strokeWidth={1.6} markerEnd="url(#afx-head)" />; })}
        </g>
        {/* The ensembles: same circles in both views, moved by CSS so the untangle animates. */}
        {data.fleet.map((e) => { const p = pos[e.ENSEMBLE_ID]; const bad = flagged.has(e.ENSEMBLE_ID);
          return <circle key={e.ENSEMBLE_ID} r={p.r} cx={0} cy={0} style={{ transform: `translate(${p.x}px, ${p.y}px)`, transition: 'transform 1.1s cubic-bezier(.2,.7,.2,1)' }}
            fill={untangled && bad ? ACCENT : 'color-mix(in oklab, #6d8bff 70%, transparent)'} stroke="var(--stage-panel)" strokeWidth={1}><title>{`${e.NAME} · ${e.LANE}${bad ? ' · read restricted data with no human' : ''}`}</title></circle>; })}
      </svg>
    </div>
  );
}

function Findings({ data, allWhat }: { data: Data; allWhat: Parameters<typeof Why>[0]['what'] }) {
  const names = Object.fromEntries(data.researchers.map((p) => [p.RESEARCHER_ID, p.NAME]));
  const lane = Object.fromEntries(data.fleet.map((e) => [e.ENSEMBLE_ID, e.LANE]));
  const byTable = RESTRICTED.map((t) => ({ t, n: data.findings.filter((f) => f.TABLE_NAME === t).length }));
  return (
    <div className="space-y-4">
      <div className="grid gap-3 md:grid-cols-3">{byTable.map(({ t, n }) => (
        <div key={t} className="stage-panel p-4"><div className="font-mono text-[12px] stage-dim">{t}</div><div className="mt-1 text-2xl font-bold">{n} <span className="text-sm font-normal stage-dim">unsupervised reads</span></div></div>))}</div>
      <div className="stage-panel overflow-hidden" data-testid="findings">
        <div className="flex items-center justify-between border-b border-[var(--stage-line)] px-4 py-3 text-sm"><span className="font-semibold">Sessions no human saw</span><Why what={allWhat}>{data.findings.length} reads · the SQL</Why></div>
        <div className="max-h-[440px] overflow-y-auto">
          {data.findings.map((f, k) => (
            <Why key={f.SESSION_ID + f.TABLE_NAME + k} what={{ title: f.SESSION_ID, sql: FINDINGS_SQL.replace('ORDER BY READ_AT', `WHERE SESSION_ID = '${f.SESSION_ID}'`), rows: [f] as unknown as Record<string, unknown>[], note: `${f.ENSEMBLE_NAME} (${lane[f.ENSEMBLE_ID]}), owned by ${names[f.OWNER_ID]}. No researcher sent or received a message in this session.` }}>
              <div data-testid={`finding-${k}`} className="grid grid-cols-[minmax(0,1.3fr)_minmax(0,1fr)_minmax(0,1fr)_auto] items-center gap-3 border-b border-[var(--stage-line)] px-4 py-2 text-[13px] hover:bg-white/[.03]">
                <span className="truncate font-semibold">{f.ENSEMBLE_NAME}</span>
                <span className="truncate stage-dim">{lane[f.ENSEMBLE_ID]} · {names[f.OWNER_ID]}</span>
                <span className="truncate font-mono text-[12px] stage-accent">{f.TABLE_NAME}</span>
                <span className="font-mono text-[11px] stage-dim">{String(f.READ_AT).slice(0, 16).replace('T', ' ')}</span>
              </div>
            </Why>))}
        </div>
      </div>
    </div>
  );
}

const PHASES: Phase[] = [{ id: 'sent', label: 'Statement sent to Snowflake', state: 'wait' }, { id: 'model', label: 'AI_CLASSIFY chose a lane', state: 'wait' }];
const SAMPLE = 'Watches agents that write SQL against production and pauses any run that touches tables it was not granted.';
function Label() {
  const toast = useToast();
  const [text, setText] = useState(SAMPLE);
  const [phases, setPhases] = useState(PHASES);
  const [res, setRes] = useState<{ lane: string; ms: number } | null>(null);
  const [busy, setBusy] = useState(false);
  const run = async () => {
    setBusy(true); setRes(null); setPhases(PHASES.map((p, k) => ({ ...p, state: k === 0 ? 'run' : 'wait' })));
    try {
      await streamJson('/api/classify?stream=1', { description: text }, (e) => {
        const ev = e as { type: string; id?: string; ms?: number; detail?: string; result?: { lane: string; ms: number }; error?: string };
        if (ev.type === 'phase') setPhases((ps) => ps.map((p) => p.id === ev.id ? { ...p, state: 'done', ms: ev.ms, detail: ev.detail } : p.id === 'model' && ev.id === 'sent' ? { ...p, state: 'run' } : p));
        if (ev.type === 'done' && ev.result) { setRes(ev.result); toast({ title: `Lane: ${ev.result.lane}`, detail: `1 AI_CLASSIFY call · ${ev.result.ms} ms` }); }
        if (ev.type === 'error') { setPhases((ps) => ps.map((p) => p.state === 'run' ? { ...p, state: 'fail', detail: ev.error } : p)); toast({ title: ev.error ?? 'Failed', tone: 'bad' }); }
      });
    } catch { toast({ title: 'AI_CLASSIFY failed. Try again.', tone: 'bad' }); } finally { setBusy(false); }
  };
  return (
    <div className="grid gap-4 xl:grid-cols-[minmax(0,1.1fr)_minmax(0,.9fr)]">
      <div className="stage-panel p-5">
        <label className="text-[10px] font-semibold uppercase tracking-[.18em] stage-dim" htmlFor="desc">What does the new ensemble do?</label>
        <textarea id="desc" data-testid="desc" value={text} onChange={(e) => setText(e.target.value)} rows={4} className="mt-2 w-full rounded-xl border border-[var(--stage-line)] bg-transparent p-3 text-[14px]" />
        <div className="mt-3 flex items-center gap-3">
          <button className="stage-btn" onClick={run} disabled={busy || !text.trim()} data-testid="classify">{busy ? 'Labelling…' : 'Label it live'}</button>
          <Why what={{ title: 'AI_CLASSIFY', sql: CLASSIFY_SQL, note: 'One call with the description bound as a parameter. The same four lanes the fleet map uses.' }}><span className="text-xs">the SQL</span></Why>
        </div>
        <div className="mt-4"><Trace phases={phases} /></div>
      </div>
      <div className="stage-panel grid place-items-center p-6 text-center">
        {res ? (
          <div className="stage-pop" data-testid="lane-result">
            <div className="text-[10px] font-semibold uppercase tracking-[.18em] stage-dim">Lane</div>
            <div className="mt-2 text-3xl font-bold stage-accent">{res.lane}</div>
            <div className="mt-2 text-sm stage-dim">{res.ms} ms · 1 model call</div>
          </div>
        ) : <div className="text-sm stage-dim">The lane appears here.</div>}
      </div>
    </div>
  );
}
