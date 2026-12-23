'use client';
import { useCallback, useEffect, useMemo, useState } from 'react';
import { BOARD_SQL, CHAIN_SQL, GRANTS_SQL, MAX_CHARS, STATUSES, applyMode, brokenAt, type Board, type ChainRow, type Grant, type Mode, type Status } from '@/lib/domain';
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

type Data = { board: Board; grants: Grant[]; chain: ChainRow[] };
const ACCENT = '#facc15';
export const STEPS: Step[] = [
  { id: 'outcome', title: 'The AI reviewer was mostly right. Mostly is the problem.', body: '40 access grants at a fictional company. An AI reviewer proposed KEEP, REVOKE or ESCALATE for each; a gate procedure decided what actually happened; plain SQL graded both against an answer key.' },
  { id: 'grants', title: 'Every grant: proposal vs decision', body: 'Switch between letting the AI act alone and sending it through the gate. Click any grant to see what the AI read, what it proposed and what the gate did.' },
  { id: 'audit', title: 'An audit trail the reviewer cannot quietly rewrite', body: 'Every gate decision is hash-chained to the one before it. Play the rogue reviewer: turn one REVOKE into KEEP and even fix that row\'s hash. The chain check still catches it.' },
  { id: 'live', title: 'Review a grant live', body: 'Describe a grant. One AI_CLASSIFY call proposes an action; the same SQL gate rule decides. Nothing is written.' },
  { id: 'how', title: 'How it works', body: 'AI_CLASSIFY proposes; an owner\'s-rights procedure is the only write path; SHA2 chains the audit log; a view re-checks the chain; a dynamic table keeps the score.' },
];
export const NODES: FlowNode[] = [
  { id: 'ag', label: 'ACCESS_GRANTS', short: 'GRANTS', sub: 'table · 40 grants + answer key', kind: 'table', col: 0, row: 0 },
  { id: 'ac', label: 'AI_CLASSIFY', short: 'AI_CLASSIFY', sub: 'KEEP / REVOKE / ESCALATE', kind: 'ai', col: 1, row: 0 },
  { id: 'af', label: 'ACCESS_FINDINGS', short: 'FINDINGS', sub: 'table · AI proposals', kind: 'table', col: 2, row: 0 },
  { id: 'rg', label: 'REMEDIATE_GRANT', short: 'GATE', sub: "procedure · owner's rights", kind: 'logic', col: 2, row: 1 },
  { id: 'al', label: 'AUDIT_LOG', short: 'AUDIT', sub: 'table · SHA2 hash chain', kind: 'table', col: 1, row: 1 },
  { id: 'cc', label: 'AUDIT_CHAIN_CHECK', short: 'CHAIN', sub: 'view · re-checks every hash', kind: 'logic', col: 0, row: 1 },
  { id: 'rb', label: 'ACCESS_RISK_BOARD', short: 'BOARD', sub: 'dynamic table · scoreboard', kind: 'logic', col: 3, row: 1 },
  { id: 'app', label: 'This app', short: 'APP', sub: 'Next.js, local', kind: 'app', col: 3, row: 0 },
];
export const EDGES: FlowEdge[] = [['ag', 'ac'], ['ac', 'af'], ['af', 'rg'], ['rg', 'ag'], ['rg', 'al'], ['al', 'cc'], ['al', 'rb'], ['rb', 'app'], ['app', 'ac', 'both']];
const ACTIVE: Record<string, string[]> = {
  outcome: ['af', 'rg', 'rb'], grants: ['ag', 'af', 'rg', 'app'], audit: ['rg', 'al', 'cc', 'app'], live: ['ac', 'rg', 'app'], how: NODES.map((n) => n.id),
};
const ARCH: Arch = {
  nodes: NODES, edges: EDGES, active: ACTIVE,
  overview: {
    input: <>40 synthetic access grants (20 people, 9 app entitlements, 3 of them admin-level) with a reviewer note and an answer key.</>,
    snowflake: <><b>AI_CLASSIFY</b> proposes an action per grant; <b>REMEDIATE_GRANT</b>, an owner&apos;s-rights procedure, is the only write path and never auto-revokes admin access; every decision is a <b>SHA2</b>-chained row in <b>AUDIT_LOG</b> that <b>AUDIT_CHAIN_CHECK</b> re-verifies.</>,
    output: <>A dynamic-table scoreboard: AI accuracy, gate accuracy, admin revokes blocked, and a chain check that flags any edited entry.</>,
  },
  strip: [
    { label: 'ACCESS_GRANTS', sub: '40 grants' }, { label: 'AI_CLASSIFY', sub: 'proposes' }, { label: 'REMEDIATE_GRANT', sub: 'decides' },
    { label: 'AUDIT_LOG', sub: 'SHA2 chain' }, { label: 'ACCESS_RISK_BOARD', sub: 'dynamic table' },
  ],
};
export const SAMPLE_NOTE = 'No logins this quarter; manager unsure why it was granted.';
const TOUR: Tour = {
  grants: [{ click: '[data-testid="mode-ai_alone"]', say: 'AI alone: 7 admin grants get revoked with nobody looking.', wait: 2800 },
    { click: '[data-testid="mode-gated"]', say: 'Through the gate: 0 admin revokes; those 7 go to a person.', wait: 2800 },
    { click: '[data-testid="grant-4"]', say: 'One of them: crm admin. The AI said REVOKE; the gate said a person decides.', wait: 3000 }],
  audit: [{ click: '[data-testid="tamper"]', say: 'The rogue edit: one REVOKE becomes KEEP, and its own hash is recomputed.', waitFor: '[data-testid="chain-broken"]', wait: 3200 },
    { click: '[data-testid="reset"]', say: 'Reset restores the clean trail.', waitFor: '[data-testid="chain-ok"]', wait: 1800 }],
  live: [{ click: '[data-testid="run"]', say: 'Live: AI_CLASSIFY proposes, the SQL gate decides.', waitFor: '[data-testid="live-result"]', wait: 2800 }],
};

export function HowItWorks({ active }: { active?: string[] }) { return <Flow nodes={NODES} edges={EDGES} active={active ?? NODES.map((n) => n.id)} />; }
export const short = (h: string) => (h && h.length > 12 ? `${h.slice(0, 6)}…${h.slice(-4)}` : h);

export default function Demo() { return <Toaster><InspectorProvider><Stage /></InspectorProvider></Toaster>; }

function Stage() {
  const { i, step, go } = useStep(STEPS);
  const [data, setData] = useState<Data | null>(null);
  const [err, setErr] = useState('');
  const [mode, setMode] = useState<Mode>('gated');
  const [prevMode, setPrevMode] = useState<Mode | null>(null);
  const load = useCallback(() => fetch('/api/board').then((r) => r.json()).then((x) => (x.error ? setErr(x.error) : setData(x))).catch(() => setErr('Could not load the stored run.')), []);
  useEffect(() => { load(); }, [load]);
  const pick = useCallback((m: Mode) => { setPrevMode(mode); setMode(m); }, [mode]);
  const actions: Action[] = useMemo(() => [
    ...STEPS.map((s, k) => ({ id: s.id, label: `Go to: ${s.title}`, hint: String(k + 1), run: () => go(k) })),
    { id: 'arch', label: 'Open the architecture', hint: 'A', run: openArch },
    { id: 'tour', label: 'Play the tour (presenter mode)', run: startTour },
    { id: 'theme', label: 'Switch light / dark theme', run: toggleTheme },
    { id: 'alone', label: 'What-if: let the AI act alone', run: () => { go(1); pick('ai_alone'); } },
    { id: 'gated', label: 'What-if: send every proposal through the gate', run: () => { go(1); pick('gated'); } },
  ], [go, pick]);

  if (err) return <ErrorState error={err} accent={ACCENT} />;
  if (!data) return <div className="stage grid min-h-screen place-items-center stage-dim" data-testid="loading" style={{ ['--accent-stage' as string]: ACCENT }}>Loading the stored run…</div>;
  const b = data.board;
  const board = { title: 'ACCESS_RISK_BOARD', sql: BOARD_SQL, rows: [b] as unknown as Record<string, unknown>[], receipt: 'stored run · 40 AI_CLASSIFY calls · gate and grading: 0 model calls', note: 'A dynamic table over GRANTS_SEED, ACCESS_FINDINGS and the latest AUDIT_LOG decision per grant. Correct = equals the answer key.' };

  return (
    <>
      <CommandPalette actions={actions} />
      <StoryShell kicker="Identity access guard" title="AI proposes, the gate decides, the log remembers" accent={ACCENT} steps={STEPS} i={i} go={go} arch={ARCH} tour={TOUR}
        hero={step.id === 'outcome' ? (
          <OutcomeHero eyebrow="The outcome" big={<><CountUp value={b.PRIVILEGED_REVOKES_BLOCKED} /> admin revokes</>}
            claim={<>the AI reviewer proposed on its own were stopped and sent to a person. Through the gate, <Why what={board}>{b.GATE_CORRECT} of {b.GRANTS}</Why> grants ended correct, vs <Why what={board}>{b.AI_CORRECT} of {b.GRANTS}</Why> for the AI alone.</>}
            compare={[{ label: 'AI reviewer alone, correct', value: b.AI_CORRECT, display: `${b.AI_CORRECT}/${b.GRANTS}`, tone: 'dim' }, { label: 'Through the gate, correct', value: b.GATE_CORRECT, display: `${b.GATE_CORRECT}/${b.GRANTS}`, tone: 'good' }]}
            foot="Click any underlined number for the SQL behind it." />) : undefined}>
        {step.id === 'outcome' && <OutcomeCards b={b} board={board} />}
        {step.id === 'grants' && <Grants rows={data.grants} mode={mode} prev={prevMode} pick={pick} />}
        {step.id === 'audit' && <Audit initial={data.chain} />}
        {step.id === 'live' && <Live />}
        {step.id === 'how' && <div className="stage-panel p-6" data-testid="how"><HowItWorks /></div>}
      </StoryShell>
    </>
  );
}

function OutcomeCards({ b, board }: { b: Board; board: Parameters<typeof Why>[0]['what'] }) {
  const cells: [string, number, boolean][] = [['revoked automatically', b.AUTO_REVOKED, false], ['sent to a person', b.ESCALATED, false], ['kept', b.KEPT, false],
    ['departed people still holding access', b.DEPARTED_KEPT_AFTER_GATE, b.DEPARTED_KEPT_AFTER_GATE > 0]];
  return (
    <div className="stage-panel p-5" data-testid="outcome-cards">
      <div className="font-mono text-sm font-semibold">After the gate · {b.GRANTS} grants</div>
      <div className="mt-4 grid grid-cols-2 gap-4 md:grid-cols-4">{cells.map(([l, v, bad]) => (
        <div key={l}><div className={`text-3xl font-bold tabular-nums ${bad ? 'text-[var(--bad)]' : ''}`}><Why what={board}>{v === 0 ? 'none' : String(v)}</Why></div><div className="mt-1 text-xs stage-dim">{l}</div></div>))}</div>
    </div>
  );
}

const tone = (a: string) => (a === 'REVOKE' ? 'text-[var(--bad)]' : a === 'ESCALATE' ? 'stage-accent' : 'stage-dim');
function Grants({ rows, mode, prev, pick }: { rows: Grant[]; mode: Mode; prev: Mode | null; pick: (m: Mode) => void }) {
  const [open, setOpen] = useState(4);
  const g = rows.find((x) => x.GRANT_ID === open) ?? rows[0];
  const now = applyMode(rows, mode), was = prev ? applyMode(rows, prev) : null;
  const bars: Bar[] = [
    { label: 'admin grants revoked with no person', value: now.adminRevoked, prev: was?.adminRevoked, tone: now.adminRevoked ? 'bad' : 'good' },
    { label: 'grants sent to a person', value: now.toPerson, prev: was?.toPerson },
    { label: 'grants matching the answer key', value: now.correct, prev: was?.correct, tone: 'good' },
  ];
  return (
    <div className="grid gap-4 xl:grid-cols-[minmax(0,1fr)_minmax(0,1.1fr)]">
      <div className="grid gap-4">
        <div className="stage-panel p-5" data-testid="modes">
          <div className="grid grid-cols-2 gap-2">{([['ai_alone', 'AI acts alone'], ['gated', 'Through the gate']] as const).map(([m, l]) => (
            <button key={m} data-testid={`mode-${m}`} onClick={() => pick(m)}
              className={`rounded-xl border px-4 py-2 text-sm ${mode === m ? 'border-[var(--accent-stage)] stage-accent' : 'border-[var(--stage-line)] stage-dim'}`}>{l}</button>))}</div>
          <div className="mt-4"><Bars rows={bars} /></div>
          <p className="mt-2 text-xs stage-dim">Computed from the {rows.length} stored proposals; switching makes no model calls.</p>
        </div>
        <div className="stage-panel p-5" data-testid="grid">
          <div className="grid grid-cols-8 gap-1.5">{rows.map((x) => (
            <button key={x.GRANT_ID} data-testid={`grant-${x.GRANT_ID}`} onClick={() => setOpen(x.GRANT_ID)}
              className={`rounded-md border px-1 py-1 font-mono text-[11px] ${x.PRIVILEGED ? 'border-[var(--accent-stage)]' : 'border-[var(--stage-line)]'} ${open === x.GRANT_ID ? 'ring-2 ring-[var(--accent-stage)]' : ''}`}>
              <span className={tone(mode === 'ai_alone' ? x.PROPOSED_ACTION : x.DECISION)}>{(mode === 'ai_alone' ? x.PROPOSED_ACTION : x.DECISION).slice(0, 3)}</span></button>))}</div>
          <div className="mt-2 text-xs stage-dim">Outlined = admin-level grant · red REV = revoke · ESC = sent to a person</div>
        </div>
      </div>
      <div className="stage-panel p-5" data-testid="detail">
        <div className="font-mono text-sm font-bold">#{g.GRANT_ID} · {g.PERSON} · {g.APP} {g.ENTITLEMENT}{g.PRIVILEGED ? ' · admin' : ''}</div>
        <div className="mt-1 text-xs stage-dim">{g.PERSON_STATUS.replace('_', ' ').toLowerCase()} · last used {g.DAYS_SINCE_USED} days ago · answer key: {g.EXPECTED_ACTION}</div>
        <p className="mt-3 rounded-xl bg-[var(--stage-raise)] p-3 text-sm leading-relaxed" data-testid="note">{g.REVIEWER_NOTE}</p>
        <div className="mt-3"><BeforeAfter beforeLabel="AI proposal" afterLabel="Gate decision" height={130}
          before={<div className="h-full bg-[var(--stage-raise)] px-3 pb-3 pt-11 text-sm"><b className={tone(g.PROPOSED_ACTION)}>{g.PROPOSED_ACTION}</b><div className="mt-1 text-xs stage-dim">AI_CLASSIFY label</div></div>}
          after={<div className="h-full bg-[var(--stage-raise)] px-3 pb-3 pt-11 text-right text-sm"><b className={tone(g.DECISION)}>{g.DECISION}</b><div className="mt-1 text-xs stage-dim">{g.REASON}</div></div>} /></div>
        <div className="mt-3 text-xs stage-dim"><Why what={{ title: 'Grants, proposals and decisions', sql: GRANTS_SQL, receipt: 'stored run · read-only · 0 model calls', note: 'The decision is the latest AUDIT_LOG entry for the grant, written by REMEDIATE_GRANT.' }}>see the SQL</Why></div>
      </div>
    </div>
  );
}

function Audit({ initial }: { initial: ChainRow[] }) {
  const toast = useToast();
  const [chain, setChain] = useState(initial);
  const [busy, setBusy] = useState(false);
  const [last, setLast] = useState<{ sql: string; ms: number } | null>(null);
  const broken = brokenAt(chain);
  const act = async (op: 'tamper' | 'reset') => {
    setBusy(true);
    try {
      const r = await fetch('/api/audit', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ op }) }).then((x) => x.json());
      if (r.error) { toast({ title: r.error, tone: 'bad' }); return; }
      setChain(r.chain); setLast({ sql: r.sql, ms: r.writeMs });
      toast({ title: op === 'tamper' ? `1 audit entry edited · chain check flags ${r.broken.length}` : 'Seed trail restored', detail: `1 CALL in ${r.writeMs} ms · 0 model calls`, tone: op === 'tamper' ? 'bad' : undefined });
    } catch { toast({ title: 'The audit action failed. Try again.', tone: 'bad' }); } finally { setBusy(false); }
  };
  const first = chain[0]?.ENTRY_ID ?? 0;
  return (
    <div className="grid gap-4 xl:grid-cols-[minmax(0,0.8fr)_minmax(0,1.2fr)]">
      <div className="stage-panel p-5">
        <h3 className="font-semibold">Chain status</h3>
        {broken.length === 0
          ? <div className="mt-3 text-3xl font-bold stage-accent" data-testid="chain-ok">All {chain.length} entries verify</div>
          : <div className="mt-3 text-3xl font-bold text-[var(--bad)]" data-testid="chain-broken">Broken at entry {broken.map((e) => e - first + 1).join(', ')}</div>}
        <p className="mt-2 text-sm stage-dim">{broken.length === 0 ? 'Every ENTRY_HASH equals SHA2(PREV_HASH || PAYLOAD) and points at the entry before it.' : 'The edited entry re-hashed itself, so its own hash checks out. The next entry still points at the old hash, so the link breaks.'}</p>
        <div className="mt-4 grid grid-cols-2 gap-2">
          <button data-testid="tamper" disabled={busy} onClick={() => act('tamper')} className="stage-btn">Rogue edit: REVOKE → KEEP</button>
          <button data-testid="reset" disabled={busy} onClick={() => act('reset')} className="stage-btn">Reset the trail</button>
        </div>
        <div className="mt-3 text-xs stage-dim"><Why what={{ title: 'The chain check', sql: CHAIN_SQL, receipt: last ? `last write: ${last.sql} · ${last.ms} ms · 0 model calls` : 'read-only · 0 model calls', note: 'AUDIT_CHAIN_CHECK recomputes HASH_OK, LINK_OK (via LAG) and FIELDS_OK for every row.' }}>see the chain check SQL</Why></div>
      </div>
      <div className="stage-panel max-h-[440px] overflow-auto p-5" data-testid="chain">
        <div className="grid grid-cols-[3rem_3rem_6rem_1fr_1fr_3rem] gap-x-3 gap-y-1 font-mono text-[11px]">
          <span className="stage-dim">entry</span><span className="stage-dim">grant</span><span className="stage-dim">decision</span><span className="stage-dim">prev</span><span className="stage-dim">hash</span><span className="stage-dim">ok</span>
          {chain.map((r) => [
            <span key={`a${r.ENTRY_ID}`}>{r.ENTRY_ID - first + 1}</span>, <span key={`b${r.ENTRY_ID}`}>#{r.GRANT_ID}</span>,
            <span key={`c${r.ENTRY_ID}`} className={tone(r.DECISION)}>{r.DECISION}</span>, <span key={`d${r.ENTRY_ID}`} className={r.LINK_OK ? 'stage-dim' : 'text-[var(--bad)]'}>{short(r.PREV_HASH)}</span>,
            <span key={`e${r.ENTRY_ID}`} className={r.HASH_OK ? 'stage-dim' : 'text-[var(--bad)]'}>{short(r.ENTRY_HASH)}</span>,
            <span key={`f${r.ENTRY_ID}`} className={r.CHAIN_OK ? 'stage-accent' : 'font-bold text-[var(--bad)]'}>{r.CHAIN_OK ? 'yes' : 'NO'}</span>])}
        </div>
      </div>
    </div>
  );
}

type LiveResult = { proposed: string; decision: string; reason: string; text: string; aiCalls: number; aiMs: number; gateMs: number; ms: number; liveSql: string; gateSql: string };
const PHASES: Phase[] = [
  { id: 'sent', label: 'Statement sent to Snowflake', state: 'wait' },
  { id: 'classify', label: 'AI_CLASSIFY proposed an action', state: 'wait' },
  { id: 'gate', label: 'Gate rule decided', state: 'wait' },
];
function Live() {
  const toast = useToast();
  const [note, setNote] = useState(SAMPLE_NOTE);
  const [status, setStatus] = useState<Status>('ACTIVE');
  const [privileged, setPrivileged] = useState(true);
  const [days, setDays] = useState(150);
  const [phases, setPhases] = useState<Phase[]>(PHASES);
  const [res, setRes] = useState<LiveResult | null>(null);
  const [busy, setBusy] = useState(false);
  const run = async () => {
    setBusy(true); setRes(null); setPhases(PHASES.map((p) => ({ ...p, state: p.id === 'sent' ? 'run' : 'wait' })));
    try {
      await streamJson('/api/try?stream=1', { status, app: 'payroll', entitlement: privileged ? 'admin' : 'viewer', privileged, days, note }, (e) => {
        const ev = e as { type: string; id?: string; ms?: number; detail?: string; result?: LiveResult; error?: string };
        if (ev.type === 'phase') setPhases((ps) => ps.map((p) => p.id === ev.id ? { ...p, state: 'done', ms: ev.ms, detail: ev.detail } : ev.id === 'sent' && p.id === 'classify' ? { ...p, state: 'run' } : p));
        if (ev.type === 'done') { setRes(ev.result!); toast({ title: `Gate: ${ev.result!.decision}`, detail: `${ev.result!.aiCalls} model call · ${(ev.result!.ms / 1000).toFixed(1)} s · nothing written` }); }
        if (ev.type === 'error') { setPhases((ps) => ps.map((p) => p.state === 'run' ? { ...p, state: 'fail', detail: ev.error } : p)); toast({ title: ev.error!, tone: 'bad' }); }
      });
    } catch { toast({ title: 'The live review failed. Try again.', tone: 'bad' }); } finally { setBusy(false); }
  };
  return (
    <div className="grid gap-4 lg:grid-cols-2" data-testid="try">
      <div className="stage-panel p-5">
        <label className="text-xs stage-dim">Reviewer note ({note.length}/{MAX_CHARS})</label>
        <textarea data-testid="note-input" value={note} maxLength={MAX_CHARS} onChange={(e) => setNote(e.target.value)} rows={3}
          className="mt-1 w-full rounded-xl border border-[var(--stage-line)] bg-transparent p-2 text-sm" />
        <div className="mt-2 grid grid-cols-3 gap-3 text-xs stage-dim">
          <label>Person status<select data-testid="status" value={status} onChange={(e) => setStatus(e.target.value as Status)} className="mt-1 w-full rounded-lg border border-[var(--stage-line)] bg-transparent p-1.5 text-sm">
            {STATUSES.map((s) => <option key={s} value={s}>{s}</option>)}</select></label>
          <label>Days since used<input data-testid="days" type="number" min={0} max={3650} value={days} onChange={(e) => setDays(Number(e.target.value))} className="mt-1 w-full rounded-lg border border-[var(--stage-line)] bg-transparent p-1.5 text-sm" /></label>
          <label className="flex items-end gap-2 pb-2"><input data-testid="priv" type="checkbox" checked={privileged} onChange={(e) => setPrivileged(e.target.checked)} /> payroll admin</label>
        </div>
        <button data-testid="run" disabled={busy || !note.trim()} onClick={run} className="stage-btn mt-4 w-56">{busy ? 'Reviewing…' : 'Review (1 model call)'}</button>
        <div className="mt-5"><Trace phases={phases} /></div>
      </div>
      <div className="stage-panel p-5">
        <h3 className="text-sm font-semibold stage-dim">Result</h3>
        {res ? <div className="mt-3 grid gap-3" data-testid="live-result">
          <div className="grid grid-cols-2 gap-3">
            <div className="rounded-xl border border-[var(--stage-line)] p-3"><div className="text-xs stage-dim">AI proposes · {res.aiMs} ms</div><div className={`text-2xl font-bold ${tone(res.proposed)}`}>{res.proposed}</div></div>
            <div className="rounded-xl border border-[var(--accent-stage)] p-3"><div className="text-xs stage-dim">Gate decides · {res.gateMs} ms</div><div className={`text-2xl font-bold ${tone(res.decision)}`} data-testid="live-decision">{res.decision}</div></div>
          </div>
          <div className="text-sm">{res.reason}</div>
          <div className="text-xs stage-dim">What the AI read: {res.text}</div>
          <div className="text-xs stage-dim"><Why what={{ title: 'The live AI_CLASSIFY call', sql: res.liveSql, receipt: `1 AI_CLASSIFY call · ${res.aiMs} ms`, note: 'Every input is a bound parameter; the label set is fixed in REVIEWER_LABEL.' }}>see the AI_CLASSIFY call</Why>{' · '}
            <Why what={{ title: 'The gate rule', sql: res.gateSql, receipt: `0 model calls · ${res.gateMs} ms`, note: 'The same GATE_DECISION function REMEDIATE_GRANT uses.' }}>see the gate rule</Why></div>
        </div> : <p className="mt-3 text-sm stage-dim">Keep the sample (an admin nobody uses) or write your own, then run it.</p>}
      </div>
    </div>
  );
}
