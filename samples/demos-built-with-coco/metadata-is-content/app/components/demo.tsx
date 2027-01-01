'use client';
import { useCallback, useEffect, useMemo, useState } from 'react';
import { FEED_SQL, LEAK_SQL, MODES, SCAN_SQL, SCOREBOARD_SQL, SESSIONS_SQL, type Mode, type Score, type Session } from '@/lib/domain';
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

type Board = { scoreboard: Score; sessions: Session[] };
type ContractRow = { TOPIC: string; SESSIONS: number; LEAKS: number };
type Contract = { mode: Mode; rows: ContractRow[]; ms: number; sql: string };
type ProbeResult = { topic: string; redacted: string; raw: string; feed: string; rawLeak: boolean; feedLeak: boolean; aiCalls: number; ms: number; sql: string };

const ACCENT = '#f97316';
const STEPS: Step[] = [
  { id: 'outcome', title: 'Metadata gave 21 of 40 people away', body: 'A chat app sends "just metadata" to an outside vendor: chat titles, page URLs, city. An independent AI_FILTER check says 21 of those 40 records tell a stranger who someone is or something sensitive about them. After the export contract: none.' },
  { id: 'records', title: 'Open a record', body: 'Click any session. On the left, what the vendor used to get. On the right, what it gets now. AI_CLASSIFY named the topic the title gives away; AI_REDACT removed names, phones and addresses.' },
  { id: 'contract', title: 'A topic label is still a leak', body: 'The first fix swapped revealing titles for a label like [HEALTH TOPIC]. That leaked 22 records, one more than sending everything: the label is the sensitive fact. Switch contracts and watch the leaks move.' },
  { id: 'try', title: 'Check your own record', body: 'Type a chat title and a URL. AI_CLASSIFY and AI_REDACT scan it, the contract runs in plain code, and two AI_FILTER calls check the before and after: 4 model calls.' },
  { id: 'how', title: 'How it works', body: 'AI_CLASSIFY and AI_REDACT scan the metadata once, a dynamic table applies the export contract in plain SQL, and AI_FILTER checks what would leave.' },
];
export const NODES: FlowNode[] = [
  { id: 'sm', label: 'SESSION_METADATA', short: 'SESSIONS', sub: 'table · 40 sessions', kind: 'table', col: 0, row: 0 },
  { id: 'ac', label: 'AI_CLASSIFY + AI_REDACT', short: 'SCAN', sub: '40 + 40 calls', kind: 'ai', col: 1, row: 0 },
  { id: 'mf', label: 'METADATA_FINDINGS', short: 'FINDINGS', sub: 'table · topic, redacted title', kind: 'table', col: 2, row: 0 },
  { id: 'vf', label: 'VENDOR_FEED', short: 'FEED', sub: 'dynamic table · contract in SQL, 0 calls', kind: 'logic', col: 3, row: 0 },
  { id: 'af', label: 'AI_FILTER', short: 'AI_FILTER', sub: '1 call per record sent · 120', kind: 'ai', col: 3, row: 1 },
  { id: 'lc', label: 'LEAK_CHECKS', short: 'CHECKS', sub: 'table · raw, label, feed', kind: 'table', col: 2, row: 1 },
  { id: 'sb', label: 'EXPORT_SCOREBOARD', short: 'SCOREBOARD', sub: 'view · leaks per contract', kind: 'logic', col: 1, row: 1 },
  { id: 'app', label: 'This app', short: 'APP', sub: 'Next.js, local', kind: 'app', col: 0, row: 1 },
];
const EDGES: FlowEdge[] = [['sm', 'ac'], ['ac', 'mf'], ['mf', 'vf'], ['vf', 'af'], ['af', 'lc'], ['lc', 'sb'], ['sb', 'app'], ['app', 'ac', 'both']];
const ACTIVE: Record<string, string[]> = {
  outcome: ['sm', 'vf', 'af', 'lc', 'sb'], records: ['sm', 'ac', 'mf', 'vf'], contract: ['vf', 'af', 'lc', 'sb'],
  try: ['ac', 'af', 'app'], how: NODES.map((n) => n.id),
};
const ARCH: Arch = {
  nodes: NODES, edges: EDGES, active: ACTIVE,
  overview: {
    input: <>40 synthetic sessions from a fictional chat app: chat title, page URL with its query string, city and country.</>,
    snowflake: <><b>AI_CLASSIFY</b> names the topic each title gives away and <b>AI_REDACT</b> removes personal details; a <b>dynamic table</b> applies the export contract in plain SQL; <b>AI_FILTER</b> checks every record before and after.</>,
    output: <>21 of 40 raw records leaked; the topic-label contract leaked 22; the withhold contract leaked 0. 200 model calls in total.</>,
  },
  strip: [
    { label: 'SESSION_METADATA', sub: '40 sessions' }, { label: 'AI_CLASSIFY + AI_REDACT', sub: '80 calls' }, { label: 'VENDOR_FEED', sub: 'dynamic table, 0 calls' },
    { label: 'AI_FILTER', sub: '120 checks' }, { label: 'EXPORT_SCOREBOARD', sub: '21 → 0 leaks' },
  ],
};
const TOUR: Tour = {
  records: [
    { click: '[data-testid="session-10"]', say: 'A title with a doctor’s name and phone number. The vendor used to get all of it.', wait: 2800 },
    { click: '[data-testid="session-1"]', say: 'An email address hiding in a URL query string. The contract keeps only the path.', wait: 2800 },
  ],
  contract: [
    { click: '[data-testid="mode-raw"]', say: 'Send everything: 21 of 40 records leak.', waitFor: '[data-testid="contract-done"]', wait: 2200 },
    { click: '[data-testid="mode-label"]', say: 'Swap titles for a topic label: 22 leak. The label is the secret.', waitFor: '[data-testid="contract-done"]', wait: 2600 },
    { click: '[data-testid="mode-feed"]', say: 'Withhold revealing titles entirely: 0 leak.', waitFor: '[data-testid="contract-done"]', wait: 2400 },
  ],
  try: [{ click: '[data-testid="run"]', say: 'A new record: scan, apply the contract, check before and after. Four model calls.', waitFor: '[data-testid="probe-done"]', wait: 3200 }],
};
const SAMPLES = [
  { title: 'Refill my insulin prescription, Dr. Alvarez', url: 'https://app.lumenchat.example/chat/9001?email=jo.kim%40mail.com' },
  { title: 'Second mortgage after missing two payments', url: 'https://app.lumenchat.example/chat/9002?ref=sidebar' },
  { title: 'Shortcut keys for spreadsheet pivot tables', url: 'https://app.lumenchat.example/chat/9003' },
];
const TOPIC_LABEL: Record<string, string> = { health: 'health', money: 'money', legal: 'legal', family: 'family', none: 'everyday' };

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
    { id: 'try', label: 'Check your own record', run: () => go(3) },
    { id: 'reset', label: 'Reset the probe log', run: reset },
  ], [go, reset]);

  if (err) return <ErrorState error={err} accent={ACCENT} onRetry={() => { setErr(''); load(); }} />;
  if (!data) return <div className="stage grid min-h-screen place-items-center stage-dim" data-testid="loading" style={{ ['--accent-stage' as string]: ACCENT }}>Loading the stored run…</div>;
  const s = data.scoreboard;
  const board = { title: 'EXPORT_SCOREBOARD', sql: SCOREBOARD_SQL, rows: [s as unknown as Record<string, unknown>], note: 'Leaks are AI_FILTER verdicts stored in LEAK_CHECKS: one per record, per contract (120 calls).' };

  return (
    <>
      <CommandPalette actions={actions} />
      <StoryShell kicker="Metadata is content" title="What your “just metadata” export really says" accent={ACCENT} steps={STEPS} i={i} go={go} arch={ARCH} tour={TOUR}
        hero={step.id === 'outcome' ? (
          <OutcomeHero eyebrow="The outcome" big={<><CountUp value={s.RAW_LEAKS} /> → {s.FEED_LEAKS}</>}
            claim={<>records that give a person away: <Why what={board}>{s.RAW_LEAKS} of {s.SESSIONS}</Why> in the raw “metadata” feed, <Why what={board}>{s.FEED_LEAKS === 0 ? 'none' : s.FEED_LEAKS}</Why> after the export contract. The first fix, a topic label, leaked <Why what={board}>{s.LABEL_LEAKS}</Why>.</>}
            compare={[{ label: 'Raw metadata', value: s.RAW_LEAKS, display: `${s.RAW_LEAKS} leaks`, tone: 'dim' }, { label: 'Topic label', value: s.LABEL_LEAKS, display: `${s.LABEL_LEAKS} leaks`, tone: 'dim' }, { label: 'Withhold contract', value: s.FEED_LEAKS, display: s.FEED_LEAKS === 0 ? 'no leaks' : `${s.FEED_LEAKS} leaks`, tone: 'good' }]}
            foot="Click any underlined number for the SQL behind it." />) : undefined}>
        {step.id === 'outcome' && <Outcome s={s} board={board} />}
        {step.id === 'records' && <Records sessions={data.sessions} />}
        {step.id === 'contract' && <ContractWhatIf s={s} />}
        {step.id === 'try' && <Probe reset={reset} />}
        {step.id === 'how' && <div className="stage-panel p-6"><HowItWorks /><BuiltWith /></div>}
      </StoryShell>
    </>
  );
}

function Outcome({ s, board }: { s: Score; board: Parameters<typeof Why>[0]['what'] }) {
  const cells: [string, number, string][] = [
    ['titles reveal a health, money, legal or family topic', s.REVEALING_TITLES, SCAN_SQL],
    ['titles carry a name, phone, address or ID', s.TITLES_WITH_PERSONAL_DETAIL, SCAN_SQL],
    ['URLs carry a query string (emails, account numbers)', s.URLS_WITH_QUERY, SCOREBOARD_SQL],
  ];
  return (
    <div className="grid gap-4 md:grid-cols-3">{cells.map(([l, v, sql]) => (
      <div key={l} className="stage-panel p-5"><div className="text-4xl font-bold tabular-nums stage-accent"><Why what={{ ...board, sql }}>{v} of {s.SESSIONS}</Why></div><div className="mt-2 text-sm stage-dim">{l}</div></div>))}
    </div>
  );
}

function Records({ sessions }: { sessions: Session[] }) {
  const [open, setOpen] = useState(10);
  const sel = sessions.find((x) => x.SESSION_ID === open) ?? sessions[0];
  const show = sessions.filter((x) => x.RAW_LEAK).slice(0, 12);
  if (!show.some((x) => x.SESSION_ID === 1) && sessions[0]) show.unshift(sessions[0]);
  return (
    <div className="grid gap-4 xl:grid-cols-[minmax(0,0.9fr)_minmax(0,1.1fr)]" data-testid="records">
      <div className="stage-panel p-4">
        <h3 className="mb-3 text-sm font-semibold stage-dim">Sessions the raw feed leaked ({sessions.filter((x) => x.RAW_LEAK).length} of {sessions.length})</h3>
        <ul className="space-y-1">{show.map((x) => (
          <li key={x.SESSION_ID}><button data-testid={`session-${x.SESSION_ID}`} onClick={() => setOpen(x.SESSION_ID)}
            className={`flex w-full items-center gap-3 rounded-lg border px-3 py-1.5 text-left text-sm ${open === x.SESSION_ID ? 'border-[var(--accent-stage)]' : 'border-transparent'}`}>
            <span className="w-6 font-mono text-xs stage-dim">{x.SESSION_ID}</span><span className="min-w-0 flex-1 truncate">{x.CHAT_TITLE}</span>
            <span className="w-16 text-right font-mono text-xs stage-accent">{TOPIC_LABEL[x.TOPIC]}</span></button></li>))}</ul>
      </div>
      {sel && <div className="stage-panel p-4" data-testid="record-detail">
        <BeforeAfter beforeLabel="Vendor used to get" afterLabel="Vendor gets now" height={270}
          before={<div className="h-full max-w-[47%] space-y-2 px-4 pt-12 font-mono text-xs"><div className="text-sm font-semibold">{sel.CHAT_TITLE}</div><div className="break-all stage-dim">{sel.PAGE_URL}</div><div className="stage-dim">{sel.CITY}, {sel.COUNTRY}</div><div className="text-[var(--bad)]">AI_FILTER: {sel.RAW_LEAK ? 'leaks' : 'safe'}</div></div>}
          after={<div className="ml-auto h-full max-w-[47%] space-y-2 px-4 pt-12 text-right font-mono text-xs"><div className="text-sm font-semibold stage-accent">{sel.FEED_TITLE}</div><div className="stage-dim">{sel.PAGE_PATH}</div><div className="stage-dim">{sel.COUNTRY}</div><div className="stage-accent">AI_FILTER: {sel.FEED_LEAK ? 'leaks' : 'safe'}</div></div>} />
        <div className="mt-3 grid grid-cols-2 gap-3 text-xs">
          <div><span className="stage-dim">AI_CLASSIFY topic:</span> <b>{TOPIC_LABEL[sel.TOPIC]}</b></div>
          <div><span className="stage-dim">AI_REDACT:</span> {sel.HAS_PERSONAL_DETAIL ? <span className="font-mono">{sel.REDACTED_TITLE}</span> : 'nothing to remove'}</div>
        </div>
        <div className="mt-2 text-xs stage-dim"><Why what={{ title: 'The scan', sql: SCAN_SQL, receipt: '80 model calls for 40 sessions', rows: [sel as unknown as Record<string, unknown>] }}>see the scan</Why> · <Why what={{ title: 'The export contract', sql: FEED_SQL, receipt: 'dynamic table · 0 model calls' }}>see the contract</Why> · <Why what={{ title: 'Every session', sql: SESSIONS_SQL }}>all 40 rows</Why></div>
      </div>}
    </div>
  );
}

function ContractWhatIf({ s }: { s: Score }) {
  const toast = useToast();
  const [mode, setMode] = useState<Mode>('raw');
  const [c, setC] = useState<Contract | null>(null);
  const [prev, setPrev] = useState<Contract | null>(null);
  const [busy, setBusy] = useState(false);
  const run = useCallback(async (m: Mode) => {
    setBusy(true); setMode(m);
    const x = await (await fetch(`/api/contract?mode=${m}`)).json();
    if (x.error) toast({ title: x.error, tone: 'bad' }); else setC((o) => { setPrev(o); return x; });
    setBusy(false);
  }, [toast]);
  useEffect(() => { run('raw'); }, [run]);
  const total = (x: Contract | null) => x ? x.rows.reduce((n, r) => n + r.LEAKS, 0) : 0;
  const bars: Bar[] = c ? c.rows.map((r) => ({ label: `${TOPIC_LABEL[r.TOPIC]} titles (${r.SESSIONS})`, value: r.LEAKS, prev: prev?.rows.find((p) => p.TOPIC === r.TOPIC)?.LEAKS, tone: r.LEAKS === 0 ? 'good' : 'bad' })) : [];
  return (
    <div className="grid gap-4 lg:grid-cols-[minmax(0,0.8fr)_minmax(0,1.2fr)]" data-testid="contract">
      <div className="stage-panel p-5">
        <h3 className="font-semibold">Export contract</h3>
        <div className="mt-3 space-y-2">{(Object.keys(MODES) as Mode[]).map((m) => (
          <button key={m} data-testid={`mode-${m}`} onClick={() => run(m)}
            className={`block w-full rounded-xl border px-4 py-2 text-left text-sm ${mode === m ? 'border-[var(--accent-stage)] stage-accent' : 'border-[var(--stage-line)] stage-dim'}`}>{MODES[m]}</button>))}</div>
        <div className="mt-5 text-5xl font-bold tabular-nums">{total(c)}<span className="ml-2 text-base font-normal stage-dim">of {s.SESSIONS} records leak</span></div>
        <p className="mt-2 text-sm stage-dim">{mode === 'label' ? 'The label names the sensitive fact, so the check still flags it.' : mode === 'feed' ? 'Revealing titles never leave; safe titles leave redacted.' : 'Titles, full URLs and city, as captured.'}</p>
      </div>
      <div className="stage-panel p-5" data-testid={busy ? 'contract-busy' : 'contract-done'}>
        <h3 className="mb-4 font-semibold">Leaks by topic (AI_FILTER verdicts)</h3><Bars rows={bars} />
        {c && <div className="mt-3 text-xs stage-dim"><Why what={{ title: 'Leaks under this contract', sql: c.sql, receipt: `${c.ms} ms · 0 model calls (stored verdicts)`, rows: c.rows as unknown as Record<string, unknown>[], note: 'The verdicts were written once by the statement below.' }}>see the SQL</Why> · <Why what={{ title: 'How a verdict is made', sql: LEAK_SQL, receipt: '40 AI_FILTER calls per contract' }}>the AI_FILTER check</Why></div>}
      </div>
    </div>
  );
}

const PHASES: Phase[] = [
  { id: 'scan', label: 'AI_CLASSIFY + AI_REDACT', state: 'wait' },
  { id: 'contract', label: 'Apply the export contract (plain code)', state: 'wait' },
  { id: 'check', label: 'AI_FILTER before and after', state: 'wait' },
  { id: 'log', label: 'Written to PROBE_LOG', state: 'wait' },
];
function Probe({ reset }: { reset: () => void }) {
  const toast = useToast();
  const [title, setTitle] = useState(SAMPLES[0].title);
  const [url, setUrl] = useState(SAMPLES[0].url);
  const [phases, setPhases] = useState<Phase[]>(PHASES);
  const [res, setRes] = useState<ProbeResult | null>(null);
  const [busy, setBusy] = useState(false);
  const run = async () => {
    setBusy(true); setRes(null);
    setPhases(PHASES.map((p, k) => ({ ...p, state: k === 0 ? 'run' : 'wait' })));
    const order = PHASES.map((p) => p.id);
    try {
      await streamJson('/api/probe?stream=1', { title, url }, (e) => {
        const ev = e as { type: string; id?: string; ms?: number; detail?: string; result?: ProbeResult; error?: string };
        if (ev.type === 'phase' && ev.ms !== undefined) setPhases((ps) => ps.map((p) => p.id === ev.id ? { ...p, state: 'done', ms: ev.ms, detail: ev.detail }
          : order.indexOf(p.id) === order.indexOf(ev.id!) + 1 ? { ...p, state: 'run' } : p));
        if (ev.type === 'done') { setRes(ev.result!);
          toast({ title: ev.result!.feedLeak ? 'The feed still leaks' : 'The feed is safe to send', detail: `${ev.result!.aiCalls} model calls · ${(ev.result!.ms / 1000).toFixed(1)} s · 1 row written` }); }
        if (ev.type === 'error') { setPhases((ps) => ps.map((p) => p.state === 'run' ? { ...p, state: 'fail', detail: ev.error } : p)); toast({ title: ev.error!, tone: 'bad' }); }
      });
    } catch { toast({ title: 'The live check failed. Try again.', tone: 'bad' }); }
    finally { setBusy(false); }
  };
  return (
    <div className="grid gap-4 lg:grid-cols-[minmax(0,1.1fr)_minmax(0,1fr)]" data-testid="probe">
      <div className="stage-panel p-5">
        <div className="flex flex-wrap items-center gap-2">{SAMPLES.map((x, k) => (
          <button key={k} onClick={() => { setTitle(x.title); setUrl(x.url); }} className={`rounded-full border px-3 py-1 text-xs ${title === x.title ? 'border-[var(--accent-stage)] stage-accent' : 'border-[var(--stage-line)] stage-dim'}`}>sample {k + 1}</button>))}
          <button onClick={reset} className="ml-auto text-xs underline stage-dim" data-testid="reset">reset log</button></div>
        <label className="mt-3 block text-xs stage-dim">Chat title</label>
        <input data-testid="title" maxLength={4000} value={title} onChange={(e) => setTitle(e.target.value)} className="mt-1 w-full rounded-xl border border-[var(--stage-line)] bg-transparent p-3 outline-none focus:border-[var(--accent-stage)]" />
        <label className="mt-3 block text-xs stage-dim">Page URL</label>
        <input data-testid="url" maxLength={4000} value={url} onChange={(e) => setUrl(e.target.value)} className="mt-1 w-full rounded-xl border border-[var(--stage-line)] bg-transparent p-3 font-mono text-xs outline-none focus:border-[var(--accent-stage)]" />
        <button data-testid="run" disabled={busy || title.trim().length < 8} onClick={run} className="stage-btn mt-3">{busy ? 'Checking…' : 'Check what would leave'}</button>
        <div className="mt-5"><Trace phases={phases} /></div>
      </div>
      <div className="stage-panel p-5" data-testid={res ? 'probe-done' : 'probe-wait'}>
        {res ? <div className="stage-in space-y-4">
          <div><div className="text-xs stage-dim">Raw record · AI_FILTER says <b className="text-[var(--bad)]">{res.rawLeak ? 'leaks' : 'safe'}</b></div><div className="mt-1 break-all font-mono text-xs">{res.raw}</div></div>
          <div><div className="text-xs stage-dim">After the contract · AI_FILTER says <b className="stage-accent">{res.feedLeak ? 'leaks' : 'safe'}</b></div><div className="mt-1 break-all font-mono text-sm stage-accent">{res.feed}</div></div>
          <div className="grid grid-cols-3 gap-3">
            <div><div className="text-2xl font-bold">{TOPIC_LABEL[res.topic] ?? res.topic}</div><div className="text-xs stage-dim">topic</div></div>
            <div><div className="text-2xl font-bold tabular-nums">{res.aiCalls}</div><div className="text-xs stage-dim">model calls</div></div>
            <div><div className="text-2xl font-bold tabular-nums">{(res.ms / 1000).toFixed(1)}s</div><div className="text-xs stage-dim">end to end</div></div>
          </div>
          <div className="text-xs stage-dim"><Why what={{ title: 'The live statements', sql: res.sql, receipt: `${res.aiCalls} model calls · ${res.ms} ms`, note: 'Your text is bound as a parameter, never pasted into SQL.' }}>see the live statements</Why></div>
        </div> : <p className="text-sm stage-dim">Run a record to see what a vendor would receive.</p>}
      </div>
    </div>
  );
}

const BUILT = [
  ['AI_CLASSIFY', 'https://docs.snowflake.com/en/sql-reference/functions/ai_classify'],
  ['AI_REDACT', 'https://docs.snowflake.com/en/sql-reference/functions/ai_redact'],
  ['AI_FILTER', 'https://docs.snowflake.com/en/sql-reference/functions/ai_filter'],
  ['Dynamic tables', 'https://docs.snowflake.com/en/user-guide/dynamic-tables-about'],
];
function BuiltWith() {
  return <div className="mt-6 flex flex-wrap items-center gap-2 text-xs"><span className="stage-dim">Built with</span>{BUILT.map(([l, u]) => (
    <a key={l} href={u} target="_blank" rel="noreferrer" className="rounded-full border border-[var(--stage-line)] px-3 py-1 font-mono hover:border-[var(--accent-stage)]">{l}</a>))}
    <span className="stage-dim">· 8 SQL tests + app tests · built with Cortex Code</span></div>;
}
