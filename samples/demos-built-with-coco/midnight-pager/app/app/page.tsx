'use client';
import { useCallback, useEffect, useRef, useState } from 'react';
import { CodePanel } from '@/components/code-panel';
import { HowItWorks } from '@/components/how-it-works';
import { BUILT_WITH } from '@/lib/constants';

type Row = Record<string, any>;
type Ev = { type: 'tool' | 'done' | 'error'; name?: string; input?: Row; text?: string };
const LABEL: Record<string, string> = {
  query_snowflake: 'Snowflake SQL', post_status_update: 'Status update → INCIDENT_STATUS',
  open_data_team_handoff: 'Handoff → DATA_TEAM_HANDOFFS', subagent: 'Subagent', shell: 'Shell', read: 'Read file', write: 'Write file',
  manage_background_task: 'Background task', retrieve_context: 'Recover context',
};
const TOUR = [
  { id: 'page', text: '1. 03:00: revenue shows -38% overnight. Page the Strands Harness agent and watch it work.' },
  { id: 'timeline', text: '2. Every tool call streams in. Click a Snowflake SQL step to see the exact query.' },
  { id: 'updates', text: '3. Stakeholder updates land in a Snowflake table as the agent posts them.' },
  { id: 'outcome', text: '4. The outcome: a handoff with evidence SQL for the data team to fix in CoCo, plus the final report.' },
  { id: 'how', text: '5. How it works: one create_harness() call, three tools, all data in Snowflake.' },
];

/** Shows every agent file path relative to the demo folder (incident/..., out/...), wherever it appears. */
export function shortPath(p: unknown) {
  return String(p ?? '').replace(/(?:\/[\w.@-]+)+?\/(?=(?:incident|out)(?:\/|\b))/g, '');
}

export default function Page() {
  const [events, setEvents] = useState<Ev[]>([]);
  const [state, setState] = useState<Row | null>(null);
  const [post, setPost] = useState<string | null>(null);
  const [busy, setBusy] = useState<'' | 'run' | 'reset'>('');
  const [err, setErr] = useState('');
  const [open, setOpen] = useState<number | null>(null);
  const [tab, setTab] = useState<'handoff' | 'report' | 'postmortem'>('handoff');
  const [showCode, setShowCode] = useState(false);
  const [t0, setT0] = useState(0);
  const [now, setNow] = useState(0);
  const [tour, setTour] = useState(-1);
  const timer = useRef<ReturnType<typeof setInterval> | null>(null);

  const load = useCallback(async () => {
    const r = await fetch('/api/state'); const j = await r.json();
    if (!r.ok) setErr(j.error); else setState(j);
    const p = await (await fetch('/api/postmortem')).json(); setPost(p.markdown);
  }, []);
  useEffect(() => { load(); }, [load]);
  useEffect(() => { if (tour >= 0) document.getElementById(TOUR[tour].id)?.scrollIntoView({ behavior: 'smooth', block: 'start' }); }, [tour]);

  const page = async () => {
    setBusy('run'); setErr(''); setEvents([]); setOpen(null); setT0(Date.now()); setNow(Date.now());
    timer.current = setInterval(() => { setNow(Date.now()); load(); }, 3000);
    try {
      const r = await fetch('/api/run', { method: 'POST' });
      if (!r.ok || !r.body) { setErr((await r.json()).error); return; }
      const reader = r.body.getReader(); const dec = new TextDecoder(); let rest = '';
      for (;;) {
        const { value, done } = await reader.read(); if (done) break;
        const parts = (rest + dec.decode(value, { stream: true })).split('\n'); rest = parts.pop() ?? '';
        const evs = parts.filter(Boolean).map((l) => JSON.parse(l) as Ev);
        if (evs.length) setEvents((e) => [...e, ...evs]);
        const bad = evs.find((e) => e.type === 'error'); if (bad) setErr(bad.text ?? 'Agent error');
      }
    } finally {
      if (timer.current) clearInterval(timer.current);
      setNow(Date.now()); setBusy(''); await load();
    }
  };
  const reset = async () => {
    setBusy('reset'); setErr('');
    const r = await fetch('/api/reset', { method: 'POST' }); const j = await r.json();
    if (!r.ok) setErr(j.error); else { setEvents([]); setT0(0); }
    setBusy(''); await load();
  };

  const tools = events.filter((e) => e.type === 'tool');
  const done = events.find((e) => e.type === 'done');
  const gap: Row[] = state?.gap ?? [];
  const dropped = gap.reduce((s, g) => s + Number(g.ORDERS_DROPPED ?? 0), 0);
  const on = (id: string) => (tour >= 0 && TOUR[tour].id === id ? 'tour-on' : '');
  const h = state?.handoff;

  return (
    <main className="mx-auto max-w-6xl p-6 space-y-6">
      <header className="flex items-center justify-between gap-4">
        <div>
          <h1 className="text-3xl font-bold tracking-tight">Midnight Pager</h1>
          <p className="text-muted-foreground">03:00 UTC. The exec revenue dashboard shows -38% overnight and the board pre-read ships at 10:00. Real drop, or bad data?</p>
        </div>
        <button data-testid="tour" className="rounded-lg bg-primary text-primary-foreground px-4 py-2 font-semibold shrink-0" onClick={() => setTour((t) => (t + 1 >= TOUR.length ? -1 : t + 1))}>
          {tour < 0 ? 'Guided tour' : tour + 1 >= TOUR.length ? 'End tour' : 'Next step'}
        </button>
      </header>
      {tour >= 0 && <div className="card-x font-medium" data-testid="tour-text">{TOUR[tour].text}</div>}
      {err && <div className="card-x text-red-700" data-testid="error">{err}</div>}

      <section id="page" className={`card-x flex flex-wrap items-center gap-3 ${on('page')}`}>
        <button data-testid="page-btn" disabled={!!busy} onClick={page} className="rounded-lg bg-primary text-primary-foreground px-5 py-2 font-semibold">
          {busy === 'run' ? 'Agent investigating…' : 'Trigger the 3 a.m. page'}
        </button>
        <button data-testid="reset-btn" disabled={!!busy} onClick={reset} className="rounded-lg border px-4 py-2 font-semibold">
          {busy === 'reset' ? 'Resetting…' : 'Reset incident'}
        </button>
        <span className="text-sm text-muted-foreground">Runs <code>src/pager.py</code>: a Strands Harness agent with read-only access to COCO_DEMOS.MIDNIGHT_PAGER.</span>
      </section>

      <section className="grid grid-cols-2 md:grid-cols-5 gap-4" data-testid="kpis">
        <div className="card-x"><div className="text-sm text-muted-foreground">Elapsed</div><div className="kpi">{t0 ? `${Math.round((now - t0) / 1000)}s` : '—'}</div></div>
        <div className="card-x"><div className="text-sm text-muted-foreground">Tool calls</div><div className="kpi" data-testid="kpi-tools">{tools.length}</div></div>
        <div className="card-x"><div className="text-sm text-muted-foreground">Snowflake queries</div><div className="kpi">{tools.filter((t) => t.name === 'query_snowflake').length}</div></div>
        <div className="card-x"><div className="text-sm text-muted-foreground">Status updates</div><div className="kpi">{state?.status?.length ?? '…'}</div></div>
        <div className="card-x"><div className="text-sm text-muted-foreground">Orders missing on 12-02</div><div className="kpi" data-testid="kpi-dropped">{state ? dropped : '…'}</div><div className="text-xs">{gap.filter((g) => Number(g.ORDERS_DROPPED) > 0).map((g) => `${g.CURRENCY} ${g.ORDERS_DROPPED}`).join(' · ')}</div></div>
      </section>

      <div className="grid md:grid-cols-[3fr_2fr] gap-4">
        <section id="timeline" className={`card-x ${on('timeline')}`}>
          <h2 className="text-xl font-semibold mb-2">Agent timeline</h2>
          {!tools.length && <p className="text-sm text-muted-foreground">{busy === 'run' ? 'Starting the harness…' : 'Trigger the page to watch the agent work.'}</p>}
          <ol className="space-y-1 max-h-[28rem] overflow-auto">
            {tools.map((e, i) => (
              <li key={i} data-testid="tool-row" className="border-t pt-1">
                <button className="text-left w-full text-sm" onClick={() => setOpen(open === i ? null : i)}>
                  <span className="pill border mr-2">{i + 1}</span><b>{LABEL[e.name ?? ''] ?? e.name}</b>
                  <span className="text-muted-foreground"> {shortPath(e.input?.path ?? e.input?.title ?? e.input?.command).slice(0, 70)}</span>
                </button>
                {open === i && (e.name === 'query_snowflake'
                  ? <CodePanel title="The query the agent ran" code={String(e.input?.sql ?? '')} />
                  : <pre className="code-panel" data-testid="tool-detail">{shortPath(JSON.stringify(e.input, (_k, v) => (typeof v === 'string' && v.length > 700 ? v.slice(0, 700) + '…' : v), 2))}</pre>)}
              </li>
            ))}
          </ol>
        </section>

        <section id="updates" className={`card-x ${on('updates')}`}>
          <h2 className="text-xl font-semibold">Stakeholder updates</h2>
          <p className="text-xs text-muted-foreground mb-2">COCO_DEMOS.MIDNIGHT_PAGER.INCIDENT_STATUS</p>
          <div className="space-y-2 max-h-[28rem] overflow-auto">
            {(state?.status ?? []).map((u: Row, i: number) => (
              <div key={i} className="card-x text-sm" data-testid="status-row"><div className="font-semibold">{u.TS} · {u.SEVERITY}</div><p className="mt-1">{u.MESSAGE}</p></div>
            ))}
            {!state?.status?.length && <p className="text-sm text-muted-foreground">No updates yet.</p>}
          </div>
        </section>
      </div>

      <section id="outcome" className={`card-x ${on('outcome')}`}>
        <div className="flex gap-2 mb-3">
          {(['handoff', 'report', 'postmortem'] as const).map((t) => (
            <button key={t} data-testid={`tab-${t}`} onClick={() => setTab(t)} className={`pill border ${tab === t ? 'bg-primary text-primary-foreground' : ''}`}>
              {t === 'handoff' ? 'Handoff to the data team' : t === 'report' ? 'Final report' : 'POSTMORTEM.md'}
            </button>
          ))}
        </div>
        {tab === 'handoff' && (h ? (
          <div className="space-y-2 text-sm" data-testid="handoff">
            <div className="font-semibold text-base">{h.TITLE} <span className="pill border ml-1">{h.STATUS}</span></div>
            <p><b>Root cause.</b> {h.ROOT_CAUSE}</p>
            <p><b>Requested fix.</b> {h.REQUESTED_FIX}</p>
            <CodePanel title="Evidence SQL from the agent" code={String(h.EVIDENCE_SQL)} />
            <p className="text-muted-foreground">Next: the finance data team opens this in CoCo, then builds, tests and backfills the fix.</p>
          </div>) : <p className="text-sm text-muted-foreground">No handoff yet.</p>)}
        {tab === 'report' && <p className="whitespace-pre-wrap text-sm max-h-[28rem] overflow-auto" data-testid="report">{done?.text ? shortPath(done.text) : "The agent's final answer, shown when a run finishes."}</p>}
        {tab === 'postmortem' && <pre className="whitespace-pre-wrap text-sm max-h-[28rem] overflow-auto">{post ? shortPath(post) : 'Written by the agent at the end of a run (out/POSTMORTEM.md).'}</pre>}
        <button data-testid="show-code" className="mt-3 text-sm underline" onClick={() => setShowCode(!showCode)}>{showCode ? 'Hide the code' : 'Show me the code'}</button>
        {showCode && <CodePanel title="The independent check (REVENUE_GAP view)" code={state?.code?.gap ?? ''} />}
      </section>

      <section id="how" className={`card-x ${on('how')}`}>
        <h2 className="text-xl font-semibold mb-2">How it works</h2>
        <HowItWorks />
        <CodePanel title="The agent (src/pager.py)" code={`agent = create_harness(
  model=OpenAIModel(base_url="https://<account>.snowflakecomputing.com/api/v2/cortex/v1",
                    api_key=SNOWFLAKE_PAT, model_id="openai-gpt-5"),
  instructions=INSTRUCTIONS,
  tools=[query_snowflake, post_status_update, open_data_team_handoff],
  builtin_tools=["shell", "read", "write", "subagent"],
)`} />
      </section>

      <footer className="flex flex-wrap gap-2 text-sm" data-testid="built-with">
        <span className="text-muted-foreground">Built with:</span>
        {BUILT_WITH.map((b) => <a key={b.label} href={b.href} target="_blank" rel="noreferrer" className="pill border">{b.label}</a>)}
      </footer>
    </main>
  );
}
