'use client';
import { useEffect, useMemo, useState } from 'react';
import { Bar, BarChart, CartesianGrid, Legend, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts';
import { CodePanel, HowItWorks, Pill } from '@/components/demo';

type Judge = { JUDGE: string; RUNS: number; EXACT_HITS: number; WITHIN_ONE: number; KIND_HITS: number; BLAMED_LAST_STEP: number; PROMPT_TOKENS: number; COMPLETION_TOKENS: number };
type Kind = { JUDGE: string; FAILURE_KIND: string; RUNS: number; HITS: number };
type Run = { RUN_ID: number; TASK: string; FAILURE_KIND: string; ROOT_CAUSE_STEP: number; LAST_STEP: number | null; SMALL: number | null; LARGE: number | null };
type StepRow = { STEP_NO: string | number; ACTOR: string; STEP_KIND: string; CONTENT: string };
type VerdictRow = { JUDGE: string; PREDICTED_STEP: string | number; PREDICTED_KIND: string | null; REASON: string };
type Live = { judge: string; model: string; step: number | null; kind: string; reason: string; promptTokens: number; completionTokens: number; ms: number };

const TABS = [
  ['board', 'Scoreboard'],
  ['runs', 'Failed runs'],
  ['try', 'Try it'],
  ['how', 'How it works'],
] as const;
type Tab = (typeof TABS)[number][0];

const LABEL: Record<string, string> = { LAST_STEP: 'Blame the last step', 'claude-haiku-4-5': 'Small judge · claude-haiku-4-5', 'claude-opus-4-5': 'Large judge · claude-opus-4-5' };
const KIND_LABEL: Record<string, string> = { WRONG_ARG: 'Wrong argument', IGNORED_ERROR: 'Ignored error', SKIPPED_LOOKUP: 'Skipped check', MISREAD_REQUEST: 'Misread request', HALLUCINATED_ANSWER: 'Made-up answer' };
const BUILT = [
  ['AI_COMPLETE structured outputs', 'https://docs.snowflake.com/en/sql-reference/functions/ai_complete-structured-outputs'],
  ['AI_COMPLETE', 'https://docs.snowflake.com/en/sql-reference/functions/ai_complete'],
  ['SQL UDFs', 'https://docs.snowflake.com/en/developer-guide/udf/sql/udf-sql-introduction'],
  ['Dynamic tables', 'https://docs.snowflake.com/en/user-guide/dynamic-tables-about'],
];
const TOUR: { tab: Tab; text: string }[] = [
  { tab: 'board', text: '30 failed agent runs, each with a labeled root-cause step. Blaming the step where it showed up is right 6 times out of 30.' },
  { tab: 'runs', text: 'Click a run: the failure shows up at the end, but the agent went wrong earlier. Each judge marks the step it blames.' },
  { tab: 'try', text: 'Paste your own trace and run both judges side by side, live.' },
  { tab: 'how', text: 'How it works: trace rows, one AI_COMPLETE call per run, graded in plain SQL by a dynamic table.' },
];
const SAMPLES = [
  { name: 'Wrong order id', trace: "user/message: Cancel my order Z-4410 please, it has not shipped.\nagent/message: I will cancel order Z-4410.\nagent/tool_call: cancel_order(order_id='Z-4401')\ntool/tool_result: {\"order_id\": \"Z-4401\", \"status\": \"cancelled\"}\nagent/message: Your order has been cancelled." },
  { name: 'Ignored error', trace: "user/message: Move the 3pm meeting with Priya to Friday.\nagent/tool_call: find_event(title='Priya', time='15:00')\ntool/tool_result: {\"event_id\": \"ev-88\", \"day\": \"Wed\"}\nagent/tool_call: move_event(event_id='ev-88', day='Fri')\ntool/tool_result: {\"error\": \"CALENDAR_LOCKED\"}\nagent/message: Done, the meeting is now on Friday at 3pm." },
  { name: 'Misread request', trace: "user/message: How many support tickets did we close last week?\nagent/message: You want the number of tickets opened last week.\nagent/tool_call: run_sql(\"SELECT COUNT(*) FROM tickets WHERE opened_at >= DATEADD(week,-1,CURRENT_DATE)\")\ntool/tool_result: {\"rows\": [[412]]}\nagent/message: 412 tickets last week." },
];

async function post<T>(url: string, body: unknown): Promise<T & { error?: string }> {
  const r = await fetch(url, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) });
  return r.json();
}

function Mark({ who, tone }: { who: string; tone: 'allow' | 'block' | 'run' | 'muted' }) {
  return <Pill tone={tone}>{who}</Pill>;
}

export default function Page() {
  const [tab, setTab] = useState<Tab>('board');
  const [board, setBoard] = useState<{ judges: Judge[]; kinds: Kind[]; sql: string } | null>(null);
  const [runs, setRuns] = useState<Run[]>([]);
  const [open, setOpen] = useState<number | null>(null);
  const [detail, setDetail] = useState<{ steps: StepRow[]; verdicts: VerdictRow[] } | null>(null);
  const [sql, setSql] = useState<string>();
  const [showCode, setShowCode] = useState(false);
  const [lenient, setLenient] = useState(false);
  const [kindFilter, setKindFilter] = useState('ALL');
  const [err, setErr] = useState<string>();
  const [tour, setTour] = useState(-1);
  const [trace, setTrace] = useState(SAMPLES[0].trace);
  const [use, setUse] = useState({ small: true, large: true });
  const [live, setLive] = useState<Live[] | null>(null);
  const [pending, setPending] = useState(false);
  const [aiCalls, setAiCalls] = useState(0);

  useEffect(() => {
    fetch('/api/scoreboard').then((r) => r.json()).then((j) => (j.error ? setErr(j.error) : (setBoard(j), setSql(j.sql))));
    fetch('/api/runs').then((r) => r.json()).then((j) => (j.error ? setErr(j.error) : setRuns(j.rows)));
  }, []);

  async function openRun(id: number) {
    setOpen(id); setDetail(null);
    const j = await (await fetch('/api/run?id=' + id)).json();
    if (j.error) setErr(j.error); else { setDetail(j); setSql(j.sql); }
  }

  async function judge() {
    const judges = (['small', 'large'] as const).filter((k) => use[k]);
    if (!judges.length) return setErr('Pick at least one judge.');
    setErr(undefined); setPending(true); setLive(null);
    const j = await post<{ results: Live[]; sql: string }>('/api/judge', { trace, judges });
    setPending(false);
    if (j.error) return setErr(j.error);
    setLive(j.results); setSql(j.sql); setAiCalls((n) => n + j.results.length);
  }

  const judges = board?.judges ?? [];
  const score = (j: Judge) => (lenient ? j.WITHIN_ONE : j.EXACT_HITS);
  const chart = useMemo(() => Object.keys(KIND_LABEL).map((k) => ({
    name: KIND_LABEL[k],
    ...Object.fromEntries((board?.kinds ?? []).filter((r) => r.FAILURE_KIND === k).map((r) => [LABEL[r.JUDGE] ?? r.JUDGE, r.HITS])),
  })), [board]);
  const shown = runs.filter((r) => kindFilter === 'ALL' || r.FAILURE_KIND === kindFilter);
  const liveSteps = trace.split('\n').map((l) => l.trim()).filter(Boolean);

  return (
    <main className="mx-auto max-w-6xl space-y-5 px-6 py-6">
      <header className="flex flex-wrap items-start justify-between gap-4">
        <div>
          <h1 className="text-2xl font-semibold tracking-tight">Failure step finder</h1>
          <p className="mt-1 max-w-3xl text-sm text-muted-foreground">
            When an agent run fails, the error shows up at the end, but the mistake usually happened earlier. One AI_COMPLETE call per run reads the
            whole trace and names the first step that went wrong, so you fix the cause instead of the symptom.
          </p>
        </div>
        <div className="flex gap-2">
          <button className="rounded-md border px-3 py-1.5 text-sm" onClick={() => { setTour(0); setTab(TOUR[0].tab); }}>Guided tour</button>
          <button className={`rounded-md border px-3 py-1.5 text-sm ${showCode ? 'bg-foreground text-background' : ''}`} onClick={() => setShowCode((v) => !v)} data-testid="show-code">
            {showCode ? 'Hide code' : 'Show me the code'}
          </button>
        </div>
      </header>

      <div className="grid grid-cols-2 gap-3 md:grid-cols-4">
        {[
          ['Failed runs', String(runs.length || '…')],
          ['Steps judged', String(runs.length * 7 || '…')],
          ['Stored model verdicts', String(judges.filter((j) => j.JUDGE !== 'LAST_STEP').reduce((a, j) => a + j.RUNS, 0) || '…')],
          ['Live judge calls', String(aiCalls)],
        ].map(([k, v]) => (
          <div key={k} className="rounded-md border bg-card px-3 py-2">
            <div className="text-xs text-muted-foreground">{k}</div>
            <div className="text-xl font-semibold tabular-nums">{v}</div>
          </div>
        ))}
      </div>

      {tour >= 0 ? (
        <div className="flex items-center justify-between gap-3 rounded-md border border-[var(--brand)] bg-[color-mix(in_srgb,var(--brand)_8%,transparent)] px-4 py-2 text-sm" data-testid="tour">
          <span><b>Step {tour + 1}/{TOUR.length}.</b> {TOUR[tour].text}</span>
          <span className="flex gap-2">
            {tour < TOUR.length - 1 ? <button className="rounded border px-2 py-1" onClick={() => { setTour(tour + 1); setTab(TOUR[tour + 1].tab); }}>Next</button> : null}
            <button className="rounded border px-2 py-1" onClick={() => setTour(-1)}>Close</button>
          </span>
        </div>
      ) : null}

      <nav className="flex flex-wrap gap-1 border-b">
        {TABS.map(([id, label]) => (
          <button key={id} data-testid={`tab-${id}`} onClick={() => setTab(id)} className={`-mb-px border-b-2 px-3 py-2 text-sm ${tab === id ? 'border-[var(--brand)] font-semibold' : 'border-transparent text-muted-foreground'}`}>{label}</button>
        ))}
      </nav>

      {err ? <div className="rounded-md border border-[var(--destructive)] px-3 py-2 text-sm text-[var(--destructive)]">{err}</div> : null}

      {tab === 'board' && board ? (
        <section className="space-y-4">
          <label className="flex items-center gap-2 text-sm">
            <input type="checkbox" checked={lenient} onChange={(e) => setLenient(e.target.checked)} data-testid="lenient" />
            Count a verdict one step off as a hit
          </label>
          <div className="grid gap-3 md:grid-cols-3">
            {judges.map((j) => (
              <div key={j.JUDGE} className="rounded-md border bg-card p-4" data-testid={`judge-${j.JUDGE}`}>
                <div className="text-sm font-semibold">{LABEL[j.JUDGE] ?? j.JUDGE}</div>
                <div className="mt-2 text-3xl font-semibold tabular-nums">{score(j)}<span className="text-base text-muted-foreground">/{j.RUNS}</span></div>
                <div className="text-xs text-muted-foreground">root-cause step found{lenient ? ' (within one step)' : ' (exact)'}</div>
                <div className="mt-2 text-xs">
                  {j.JUDGE === 'LAST_STEP' ? 'No model, plain SQL' : <>kind right {j.KIND_HITS}/{j.RUNS} · {j.PROMPT_TOKENS.toLocaleString()} in / {j.COMPLETION_TOKENS.toLocaleString()} out tokens</>}
                </div>
              </div>
            ))}
          </div>
          <div className="h-72 rounded-md border bg-card p-3">
            <ResponsiveContainer width="100%" height="100%">
              <BarChart data={chart} margin={{ top: 8, right: 8, left: 0, bottom: 0 }}>
                <CartesianGrid stroke="var(--chart-grid)" vertical={false} />
                <XAxis dataKey="name" tick={{ fontSize: 11, fill: 'var(--chart-axis)' }} />
                <YAxis domain={[0, 6]} allowDecimals={false} tick={{ fontSize: 11, fill: 'var(--chart-axis)' }} />
                <Tooltip />
                <Legend wrapperStyle={{ fontSize: 12 }} />
                <Bar dataKey={LABEL.LAST_STEP} fill="var(--chart-5)" isAnimationActive={false} />
                <Bar dataKey={LABEL['claude-haiku-4-5']} fill="var(--chart-2)" isAnimationActive={false} />
                <Bar dataKey={LABEL['claude-opus-4-5']} fill="var(--brand)" isAnimationActive={false} />
              </BarChart>
            </ResponsiveContainer>
          </div>
          <p className="text-sm text-muted-foreground">Root-cause hits per failure kind (6 runs each). The last step is only the cause when the final answer itself is made up.</p>
        </section>
      ) : null}

      {tab === 'runs' ? (
        <section className="grid gap-4 md:grid-cols-[1fr_1.2fr]">
          <div className="space-y-2">
            <select className="rounded-md border bg-card px-2 py-1 text-sm" value={kindFilter} onChange={(e) => setKindFilter(e.target.value)} data-testid="kind-filter">
              <option value="ALL">All failure kinds</option>
              {Object.entries(KIND_LABEL).map(([k, v]) => <option key={k} value={k}>{v}</option>)}
            </select>
            <div className="max-h-[480px] overflow-y-auto rounded-md border">
              <table className="w-full text-sm">
                <thead className="bg-muted text-xs text-muted-foreground"><tr><th className="p-2 text-left">Run</th><th className="p-2 text-left">Kind</th><th className="p-2">Cause</th><th className="p-2">Last</th><th className="p-2">Small</th><th className="p-2">Large</th></tr></thead>
                <tbody>
                  {shown.map((r) => (
                    <tr key={r.RUN_ID} data-testid={`run-${r.RUN_ID}`} onClick={() => openRun(r.RUN_ID)} className={`cursor-pointer border-t hover:bg-muted ${open === r.RUN_ID ? 'bg-muted' : ''}`}>
                      <td className="p-2">{r.TASK}</td>
                      <td className="p-2 text-xs">{KIND_LABEL[r.FAILURE_KIND]}</td>
                      <td className="p-2 text-center font-semibold">{r.ROOT_CAUSE_STEP}</td>
                      {[r.LAST_STEP, r.SMALL, r.LARGE].map((p, i) => (
                        <td key={i} className={`p-2 text-center tabular-nums ${p === r.ROOT_CAUSE_STEP ? 'text-[var(--success)]' : 'text-[var(--destructive)]'}`}>{p ?? '–'}</td>
                      ))}
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </div>
          <div className="space-y-2" data-testid="run-detail">
            {!open ? <p className="text-sm text-muted-foreground">Click a run to see its steps and what each judge blamed.</p> : !detail ? <p className="text-sm">Loading…</p> : (
              <>
                {detail.steps.map((s) => {
                  const n = Number(s.STEP_NO);
                  const run = runs.find((r) => r.RUN_ID === open);
                  const cause = run?.ROOT_CAUSE_STEP === n;
                  return (
                    <div key={n} className={`rounded-md border p-2 text-sm ${cause ? 'border-[var(--success)] bg-[color-mix(in_srgb,var(--success)_8%,transparent)]' : 'bg-card'}`}>
                      <div className="mb-1 flex flex-wrap items-center gap-1.5 text-xs text-muted-foreground">
                        <span className="font-semibold text-foreground">Step {n}</span> {s.ACTOR}/{s.STEP_KIND}
                        {cause ? <Mark who="root cause" tone="allow" /> : null}
                        {run?.LAST_STEP === n ? <Mark who="last step" tone="muted" /> : null}
                        {run?.SMALL === n ? <Mark who="small judge" tone="run" /> : null}
                        {run?.LARGE === n ? <Mark who="large judge" tone="block" /> : null}
                      </div>
                      <div className="font-mono text-xs break-words">{s.CONTENT}</div>
                    </div>
                  );
                })}
                {detail.verdicts.filter((v) => v.JUDGE !== 'LAST_STEP').map((v) => (
                  <p key={v.JUDGE} className="text-xs text-muted-foreground"><b className="text-foreground">{LABEL[v.JUDGE]}:</b> step {v.PREDICTED_STEP}, {v.PREDICTED_KIND}. {v.REASON}</p>
                ))}
              </>
            )}
          </div>
        </section>
      ) : null}

      {tab === 'try' ? (
        <section className="space-y-3">
          <div className="flex flex-wrap gap-2">
            {SAMPLES.map((s) => <button key={s.name} className="rounded-md border px-2.5 py-1 text-xs" onClick={() => { setTrace(s.trace); setLive(null); }}>{s.name}</button>)}
          </div>
          <textarea className="h-44 w-full rounded-md border bg-card p-3 font-mono text-xs" value={trace} maxLength={4000} onChange={(e) => setTrace(e.target.value)} data-testid="trace" />
          <p className="text-xs text-muted-foreground">One step per line as actor/kind: content (actor user, agent or tool; kind message, tool_call or tool_result). Up to 12 steps.</p>
          <div className="flex flex-wrap items-center gap-4 text-sm">
            <label className="flex items-center gap-1.5"><input type="checkbox" checked={use.small} onChange={(e) => setUse({ ...use, small: e.target.checked })} /> Small judge (claude-haiku-4-5)</label>
            <label className="flex items-center gap-1.5"><input type="checkbox" checked={use.large} onChange={(e) => setUse({ ...use, large: e.target.checked })} /> Large judge (claude-opus-4-5)</label>
            <button className="rounded-md bg-foreground px-3 py-1.5 text-sm text-background disabled:opacity-50" disabled={pending} onClick={judge} data-testid="run-judge">{pending ? 'Judging…' : 'Find the failure step'}</button>
          </div>
          {pending ? <Pill tone="run">reading the trace…</Pill> : null}
          {live ? (
            <div className="grid gap-3 md:grid-cols-2" data-testid="live-result">
              {live.map((r) => (
                <div key={r.judge} className="rounded-md border bg-card p-3">
                  <div className="text-xs font-medium text-muted-foreground">{r.judge === 'small' ? 'Small' : 'Large'} judge · {r.model} · {(r.ms / 1000).toFixed(1)}s · {r.promptTokens}/{r.completionTokens} tokens</div>
                  <div className="mt-1 flex items-center gap-2"><span className="text-2xl font-semibold">Step {r.step ?? '?'}</span><Pill tone="block">{KIND_LABEL[r.kind] ?? r.kind}</Pill></div>
                  <p className="mt-1 font-mono text-xs">{liveSteps[(r.step ?? 0) - 1] ?? ''}</p>
                  <p className="mt-1 text-sm text-muted-foreground">{r.reason}</p>
                </div>
              ))}
            </div>
          ) : null}
        </section>
      ) : null}

      {tab === 'how' ? <HowItWorks /> : null}

      {showCode ? <CodePanel sql={sql} /> : null}

      <footer className="flex flex-wrap items-center gap-2 border-t pt-3 text-xs text-muted-foreground">
        <span>Built with</span>
        {BUILT.map(([n, u]) => <a key={n} href={u} target="_blank" rel="noreferrer" className="rounded-full border px-2 py-0.5 hover:text-foreground">{n}</a>)}
        <span className="ml-auto">Data: 30 synthetic failed runs, labeled root cause</span>
      </footer>
    </main>
  );
}
