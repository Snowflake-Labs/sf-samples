'use client';
import { useEffect, useState } from 'react';
import { CartesianGrid, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts';
import { HOW_IT_WORKS } from '@/lib/team';

type Board = { TEAM_SIZE: number; FINAL_SOLVED: number; WALL_MS: number; MS_TO_95PCT: number };
type Pt = { finish_ms: number; solved: number };
const sec = (ms: number) => (ms / 1000).toFixed(1) + ' s';
const SAMPLE = 'INVOICE #2201 from Maple Supply. Lines: 4 x toner @ $62.50; 2 x paper @ $18.25. Subtotal $286.50. Tax 8% $22.92. Amount due: $309.42.';
const BUILT = [
  ['AI_EXTRACT', 'https://docs.snowflake.com/en/sql-reference/functions/ai_extract'],
  ['Dynamic tables', 'https://docs.snowflake.com/en/user-guide/dynamic-tables/best-practices'],
  ['Snowflake Scripting procedures', 'https://docs.snowflake.com/en/developer-guide/snowflake-scripting/index'],
];

function Code({ sql }: { sql: string }) {
  return <pre data-testid="code-panel" className="mt-3 overflow-x-auto rounded-lg bg-zinc-950 p-3 text-xs leading-5 text-emerald-200">{sql}</pre>;
}

export default function Page() {
  const [board, setBoard] = useState<Board[]>([]);
  const [items, setItems] = useState<{ ITEM_ID: number; LATENCY_MS: number; PASSED: boolean }[]>([]);
  const [setBased, setSetBased] = useState<{ ITEMS: number; SOLVED: number; WALL_MS: number } | null>(null);
  const [size, setSize] = useState(10);
  const [team, setTeam] = useState<{ points: Pt[]; ms_to_95pct: number; wall_ms: number; sql: string } | null>(null);
  const [solo, setSolo] = useState<Pt[]>([]);
  const [showCode, setShowCode] = useState<Record<string, boolean>>({});
  const [running, setRunning] = useState(false);
  const [run, setRun] = useState<{ result: { items: number; solved: number; wall_ms: number }; sql: string } | null>(null);
  const [text, setText] = useState(SAMPLE);
  const [extract, setExtract] = useState<{ total: string; latency_ms: number; sql: string } | null>(null);
  const [extracting, setExtracting] = useState(false);
  const [item, setItem] = useState<{ item: Record<string, unknown>; sql: string } | null>(null);
  const [err, setErr] = useState('');

  const load = () => fetch('/api/scoreboard').then((r) => r.json()).then((d) => { if (d.error) setErr(d.error); else { setBoard(d.board); setItems(d.items); setSetBased(d.setBased); } });
  useEffect(() => { load(); fetch('/api/team?size=1').then((r) => r.json()).then((d) => setSolo(d.points ?? [])); }, []);
  useEffect(() => { let live = true; fetch(`/api/team?size=${size}`).then((r) => r.json()).then((d) => { if (!live) return; if (d.error) setErr(d.error); else setTeam(d); }); return () => { live = false; }; }, [size]);

  const one = board.find((b) => Number(b.TEAM_SIZE) === 1);
  const chart = solo.map((p, i) => ({ t: +(p.finish_ms / 1000).toFixed(1), solo: p.solved, i }));
  const teamSeries = (team?.points ?? []).map((p) => ({ t: +(p.finish_ms / 1000).toFixed(1), team: p.solved }));
  const toggle = (k: string) => setShowCode((s) => ({ ...s, [k]: !s[k] }));
  const runTeam = async () => { setRunning(true); setErr(''); const d = await fetch('/api/run', { method: 'POST' }).then((r) => r.json()); setRunning(false); if (d.error) setErr(d.error); else { setRun(d); load(); } };
  const tryIt = async () => { setExtracting(true); setErr(''); const d = await fetch('/api/extract', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ text }) }).then((r) => r.json()); setExtracting(false); if (d.error) setErr(d.error); else setExtract(d); };
  const open = (id: number) => fetch(`/api/item?id=${id}`).then((r) => r.json()).then((d) => (d.error ? setErr(d.error) : setItem(d)));

  return (
    <main className="mx-auto max-w-6xl space-y-8 p-6">
      <header>
        <p className="text-sm font-medium uppercase tracking-wide text-[#6d5bd0]">Agent team scaling</p>
        <h1 className="mt-1 text-3xl font-semibold">40 independent tasks. One agent, or forty?</h1>
        <p className="mt-2 text-zinc-500">Every work item has a clear test (an answer key). Each AI_EXTRACT call was timed for real; teams split the queue into lanes.</p>
      </header>
      {err && <div className="rounded-md border border-red-300 bg-red-50 p-3 text-sm text-red-700">{err}</div>}

      <section data-testid="hook" className="grid gap-4 sm:grid-cols-3">
        <Stat label="1 agent, one at a time" value={one ? sec(one.WALL_MS) : '...'} sub={one ? `${one.FINAL_SOLVED}/40 correct` : ''} />
        <Stat label="1 SELECT, all 40 at once" value={setBased ? sec(setBased.WALL_MS) : '...'} sub={setBased ? `${setBased.SOLVED}/${setBased.ITEMS} correct, measured` : ''} accent />
        <Stat label="Speed-up" value={one && setBased ? `${(one.WALL_MS / setBased.WALL_MS).toFixed(0)}x` : '...'} sub="same answers, same tests" />
      </section>

      <section className="rounded-xl border p-5">
        <div className="flex flex-wrap items-center justify-between gap-4">
          <h2 className="text-xl font-semibold">What if the team had <span data-testid="team-size">{size}</span> agents?</h2>
          <button className="text-sm text-[#6d5bd0] underline" onClick={() => toggle('team')}>{showCode.team ? 'Hide' : 'Show me'} the code</button>
        </div>
        <input data-testid="team-slider" aria-label="team size" type="range" min={1} max={40} value={size} onChange={(e) => setSize(Number(e.target.value))} className="mt-4 w-full accent-[#6d5bd0]" />
        <div className="mt-2 flex gap-6 text-sm">
          <span>95% solved after <b data-testid="team-95">{team ? sec(team.ms_to_95pct) : '...'}</b></span>
          <span>all done after <b>{team ? sec(team.wall_ms) : '...'}</b></span>
          <span className="text-zinc-500">vs {one ? sec(one.MS_TO_95PCT) : '...'} for one agent</span>
        </div>
        <div className="mt-4 h-64">
          <ResponsiveContainer>
            <LineChart>
              <CartesianGrid strokeDasharray="3 3" opacity={0.3} />
              <XAxis dataKey="t" type="number" unit=" s" domain={[0, 'dataMax']} />
              <YAxis domain={[0, 40]} />
              <Tooltip />
              <Line data={chart} dataKey="solo" name="1 agent" stroke="#a1a1aa" dot={false} strokeWidth={2} isAnimationActive={false} />
              <Line data={teamSeries} dataKey="team" name={`${size} agents`} stroke="#6d5bd0" dot={false} strokeWidth={3} isAnimationActive={false} />
            </LineChart>
          </ResponsiveContainer>
        </div>
        {showCode.team && team && <Code sql={team.sql} />}
      </section>

      <section className="grid gap-6 md:grid-cols-2">
        <div className="rounded-xl border p-5">
          <div className="flex items-center justify-between"><h2 className="text-xl font-semibold">Run the 40-agent team now</h2><button className="text-sm text-[#6d5bd0] underline" onClick={() => toggle('run')}>Show me the code</button></div>
          <p className="mt-1 text-sm text-zinc-500">One SELECT calls AI_EXTRACT on all 40 invoices; Snowflake runs the calls in parallel.</p>
          <button data-testid="run-btn" disabled={running} onClick={runTeam} className="mt-4 rounded-md bg-[#6d5bd0] px-4 py-2 font-medium text-white disabled:opacity-60">{running ? 'Running 40 agents...' : 'Run 40 agents'}</button>
          {run && <p data-testid="run-result" className="mt-3 text-lg"><b>{run.result.solved}/{run.result.items}</b> correct in <b>{sec(run.result.wall_ms)}</b></p>}
          {showCode.run && <Code sql={run?.sql ?? 'CALL COCO_DEMOS.AGENT_TEAM_SCALING.RUN_SET_BASED();'} />}
        </div>
        <div className="rounded-xl border p-5">
          <div className="flex items-center justify-between"><h2 className="text-xl font-semibold">Try one yourself</h2><button className="text-sm text-[#6d5bd0] underline" onClick={() => toggle('extract')}>Show me the code</button></div>
          <textarea data-testid="try-text" value={text} maxLength={4000} onChange={(e) => setText(e.target.value)} className="mt-3 h-24 w-full rounded-md border p-2 text-sm" />
          <button data-testid="try-btn" disabled={extracting} onClick={tryIt} className="mt-2 rounded-md border border-[#6d5bd0] px-4 py-2 font-medium text-[#6d5bd0] disabled:opacity-60">{extracting ? 'Extracting...' : 'Extract the total'}</button>
          {extract && <p data-testid="try-result" className="mt-3 text-lg">Total: <b>{extract.total}</b> <span className="text-sm text-zinc-500">({sec(extract.latency_ms)}, 1 AI call)</span></p>}
          {showCode.extract && extract && <Code sql={extract.sql} />}
        </div>
      </section>

      <section className="rounded-xl border p-5">
        <h2 className="text-xl font-semibold">Every work item, timed (click one)</h2>
        <div className="mt-3 grid grid-cols-10 gap-2">
          {items.map((it) => (
            <button key={it.ITEM_ID} data-testid={`item-${it.ITEM_ID}`} onClick={() => open(it.ITEM_ID)} className={`rounded-md border p-1 text-xs ${it.PASSED ? 'border-emerald-400 bg-emerald-50 text-emerald-800' : 'border-red-400 bg-red-50 text-red-800'}`}>
              #{it.ITEM_ID}<br />{(it.LATENCY_MS / 1000).toFixed(1)}s
            </button>
          ))}
        </div>
        {item?.item && (
          <div data-testid="item-detail" className="mt-4 rounded-lg bg-zinc-50 p-4 text-sm dark:bg-zinc-900">
            <p>{String(item.item.INVOICE_TEXT)}</p>
            <p className="mt-2">Agent answered <b>{String(item.item.ANSWER)}</b>, answer key <b>{String(item.item.EXPECTED_TOTAL)}</b>: {item.item.PASSED ? 'pass' : 'fail'} in {sec(Number(item.item.LATENCY_MS))}</p>
            <Code sql={item.sql} />
          </div>
        )}
      </section>

      <section data-testid="how-it-works" className="rounded-xl border p-5">
        <h2 className="text-xl font-semibold">How it works</h2>
        <div className="mt-4 flex flex-wrap items-center gap-2">
          {HOW_IT_WORKS.map((b, i) => (
            <div key={b.id} className="flex items-center gap-2">
              <div className="w-40 rounded-lg border-2 border-[#6d5bd0]/60 p-2 text-center"><div className="font-mono text-sm font-semibold">{b.label}</div><div className="text-xs text-zinc-500">{b.feature}</div></div>
              {i < HOW_IT_WORKS.length - 1 && <span className="text-xl text-[#6d5bd0]">→</span>}
            </div>
          ))}
        </div>
      </section>

      <footer className="flex flex-wrap gap-3 text-sm">
        <span className="text-zinc-500">Built with:</span>
        {BUILT.map(([n, u]) => <a key={n} href={u} className="rounded-full border px-3 py-1 hover:border-[#6d5bd0]">{n}</a>)}
      </footer>
    </main>
  );
}

function Stat({ label, value, sub, accent }: { label: string; value: string; sub: string; accent?: boolean }) {
  return (
    <div className={`rounded-xl border p-4 ${accent ? 'border-[#6d5bd0] bg-[#6d5bd0]/5' : ''}`}>
      <div className="text-sm text-zinc-500">{label}</div>
      <div className="mt-1 text-3xl font-semibold">{value}</div>
      <div className="text-xs text-zinc-500">{sub}</div>
    </div>
  );
}
