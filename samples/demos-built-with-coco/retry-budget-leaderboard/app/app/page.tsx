'use client';
import { BUILT_WITH, CodePanel, HowItWorks } from '@/components/demo';
import { useEffect, useState } from 'react';

type Row = { MODEL: string; K: number; TASKS: number; SOLVED: number; TOKENS_SPENT_ALL_TRIES: number; RANK_AT_K: number };
type Att = { TASK_ID: string; ATTEMPT_NO: number; ANSWER: string; EXPECTED_OUTPUT: string; IS_CORRECT: boolean; TOTAL_TOKENS: number };
const MODELS = ['llama3.1-8b', 'llama3.1-70b', 'claude-haiku-4-5'];
const TASKS = Array.from({ length: 14 }, (_, i) => `T${String(i + 1).padStart(2, '0')}`);

function Card({ title, children, id }: { title: string; children: React.ReactNode; id?: string }) {
  return <section id={id} className="rounded-xl border bg-card p-5 shadow-sm"><h2 className="mb-3 text-lg font-semibold">{title}</h2>{children}</section>;
}

export default function Page() {
  const [k, setK] = useState(1);
  const [board, setBoard] = useState<{ rows: Row[]; sql?: string; ms?: number; error?: string }>({ rows: [] });
  const [sel, setSel] = useState<string | null>(null);
  const [atts, setAtts] = useState<{ rows: Att[]; sql?: string }>({ rows: [] });
  const [tTask, setTTask] = useState('T03'); const [tModel, setTModel] = useState('llama3.1-8b'); const [tTries, setTTries] = useState(5);
  const [tryRes, setTryRes] = useState<{ attempts?: { n: number; answer: string; correct: boolean; tokens: number; ms: number }[]; expected?: string; sql?: string; calls?: number; error?: string } | null>(null);
  const [busy, setBusy] = useState(false);

  useEffect(() => {
    // Ignore responses for an older k so a slow earlier request never overwrites the current one.
    let live = true;
    fetch(`/api/leaderboard?k=${k}`).then(r => r.json()).then(b => { if (live) setBoard(b); }).catch(() => { if (live) setBoard({ rows: [], error: 'Could not load.' }); });
    return () => { live = false; };
  }, [k]);
  useEffect(() => { if (sel) fetch(`/api/attempts?model=${encodeURIComponent(sel)}`).then(r => r.json()).then(setAtts); }, [sel]);

  const max = Math.max(1, ...board.rows.map(r => r.TASKS));
  async function runTry() {
    setBusy(true); setTryRes(null);
    const r = await fetch('/api/try', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ taskId: tTask, model: tModel, tries: tTries }) });
    setTryRes(await r.json()); setBusy(false);
  }
  const byTask = atts.rows.reduce<Record<string, Att[]>>((m, a) => { (m[a.TASK_ID] ??= []).push(a); return m; }, {});

  return (
    <main className="mx-auto max-w-6xl space-y-5 p-6">
      <header>
        <p className="text-sm font-semibold uppercase tracking-wide text-primary">Retry budget leaderboard</p>
        <h1 className="text-3xl font-bold">Does trying again beat a bigger model?</h1>
        <p className="text-muted-foreground">3 models, 14 code-output tasks, 5 tries each. Graded by exact match, tokens counted by the model service.</p>
      </header>

      <Card title="Leaderboard at a retry budget of k tries" id="board">
        <div className="mb-4 flex items-center gap-4">
          <label htmlFor="k" className="text-sm font-medium">Tries allowed (k)</label>
          <input id="k" data-testid="k-slider" type="range" min={1} max={5} value={k} onChange={e => setK(Number(e.target.value))} className="w-64 accent-[#6d5bd0]" />
          <span data-testid="k-value" className="rounded-md bg-primary px-2 py-0.5 font-mono text-primary-foreground">pass@{k}</span>
          {board.ms !== undefined && <span className="text-xs text-muted-foreground">query {board.ms} ms</span>}
        </div>
        {board.error && <p className="text-destructive">{board.error}</p>}
        <div className="space-y-3" data-testid="board-rows">
          {board.rows.map(r => (
            <button key={r.MODEL} data-testid={`row-${r.MODEL}`} onClick={() => setSel(r.MODEL)} className={`flex w-full items-center gap-3 rounded-lg border p-3 text-left transition hover:border-primary ${sel === r.MODEL ? 'border-primary bg-accent' : ''}`}>
              <span className="w-8 text-xl font-bold text-primary">#{r.RANK_AT_K}</span>
              <span className="w-40 font-mono text-sm">{r.MODEL}</span>
              <span className="relative h-6 flex-1 rounded bg-muted"><span className="absolute inset-y-0 left-0 rounded bg-[#6d5bd0] transition-all duration-500" style={{ width: `${(100 * r.SOLVED) / max}%` }} /></span>
              <span className="w-24 text-right font-semibold">{r.SOLVED}/{r.TASKS} solved</span>
              <span className="w-36 text-right text-sm text-muted-foreground">{Number(r.TOKENS_SPENT_ALL_TRIES).toLocaleString()} tokens</span>
            </button>
          ))}
        </div>
        <p className="mt-2 text-xs text-muted-foreground">Click a model to see every attempt.</p>
        <CodePanel sql={board.sql} />
      </Card>

      {sel && (
        <Card title={`Every attempt: ${sel}`} id="drill">
          <div data-testid="drill" className="grid grid-cols-[60px_repeat(5,1fr)_120px] gap-1 text-xs">
            <span className="font-semibold">Task</span>{[1, 2, 3, 4, 5].map(n => <span key={n} className="font-semibold">Try {n}</span>)}<span className="font-semibold">Expected</span>
            {Object.entries(byTask).map(([t, list]) => (
              <div key={t} className="contents">
                <span className="font-mono">{t}</span>
                {list.map(a => <span key={a.ATTEMPT_NO} title={a.ANSWER} className={`truncate rounded px-1 py-0.5 font-mono ${a.IS_CORRECT ? 'bg-[#dff3e8] text-[#13804b]' : 'bg-[#fbe4e6] text-[#b4232e]'}`}>{a.IS_CORRECT ? '✓ ' : '✗ '}{a.ANSWER}</span>)}
                <span className="truncate font-mono text-muted-foreground">{list[0]?.EXPECTED_OUTPUT}</span>
              </div>
            ))}
          </div>
          <CodePanel sql={atts.sql} />
        </Card>
      )}

      <Card title="Try it live: give a model up to 5 tries" id="try">
        <div className="flex flex-wrap items-end gap-3">
          <label className="text-sm">Task<select data-testid="try-task" value={tTask} onChange={e => setTTask(e.target.value)} className="ml-2 rounded border bg-background p-1 font-mono">{TASKS.map(t => <option key={t}>{t}</option>)}</select></label>
          <label className="text-sm">Model<select data-testid="try-model" value={tModel} onChange={e => setTModel(e.target.value)} className="ml-2 rounded border bg-background p-1 font-mono">{MODELS.map(m => <option key={m}>{m}</option>)}</select></label>
          <label className="text-sm">Max tries<input data-testid="try-tries" type="number" min={1} max={5} value={tTries} onChange={e => setTTries(Math.min(5, Math.max(1, Number(e.target.value) || 1)))} className="ml-2 w-14 rounded border bg-background p-1" /></label>
          <button data-testid="try-run" disabled={busy} onClick={runTry} className="rounded-md bg-primary px-4 py-1.5 font-medium text-primary-foreground disabled:opacity-60">{busy ? 'Calling AI_COMPLETE...' : 'Run tries'}</button>
        </div>
        {busy && <p className="mt-3 animate-pulse text-sm text-muted-foreground">Running attempt after attempt until one is exactly right...</p>}
        {tryRes?.error && <p className="mt-3 text-destructive">{tryRes.error}</p>}
        {tryRes?.attempts && (
          <div data-testid="try-result" className="mt-3 space-y-1">
            <p className="text-sm">Expected output: <code className="font-mono">{tryRes.expected}</code></p>
            {tryRes.attempts.map(a => (
              <div key={a.n} className={`flex gap-3 rounded px-2 py-1 font-mono text-sm ${a.correct ? 'bg-[#dff3e8]' : 'bg-[#fbe4e6]'}`}>
                <span>Try {a.n}</span><span className="flex-1 truncate">{a.correct ? '✓' : '✗'} {a.answer}</span><span>{a.tokens} tok</span><span>{a.ms} ms</span>
              </div>
            ))}
            <p className="text-sm font-semibold">{tryRes.attempts.some(a => a.correct) ? `Solved on try ${tryRes.attempts.find(a => a.correct)?.n}` : 'Not solved within the budget'} · {tryRes.calls} AI calls · {tryRes.attempts.reduce((s, a) => s + a.tokens, 0)} tokens</p>
          </div>
        )}
        <CodePanel sql={tryRes?.sql} />
      </Card>

      <Card title="How it works" id="how"><HowItWorks /></Card>

      <footer className="flex flex-wrap gap-2 text-xs" data-testid="built-with">
        <span className="font-semibold">Built with:</span>
        {BUILT_WITH.map(b => <a key={b.name} href={b.url} target="_blank" rel="noreferrer" className="rounded-full border px-2 py-0.5 hover:border-primary">{b.name}</a>)}
      </footer>
    </main>
  );
}
