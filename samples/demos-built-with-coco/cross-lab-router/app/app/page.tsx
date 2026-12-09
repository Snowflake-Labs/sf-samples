'use client';
import { BUILT_WITH, CodePanel, HowItWorks } from '@/components/demo';
import { useEffect, useState } from 'react';

type Row = { ARM: string; ATTEMPTS: number; PASSED: number; PASS_RATE: number; INPUT_TOKENS: number; OUTPUT_TOKENS: number; BILLED_CREDITS: number | null; ROUTER_CREDITS: number | null; ANSWER_CREDITS: number | null };
type Att = { REQUEST_ID: number; EXPECTED_TYPE: string; ROUTED_TYPE: string | null; MODEL: string; ANSWER: string; EXPECTED_ANSWER: string; PASSED: boolean };
type Ans = { model: string; lab: string; answer: string; ms: number; inputTokens: number; outputTokens: number; sql: string };
type TryRes = { classify?: { router: string; taskType: string; ms: number; sql: string }; routed?: Ans; frontier?: Ans; calls?: number; error?: string };

const ARM_LABEL: Record<string, string> = {
  ALWAYS_FRONTIER: 'Always frontier (claude-sonnet-4-5)',
  ROUTED: 'Routed, AI_CLASSIFY router',
  ROUTED_LEAN: 'Routed, lean gpt-5-nano router',
};
const ORDER = ['ALWAYS_FRONTIER', 'ROUTED', 'ROUTED_LEAN'];
const SAMPLES = [
  'What is 37 * 12? Reply with only the number.',
  'Extract the tracking number from: "Your parcel ZX-90417 left the depot at 9am." Reply with only the value.',
  'Sally has 4 brothers. Each brother has 2 sisters. How many sisters does Sally have? Reply with only the number.',
];

function Card({ title, children, id }: { title: string; children: React.ReactNode; id?: string }) {
  return <section id={id} className="rounded-xl border bg-card p-5 shadow-sm"><h2 className="mb-3 text-lg font-semibold">{title}</h2>{children}</section>;
}
const fmt = (n: number | null | undefined) => (n == null ? 'pending' : Number(n).toFixed(6));

export default function Page() {
  const [board, setBoard] = useState<{ rows: Row[]; sql?: string; ms?: number; error?: string }>({ rows: [] });
  const [withRouter, setWithRouter] = useState(true);
  const [sel, setSel] = useState<string | null>(null);
  const [atts, setAtts] = useState<{ rows: Att[]; sql?: string }>({ rows: [] });
  const [text, setText] = useState(SAMPLES[0]);
  const [router, setRouter] = useState<'lean' | 'classify'>('lean');
  const [res, setRes] = useState<TryRes | null>(null);
  const [busy, setBusy] = useState(false);

  useEffect(() => { fetch('/api/scoreboard').then(r => r.json()).then(setBoard).catch(() => setBoard({ rows: [], error: 'Could not load.' })); }, []);
  useEffect(() => { if (sel) fetch(`/api/attempts?arm=${encodeURIComponent(sel)}`).then(r => r.json()).then(setAtts); }, [sel]);

  const rows = [...board.rows].sort((a, b) => ORDER.indexOf(a.ARM) - ORDER.indexOf(b.ARM));
  const cost = (r: Row) => Number((withRouter ? r.BILLED_CREDITS : r.ANSWER_CREDITS) ?? 0);
  const max = Math.max(1e-9, ...rows.map(r => Number(r.BILLED_CREDITS ?? 0)));
  const base = rows.find(r => r.ARM === 'ALWAYS_FRONTIER');

  async function run() {
    setBusy(true); setRes(null);
    try {
      const r = await fetch('/api/route', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ text, router }) });
      setRes(await r.json());
    } catch { setRes({ error: 'Request failed.' }); }
    setBusy(false);
  }

  return (
    <main className="mx-auto max-w-6xl space-y-5 p-6">
      <header>
        <p className="text-sm font-semibold uppercase tracking-wide text-primary">Cross-lab router</p>
        <h1 className="text-3xl font-bold">Route each request to the cheapest model that can do it</h1>
        <p className="text-muted-foreground">32 tasks, one Anthropic frontier model vs a router across OpenAI and Anthropic models in Cortex. Graded by exact match, billed credits from usage history.</p>
      </header>

      <Card title="Scoreboard: pass rate and the real bill" id="board">
        <div className="mb-4 flex items-center gap-3">
          <label className="flex cursor-pointer items-center gap-2 text-sm font-medium">
            <input data-testid="router-toggle" type="checkbox" checked={withRouter} onChange={e => setWithRouter(e.target.checked)} className="h-4 w-4 accent-[#6d5bd0]" />
            Count the router&apos;s own cost
          </label>
          {board.ms !== undefined && <span className="text-xs text-muted-foreground">query {board.ms} ms</span>}
        </div>
        {board.error && <p className="text-destructive">{board.error}</p>}
        <div className="space-y-3" data-testid="board-rows">
          {rows.map(r => {
            const c = cost(r); const rc = withRouter ? Number(r.ROUTER_CREDITS ?? 0) : 0;
            const vs = base ? c / cost(base) : 1;
            return (
              <button key={r.ARM} data-testid={`row-${r.ARM}`} onClick={() => setSel(r.ARM)} className={`flex w-full items-center gap-3 rounded-lg border p-3 text-left transition hover:border-primary ${sel === r.ARM ? 'border-primary bg-accent' : ''}`}>
                <span className="w-64 text-sm font-medium">{ARM_LABEL[r.ARM] ?? r.ARM}</span>
                <span className="w-20 font-semibold">{r.PASSED}/{r.ATTEMPTS}</span>
                <span className="relative h-6 flex-1 rounded bg-muted">
                  <span className="absolute inset-y-0 left-0 rounded bg-[#6d5bd0] transition-all duration-500" style={{ width: `${(100 * (c - rc)) / max}%` }} />
                  <span className="absolute inset-y-0 rounded bg-[#e07a5f] transition-all duration-500" style={{ left: `${(100 * (c - rc)) / max}%`, width: `${(100 * rc) / max}%` }} />
                </span>
                <span className="w-32 text-right font-mono text-sm">{fmt(c)} cr</span>
                <span data-testid={`ratio-${r.ARM}`} className={`w-24 text-right text-sm font-semibold ${vs > 1 ? 'text-[#b4232e]' : 'text-[#13804b]'}`}>{r.ARM === 'ALWAYS_FRONTIER' ? 'baseline' : `${vs.toFixed(2)}x`}</span>
              </button>
            );
          })}
        </div>
        <p className="mt-2 text-xs text-muted-foreground"><span className="mr-1 inline-block h-2 w-3 rounded bg-[#6d5bd0]" />answers <span className="ml-3 mr-1 inline-block h-2 w-3 rounded bg-[#e07a5f]" />router. Click a row to see every answer.</p>
        <CodePanel sql={board.sql} />
      </Card>

      {sel && (
        <Card title={`Every answer: ${ARM_LABEL[sel] ?? sel}`} id="drill">
          <div data-testid="drill" className="grid max-h-80 grid-cols-[40px_110px_110px_150px_1fr_110px] gap-1 overflow-y-auto text-xs">
            <span className="font-semibold">#</span><span className="font-semibold">True type</span><span className="font-semibold">Routed as</span><span className="font-semibold">Model</span><span className="font-semibold">Answer</span><span className="font-semibold">Expected</span>
            {atts.rows.map(a => (
              <div key={a.REQUEST_ID} className="contents">
                <span className="font-mono">{a.REQUEST_ID}</span>
                <span>{a.EXPECTED_TYPE}</span>
                <span className={a.ROUTED_TYPE && a.ROUTED_TYPE !== a.EXPECTED_TYPE ? 'font-semibold text-[#b4532e]' : ''}>{a.ROUTED_TYPE ?? '(none)'}</span>
                <span className="font-mono">{a.MODEL}</span>
                <span className={`truncate rounded px-1 font-mono ${a.PASSED ? 'bg-[#dff3e8] text-[#13804b]' : 'bg-[#fbe4e6] text-[#b4232e]'}`}>{a.PASSED ? '✓ ' : '✗ '}{a.ANSWER}</span>
                <span className="truncate font-mono text-muted-foreground">{a.EXPECTED_ANSWER}</span>
              </div>
            ))}
          </div>
          <CodePanel sql={atts.sql} />
        </Card>
      )}

      <Card title="Try it live: route your own request" id="try">
        <div className="mb-2 flex flex-wrap gap-2">
          {SAMPLES.map((s, i) => <button key={i} data-testid={`sample-${i}`} onClick={() => setText(s)} className="rounded-full border px-3 py-0.5 text-xs hover:border-primary">Sample {i + 1}</button>)}
        </div>
        <textarea data-testid="try-text" value={text} maxLength={4000} onChange={e => setText(e.target.value)} rows={3} className="w-full rounded-md border bg-background p-2 font-mono text-sm" />
        <div className="mt-2 flex flex-wrap items-center gap-3">
          <label className="text-sm">Router
            <select data-testid="try-router" value={router} onChange={e => setRouter(e.target.value as 'lean' | 'classify')} className="ml-2 rounded border bg-background p-1">
              <option value="lean">lean: AI_COMPLETE gpt-5-nano label</option>
              <option value="classify">AI_CLASSIFY</option>
            </select>
          </label>
          <button data-testid="try-run" disabled={busy} onClick={run} className="rounded-md bg-primary px-4 py-1.5 font-medium text-primary-foreground disabled:opacity-60">{busy ? 'Routing...' : 'Route it'}</button>
          <span className="text-xs text-muted-foreground">3 AI calls per click: label, routed answer, frontier answer</span>
        </div>
        {busy && <p className="mt-3 animate-pulse text-sm text-muted-foreground">Labeling the request, then asking the routed model and the frontier model side by side...</p>}
        {res?.error && <p className="mt-3 text-destructive">{res.error}</p>}
        {res?.classify && res.routed && res.frontier && (
          <div data-testid="try-result" className="mt-4 space-y-3">
            <p className="text-sm">Router labeled it <span data-testid="try-type" className="rounded bg-accent px-2 py-0.5 font-mono font-semibold">{res.classify.taskType}</span> in {res.classify.ms} ms, so it goes to <span className="font-mono font-semibold">{res.routed.model}</span> ({res.routed.lab}).</p>
            <div className="grid grid-cols-2 gap-3">
              {[{ k: 'Routed', a: res.routed }, { k: 'Always frontier', a: res.frontier }].map(({ k, a }) => (
                <div key={k} className="rounded-lg border p-3">
                  <p className="text-xs font-semibold uppercase text-muted-foreground">{k}</p>
                  <p className="font-mono text-sm font-semibold">{a.model}</p>
                  <p className="mt-2 rounded bg-muted p-2 font-mono text-sm">{a.answer}</p>
                  <p className="mt-2 text-xs text-muted-foreground">{a.inputTokens} in / {a.outputTokens} out tokens · {a.ms} ms</p>
                  <CodePanel sql={a.sql} />
                </div>
              ))}
            </div>
            <CodePanel sql={res.classify.sql} label="Show me the router code" />
          </div>
        )}
      </Card>

      <Card title="How it works" id="how"><HowItWorks /></Card>

      <footer className="flex flex-wrap gap-2 text-xs" data-testid="built-with">
        <span className="font-semibold">Built with:</span>
        {BUILT_WITH.map(b => <a key={b.name} href={b.url} target="_blank" rel="noreferrer" className="rounded-full border px-2 py-0.5 hover:border-primary">{b.name}</a>)}
      </footer>
    </main>
  );
}
